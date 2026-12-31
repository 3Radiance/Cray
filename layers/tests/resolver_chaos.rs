//! Hard-resilience tests for `start_resolver`: the fake DoH upstream is
//! switched between misbehaving modes (garbage bytes, wrong id, SERVFAIL,
//! NXDOMAIN, hang) and the loop must survive all of them — log, drop the
//! stream where needed, reconnect, retry — and eventually fill the map.
//! Single sequential test: one resolver loop, one fake branch, phase by
//! phase, so the chaos counters never race another loop.

use anyhow::Result;
use cray_core::bounded::BoundedDashMap;
use cray_core::{
    AppConfig, BoxFuture, BuildCx, Cx, Engine, Input, Layer, Output, Port, Ports, Registry, Side,
};
use cray_core::{AsyncDatagramReadExt, AsyncDatagramWriteExt, DatagramDuplex};
use cray_layers::dns::maps::{DNSReq, DNSRes, get_resolver_map, init_map};
use cray_layers::dns::resolver::start_resolver;
use hickory_proto::op::{Message, ResponseCode};
use hickory_proto::rr::Name;
use hickory_proto::rr::RData;
use hickory_proto::rr::Record;
use hickory_proto::rr::RecordType;
use hickory_proto::rr::rdata::svcb::{EchConfigList, IpHint, SvcParamKey, SvcParamValue};
use hickory_proto::rr::rdata::{A, AAAA, HTTPS, SVCB};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::time::{Duration, Instant};

const ECH: [u8; 3] = [0xAA, 0xBB, 0xCC];

const GOOD: usize = 0;
const GARBAGE_ONCE: usize = 1;
const WRONG_ID_ONCE: usize = 2;
const SERVFAIL_ONCE: usize = 3;
const NXDOMAIN_ONCE: usize = 4;
const SLOW_ONCE: usize = 5;

static MODE: AtomicUsize = AtomicUsize::new(GOOD);
static SEEN: AtomicUsize = AtomicUsize::new(0);

fn set_mode(mode: usize) {
    MODE.store(mode, Ordering::SeqCst);
    SEEN.store(0, Ordering::SeqCst);
}

fn seen() -> usize {
    SEEN.load(Ordering::SeqCst)
}

fn https_rdata() -> RData {
    RData::HTTPS(HTTPS(SVCB::new(
        1,
        Name::root(),
        vec![
            (
                SvcParamKey::Ipv4Hint,
                SvcParamValue::Ipv4Hint(IpHint(vec![A(Ipv4Addr::new(162, 159, 137, 85))])),
            ),
            (
                SvcParamKey::EchConfigList,
                SvcParamValue::EchConfigList(EchConfigList(ECH.to_vec())),
            ),
            (
                SvcParamKey::Ipv6Hint,
                SvcParamValue::Ipv6Hint(IpHint(vec![AAAA(Ipv6Addr::from([
                    0x26, 0x06, 0x47, 0x00, 0x07, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x08, 0xa5,
                ]))])),
            ),
        ],
    )))
}

struct FakeDoh;

fn build_fakedoh(_: &toml::Table, _: &BuildCx) -> Result<Box<dyn Layer>> {
    Ok(Box::new(FakeDoh))
}

impl Layer for FakeDoh {
    fn ports(&self) -> Ports {
        Ports::SOURCE_DGRAM
    }

    fn call<'a>(&'a self, _i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let (client, mut server) = DatagramDuplex::new(64);
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                loop {
                    let Ok(n) = server.recv(&mut buf).await else {
                        break;
                    };
                    if n == 0 {
                        break;
                    }
                    let Ok(query) = Message::from_vec(&buf[..n]) else {
                        continue;
                    };
                    let Some(q) = query.queries.first().cloned() else {
                        continue;
                    };
                    let nth = SEEN.fetch_add(1, Ordering::SeqCst) + 1;
                    let first = nth == 1;
                    let mode = MODE.load(Ordering::SeqCst);

                    if first && mode == GARBAGE_ONCE {
                        // Unparseable wire garbage, then keep serving.
                        if server.send(&[0xDE, 0xAD, 0xBE, 0xEF, 0x42]).await.is_err() {
                            break;
                        }
                        continue;
                    }
                    if first && mode == SLOW_ONCE {
                        tokio::time::sleep(Duration::from_millis(400)).await;
                    }

                    let id = if first && mode == WRONG_ID_ONCE {
                        query.id.wrapping_add(1)
                    } else {
                        query.id
                    };
                    let mut resp = Message::response(id, query.metadata.op_code);
                    resp.add_query(q.clone());
                    resp.metadata.recursion_desired = true;
                    if first && mode == SERVFAIL_ONCE {
                        resp.metadata.response_code = ResponseCode::ServFail;
                    } else if first && mode == NXDOMAIN_ONCE {
                        resp.metadata.response_code = ResponseCode::NXDomain;
                    } else {
                        match q.query_type() {
                            RecordType::A => {
                                resp.add_answer(Record::from_rdata(
                                    q.name().clone(),
                                    300,
                                    RData::A(A::new(93, 184, 215, 14)),
                                ));
                            }
                            RecordType::AAAA => {
                                resp.add_answer(Record::from_rdata(
                                    q.name().clone(),
                                    300,
                                    RData::AAAA(AAAA::new(0x2606, 0x2800, 0x220, 0, 0, 0, 0, 0x1)),
                                ));
                            }
                            RecordType::HTTPS => {
                                resp.add_answer(Record::from_rdata(
                                    q.name().clone(),
                                    1664,
                                    https_rdata(),
                                ));
                            }
                            _ => {}
                        }
                    }
                    if server.send(&resp.to_vec().unwrap()).await.is_err() {
                        break;
                    }
                }
            });
            Ok(Output::Datagram(Box::pin(client)))
        })
    }
}

fn fake_engine() -> Arc<Engine> {
    let cfg = AppConfig::parse(
        r#"
[[chains]]
name = "dns-test"
tag = "dns-test"
[[chains.outbound.layers]]
type = "fakedoh"
"#,
    )
    .unwrap();
    let mut reg = Registry::new();
    reg.add("fakedoh", build_fakedoh);
    let eng = Engine::build_branch(&cfg.chains[0], &reg, |side: Side| BuildCx {
        side,
        chains: Default::default(),
        reg: reg.clone(),
        input: Port::Nothing,
    })
    .unwrap();
    Arc::new(eng)
}

async fn wait_slot(
    map: &BoundedDashMap<DNSReq, DNSRes>,
    req: &DNSReq,
    what: &str,
    pred: impl Fn(&DNSRes) -> bool,
) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(slot) = map.get(req) {
            if pred(&slot) {
                return;
            }
        }
        assert!(Instant::now() < deadline, "resolver loop: {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn is_resolved_a(slot: &DNSRes) -> bool {
    matches!(slot, DNSRes::Resolved { ip, .. } if *ip == IpAddr::V4(Ipv4Addr::new(93, 184, 215, 14)))
}

#[tokio::test]
async fn start_resolver_survives_bad_upstream() {
    let _ = init_map(10000);
    let map = get_resolver_map().unwrap().clone();
    // 10ms tick, 150ms per-exchange timeout (the SLOW_ONCE phase delays 400ms).
    start_resolver(
        Duration::from_millis(10),
        Duration::from_millis(150),
        fake_engine(),
    );

    // Phase 1: garbage bytes first -> parse error, reconnect, retry fills.
    set_mode(GARBAGE_ONCE);
    let req = DNSReq::A {
        domain: "chaos-garbage.example.".into(),
    };
    map.insert(
        req.clone(),
        DNSRes::NonResolved {
            waker: Vec::new(),
            since: Instant::now(),
        },
    )
    .unwrap();
    wait_slot(&map, &req, "garbage phase never resolved", is_resolved_a).await;
    assert!(seen() >= 2, "garbage must be retried, seen={}", seen());
    map.remove(&req);

    // Phase 2: wrong transaction id first -> mismatch, reconnect, retry fills.
    set_mode(WRONG_ID_ONCE);
    let req = DNSReq::A {
        domain: "chaos-wrongid.example.".into(),
    };
    map.insert(
        req.clone(),
        DNSRes::NonResolved {
            waker: Vec::new(),
            since: Instant::now(),
        },
    )
    .unwrap();
    wait_slot(&map, &req, "wrong-id phase never resolved", is_resolved_a).await;
    assert!(seen() >= 2, "wrong id must be retried, seen={}", seen());
    map.remove(&req);

    // Phase 3: SERVFAIL first -> slot stays NonResolved, next tick succeeds.
    set_mode(SERVFAIL_ONCE);
    let req = DNSReq::A {
        domain: "chaos-servfail.example.".into(),
    };
    map.insert(
        req.clone(),
        DNSRes::NonResolved {
            waker: Vec::new(),
            since: Instant::now(),
        },
    )
    .unwrap();
    wait_slot(&map, &req, "servfail phase never resolved", is_resolved_a).await;
    assert!(seen() >= 2, "servfail must be retried, seen={}", seen());
    map.remove(&req);

    // Phase 4: slow upstream (400ms > 150ms timeout) -> exchange times out,
    // stream dropped, reconnect, second attempt answered immediately.
    set_mode(SLOW_ONCE);
    let req = DNSReq::A {
        domain: "chaos-slow.example.".into(),
    };
    map.insert(
        req.clone(),
        DNSRes::NonResolved {
            waker: Vec::new(),
            since: Instant::now(),
        },
    )
    .unwrap();
    wait_slot(&map, &req, "slow phase never resolved", is_resolved_a).await;
    assert!(seen() >= 2, "slow must be retried, seen={}", seen());
    map.remove(&req);

    // Phase 5: NXDOMAIN verdict is terminal — exactly one upstream query,
    // slot parked as Incorrect and never retried.
    set_mode(NXDOMAIN_ONCE);
    let req = DNSReq::A {
        domain: "chaos-nxdomain.example.".into(),
    };
    map.insert(
        req.clone(),
        DNSRes::NonResolved {
            waker: Vec::new(),
            since: Instant::now(),
        },
    )
    .unwrap();
    wait_slot(&map, &req, "nxdomain phase never parked", |s| {
        matches!(s, DNSRes::Incorrect { .. })
    })
    .await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(seen(), 1, "Incorrect must not be retried");
    map.remove(&req);

    // Phase 6: unbuildable domain (label > 63 bytes) -> parked Incorrect
    // locally; the upstream is never even asked.
    set_mode(GOOD);
    let req = DNSReq::A {
        domain: format!("{}.example.", "a".repeat(64)),
    };
    map.insert(
        req.clone(),
        DNSRes::NonResolved {
            waker: Vec::new(),
            since: Instant::now(),
        },
    )
    .unwrap();
    wait_slot(&map, &req, "invalid-domain phase never parked", |s| {
        matches!(s, DNSRes::Incorrect { .. })
    })
    .await;
    assert_eq!(seen(), 0, "invalid domain must not reach upstream");
    map.remove(&req);
}
