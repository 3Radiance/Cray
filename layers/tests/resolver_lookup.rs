//! `lookup_host` / `register_domain` integration tests against the global
//! resolver map. This binary gets its own process, so the global modes are
//! initialised once here as DualStack + Strict; per-mode pure logic
//! (OnlyIpv4/OnlyIpv6 selection) lives in the unit tests in `dns/mod.rs`.

use anyhow::Result;
use cray_core::bounded::BoundedDashMap;
use cray_core::{
    AppConfig, BoxFuture, BuildCx, Cx, Engine, Input, Layer, Output, Port, Ports, Registry, Side,
};
use cray_core::{AsyncDatagramReadExt, AsyncDatagramWriteExt, DatagramDuplex};
use cray_layers::dns::lookup_host;
use cray_layers::dns::maps::{
    DNSReq, DNSRes, DomainMode, ResolverMode, get_resolver_map, init_domain_mode, init_map,
    init_resolver_mode,
};
use cray_layers::dns::register_domain;
use cray_layers::dns::resolver::start_resolver;
use hickory_proto::op::Message;
use hickory_proto::rr::Name;
use hickory_proto::rr::RData;
use hickory_proto::rr::Record;
use hickory_proto::rr::RecordType;
use hickory_proto::rr::rdata::svcb::{EchConfigList, IpHint, SvcParamKey, SvcParamValue};
use hickory_proto::rr::rdata::{A, AAAA, HTTPS, SVCB};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::sync::{Arc, Once};
use tokio::time::{Duration, Instant};

const V4: Ipv4Addr = Ipv4Addr::new(192, 0, 2, 1);
const V6: Ipv6Addr = Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 1);
const ECH: [u8; 3] = [0xAA, 0xBB, 0xCC];
static INIT: Once = Once::new();

fn ensure_modes() {
    INIT.call_once(|| {
        let _ = init_map(10000);
        let _ = init_domain_mode(DomainMode::DualStack);
        let _ = init_resolver_mode(ResolverMode::Strict);
    });
}

fn map() -> Arc<BoundedDashMap<DNSReq, DNSRes>> {
    ensure_modes();
    get_resolver_map().unwrap().clone()
}

fn https_slot(ip4: Option<Ipv4Addr>, ip6: Option<Ipv6Addr>, ech: Option<Vec<u8>>) -> DNSRes {
    DNSRes::ResolvedHTTPS {
        ip4,
        ip6,
        ech,
        expires_at: Instant::now() + Duration::from_secs(300),
    }
}

#[tokio::test]
async fn lookup_host_ip_literals_short_circuit() {
    for (input, want) in [
        ("192.0.2.1", IpAddr::V4(V4)),
        ("192.0.2.1:443", IpAddr::V4(V4)),
        ("::1", IpAddr::V6(Ipv6Addr::LOCALHOST)),
        ("[::1]:443", IpAddr::V6(Ipv6Addr::LOCALHOST)),
        ("[2001:db8::1]:8443", IpAddr::V6(V6)),
    ] {
        let (ip, ech) = lookup_host(input.to_string(), false).await.unwrap();
        assert_eq!(ip, want, "input={input}");
        assert_eq!(ech, None, "input={input}");
    }
}

#[tokio::test]
async fn lookup_host_domain_with_port_prefilled_ech() {
    let map = map();
    let req = DNSReq::HTTPS {
        domain: "ech.example.".into(),
    };
    map.insert(
        req.clone(),
        https_slot(Some(V4), Some(V6), Some(ECH.to_vec())),
    )
    .unwrap();

    // Port suffix is stripped, DualStack prefers the IPv4 hint.
    let (ip, ech) = lookup_host("ech.example.:443".to_string(), true)
        .await
        .unwrap();
    assert_eq!(ip, IpAddr::V4(V4));
    assert_eq!(ech, Some(ECH.to_vec()));

    map.remove(&req);
}

#[tokio::test]
async fn lookup_host_ech_required_but_missing_is_error() {
    let map = map();
    let req = DNSReq::HTTPS {
        domain: "noech.example.".into(),
    };
    map.insert(req.clone(), https_slot(Some(V4), None, None))
        .unwrap();

    let e = lookup_host("noech.example.".to_string(), true)
        .await
        .unwrap_err();
    assert!(format!("{e:#}").contains("no ECH config"), "{e:#}");

    map.remove(&req);
}

#[tokio::test]
async fn lookup_host_ech_present_but_not_requested_is_dropped() {
    let map = map();
    let req = DNSReq::HTTPS {
        domain: "dropech.example.".into(),
    };
    map.insert(req.clone(), https_slot(Some(V4), None, Some(ECH.to_vec())))
        .unwrap();

    let (ip, ech) = lookup_host("dropech.example.".to_string(), false)
        .await
        .unwrap();
    assert_eq!((ip, ech), (IpAddr::V4(V4), None));

    map.remove(&req);
}

#[tokio::test]
async fn lookup_host_accepts_dnsreq() {
    let map = map();
    let req = DNSReq::HTTPS {
        domain: "req.example.".into(),
    };
    map.insert(req.clone(), https_slot(Some(V4), None, Some(ECH.to_vec())))
        .unwrap();

    let (ip, ech) = lookup_host(req, true).await.unwrap();
    assert_eq!(ip, IpAddr::V4(V4));
    assert_eq!(ech, Some(ECH.to_vec()));

    map.remove(&DNSReq::HTTPS {
        domain: "req.example.".into(),
    });
}

#[tokio::test]
async fn lookup_host_incorrect_is_error_in_strict_mode() {
    let map = map();
    let req = DNSReq::HTTPS {
        domain: "bad.example.".into(),
    };
    map.insert(
        req.clone(),
        DNSRes::Incorrect {
            since: Instant::now(),
        },
    )
    .unwrap();

    // ech=true takes the HTTPS path, where the Incorrect slot is terminal.
    let e = lookup_host("bad.example.".to_string(), true)
        .await
        .unwrap_err();
    assert!(format!("{e:#}").contains("fallback is disabled"), "{e:#}");

    map.remove(&req);
}

#[test]
fn register_domain_creates_pending_record() {
    let map = map();
    let req = register_domain("reg.example.:8443".into(), false).unwrap();
    // DualStack without ECH registers A + AAAA (port stripped) and
    // returns the first record, i.e. A.
    assert_eq!(
        req,
        DNSReq::A {
            domain: "reg.example.".into()
        }
    );
    for r in [
        DNSReq::A {
            domain: "reg.example.".into(),
        },
        DNSReq::AAAA {
            domain: "reg.example.".into(),
        },
    ] {
        assert!(matches!(
            map.get(&r).as_deref(),
            Some(DNSRes::NonResolved { .. })
        ));
        map.remove(&r);
    }
}

#[test]
fn register_domain_is_idempotent_and_keeps_existing_slot() {
    let map = map();
    let req = DNSReq::A {
        domain: "keep.example.".into(),
    };
    map.insert(
        req.clone(),
        DNSRes::Resolved {
            ip: IpAddr::V4(V4),
            expires_at: Instant::now() + Duration::from_secs(120),
        },
    )
    .unwrap();

    let got = register_domain("keep.example.".into(), false).unwrap();
    assert_eq!(got, req);
    assert!(matches!(
        map.get(&req).as_deref(),
        Some(DNSRes::Resolved { ip, .. }) if *ip == IpAddr::V4(V4)
    ));

    map.remove(&req);
    map.remove(&DNSReq::AAAA {
        domain: "keep.example.".into(),
    });
}

#[test]
fn register_domain_rejects_ip_literals() {
    ensure_modes();
    for input in ["192.0.2.1", "192.0.2.1:443", "::1", "[::1]:443"] {
        let e = register_domain(input, false).unwrap_err();
        assert!(
            format!("{e:#}").contains("expected a domain name"),
            "input={input}: {e:#}"
        );
    }
}

// --- resolve through a fake DoH branch on duplex ---------------------------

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
                    let mut resp = Message::response(query.id, query.metadata.op_code);
                    resp.add_query(q.clone());
                    resp.metadata.recursion_desired = true;
                    // Per-name scripted gaps for the DualStack full-flow tests:
                    // only6.* has no A, only4.* has no AAAA, dead.* has neither.
                    let qname = q.name().to_string();
                    let gap = (qname == "only6.example." && q.query_type() == RecordType::A)
                        || (qname == "only4.example." && q.query_type() == RecordType::AAAA)
                        || qname == "dead.example.";
                    match (gap, q.query_type()) {
                        (false, RecordType::A) => {
                            resp.add_answer(Record::from_rdata(
                                q.name().clone(),
                                300,
                                RData::A(A::new(93, 184, 215, 14)),
                            ));
                        }
                        (false, RecordType::AAAA) => {
                            resp.add_answer(Record::from_rdata(
                                q.name().clone(),
                                300,
                                RData::AAAA(AAAA::new(0x2606, 0x2800, 0x220, 0, 0, 0, 0, 0x1)),
                            ));
                        }
                        (false, RecordType::HTTPS) => {
                            resp.add_answer(Record::from_rdata(
                                q.name().clone(),
                                1664,
                                https_rdata(),
                            ));
                        }
                        _ => {}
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

#[tokio::test]
async fn lookup_host_dualstack_prefers_a_when_both_present() {
    let map = map();
    let a_req = DNSReq::A {
        domain: "dual.example.".into(),
    };
    let aaaa_req = DNSReq::AAAA {
        domain: "dual.example.".into(),
    };
    let exp = Instant::now() + Duration::from_secs(300);
    map.insert(
        a_req.clone(),
        DNSRes::Resolved {
            ip: IpAddr::V4(V4),
            expires_at: exp,
        },
    )
    .unwrap();
    map.insert(
        aaaa_req.clone(),
        DNSRes::Resolved {
            ip: IpAddr::V6(V6),
            expires_at: exp,
        },
    )
    .unwrap();

    let (ip, ech) = lookup_host("dual.example.".to_string(), false)
        .await
        .unwrap();
    assert_eq!((ip, ech), (IpAddr::V4(V4), None));

    map.remove(&a_req);
    map.remove(&aaaa_req);
}

#[tokio::test]
async fn lookup_host_dualstack_falls_back_to_aaaa_when_a_incorrect() {
    let map = map();
    let a_req = DNSReq::A {
        domain: "dual6.example.".into(),
    };
    let aaaa_req = DNSReq::AAAA {
        domain: "dual6.example.".into(),
    };
    map.insert(
        a_req.clone(),
        DNSRes::Incorrect {
            since: Instant::now(),
        },
    )
    .unwrap();
    map.insert(
        aaaa_req.clone(),
        DNSRes::Resolved {
            ip: IpAddr::V6(V6),
            expires_at: Instant::now() + Duration::from_secs(300),
        },
    )
    .unwrap();

    let (ip, ech) = lookup_host("dual6.example.".to_string(), false)
        .await
        .unwrap();
    assert_eq!((ip, ech), (IpAddr::V6(V6), None));

    map.remove(&a_req);
    map.remove(&aaaa_req);
}

#[tokio::test]
async fn lookup_host_resolves_via_start_resolver() {
    ensure_modes();
    // Resolver loop owns the (fake) DoH branch and fills the map;
    // lookup_host itself registers the pending record and awaits it.
    start_resolver(
        Duration::from_millis(10),
        Duration::from_secs(2),
        fake_engine(),
    );

    let (ip, ech) = lookup_host("via-branch.example.".to_string(), false)
        .await
        .unwrap();
    // DualStack without ECH asks A+AAAA and prefers A; the fake answers
    // its canned A record.
    assert_eq!(ip, IpAddr::V4(Ipv4Addr::new(93, 184, 215, 14)));
    assert_eq!(ech, None);

    let m = get_resolver_map().unwrap();
    m.remove(&DNSReq::A {
        domain: "via-branch.example.".into(),
    });
    m.remove(&DNSReq::AAAA {
        domain: "via-branch.example.".into(),
    });
}

// --- DualStack full flow: register -> resolver fills -> priority pick ------

static STARTED: Once = Once::new();

fn start_once() {
    STARTED.call_once(|| {
        start_resolver(
            Duration::from_millis(10),
            Duration::from_secs(2),
            fake_engine(),
        );
    });
}

fn both_pending(map: &BoundedDashMap<DNSReq, DNSRes>, domain: &str) {
    for req in [
        DNSReq::A {
            domain: domain.into(),
        },
        DNSReq::AAAA {
            domain: domain.into(),
        },
    ] {
        assert!(
            matches!(map.get(&req).as_deref(), Some(DNSRes::NonResolved { .. })),
            "{req:?} should be pending after registration"
        );
    }
}

fn cleanup(map: &BoundedDashMap<DNSReq, DNSRes>, domain: &str) {
    map.remove(&DNSReq::A {
        domain: domain.into(),
    });
    map.remove(&DNSReq::AAAA {
        domain: domain.into(),
    });
}

#[tokio::test]
async fn dualstack_full_flow_registers_both_and_prefers_a() {
    let map = map();

    // Register: both record types enter the map pending, A is returned.
    let first = register_domain("full.example.", false).unwrap();
    assert_eq!(
        first,
        DNSReq::A {
            domain: "full.example.".into()
        }
    );
    both_pending(&map, "full.example.");

    start_once();
    let (ip, ech) = lookup_host("full.example.".to_string(), false)
        .await
        .unwrap();
    assert_eq!(ip, IpAddr::V4(Ipv4Addr::new(93, 184, 215, 14)));
    assert_eq!(ech, None);

    // The resolver filled both slots; lookup preferred the A one.
    assert!(matches!(
        map.get(&DNSReq::A {
            domain: "full.example.".into()
        })
        .as_deref(),
        Some(DNSRes::Resolved { ip, .. }) if *ip == IpAddr::V4(Ipv4Addr::new(93, 184, 215, 14))
    ));
    assert!(matches!(
        map.get(&DNSReq::AAAA {
            domain: "full.example.".into()
        })
        .as_deref(),
        Some(DNSRes::Resolved { ip, .. }) if ip.to_string() == "2606:2800:220::1"
    ));

    cleanup(&map, "full.example.");
}

#[tokio::test]
async fn dualstack_full_flow_a_dead_returns_aaaa() {
    let map = map();

    let first = register_domain("only6.example.", false).unwrap();
    assert_eq!(
        first,
        DNSReq::A {
            domain: "only6.example.".into()
        }
    );
    both_pending(&map, "only6.example.");

    start_once();
    // Fake upstream answers AAAA only for this name; A comes back empty
    // and the resolver parks it as Incorrect.
    let (ip, ech) = lookup_host("only6.example.".to_string(), false)
        .await
        .unwrap();
    assert_eq!(ip.to_string(), "2606:2800:220::1");
    assert_eq!(ech, None);

    assert!(matches!(
        map.get(&DNSReq::A {
            domain: "only6.example.".into()
        })
        .as_deref(),
        Some(DNSRes::Incorrect { .. })
    ));
    assert!(matches!(
        map.get(&DNSReq::AAAA {
            domain: "only6.example.".into()
        })
        .as_deref(),
        Some(DNSRes::Resolved { .. })
    ));

    cleanup(&map, "only6.example.");
}

#[tokio::test]
async fn dualstack_full_flow_aaaa_dead_returns_a() {
    let map = map();

    let first = register_domain("only4.example.", false).unwrap();
    assert_eq!(
        first,
        DNSReq::A {
            domain: "only4.example.".into()
        }
    );
    both_pending(&map, "only4.example.");

    start_once();
    let (ip, ech) = lookup_host("only4.example.".to_string(), false)
        .await
        .unwrap();
    assert_eq!(ip, IpAddr::V4(Ipv4Addr::new(93, 184, 215, 14)));
    assert_eq!(ech, None);

    assert!(matches!(
        map.get(&DNSReq::AAAA {
            domain: "only4.example.".into()
        })
        .as_deref(),
        Some(DNSRes::Incorrect { .. })
    ));

    cleanup(&map, "only4.example.");
}

#[tokio::test]
async fn dualstack_full_flow_both_dead_is_strict_error() {
    let map = map();

    let first = register_domain("dead.example.", false).unwrap();
    assert_eq!(
        first,
        DNSReq::A {
            domain: "dead.example.".into()
        }
    );
    both_pending(&map, "dead.example.");

    start_once();
    let e = lookup_host("dead.example.".to_string(), false)
        .await
        .unwrap_err();
    assert!(format!("{e:#}").contains("fallback is disabled"), "{e:#}");

    // Both slots terminally Incorrect — resolver will not retry them.
    for req in [
        DNSReq::A {
            domain: "dead.example.".into(),
        },
        DNSReq::AAAA {
            domain: "dead.example.".into(),
        },
    ] {
        assert!(matches!(
            map.get(&req).as_deref(),
            Some(DNSRes::Incorrect { .. })
        ));
    }

    cleanup(&map, "dead.example.");
}
