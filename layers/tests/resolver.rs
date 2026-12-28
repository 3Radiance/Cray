//! Resolver loop tests: pending entries are filled from the DoH branch,
//! const entries are never queried, unresolvable domains end up Incorrect.

use anyhow::Result;
use cray_core::{
    AppConfig, BoxFuture, BuildCx, Cx, Engine, Input, Layer, Output, Port, Ports, Registry, Side,
};
use cray_layers::dns::maps::{DNSReq, DNSRes, get_resolver_map, init_map};
use cray_layers::dns::resolver::start_resolver;
use hickory_proto::op::Message;
use hickory_proto::rr::Name;
use hickory_proto::rr::RData;
use hickory_proto::rr::Record;
use hickory_proto::rr::RecordType;
use hickory_proto::rr::rdata::svcb::{EchConfigList, IpHint, SvcParamKey, SvcParamValue};
use hickory_proto::rr::rdata::{A, AAAA, HTTPS, SVCB};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::io::{AsyncReadExt, AsyncWriteExt, duplex};
use tokio::time::{Duration, Instant};

const ECH: [u8; 3] = [0xAA, 0xBB, 0xCC];
static FAKE_QUERIES: AtomicUsize = AtomicUsize::new(0);

fn https_rdata() -> RData {
    // svc_params wire order: ipv4hint(4) < ech(5) < ipv6hint(6).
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

/// Fake outbound-branch layer: instead of tcp->tls->http2 unary it hands
/// out a duplex whose other end answers each query with canned DNS wire.
struct FakeDoh;

fn build_fakedoh(_: &toml::Table, _: &BuildCx) -> Result<Box<dyn Layer>> {
    Ok(Box::new(FakeDoh))
}

impl Layer for FakeDoh {
    fn ports(&self) -> Ports {
        Ports::SOURCE
    }

    fn call<'a>(&'a self, _i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let (client, mut server) = duplex(8192);
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                loop {
                    let Ok(n) = server.read(&mut buf).await else {
                        break;
                    };
                    if n == 0 {
                        break;
                    }
                    let Ok(query) = Message::from_vec(&buf[..n]) else {
                        continue;
                    };
                    FAKE_QUERIES.fetch_add(1, Ordering::SeqCst);
                    let Some(q) = query.queries.first().cloned() else {
                        continue;
                    };
                    let mut resp = Message::response(query.id, query.metadata.op_code);
                    resp.add_query(q.clone());
                    resp.metadata.recursion_desired = true;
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
                    if server.write_all(&resp.to_vec().unwrap()).await.is_err() {
                        break;
                    }
                }
            });
            Ok(Output::Stream(Box::pin(client)))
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
type = "dgram-bridge"
[[chains.outbound.layers]]
type = "fakedoh"
"#,
    )
    .unwrap();
    let mut reg = Registry::new();
    reg.add("dgram-bridge", cray_layers::bridge::dgram_bridge::build);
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

async fn wait_until<F: Fn() -> bool>(what: &str, timeout_secs: u64, cond: F) {
    let deadline = Instant::now() + Duration::from_secs(timeout_secs);
    while !cond() {
        assert!(Instant::now() < deadline, "start_resolver: {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn start_resolver_resolves_pending_and_skips_const() {
    let eng = fake_engine();
    let _ = init_map();
    let map = get_resolver_map().unwrap().clone();

    let a_req = DNSReq::A {
        domain: "loop-a.example.".into(),
    };
    let https_req = DNSReq::HTTPS {
        domain: "loop-https.example.".into(),
    };
    let const_req = DNSReq::A {
        domain: "loop-const.example.".into(),
    };
    map.insert(a_req.clone(), DNSRes::NonResolved { waker: Vec::new() });
    map.insert(https_req.clone(), DNSRes::NonResolved { waker: Vec::new() });
    map.insert(
        const_req.clone(),
        DNSRes::ConstResolved {
            ip: IpAddr::V4(Ipv4Addr::new(1, 2, 3, 4)),
        },
    );
    FAKE_QUERIES.store(0, Ordering::SeqCst);

    start_resolver(Duration::from_millis(10), Duration::from_secs(2), eng);

    // Ipv4Addr::new(...) cannot be used in patterns — it's a function call,
    // not a constant. Bind the value and compare in the guard body.
    wait_until("A not resolved", 5, || {
        matches!(
            map.get(&a_req).as_deref(),
            Some(DNSRes::Resolved { ip, .. })
                if *ip == IpAddr::V4(Ipv4Addr::new(93, 184, 215, 14))
        )
    })
    .await;
    wait_until("HTTPS not resolved", 5, || {
        matches!(
            map.get(&https_req).as_deref(),
            Some(DNSRes::ResolvedHTTPS {
                ip4,
                ech: Some(ech),
                ..
            }) if *ip4 == Some(Ipv4Addr::new(162, 159, 137, 85))
                && ech.as_slice() == ECH
        )
    })
    .await;

    assert_eq!(
        FAKE_QUERIES.load(Ordering::SeqCst),
        2,
        "const must not be queried"
    );
    assert!(matches!(
        map.get(&const_req).as_deref(),
        Some(DNSRes::ConstResolved { ip })
            if *ip == IpAddr::V4(Ipv4Addr::new(1, 2, 3, 4))
    ));

    map.remove(&a_req);
    map.remove(&https_req);
    map.remove(&const_req);
}

/// Live path modelled on fingerprint_peet::capture: branch built from
/// TOML written top-down (dgram-bridge -> http2 unary -> tls -> tcp),
/// Arc<Engine> passed to start_resolver. tcp goes to the IP literal
/// 8.8.8.8:443 — resolving a domain here would make the resolver resolve
/// itself (deadlock). SNI/host — dns.google.
#[tokio::test]
#[ignore = "live network to 8.8.8.8:443; run: cargo test -p cray-layers --test resolver -- --ignored"]
async fn start_resolver_live_doh_branch() {
    let conf = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../conf")
        .canonicalize()
        .unwrap();
    let profile = conf.join("fingerprint/chrome/v153");
    let esc = |p: &Path| {
        p.to_str()
            .unwrap()
            .replace('\\', "\\\\")
            .replace('"', "\\\"")
    };
    let toml_text = format!(
        r#"[[chains]]
name = "dns"

[[chains.outbound.layers]]
type = "dgram-bridge"

[[chains.outbound.layers]]
type = "http2"
host = "dns.google"
path = "/dns-query"
method = "POST"
mode = "unary"
config = "{}"
headers = "{}"

[[chains.outbound.layers]]
type = "tls"
sni = "dns.google"
config = "{}"
http2 = "{}"

[[chains.outbound.layers]]
type = "tcp"
addr = "8.8.8.8:443"
"#,
        esc(&profile.join("http2.toml")),
        esc(&conf.join("dns-headers.toml")),
        esc(&profile.join("tls.toml")),
        esc(&profile.join("http2.toml")),
    );

    let cfg = AppConfig::parse(&toml_text).unwrap();
    let mut reg = Registry::new();
    cray_layers::register(&mut reg);
    let eng = Engine::build_branch(&cfg.chains[0], &reg, |side: Side| BuildCx {
        side,
        chains: Default::default(),
        reg: reg.clone(),
        input: Port::Nothing,
    })
    .unwrap();
    let eng = Arc::new(eng);

    let _ = init_map();
    let map = get_resolver_map().unwrap().clone();

    // One start_resolver, several queries of different types.
    let a_req = DNSReq::A {
        domain: "example.com.".into(),
    };
    let aaaa_req = DNSReq::AAAA {
        domain: "example.com.".into(),
    };
    // crypto.cloudflare.com's HTTPS record carries ech, ipv4hint and ipv6hint.
    let https_req = DNSReq::HTTPS {
        domain: "crypto.cloudflare.com.".into(),
    };
    // .invalid never exists (RFC 2606): no answer will come back, so the
    // slot must become Incorrect (terminal, no retries).
    let bad_req = DNSReq::A {
        domain: "no-such-host-xyzzy-12345.invalid.".into(),
    };
    for req in [&a_req, &aaaa_req, &https_req, &bad_req] {
        map.insert((*req).clone(), DNSRes::NonResolved { waker: Vec::new() });
    }

    start_resolver(Duration::from_millis(50), Duration::from_secs(5), eng);

    wait_until("live A did not resolve", 20, || {
        matches!(map.get(&a_req).as_deref(), Some(DNSRes::Resolved { .. }))
    })
    .await;
    wait_until("live AAAA did not resolve", 20, || {
        matches!(map.get(&aaaa_req).as_deref(), Some(DNSRes::Resolved { .. }))
    })
    .await;
    wait_until("live HTTPS without ech", 20, || {
        matches!(
            map.get(&https_req).as_deref(),
            Some(DNSRes::ResolvedHTTPS {
                ip4: Some(_),
                ech: Some(ech),
                ..
            }) if !ech.is_empty()
        )
    })
    .await;

    // Resolved entries expire in the future (not immediately).
    match map.get(&a_req).as_deref() {
        Some(DNSRes::Resolved { expires_at, .. }) => {
            assert!(*expires_at > Instant::now(), "A ttl already expired");
        }
        _ => panic!("A slot changed back"),
    }
    match map.get(&https_req).as_deref() {
        Some(DNSRes::ResolvedHTTPS {
            ech, expires_at, ..
        }) => {
            assert!(
                ech.as_ref().is_some_and(|e| !e.is_empty()),
                "no ECH from cloudflare"
            );
            assert!(*expires_at > Instant::now(), "HTTPS ttl already expired");
        }
        _ => panic!("HTTPS slot changed back"),
    }

    // Nonexistent domain: NXDOMAIN without answers -> read_response returns
    // Incorrect, and the loop never queries it again (it stays out of pending).
    wait_until("NXDOMAIN did not become Incorrect", 20, || {
        matches!(map.get(&bad_req).as_deref(), Some(DNSRes::Incorrect))
    })
    .await;

    map.remove(&a_req);
    map.remove(&aaaa_req);
    map.remove(&https_req);
    map.remove(&bad_req);
}
