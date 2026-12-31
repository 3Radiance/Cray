//! Forwarder end-to-end through the engine: `build_chains` wires a stub
//! main (resolver INIT + dispatch) that spawns the `dns-srv` leg
//! (udp listener on 127.0.0.1:10000 -> forwarder terminal). The resolver
//! loop owns the (fake) DoH branch; the forwarder only serves the map.
//! Queries are real DNS wire packets over a real UDP client socket.

use anyhow::Result;
use cray_core::{
    AppConfig, BoxFuture, BuildCx, Cx, Engine, IncomingStream, Input, Layer, Output, Ports,
    Registry, build_chains,
};
use cray_core::{AsyncDatagramReadExt, AsyncDatagramWriteExt, DatagramDuplex};
use cray_layers::dns::maps::{DNSReq, DNSRes, get_resolver_map};
use hickory_proto::op::{Message, ResponseCode};
use hickory_proto::rr::Name;
use hickory_proto::rr::RData;
use hickory_proto::rr::Record;
use hickory_proto::rr::RecordType;
use hickory_proto::rr::rdata::svcb::{EchConfigList, IpHint, SvcParamKey, SvcParamValue};
use hickory_proto::rr::rdata::{A, AAAA, HTTPS, SVCB};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt, duplex};
use tokio::net::UdpSocket;
use tokio::time::Instant;

const ECH: [u8; 3] = [0xAA, 0xBB, 0xCC];
const SERVER: &str = "127.0.0.1:10000";

// --- stub main-chain layers (like tests/dispatch.rs) ------------------------

struct OneShot(Option<cray_core::BoxedStream>);
impl IncomingStream for OneShot {
    fn accept(&mut self) -> BoxFuture<'_, Option<cray_core::BoxedStream>> {
        Box::pin(async move { self.0.take() })
    }
}

struct Src;
impl Layer for Src {
    fn ports(&self) -> Ports {
        Ports::LISTENER
    }
    fn call<'a>(&'a self, _i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let (a, mut b) = duplex(64);
            b.write_all(b"hello").await?;
            b.shutdown().await?;
            Ok(Output::Streams(Box::new(OneShot(Some(Box::pin(a))))))
        })
    }
}

struct Term;
impl Layer for Term {
    fn ports(&self) -> Ports {
        Ports::TERMINAL
    }
    fn call<'a>(&'a self, i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let mut s = i.stream()?;
            let mut buf = Vec::new();
            let _ = s.read_to_end(&mut buf).await;
            Ok(Output::Done)
        })
    }
}

struct FakeDial;
impl Layer for FakeDial {
    fn ports(&self) -> Ports {
        Ports::SOURCE
    }
    fn call<'a>(&'a self, _i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let (a, _b) = duplex(64);
            Ok(Output::Stream(Box::pin(a)))
        })
    }
}

// --- fake DoH branch (answers DNS wire over duplex) -------------------------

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
                    // empty.example. -> NoError with no answers (resolver marks Incorrect)
                    if q.name().to_string() != "empty.example." {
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

fn reg() -> Registry {
    let mut r = Registry::new();
    cray_layers::register(&mut r);
    r.add("src", |_, _| Ok(Box::new(Src) as Box<dyn Layer>));
    r.add("term", |_, _| Ok(Box::new(Term) as Box<dyn Layer>));
    r.add("fakedial", |_, _| Ok(Box::new(FakeDial) as Box<dyn Layer>));
    r.add("fakedoh", build_fakedoh);
    r
}

fn build_engine() -> Arc<Engine> {
    let toml = r#"
[[chains]]
name = "main"
[[chains.inbound.layers]]
type = "resolver"
domain_mode = "DualStack"
resolver_mode = "Strict"
interval = 1
request_timeout = 2
branch = "doh"
[[chains.inbound.layers]]
type = "src"
[[chains.inbound.layers]]
type = "dispatch"
tags = ["dns-srv"]
[[chains.inbound.layers]]
type = "term"
[[chains.outbound.layers]]
type = "fakedial"

[[chains]]
name = "dns-srv"
tag = "dns-srv"
[[chains.inbound.layers]]
type = "udp"
addr = "127.0.0.1:10000"
gc_inerval_secs = 1
idle_timeout_secs = 30
max_sessions = 16
[[chains.inbound.layers]]
type = "forwarder"

[[chains]]
name = "doh"
tag = "doh"
[[chains.outbound.layers]]
type = "fakedoh"
"#;
    let cfg = AppConfig::parse(toml).unwrap();
    build_chains(&cfg, &reg()).unwrap()
}

fn prefill() {
    let map = get_resolver_map().unwrap().clone();
    let exp = Instant::now() + Duration::from_secs(300);
    map.insert(
        DNSReq::A {
            domain: "cached.example.".into(),
        },
        DNSRes::Resolved {
            ip: IpAddr::V4(Ipv4Addr::new(93, 184, 215, 14)),
            expires_at: exp,
        },
    )
    .unwrap();
    map.insert(
        DNSReq::AAAA {
            domain: "cached.example.".into(),
        },
        DNSRes::Resolved {
            ip: IpAddr::V6(Ipv6Addr::new(0x2606, 0x2800, 0x220, 0, 0, 0, 0, 0x1)),
            expires_at: exp,
        },
    )
    .unwrap();
    map.insert(
        DNSReq::A {
            domain: "const.example.".into(),
        },
        DNSRes::ConstResolved {
            ip: IpAddr::V4(Ipv4Addr::new(192, 0, 2, 55)),
        },
    )
    .unwrap();
    map.insert(
        DNSReq::HTTPS {
            domain: "secure.example.".into(),
        },
        DNSRes::ResolvedHTTPS {
            ip4: Some(Ipv4Addr::new(162, 159, 137, 85)),
            ip6: Some(Ipv6Addr::new(0x2606, 0x4700, 0x700, 0, 0, 0, 0, 0x8a5)),
            ech: Some(ECH.to_vec()),
            expires_at: exp,
        },
    )
    .unwrap();
    map.insert(
        DNSReq::A {
            domain: "bad.example.".into(),
        },
        DNSRes::Incorrect {
            since: Instant::now(),
        },
    )
    .unwrap();
}

fn query_wire(domain: &str, qtype: RecordType) -> Vec<u8> {
    let mut msg = Message::query();
    msg.add_query(hickory_proto::op::Query::query(
        Name::from_ascii(domain).unwrap(),
        qtype,
    ));
    msg.metadata.recursion_desired = true;
    msg.to_vec().unwrap()
}

async fn ask(client: &UdpSocket, server: SocketAddr, wire: &[u8], timeout: Duration) -> Message {
    client.send_to(wire, server).await.unwrap();
    let mut buf = [0u8; 4096];
    let (n, _) = tokio::time::timeout(timeout, client.recv_from(&mut buf))
        .await
        .expect("no DNS response in time")
        .unwrap();
    Message::from_vec(&buf[..n]).unwrap()
}

#[tokio::test]
async fn forwarder_serves_map_over_udp_via_engine() {
    let engine = build_engine();
    prefill();
    engine.run(Input::None, &Cx::default()).await.unwrap();

    let server: SocketAddr = SERVER.parse().unwrap();
    let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();

    // First query doubles as the bind-wait: the dns-srv leg (udp listener)
    // is spawned by dispatch during main.run, so retry until it answers.
    let first = query_wire("cached.example.", RecordType::A);
    let resp = {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            match tokio::time::timeout(
                Duration::from_millis(300),
                ask(&client, server, &first, Duration::from_millis(300)),
            )
            .await
            {
                Ok(msg) => break msg,
                Err(_) => {
                    assert!(Instant::now() < deadline, "udp listener never came up");
                }
            }
        }
    };
    assert_eq!(resp.metadata.response_code, ResponseCode::NoError);
    assert_eq!(resp.answers.len(), 1);
    assert_eq!(resp.answers[0].record_type(), RecordType::A);
    assert!(matches!(&resp.answers[0].data, RData::A(a) if a.0 == Ipv4Addr::new(93, 184, 215, 14)));
    assert!(resp.answers[0].ttl > 0 && resp.answers[0].ttl <= 300);

    // AAAA hit.
    let resp = ask(
        &client,
        server,
        &query_wire("cached.example.", RecordType::AAAA),
        Duration::from_secs(3),
    )
    .await;
    assert!(
        matches!(&resp.answers[0].data, RData::AAAA(a) if a.0.to_string() == "2606:2800:220::1")
    );

    // Const domain.
    let resp = ask(
        &client,
        server,
        &query_wire("const.example.", RecordType::A),
        Duration::from_secs(3),
    )
    .await;
    assert!(matches!(&resp.answers[0].data, RData::A(a) if a.0 == Ipv4Addr::new(192, 0, 2, 55)));

    // HTTPS with hints + ECH.
    let resp = ask(
        &client,
        server,
        &query_wire("secure.example.", RecordType::HTTPS),
        Duration::from_secs(3),
    )
    .await;
    assert_eq!(resp.answers.len(), 1);
    match &resp.answers[0].data {
        RData::HTTPS(h) => {
            let mut saw4 = false;
            let mut saw6 = false;
            let mut saw_ech = false;
            for (_k, v) in &h.svc_params {
                match v {
                    hickory_proto::rr::rdata::svcb::SvcParamValue::Ipv4Hint(hint) => {
                        saw4 =
                            hint.0.first().map(|a| a.0) == Some(Ipv4Addr::new(162, 159, 137, 85));
                    }
                    hickory_proto::rr::rdata::svcb::SvcParamValue::Ipv6Hint(hint) => {
                        saw6 = hint.0.first().map(|a| a.0).is_some();
                    }
                    hickory_proto::rr::rdata::svcb::SvcParamValue::EchConfigList(e) => {
                        saw_ech = e.0 == ECH;
                    }
                    _ => {}
                }
            }
            assert!(
                saw4 && saw6 && saw_ech,
                "params missing: 4={saw4} 6={saw6} ech={saw_ech}"
            );
        }
        other => panic!("expected HTTPS answer, got {other:?}"),
    }

    // Incorrect slot -> NXDOMAIN, no answers.
    let resp = ask(
        &client,
        server,
        &query_wire("bad.example.", RecordType::A),
        Duration::from_secs(3),
    )
    .await;
    assert_eq!(resp.metadata.response_code, ResponseCode::NXDomain);
    assert!(resp.answers.is_empty());

    // Unsupported type for this service -> NXDOMAIN fast path.
    let resp = ask(
        &client,
        server,
        &query_wire("cached.example.", RecordType::TXT),
        Duration::from_secs(3),
    )
    .await;
    assert_eq!(resp.metadata.response_code, ResponseCode::NXDomain);

    // Miss: forwarder registers NonResolved, resolver fills it from the
    // fake DoH branch and wakes the waiter; answer is the canned A record.
    let resp = ask(
        &client,
        server,
        &query_wire("dynamic.example.", RecordType::A),
        Duration::from_secs(8),
    )
    .await;
    assert_eq!(resp.metadata.response_code, ResponseCode::NoError);
    assert!(matches!(&resp.answers[0].data, RData::A(a) if a.0 == Ipv4Addr::new(93, 184, 215, 14)));

    // Resolver got an empty answer for empty.example. -> Incorrect -> NXDOMAIN.
    let resp = ask(
        &client,
        server,
        &query_wire("empty.example.", RecordType::A),
        Duration::from_secs(8),
    )
    .await;
    assert_eq!(resp.metadata.response_code, ResponseCode::NXDomain);
}
