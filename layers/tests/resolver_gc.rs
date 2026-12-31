//! GC stress test: spam the resolver map with unique pending domains and
//! check that the background GC removes Incorrect and stale NonResolved
//! entries while preserving Resolved/ConstResolved entries.

use anyhow::Result;
use cray_core::{
    AppConfig, BoxFuture, BuildCx, Cx, DatagramDuplex, Input, Layer, Output, Port, Ports, Registry,
    Side,
};
use cray_layers::dns::maps::{DNSReq, DNSRes, get_resolver_map};
use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr};
use tokio::time::{Duration, Instant, sleep};

/// Outbound Datagram source that never answers, so pending entries stay
/// NonResolved until the GC removes them.
struct Hang;

impl Layer for Hang {
    fn ports(&self) -> Ports {
        Ports::SOURCE_DGRAM
    }

    fn call<'a>(&'a self, _i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let (client, server) = DatagramDuplex::new(8);
            tokio::spawn(async move {
                let _server = server;
                std::future::pending::<()>().await;
            });
            Ok(Output::Datagram(Box::pin(client)))
        })
    }
}

async fn wait_until(timeout: Duration, what: &str, cond: impl Fn() -> bool) {
    let deadline = Instant::now() + timeout;
    while !cond() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test]
async fn gc_removes_incorrect_and_stale_pending_under_spam() {
    let branch = AppConfig::parse(
        r#"
[[chains]]
name = "doh"
tag = "doh"
[[chains.outbound.layers]]
type = "hang"
"#,
    )
    .unwrap()
    .chains
    .into_iter()
    .next()
    .unwrap();

    let mut reg = Registry::new();
    reg.add("hang", |_, _| Ok(Box::new(Hang) as Box<dyn Layer>));
    let bcx = BuildCx {
        side: Side::Inbound,
        chains: HashMap::from([("doh".to_owned(), branch)]),
        reg,
        input: Port::Nothing,
    };
    let params: toml::Table = r#"
domain_mode = "DualStack"
resolver_mode = "Strict"
interval = 0.5
gc_interval = 0.4
request_timeout = 10
unresolved_ttl = 1
max_record = 10000
branch = "doh"
"#
    .parse()
    .unwrap();
    let _layer = cray_layers::dns::resolver::build(&params, &bcx).unwrap();
    let map = get_resolver_map().unwrap().clone();

    let spam_count = 5_000usize;
    let spam: Vec<DNSReq> = (0..spam_count)
        .map(|i| DNSReq::A {
            domain: format!("spam-{i}.example."),
        })
        .collect();
    for req in &spam {
        map.insert(
            req.clone(),
            DNSRes::NonResolved {
                waker: Vec::new(),
                since: Instant::now(),
            },
        )
        .unwrap();
    }

    let bad = DNSReq::A {
        domain: "bad.example.".into(),
    };
    map.insert(
        bad.clone(),
        DNSRes::Incorrect {
            since: Instant::now(),
        },
    )
    .unwrap();

    let ok = DNSReq::A {
        domain: "ok.example.".into(),
    };
    map.insert(
        ok.clone(),
        DNSRes::Resolved {
            ip: IpAddr::V4(Ipv4Addr::new(192, 0, 2, 1)),
            expires_at: Instant::now() + Duration::from_secs(60),
        },
    )
    .unwrap();

    let pinned = DNSReq::A {
        domain: "pin.example.".into(),
    };
    map.insert(
        pinned.clone(),
        DNSRes::ConstResolved {
            ip: IpAddr::V4(Ipv4Addr::new(192, 0, 2, 2)),
        },
    )
    .unwrap();

    wait_until(
        Duration::from_secs(4),
        "spam entries to be collected",
        || {
            !map.contains_key(&bad)
                && !map
                    .iter()
                    .any(|e| matches!(e.value(), DNSRes::NonResolved { .. }))
        },
    )
    .await;

    assert_eq!(map.len(), 2, "only Resolved and ConstResolved must remain");
    assert!(matches!(
        map.get(&ok).as_deref(),
        Some(DNSRes::Resolved { .. })
    ));
    assert!(matches!(
        map.get(&pinned).as_deref(),
        Some(DNSRes::ConstResolved { .. })
    ));

    // A fresh pending entry survives one GC tick, then is collected once
    // unresolved_ttl (1s) passes.
    let fresh = DNSReq::A {
        domain: "fresh.example.".into(),
    };
    map.insert(
        fresh.clone(),
        DNSRes::NonResolved {
            waker: Vec::new(),
            since: Instant::now(),
        },
    )
    .unwrap();
    sleep(Duration::from_millis(500)).await;
    assert!(
        map.contains_key(&fresh),
        "fresh pending entry was collected too early"
    );

    wait_until(Duration::from_secs(3), "fresh entry to expire", || {
        !map.contains_key(&fresh)
    })
    .await;
    assert_eq!(map.len(), 2);
}
