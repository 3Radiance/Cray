//! Spam-capacity tests for the xhttp2 server-side session/pairing tables.
//!
//! These live in their own binary on purpose: the caches are process-wide
//! statics initialized once (first cap wins), so a fresh process is the only
//! way to assert the configured `max_sessions` cap deterministically.

use bytes::Bytes;
use cray_core::*;
use http::Request;
use std::path::PathBuf;
use std::time::Duration;
use tokio::io::duplex;

fn bcx(side: Side) -> BuildCx {
    BuildCx {
        side,
        chains: Default::default(),
        reg: Default::default(),
        input: Port::Nothing,
    }
}

fn write_two(tag: &str) -> (PathBuf, PathBuf) {
    let dir = std::env::temp_dir().join(format!(
        "cray-xhttp2-spam-{tag}-{}-{}",
        std::process::id(),
        rand::random::<u64>()
    ));
    std::fs::create_dir_all(&dir).expect("create temp dir");
    let fp = dir.join("fingerprint.toml");
    let hdr = dir.join("headers.toml");
    std::fs::write(
        &fp,
        "[settings]\nheader_table_size = 4096\nenable_push = false\ninitial_window_size = 65535\nmax_frame_size = 16384\n",
    )
    .unwrap();
    std::fs::write(
        &hdr,
        r#"
max_sessions = 16
gc_interval_secs = 1
gc_timeout_secs = 1

[uplink]
headers_order = ["x-session-id", "x-packet-seq"]

[uplink.http_headers]
"x-session-id" = "$id"
"x-packet-seq" = "$seq"

[downlink]
headers_order = ["x-session-id"]

[downlink.http_headers]
"x-session-id" = "$id"
"#,
    )
    .unwrap();
    (fp, hdr)
}

fn build_xhttp2(fp: &PathBuf, hdr: &PathBuf, mode: &str, side: Side) -> Box<dyn Layer> {
    let mut reg = Registry::new();
    cray_layers::register(&mut reg);
    let factory = reg.get("xhttp2").expect("xhttp2 registered");
    let params: toml::Table = format!(
        "host = \"127.0.0.1\"\npath = \"/split-http\"\nmethod = \"POST\"\nconfig = \"{}\"\nheaders = \"{}\"\nmode = \"{mode}\"\n",
        fp.display(),
        hdr.display()
    )
    .parse()
    .unwrap();
    factory(&params, &bcx(side)).expect("build xhttp2 layer")
}

async fn manual_h2_client(wire: tokio::io::DuplexStream) -> http2::client::SendRequest<Bytes> {
    let (send_req, conn) = http2::client::handshake(wire)
        .await
        .expect("client handshake");
    tokio::spawn(async move {
        let _ = conn.await;
    });
    send_req.ready().await.expect("client ready")
}

fn spawn_server(
    layer: Box<dyn Layer>,
    wire: tokio::io::DuplexStream,
) -> tokio::task::JoinHandle<BoxedIncomingStream> {
    tokio::spawn(async move {
        let mut cx = Cx::default();
        match layer
            .call(Input::Stream(Box::pin(wire)), &mut cx)
            .await
            .expect("server handshake")
        {
            Output::Streams(inc) => inc,
            _ => panic!("expected Output::Streams"),
        }
    })
}

fn sid(i: usize) -> String {
    format!("{i:032x}")
}

async fn post_and_status(
    sr: &mut http2::client::SendRequest<Bytes>,
    sid: &str,
    seq: Option<u64>,
) -> u16 {
    let mut b = Request::builder()
        .method("POST")
        .uri("https://127.0.0.1/split-http")
        .header("x-session-id", sid);
    if let Some(seq) = seq {
        b = b.header("x-packet-seq", seq.to_string());
    }
    let req = b.body(()).unwrap();
    let (resp, mut stream) = sr.send_request(req, false).expect("send POST");
    stream
        .send_data(Bytes::from_static(b"x"), true)
        .expect("send body");
    tokio::time::timeout(Duration::from_secs(5), resp)
        .await
        .expect("POST response timed out")
        .expect("POST response")
        .status()
        .as_u16()
}

#[tokio::test]
async fn packetup_spam_respects_max_sessions() {
    use cray_layers::transport::xhttp2::server::session_cache;

    let (fp, hdr) = write_two("packetup");
    let server_layer = build_xhttp2(&fp, &hdr, "PacketUp", Side::Inbound);
    let (client_wire, server_wire) = duplex(1 << 20);
    let _server = spawn_server(server_layer, server_wire);
    let mut sr = manual_h2_client(client_wire).await;

    // Flood 1000 distinct sessions against a cap of 16.
    let total = 1000usize;
    let mut accepted = Vec::new();
    let mut rejected = Vec::new();
    for i in 0..total {
        let s = sid(i);
        match post_and_status(&mut sr, &s, Some(0)).await {
            200 => accepted.push(s),
            code => rejected.push((s, code)),
        }
    }

    assert_eq!(
        accepted.len(),
        16,
        "exactly cap-many sessions may be admitted"
    );
    assert_eq!(rejected.len(), total - 16);
    assert!(
        rejected.iter().all(|(_, code)| *code == 404),
        "overflow must be rejected with reject_status (404): {rejected:?}"
    );

    // The public cache view must agree: first 16 live, the rest never landed.
    let cache = session_cache(16, Duration::from_secs(15), Duration::from_secs(30));
    assert_eq!(cache.len(), 16);
    for s in &accepted {
        assert!(
            cache.get(s).is_some(),
            "accepted session {s} must be active in cache"
        );
    }
    for (s, _) in &rejected {
        assert!(
            cache.get(s).is_none(),
            "rejected session {s} must not sit in cache"
        );
    }

    // Unpaired garbage must not hang in the map forever: with a 1s GC
    // timeout the accepted-but-never-paired sessions expire and are swept.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while cache.len() > 0 && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(
        cache.len(),
        0,
        "expired sessions must be GC'd out of the cache"
    );
    for s in &accepted {
        assert!(cache.get(s).is_none(), "expired session {s} must be gone");
    }
}

#[tokio::test]
async fn streamup_pair_spam_respects_max_sessions() {
    use cray_layers::transport::xhttp2::server::pair_cache;

    let (fp, hdr) = write_two("streamup");
    let server_layer = build_xhttp2(&fp, &hdr, "StreamUp", Side::Inbound);
    let (client_wire, server_wire) = duplex(1 << 20);
    let _server = spawn_server(server_layer, server_wire);
    let mut sr = manual_h2_client(client_wire).await;

    // Flood 1000 parked POST halves (no GETs) against a pair cap of 16.
    let total = 1000usize;
    let mut accepted = Vec::new();
    let mut rejected = Vec::new();
    for i in 0..total {
        let s = sid(i);
        match post_and_status(&mut sr, &s, None).await {
            200 => accepted.push(s),
            code => rejected.push((s, code)),
        }
    }

    assert_eq!(accepted.len(), 16, "exactly cap-many pairs may be admitted");
    assert_eq!(rejected.len(), total - 16);
    assert!(
        rejected.iter().all(|(_, code)| *code == 404),
        "overflow must be rejected with reject_status (404): {rejected:?}"
    );

    let cache = pair_cache(16, Duration::from_secs(15), Duration::from_secs(30));
    assert_eq!(cache.len(), 16);
    for s in &accepted {
        assert!(
            cache.get(s).is_some(),
            "accepted pair {s} must be active in cache"
        );
    }
    for (s, _) in &rejected {
        assert!(
            cache.get(s).is_none(),
            "rejected pair {s} must not sit in cache"
        );
    }

    // Parked halves that never paired expire via GC as well.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while cache.len() > 0 && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(
        cache.len(),
        0,
        "expired pairs must be GC'd out of the cache"
    );
    for s in &accepted {
        assert!(cache.get(s).is_none(), "expired pair {s} must be gone");
    }
}
