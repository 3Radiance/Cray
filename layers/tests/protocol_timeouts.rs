//! Protocol setup timeouts: the engine bounds the *setup* phase of a
//! terminal layer (`call()`) via the entry timeout, but not the relay task
//! the protocol spawns afterwards. A silent peer must be cut off by the
//! timeout; a completed setup must keep relaying past it.
//!
//! All chains use `timeout = 1` on the protocol layer to keep the suite fast.

use anyhow::Result;
use cray_core::*;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream, duplex};

static TEST_MU: Mutex<()> = Mutex::new(());
static SRC_STREAM: Mutex<Option<BoxedStream>> = Mutex::new(None);
static DIAL_FAR: Mutex<Option<DuplexStream>> = Mutex::new(None);

fn lock_mu() -> std::sync::MutexGuard<'static, ()> {
    TEST_MU.lock().unwrap_or_else(|e| e.into_inner())
}

/// Drop leftovers from a previous test in this process: a parked far end
/// (e.g. the silent upstream of the vless-client test, still holding
/// handshake bytes) must never be mistaken for this test's dial.
fn reset_statics() {
    *SRC_STREAM.lock().unwrap_or_else(|e| e.into_inner()) = None;
    *DIAL_FAR.lock().unwrap_or_else(|e| e.into_inner()) = None;
}

struct OneShot(Option<BoxedStream>);
impl IncomingStream for OneShot {
    fn accept(&mut self) -> BoxFuture<'_, Option<BoxedStream>> {
        Box::pin(async move { self.0.take() })
    }
}

/// Listener yielding the test-controlled stream (the "client" peer).
struct SilentSrc;
impl Layer for SilentSrc {
    fn ports(&self) -> Ports {
        Ports::LISTENER
    }
    fn call<'a>(&'a self, _i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let s = SRC_STREAM
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take()
                .expect("test must seed SRC_STREAM");
            Ok(Output::Streams(Box::new(OneShot(Some(s)))))
        })
    }
}

/// SOURCE dialer handing out one end of a duplex; the far end is parked in
/// `DIAL_FAR` for the test to play the silent upstream peer.
struct FakeDial;
impl Layer for FakeDial {
    fn ports(&self) -> Ports {
        Ports::SOURCE
    }
    fn call<'a>(&'a self, _i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let (a, b) = duplex(64);
            *DIAL_FAR.lock().unwrap_or_else(|e| e.into_inner()) = Some(b);
            Ok(Output::Stream(Box::pin(a)))
        })
    }
}

/// SOURCE dialer with a tiny buffer for the silent-upstream test: the far
/// end is parked and never drained, so the client's handshake write blocks
/// once the buffer fills and the entry timeout has to cut the setup.
struct SilentDial;
impl Layer for SilentDial {
    fn ports(&self) -> Ports {
        Ports::SOURCE
    }
    fn call<'a>(&'a self, _i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let (a, b) = duplex(8);
            *DIAL_FAR.lock().unwrap_or_else(|e| e.into_inner()) = Some(b);
            Ok(Output::Stream(Box::pin(a)))
        })
    }
}

fn b<L: Layer>(l: L) -> Result<Box<dyn Layer>> {
    Ok(Box::new(l))
}

fn reg() -> Registry {
    let mut r = Registry::new();
    cray_layers::register(&mut r);
    r.add("silentsrc", |_, _| b(SilentSrc));
    r.add("fakedial", |_, _| b(FakeDial));
    r.add("silentdial", |_, _| b(SilentDial));
    r
}

fn seed_src() -> DuplexStream {
    let (a, b) = duplex(64);
    *SRC_STREAM.lock().unwrap_or_else(|e| e.into_inner()) = Some(Box::pin(a));
    b
}

fn build(toml_text: &str) -> Arc<Engine> {
    let cfg = AppConfig::parse(toml_text).unwrap();
    build_chains(&cfg, &reg()).unwrap()
}

/// Server-side vless: peer connects and stays silent. The handshake must be
/// cut by the entry timeout and the stream dropped.
#[tokio::test]
async fn vless_server_silent_peer_times_out() {
    let _g = lock_mu();
    reset_statics();
    let mut peer = seed_src();
    let started = Instant::now();

    let engine = build(
        r#"
[[chains]]
name = "main"
[[chains.inbound.layers]]
type = "silentsrc"
[[chains.inbound.layers]]
type = "vless"
uuid = "11111111-1111-4111-8111-111111111111"
timeout = 1
[[chains.outbound.layers]]
type = "fakedial"
"#,
    );
    tokio::spawn(async move {
        let _ = engine.run(Input::None, &Cx::default()).await;
    });

    // Peer stays silent: server must not relay anything.
    let mut buf = [0u8; 16];
    assert!(
        tokio::time::timeout(Duration::from_millis(200), peer.read(&mut buf))
            .await
            .is_err(),
        "server must wait for the handshake, not relay silence"
    );

    // After the entry timeout the drive drops the stream: read hits EOF.
    let n = tokio::time::timeout(Duration::from_secs(3), peer.read(&mut buf))
        .await
        .expect("stream must close after handshake timeout")
        .unwrap();
    assert_eq!(n, 0, "silent peer stream must be closed by the timeout");
    assert!(
        started.elapsed() >= Duration::from_secs(1),
        "close must come from the 1s entry timeout, elapsed {:?}",
        started.elapsed()
    );
}

/// Client-side vless: upstream accepts the dial but never drains the wire,
/// so the handshake write blocks. The outbound terminal call must time out,
/// not hang forever.
#[tokio::test]
async fn vless_client_silent_server_times_out() {
    let _g = lock_mu();
    reset_statics();
    let mut peer = seed_src();
    let started = Instant::now();

    let engine = build(
        r#"
[[chains]]
name = "main"
[[chains.inbound.layers]]
type = "silentsrc"
[[chains.inbound.layers]]
type = "http-proxy"
[[chains.outbound.layers]]
type = "silentdial"
[[chains.outbound.layers]]
type = "vless"
uuid = "11111111-1111-4111-8111-111111111111"
timeout = 1
"#,
    );
    tokio::spawn(async move {
        let _ = engine.run(Input::None, &Cx::default()).await;
    });

    // Inbound client speaks HTTP CONNECT so http-proxy provides the target.
    // The silent upstream far end is parked in DIAL_FAR and never drained.
    peer.write_all(b"CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\n\r\n")
        .await
        .unwrap();

    // Consume the proxy's 200 response headers.
    let mut acc = Vec::new();
    let mut chunk = [0u8; 64];
    tokio::time::timeout(Duration::from_secs(3), async {
        while !acc.windows(4).any(|w| w == b"\r\n\r\n") {
            let n = peer.read(&mut chunk).await.unwrap();
            assert!(n > 0, "stream closed before proxy response");
            acc.extend_from_slice(&chunk[..n]);
        }
    })
    .await
    .expect("proxy response timed out");
    assert!(String::from_utf8_lossy(&acc).contains("200"), "{acc:?}");

    // Silent upstream => handshake write blocks on the filled buffer, the
    // entry timeout cuts the setup and the client stream is dropped.
    let n = tokio::time::timeout(Duration::from_secs(4), peer.read(&mut chunk))
        .await
        .expect("client stream must close after handshake timeout")
        .unwrap();
    assert_eq!(n, 0, "client stream must be closed by the timeout");
    assert!(
        started.elapsed() >= Duration::from_secs(1),
        "close must come from the 1s entry timeout, elapsed {:?}",
        started.elapsed()
    );
}

/// Pipe has no handshake: setup returns fast and the spawned relay must
/// keep working long after the entry timeout has passed.
#[tokio::test]
async fn pipe_relay_survives_setup_timeout() {
    let _g = lock_mu();
    reset_statics();
    let mut client = seed_src();

    let engine = build(
        r#"
[[chains]]
name = "main"
[[chains.inbound.layers]]
type = "silentsrc"
[[chains.inbound.layers]]
type = "pipe"
cr = false
timeout = 1
[[chains.outbound.layers]]
type = "fakedial"
"#,
    );
    tokio::spawn(async move {
        let _ = engine.run(Input::None, &Cx::default()).await;
    });

    // Wait until the dial happened (far end parked) and setup finished.
    let mut upstream = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let Some(b) = DIAL_FAR.lock().unwrap_or_else(|e| e.into_inner()).take() {
                return b;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("pipe never dialed upstream");

    // Relay works immediately...
    client.write_all(b"ping").await.unwrap();
    let mut buf = [0u8; 4];
    tokio::time::timeout(Duration::from_secs(3), upstream.read_exact(&mut buf))
        .await
        .expect("relay timed out")
        .unwrap();
    assert_eq!(&buf, b"ping");

    // ...and still works after the setup timeout window has passed.
    tokio::time::sleep(Duration::from_millis(1600)).await;
    client.write_all(b"pong").await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), upstream.read_exact(&mut buf))
        .await
        .expect("relay must survive past the entry timeout")
        .unwrap();
    assert_eq!(&buf, b"pong");
}
