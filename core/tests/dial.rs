use anyhow::{Result, bail};
use cray_core::*;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt, duplex};

static OUT: Mutex<Vec<u8>> = Mutex::new(Vec::new());

fn out() -> String {
    String::from_utf8_lossy(&OUT.lock().unwrap()).into_owned()
}

struct OneShot(Option<BoxedStream>);
impl IncomingStream for OneShot {
    fn accept(&mut self) -> BoxFuture<'_, Option<BoxedStream>> {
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

struct Dst;
impl Layer for Dst {
    fn ports(&self) -> Ports {
        Ports::SOURCE
    }
    fn requires(&self) -> Vec<Key> {
        vec![key::<ConnectRequest>()]
    }

    fn provides(&self) -> Vec<Key> {
        vec![key::<ConnectRequest>()]
    }
    fn call<'a>(&'a self, _i: Input, cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let addr = cx
                .get::<ConnectRequest>()
                .expect("target in cx")
                .addr
                .clone();
            let (a, mut b) = duplex(64);
            // the transport answers with the dialed address once a request
            // arrives, so stages can both write to and read from the dial
            tokio::spawn(async move {
                let mut req = Vec::new();
                let _ = b.read_to_end(&mut req).await;
                let _ = b.write_all(addr.as_bytes()).await;
                let _ = b.shutdown().await;
            });
            Ok(Output::Stream(Box::pin(a)))
        })
    }
}

/// Terminal: reads what came from above, dials through the cx dialer, pokes
/// the protocol side and pipes the reply back into OUT as "{tag}|<input>|<reply>".
struct Term(&'static str);
impl Layer for Term {
    fn ports(&self) -> Ports {
        Ports::TERMINAL
    }
    fn call<'a>(&'a self, i: Input, cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let mut s = i.stream()?;
            let mut buf = Vec::new();
            s.read_to_end(&mut buf).await?;

            let dialer = cx.get::<Dialer>().cloned().expect("dialer in cx");
            cx.put(ConnectRequest {
                addr: "example.com".into(),
                port: 443,
            });
            let mut out = dialer.dial_to_stream(cx).await?;
            out.write_all(b"ping").await?;
            out.shutdown().await?;
            let mut resp = Vec::new();
            out.read_to_end(&mut resp).await?;

            let mut got = format!("{}|", self.0).into_bytes();
            got.extend_from_slice(&buf);
            got.extend_from_slice(b"|");
            got.extend_from_slice(&resp);
            OUT.lock().unwrap().extend_from_slice(&got);
            Ok(Output::Done)
        })
    }
}

static DST_COUNT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// Dst twin that counts how many times it was actually called.
struct DstCount;
impl Layer for DstCount {
    fn ports(&self) -> Ports {
        Ports::SOURCE
    }
    fn requires(&self) -> Vec<Key> {
        vec![key::<ConnectRequest>()]
    }
    fn provides(&self) -> Vec<Key> {
        vec![key::<ConnectRequest>()]
    }
    fn call<'a>(&'a self, _i: Input, cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            DST_COUNT.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let addr = cx
                .get::<ConnectRequest>()
                .expect("target in cx")
                .addr
                .clone();
            let (a, mut b) = duplex(64);
            tokio::spawn(async move {
                let mut req = Vec::new();
                let _ = b.read_to_end(&mut req).await;
                let _ = b.write_all(addr.as_bytes()).await;
                let _ = b.shutdown().await;
            });
            Ok(Output::Stream(Box::pin(a)))
        })
    }
}

/// Terminal over `dial_to`: the dialer flushes its lazy chain at dial
/// time, so by the time we hold the wire it is already connected.
struct LazyTerm;
impl Layer for LazyTerm {
    fn ports(&self) -> Ports {
        Ports::TERMINAL
    }
    fn call<'a>(&'a self, i: Input, cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let mut s = i.stream()?;
            let mut buf = Vec::new();
            s.read_to_end(&mut buf).await?;

            let dialer = cx.get::<Dialer>().cloned().expect("dialer in cx");
            cx.put(ConnectRequest {
                addr: "lazy.example".into(),
                port: 443,
            });
            let before = DST_COUNT.load(std::sync::atomic::Ordering::SeqCst);
            let mut wire = dialer.dial_to(cx).await?.stream()?;
            if DST_COUNT.load(std::sync::atomic::Ordering::SeqCst) != before + 1 {
                bail!("dial_to did not flush the lazy chain exactly once");
            }
            wire.write_all(b"ping").await?;
            wire.flush().await?;
            wire.shutdown().await?;
            let mut resp = Vec::new();
            wire.read_to_end(&mut resp).await?;
            let mut got = b"lazyterm|".to_vec();
            got.extend_from_slice(&resp);
            OUT.lock().unwrap().extend_from_slice(&got);
            Ok(Output::Done)
        })
    }
}

static SEQ_LOG: Mutex<Vec<u8>> = Mutex::new(Vec::new());
/// Serializes the two sequence tests against each other (shared log).
static SEQ_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn seq_push(n: u8) {
    SEQ_LOG
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .push(b'0' + n);
}

/// Sequence source: logs "1" when its call body actually runs, then
/// yields a stream carrying "hello".
struct SeqSrc;
impl Layer for SeqSrc {
    fn ports(&self) -> Ports {
        Ports::SOURCE
    }
    fn call<'a>(&'a self, _i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            seq_push(1);
            let (a, mut b) = duplex(64);
            tokio::spawn(async move {
                let _ = b.write_all(b"hello").await;
                let _ = b.shutdown().await;
            });
            Ok(Output::Stream(Box::pin(a)))
        })
    }
}

/// Sequence wrap: logs its digit when its call body runs, passes the
/// incoming stream through untouched.
struct SeqWrap(u8);
impl Layer for SeqWrap {
    fn ports(&self) -> Ports {
        Ports::WRAP
    }
    fn call<'a>(&'a self, i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            seq_push(self.0);
            Ok(Output::Stream(i.stream()?))
        })
    }
}

struct SeqWrapDrop(u8);
impl Layer for SeqWrapDrop {
    fn ports(&self) -> Ports {
        Ports::WRAP
    }
    fn call<'a>(&'a self, i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            drop(i);
            seq_push(self.0);
            Ok(Output::Skip(Input::None))
        })
    }
}

static CX_LOG: Mutex<Vec<String>> = Mutex::new(Vec::new());

struct Stamp(String);

fn cx_seen_push(tag: &str, cx: &mut Cx) {
    let seen = cx.get::<Stamp>().map(|s| s.0.clone()).unwrap_or_default();
    CX_LOG
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .push(format!("{tag}:{seen}"));
    cx.put(Stamp(format!("{seen}{tag}")));
}

/// Cx-threading source: records the Stamp it sees, appends its digit.
struct SeqCxSrc;
impl Layer for SeqCxSrc {
    fn ports(&self) -> Ports {
        Ports::SOURCE
    }
    fn call<'a>(&'a self, _i: Input, cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            cx_seen_push("1", cx);
            let (a, mut b) = duplex(64);
            tokio::spawn(async move {
                let _ = b.write_all(b"hello").await;
                let _ = b.shutdown().await;
            });
            Ok(Output::Stream(Box::pin(a)))
        })
    }
}

/// Cx-threading wrap: records the Stamp it sees, appends its digit.
struct SeqCxWrap(u8);
impl Layer for SeqCxWrap {
    fn ports(&self) -> Ports {
        Ports::WRAP
    }
    fn call<'a>(&'a self, i: Input, cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let tag = self.0.to_string();
            cx_seen_push(&tag, cx);
            Ok(Output::Stream(i.stream()?))
        })
    }
}

/// Cx-threading drop wrap: records/appends its digit, then drops its
/// input lazy without polling it — layers below never run.
struct SeqCxDropWrap(u8);
impl Layer for SeqCxDropWrap {
    fn ports(&self) -> Ports {
        Ports::WRAP
    }
    fn call<'a>(&'a self, i: Input, cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let tag = self.0.to_string();
            cx_seen_push(&tag, cx);
            drop(i);
            Ok(Output::Skip(Input::None))
        })
    }
}

/// Cx-threading drop wrap owning its socket: records/appends its
/// digit, drops the input lazy unpolled, and yields its own stream.
struct SeqCxDropOwn(u8);
impl Layer for SeqCxDropOwn {
    fn ports(&self) -> Ports {
        Ports::WRAP
    }
    fn call<'a>(&'a self, i: Input, cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let tag = self.0.to_string();
            cx_seen_push(&tag, cx);
            drop(i);
            let payload = format!("own{}", self.0).into_bytes();
            let (a, mut b) = duplex(64);
            tokio::spawn(async move {
                let _ = b.write_all(&payload).await;
                let _ = b.shutdown().await;
            });
            Ok(Output::Stream(Box::pin(a)))
        })
    }
}

/// Protocol stage on the dial side: reads the bytes fed to it from the dialer,
/// dials the layer below and pipes the reply back with its tag appended.
struct Prox(&'static str);
impl Layer for Prox {
    fn ports(&self) -> Ports {
        Ports::TERMINAL
    }
    fn call<'a>(&'a self, i: Input, cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let mut up = i.stream()?;
            let mut req = Vec::new();
            up.read_to_end(&mut req).await?;

            let dialer = cx.get::<Dialer>().cloned().expect("dialer in cx");
            cx.put(ConnectRequest {
                addr: "example.com".into(),
                port: 443,
            });
            let mut down = dialer.dial_to_stream(cx).await?;
            down.write_all(&req).await?;
            down.shutdown().await?;
            let mut resp = Vec::new();
            down.read_to_end(&mut resp).await?;

            up.write_all(&resp).await?;
            up.write_all(self.0.as_bytes()).await?;
            Ok(Output::Done)
        })
    }
}

/// Head stage: reads the stream coming from above and forwards it through the
/// one-shot dialer to the next stage / terminal, prefixed with its tag.
struct Relay(&'static str);
impl Layer for Relay {
    fn ports(&self) -> Ports {
        Ports::TERMINAL
    }
    fn call<'a>(&'a self, i: Input, cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let mut up = i.stream()?;
            let mut buf = Vec::new();
            up.read_to_end(&mut buf).await?;

            let dialer = cx.get::<Dialer>().cloned().expect("dialer in cx");
            cx.put(ConnectRequest {
                addr: "stage-pipe".into(),
                port: 0,
            });
            let mut d = dialer.dial_to_stream(cx).await?;
            let msg = format!("{}{}", self.0, String::from_utf8_lossy(&buf)).into_bytes();
            d.write_all(&msg).await?;
            Ok(Output::Done)
        })
    }
}

struct NoInput;
impl Layer for NoInput {
    fn ports(&self) -> Ports {
        Ports {
            takes: Port::Nothing,
            gives: Port::Done,
        }
    }
    fn call<'a>(&'a self, _i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move { bail!("never called") })
    }
}

struct Secret;

struct NeedyProto;
impl Layer for NeedyProto {
    fn ports(&self) -> Ports {
        Ports::TERMINAL
    }
    fn requires(&self) -> Vec<Key> {
        vec![key::<Secret>()]
    }
    fn call<'a>(&'a self, i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move { Ok(Output::Stream(i.stream()?)) })
    }
}

fn b<L: Layer>(l: L) -> Result<Box<dyn Layer>> {
    Ok(Box::new(l))
}

/// WRAP layer that puts a fake `ConnectRequest` into Cx and declares it in
/// `provides()` — stands in for a real inbound protocol (uuid/http-proxy)
/// that parses the target out of the client stream.
struct FakeCrProvider;
impl Layer for FakeCrProvider {
    fn ports(&self) -> Ports {
        Ports::WRAP
    }
    fn provides(&self) -> Vec<Key> {
        vec![key::<ConnectRequest>()]
    }
    fn call<'a>(&'a self, i: Input, cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            cx.put(ConnectRequest {
                addr: "fake.example".into(),
                port: 443,
            });
            Ok(Output::Stream(i.stream()?))
        })
    }
}

/// SOURCE dial layer requiring something nobody provides: a full chain with
/// it on the outbound side must be rejected with the "outbound" label. If the
/// outbound check in `check_requirements_and_stage_ports` is commented out,
/// such chains build fine and the tests below go red.
struct NeedyDial;
impl Layer for NeedyDial {
    fn ports(&self) -> Ports {
        Ports::SOURCE
    }
    fn requires(&self) -> Vec<Key> {
        vec![key::<Secret>()]
    }
    fn call<'a>(&'a self, _i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move { bail!("never called") })
    }
}

/// WRAP layer feeding the dial chain a value it requires.
struct SecretProvider;
impl Layer for SecretProvider {
    fn ports(&self) -> Ports {
        Ports::WRAP
    }
    fn provides(&self) -> Vec<Key> {
        vec![key::<Secret>()]
    }
    fn call<'a>(&'a self, i: Input, cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            cx.put(Secret);
            Ok(Output::Stream(i.stream()?))
        })
    }
}

fn reg() -> Registry {
    let mut r = Registry::new();
    r.add("src", |_, _| b(Src));
    r.add("dst", |_, _| b(Dst));
    r.add("term", |_, _| b(Term("term")));
    r.add("dstcount", |_, _| b(DstCount));
    r.add("lazyterm", |_, _| b(LazyTerm));
    r.add("p1", |_, _| b(Prox("[p1]")));
    r.add("p2", |_, _| b(Prox("[p2]")));
    r.add("p3", |_, _| b(Prox("[p3]")));
    r.add("p4", |_, _| b(Prox("[p4]")));
    r.add("h1", |_, _| b(Relay("h1.")));
    r.add("h2", |_, _| b(Relay("h2.")));
    r.add("noinput", |_, _| b(NoInput));
    r.add("needyproto", |_, _| b(NeedyProto));
    r.add("needydial", |_, _| b(NeedyDial));
    r.add("secretprovider", |_, _| b(SecretProvider));
    r.add("fakecr", |_, _| b(FakeCrProvider));
    r
}

fn bcx(side: Side) -> BuildCx {
    BuildCx {
        side,
        chains: Default::default(),
        reg: Default::default(),
        input: Port::Nothing,
    }
}

fn build_one(toml: &str, reg: &Registry) -> Engine {
    let cfg = AppConfig::parse(toml).unwrap();
    Engine::build(cfg.main_chain().unwrap(), reg, bcx)
        .map_err(|e| e.to_string())
        .unwrap()
}

fn build_err(toml: &str) -> String {
    let reg = reg();
    match AppConfig::parse(toml) {
        Ok(cfg) => match cfg
            .main_chain()
            .map_err(|e| e.to_string())
            .and_then(|m| Engine::build(m, &reg, bcx).map_err(|e| e.to_string()))
        {
            Ok(_) => panic!("expected a build error"),
            Err(e) => format!("{e:#}"),
        },
        Err(e) => format!("{e:#}"),
    }
}

async fn run(toml: &str) {
    let engine = build_one(toml, &reg());
    Arc::new(engine)
        .run(Input::None, &Cx::default())
        .await
        .unwrap();
}

/// Connections are driven in a spawned task, so run() may return before the
/// terminal finished writing out its captured bytes.
async fn wait_for(needle: &str) {
    for _ in 0..500 {
        if out().contains(needle) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("timed out waiting for {needle:?}, got {:?}", out());
}

// --- driving -------------------------------------------------------------

#[tokio::test]
async fn inbound_terminal_dials_through_outbound_stage() {
    let toml = r#"
[[inbound.layers]]
type = "src"
[[inbound.layers]]
type = "fakecr"
[[inbound.layers]]
type = "term"
[[outbound.layers]]
type = "dst"
[[outbound.layers]]
type = "p1"
"#;
    run(toml).await;
    wait_for("term|hello|example.com[p1]").await;
}

#[tokio::test]
async fn last_outbound_proto_is_terminal_the_rest_are_dial_stages() {
    let toml = r#"
[[inbound.layers]]
type = "src"
[[inbound.layers]]
type = "fakecr"
[[outbound.layers]]
type = "dst"
[[outbound.layers]]
type = "p4"
[[outbound.layers]]
type = "term"
"#;
    run(toml).await;
    wait_for("term|hello|example.com[p4]").await;
}

#[tokio::test]
async fn dial_stages_nest_from_last_listed_down_to_the_transport() {
    let toml = r#"
[[inbound.layers]]
type = "src"
[[inbound.layers]]
type = "fakecr"
[[inbound.layers]]
type = "term"
[[outbound.layers]]
type = "dst"
[[outbound.layers]]
type = "p2"
[[outbound.layers]]
type = "p3"
"#;
    run(toml).await;
    wait_for("term|hello|example.com[p3][p2]").await;
}

#[tokio::test]
async fn head_stages_relays_upstream_to_the_last_proto() {
    let toml = r#"
[[inbound.layers]]
type = "src"
[[inbound.layers]]
type = "fakecr"
[[inbound.layers]]
type = "h1"
[[inbound.layers]]
type = "h2"
[[inbound.layers]]
type = "term"
[[outbound.layers]]
type = "dst"
"#;
    run(toml).await;
    // h1 sees the raw upstream, its once-pipe feeds h2, h2's feeds the terminal
    // (the last proto on the inbound side), which then dials outbound as usual.
    wait_for("term|h2.h1.hello|example.com").await;
}

// --- build validation ----------------------------------------------------

#[test]
fn inbound_protos_must_be_contiguous_at_the_end() {
    let toml = r#"
[[inbound.layers]]
type = "src"
[[inbound.layers]]
type = "term"
[[inbound.layers]]
type = "dst"
[[outbound.layers]]
type = "dst"
"#;
    let e = build_err(toml);
    assert!(
        e.contains("inbound: layer 'src' gives Streams, but 'dst' takes Nothing"),
        "{e}"
    );
}

#[test]
fn outbound_protos_must_be_contiguous_at_the_end() {
    let toml = r#"
[[inbound.layers]]
type = "src"
[[inbound.layers]]
type = "term"
[[outbound.layers]]
type = "dst"
[[outbound.layers]]
type = "p1"
[[outbound.layers]]
type = "dst"
"#;
    let e = build_err(toml);
    assert!(
        e.contains("outbound: layer 'dst' gives Stream, but 'dst' takes Nothing"),
        "{e}"
    );
}

#[test]
fn stage_must_take_a_stream() {
    let toml = r#"
[[inbound.layers]]
type = "src"
[[inbound.layers]]
type = "noinput"
[[inbound.layers]]
type = "term"
[[outbound.layers]]
type = "dst"
"#;
    let e = build_err(toml);
    assert!(
        e.contains("stage 'noinput' must take a stream or datagram"),
        "{e}"
    );
}

#[test]
fn stage_requires_are_checked() {
    let toml = r#"
[[inbound.layers]]
type = "src"
[[inbound.layers]]
type = "needyproto"
[[inbound.layers]]
type = "term"
[[outbound.layers]]
type = "dst"
"#;
    let e = build_err(toml);
    assert!(e.contains("stage"), "{e}");
    assert!(e.contains("requires"), "{e}");
    assert!(e.contains("Secret"), "{e}");
}

// --- dialer primitives ---------------------------------------------------

#[tokio::test]
async fn once_dialer_hands_out_its_stream_exactly_once() {
    let (a, mut b) = duplex(64);
    let dial = Dialer::Once(Arc::new(Mutex::new(Some(Box::pin(a)))));
    let mut cx = Cx::default();

    let mut s = dial.dial_to_stream(&mut cx).await.expect("first dial");
    s.write_all(b"ping").await.unwrap();
    s.shutdown().await.unwrap();
    let mut buf = Vec::new();
    b.read_to_end(&mut buf).await.unwrap();
    assert_eq!(buf, b"ping");

    let err = match dial.dial_to_stream(&mut cx).await {
        Ok(_) => panic!("second dial must fail"),
        Err(e) => e,
    };
    assert!(err.to_string().contains("already taken"), "{err:#}");
}

#[tokio::test]
async fn dial_to_returns_stream_input_for_once_dialer() {
    let (a, mut b) = duplex(64);
    let dial = Dialer::Once(Arc::new(Mutex::new(Some(Box::pin(a)))));
    let mut cx = Cx::default();

    let mut s = match dial.dial_to(&mut cx).await.expect("generalized dial") {
        Input::Stream(s) => s,
        _ => panic!("expected stream input"),
    };
    s.write_all(b"ping").await.unwrap();
    s.shutdown().await.unwrap();
    let mut buf = Vec::new();
    b.read_to_end(&mut buf).await.unwrap();
    assert_eq!(buf, b"ping");

    let err = match dial.dial_to(&mut cx).await {
        Ok(_) => panic!("second dial must fail"),
        Err(e) => e,
    };
    assert!(err.to_string().contains("already taken"), "{err:#}");
}

#[tokio::test]
async fn dial_to_returns_datagram_input_for_dgram_once_dialer() {
    let (a, mut b) = DatagramDuplex::new(64);
    let dial = Dialer::DgramOnce(Arc::new(Mutex::new(Some(Box::pin(a)))));
    let mut cx = Cx::default();

    // The typed stream shortcut must refuse a datagram dialer loudly,
    // without consuming the one-shot slot.
    let err = match dial.dial_to_stream(&mut cx).await {
        Ok(_) => panic!("stream dial on datagram dialer must fail"),
        Err(e) => e,
    };
    assert!(err.to_string().contains("use dial_to_datagram"), "{err:#}");

    let mut d = match dial.dial_to(&mut cx).await.expect("generalized dial") {
        Input::Datagram(d) => d,
        _ => panic!("expected datagram input"),
    };
    d.send(b"ping").await.unwrap();
    let mut buf = [0u8; 64];
    let n = b.recv(&mut buf).await.unwrap();
    assert_eq!(&buf[..n], b"ping");

    let err = match dial.dial_to(&mut cx).await {
        Ok(_) => panic!("second dial must fail"),
        Err(e) => e,
    };
    assert!(err.to_string().contains("already taken"), "{err:#}");
}

// --- outbound (dial) requires ----------------------------------------------

#[test]
fn outbound_requires_missing_key_is_rejected() {
    // Nothing provides `Secret`, so the dial layer's requirement must fail at
    // build time with the "outbound" label. While the outbound check is
    // commented out this builds successfully and the test goes red.
    let toml = r#"
[[inbound.layers]]
type = "src"
[[inbound.layers]]
type = "term"
[[outbound.layers]]
type = "needydial"
"#;
    let e = build_err(toml);
    assert!(e.contains("outbound"), "{e}");
    assert!(e.contains("requires") && e.contains("Secret"), "{e}");
}

#[test]
fn outbound_requiring_connect_request_builds() {
    // `fakecr` in the head declares `provides: ConnectRequest`, so the dial
    // layer's requirement is satisfied through `provided` — no seeding:
    // without a provider in the head this build must fail (see
    // `outbound_requires_missing_key_is_rejected` for the Secret analogue).
    let toml = r#"
[[inbound.layers]]
type = "src"
[[inbound.layers]]
type = "fakecr"
[[inbound.layers]]
type = "term"
[[outbound.layers]]
type = "dst"
"#;
    build_one(toml, &reg());
}

#[test]
fn outbound_sees_inbound_provides() {
    // A value provided by the inbound head must satisfy the dial chain.
    let toml = r#"
[[inbound.layers]]
type = "src"
[[inbound.layers]]
type = "secretprovider"
[[inbound.layers]]
type = "term"
[[outbound.layers]]
type = "needydial"
"#;
    build_one(toml, &reg());
}

fn leg_conf(kind: &str, layers: &[&str]) -> config::Chain {
    let mut s = String::from("[[chains]]\nname = \"leg\"\n");
    for name in layers {
        s.push_str(&format!("[[chains.{kind}.layers]]\ntype = \"{name}\"\n"));
    }
    AppConfig::parse(&s)
        .unwrap()
        .chains
        .into_iter()
        .next()
        .unwrap()
}

#[test]
fn outbound_leg_dial_requires_are_reported() {
    // No inbound head here and nobody provides `Secret`: the outbound leg
    // now builds and reports it in its `requires` instead of failing.
    let eng =
        Engine::build_leg(&leg_conf("outbound", &["needydial", "term"]), &reg(), bcx).unwrap();
    match eng {
        Engine::OutLeg { requires, .. } => {
            assert!(
                requires.contains(&key::<Secret>()),
                "requires should contain Secret, got {requires:?}"
            );
        }
        other => panic!("expected OutLeg, got {:?}", other.kind()),
    }
}

fn seq_dialer() -> Dialer {
    let entry = |name: &str, layer: Box<dyn Layer>| Entry {
        name: name.to_string(),
        layer,
        timeout: None,
    };
    Dialer::Chain(Arc::new(Chain {
        entries: vec![
            entry("seq1", Box::new(SeqSrc)),
            entry("seq2", Box::new(SeqWrap(2))),
            entry("seq3", Box::new(SeqWrap(6))),
            entry("seq4", Box::new(SeqWrap(4))),
        ],
    }))
}

#[tokio::test]
async fn eager_chain_bodies_run_in_order_at_dial() {
    let _g = SEQ_LOCK.lock().await;
    SEQ_LOG.lock().unwrap_or_else(|e| e.into_inner()).clear();
    let dialer = seq_dialer();

    // dial_to_stream flushes the lazy dial itself before returning:
    // awaiting it already ran the whole chain (outermost-first).
    let mut stream = dialer
        .dial_to_stream(&mut Cx::default())
        .await
        .expect("dial constructs");
    assert_eq!(
        String::from_utf8(SEQ_LOG.lock().unwrap_or_else(|e| e.into_inner()).clone()).unwrap(),
        "4621",
        "typed dial flushes the lazy chain before handing out the stream"
    );

    let mut resp = Vec::new();
    stream.read_to_end(&mut resp).await.expect("read payload");
    assert_eq!(resp, b"hello");
}

#[tokio::test]
async fn lazy_chain_bodies_run_in_reverse_on_flush() {
    let _g = SEQ_LOCK.lock().await;
    SEQ_LOG.lock().unwrap_or_else(|e| e.into_inner()).clear();
    let dialer = seq_dialer();

    let mut wire = dialer
        .dial_to(&mut Cx::default())
        .await
        .expect("lazy dial constructs")
        .stream()
        .expect("stream input");
    assert_eq!(
        String::from_utf8(SEQ_LOG.lock().unwrap_or_else(|e| e.into_inner()).clone()).unwrap(),
        "4621",
        "dial_to flushes the lazy chain at dial time, outermost-first"
    );

    // dial_to flushed the lazy chain at dial time already.
    wire.write_all(b"ping").await.expect("write after dial");

    // Flush on the ready stream: no further layer bodies run.
    wire.flush().await.expect("flush ready stream");
    assert_eq!(
        String::from_utf8(SEQ_LOG.lock().unwrap_or_else(|e| e.into_inner()).clone()).unwrap(),
        "4621"
    );

    // Payload still arrives intact from the source.
    wire.shutdown().await.expect("shutdown");
    let mut resp = Vec::new();
    wire.read_to_end(&mut resp).await.expect("read payload");
    assert_eq!(resp, b"hello");
}

#[tokio::test]
async fn lazy_drop_layer_never_dials_below() {
    let _g = SEQ_LOCK.lock().await;
    SEQ_LOG.lock().unwrap_or_else(|e| e.into_inner()).clear();
    let entry = |name: &str, layer: Box<dyn Layer>| Entry {
        name: name.to_string(),
        layer,
        timeout: None,
    };
    let dialer = Dialer::Chain(Arc::new(Chain {
        entries: vec![
            entry("seq1", Box::new(SeqSrc)),
            entry("seq2", Box::new(SeqWrap(2))),
            entry("seq3", Box::new(SeqWrap(3))),
            entry("seq4drop", Box::new(SeqWrapDrop(4))),
        ],
    }));

    let input = dialer
        .dial_to(&mut Cx::default())
        .await
        .expect("dial constructs");
    // The dropping layer swallowed everything below it without
    // polling: the source socket was never created, only its own
    // digit reached the log.
    assert!(matches!(input, Input::None), "expected None input");
    assert_eq!(
        String::from_utf8(SEQ_LOG.lock().unwrap_or_else(|e| e.into_inner()).clone()).unwrap(),
        "4"
    );
}

#[tokio::test]
async fn lazy_chain_propagates_cx_between_futures() {
    let _g = SEQ_LOCK.lock().await;
    CX_LOG.lock().unwrap_or_else(|e| e.into_inner()).clear();
    let entry = |name: &str, layer: Box<dyn Layer>| Entry {
        name: name.to_string(),
        layer,
        timeout: None,
    };
    let dialer = Dialer::Chain(Arc::new(Chain {
        entries: vec![
            entry("seqcx1", Box::new(SeqCxSrc)),
            entry("seqcx2", Box::new(SeqCxWrap(2))),
            entry("seqcx3", Box::new(SeqCxWrap(3))),
            entry("seqcx4", Box::new(SeqCxWrap(4))),
        ],
    }));

    let mut caller_cx = Cx::default();
    caller_cx.put(Stamp("X".to_string()));
    let mut stream = dialer
        .dial_to(&mut caller_cx)
        .await
        .expect("dial")
        .stream()
        .expect("stream input");

    // Bodies execute outermost-first on thaw; each future must see
    // the Stamp accumulated by the ones that ran before it, starting
    // from the caller's initial "X".
    assert_eq!(
        CX_LOG.lock().unwrap_or_else(|e| e.into_inner()).clone(),
        vec![
            "4:X".to_string(),
            "3:X4".to_string(),
            "2:X43".to_string(),
            "1:X432".to_string()
        ]
    );
    // And the final Cx lands back in the caller's context.
    assert_eq!(
        caller_cx.get::<Stamp>().map(|s| s.0.clone()),
        Some("X4321".to_string())
    );

    let mut resp = Vec::new();
    stream.read_to_end(&mut resp).await.expect("read payload");
    assert_eq!(resp, b"hello");
}

#[tokio::test]
async fn lazy_chain_mid_drop_keeps_only_executed_cx() {
    let _g = SEQ_LOCK.lock().await;
    CX_LOG.lock().unwrap_or_else(|e| e.into_inner()).clear();
    let entry = |name: &str, layer: Box<dyn Layer>| Entry {
        name: name.to_string(),
        layer,
        timeout: None,
    };
    // 3 (outer) -> 2 (drops below it) -> 1 (source, never runs)
    let dialer = Dialer::Chain(Arc::new(Chain {
        entries: vec![
            entry("seqcx1", Box::new(SeqCxSrc)),
            entry("seqcxdrop2", Box::new(SeqCxDropWrap(2))),
            entry("seqcx3", Box::new(SeqCxWrap(3))),
        ],
    }));

    let mut caller_cx = Cx::default();
    caller_cx.put(Stamp("X".to_string()));
    let input = dialer
        .dial_to(&mut caller_cx)
        .await
        .expect("dial constructs then flushes");
    assert!(
        matches!(input, Input::Stream(_)),
        "outer wrap still yields a stream handle"
    );

    // Only the executed bodies (3, then the dropping 2) logged and
    // stamped; the dropped source (1) never ran.
    assert_eq!(
        CX_LOG.lock().unwrap_or_else(|e| e.into_inner()).clone(),
        vec!["3:X".to_string(), "2:X3".to_string()]
    );
    assert_eq!(
        caller_cx.get::<Stamp>().map(|s| s.0.clone()),
        Some("X32".to_string()),
        "caller Cx keeps stamps from executed layers only"
    );
}

#[tokio::test]
async fn lazy_mid_drop_own_socket_replaces_below() {
    let _g = SEQ_LOCK.lock().await;
    CX_LOG.lock().unwrap_or_else(|e| e.into_inner()).clear();
    let entry = |name: &str, layer: Box<dyn Layer>| Entry {
        name: name.to_string(),
        layer,
        timeout: None,
    };
    // 4 (wrap) -> 3 (drops below, own socket) -> 2 -> 1 (never run)
    let dialer = Dialer::Chain(Arc::new(Chain {
        entries: vec![
            entry("seqcx1", Box::new(SeqCxSrc)),
            entry("seqcx2", Box::new(SeqCxWrap(2))),
            entry("seqcxdrop3", Box::new(SeqCxDropOwn(3))),
            entry("seqcx4", Box::new(SeqCxWrap(4))),
        ],
    }));

    let mut caller_cx = Cx::default();
    caller_cx.put(Stamp("X".to_string()));
    let mut stream = dialer
        .dial_to(&mut caller_cx)
        .await
        .expect("dial constructs then flushes")
        .stream()
        .expect("stream input");

    let mut resp = Vec::new();
    stream.read_to_end(&mut resp).await.expect("read payload");
    assert_eq!(resp, b"own3");
    assert_eq!(
        CX_LOG.lock().unwrap_or_else(|e| e.into_inner()).clone(),
        vec!["4:X".to_string(), "3:X4".to_string()]
    );
    assert_eq!(
        caller_cx.get::<Stamp>().map(|s| s.0.clone()),
        Some("X43".to_string())
    );
}

#[test]
fn outbound_leg_dial_requiring_connect_request_builds() {
    // `dst` requires ConnectRequest and nobody in the leg provides it
    // before it: it builds and reports ConnectRequest as an external
    // requirement of the leg (the caller must put the dial target).
    let eng = Engine::build_leg(&leg_conf("outbound", &["dst", "term"]), &reg(), bcx).unwrap();
    match eng {
        Engine::OutLeg { requires, .. } => {
            assert!(
                requires.contains(&key::<ConnectRequest>()),
                "requires should contain ConnectRequest, got {requires:?}"
            );
        }
        other => panic!("expected OutLeg, got {:?}", other.kind()),
    }
}
