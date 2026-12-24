//! ANY ports: a layer taking `Any` accepts either a stream or a datagram
//! at runtime (it matches on `Input`), and a layer giving `Any` may
//! produce either at runtime. Downstream typed layers (`Stream` /
//! `Datagram` takers) may only follow through a bridge — the
//! `ANY_STREAM` / `ANY_DGRAM` converters that narrow `Any` to a typed
//! port. Feeding an `Any` giver straight into a typed taker is a build
//! error (`feeds` in `core/src/chain.rs` only allows `(_, Any)`).

use anyhow::{Result, bail};
use cray_core::config::Chain as ChainConf;
use cray_core::*;
use std::future::poll_fn;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt, ReadBuf, duplex};

static TEST_MU: Mutex<()> = Mutex::new(());
static OUT: Mutex<Vec<u8>> = Mutex::new(Vec::new());

fn lock_mu() -> std::sync::MutexGuard<'static, ()> {
    TEST_MU.lock().unwrap_or_else(|e| e.into_inner())
}

fn out() -> String {
    String::from_utf8_lossy(&OUT.lock().unwrap()).into_owned()
}

fn record(bytes: &[u8]) {
    OUT.lock().unwrap().extend_from_slice(bytes);
}

fn one_stream(text: &'static [u8]) -> BoxedStream {
    let (a, mut b) = duplex(64);
    tokio::spawn(async move {
        let _ = b.write_all(text).await;
        let _ = b.shutdown().await;
    });
    Box::pin(a)
}

fn one_dgram(text: &'static [u8]) -> BoxedDatagram {
    let (a, mut b) = DatagramDuplex::new(8);
    tokio::spawn(async move {
        let _ = poll_fn(|cx| Pin::new(&mut b).poll_send(cx, text)).await;
    });
    Box::pin(a)
}

/// Typed stream source (build/runtime producer of one stream).
struct SrcStream;
impl Layer for SrcStream {
    fn ports(&self) -> Ports {
        Ports::SOURCE
    }
    fn call<'a>(&'a self, _i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move { Ok(Output::Stream(one_stream(b"hello-stream"))) })
    }
}

/// Typed datagram source (producer of one datagram).
struct SrcDgram;
impl Layer for SrcDgram {
    fn ports(&self) -> Ports {
        Ports::SOURCE_DGRAM
    }
    fn call<'a>(&'a self, _i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move { Ok(Output::Datagram(one_dgram(b"hello-dgram"))) })
    }
}

/// `Any` source whose runtime answer is a stream.
struct SrcAnyStream;
impl Layer for SrcAnyStream {
    fn ports(&self) -> Ports {
        Ports::SOURCE_ANY
    }
    fn call<'a>(&'a self, _i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move { Ok(Output::Stream(one_stream(b"hello-stream"))) })
    }
}

/// `Any` source whose runtime answer is a datagram.
struct SrcAnyDgram;
impl Layer for SrcAnyDgram {
    fn ports(&self) -> Ports {
        Ports::SOURCE_ANY
    }
    fn call<'a>(&'a self, _i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move { Ok(Output::Datagram(one_dgram(b"hello-dgram"))) })
    }
}

/// The ANY layer proper: matches the input world at runtime and passes
/// it through untouched, giving `Any` onward.
struct AnyWrap;
impl Layer for AnyWrap {
    fn ports(&self) -> Ports {
        Ports::WRAP_ANY
    }
    fn call<'a>(&'a self, i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            match i {
                Input::Stream(s) => Ok(Output::Stream(s)),
                Input::Datagram(d) => Ok(Output::Datagram(d)),
                Input::None => bail!("anywrap: no input"),
            }
        })
    }
}

/// Bridge narrowing `Any` to a typed stream port.
struct ConvStream;
impl Layer for ConvStream {
    fn ports(&self) -> Ports {
        Ports::ANY_STREAM
    }
    fn call<'a>(&'a self, i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            match i {
                Input::Stream(s) => Ok(Output::Stream(s)),
                Input::Datagram(_) => bail!("convstream: expected stream, got datagram"),
                Input::None => bail!("convstream: no input"),
            }
        })
    }
}

/// Bridge narrowing `Any` to a typed datagram port.
struct ConvDgram;
impl Layer for ConvDgram {
    fn ports(&self) -> Ports {
        Ports::ANY_DGRAM
    }
    fn call<'a>(&'a self, i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            match i {
                Input::Datagram(d) => Ok(Output::Datagram(d)),
                Input::Stream(_) => bail!("convdgram: expected datagram, got stream"),
                Input::None => bail!("convdgram: no input"),
            }
        })
    }
}

/// Ordinary typed stream wrap (downstream consumer of a narrowed port).
struct WrapStream;
impl Layer for WrapStream {
    fn ports(&self) -> Ports {
        Ports::WRAP
    }
    fn call<'a>(&'a self, i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move { Ok(Output::Stream(i.stream()?)) })
    }
}

struct TermStream;
impl Layer for TermStream {
    fn ports(&self) -> Ports {
        Ports::TERMINAL
    }
    fn call<'a>(&'a self, i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let mut s = i.stream()?;
            let mut buf = Vec::new();
            s.read_to_end(&mut buf).await?;
            record(&buf);
            Ok(Output::Done)
        })
    }
}

struct TermDgram;
impl Layer for TermDgram {
    fn ports(&self) -> Ports {
        Ports::TERMINAL_DGRAM
    }
    fn call<'a>(&'a self, i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let mut s = i.datagram()?;
            let mut buf = vec![0u8; 64];
            let mut rb = ReadBuf::new(&mut buf);
            poll_fn(|cx| Pin::new(&mut s).poll_recv(cx, &mut rb))
                .await
                .map_err(|e| anyhow::anyhow!("{e:#}"))?;
            record(rb.filled());
            Ok(Output::Done)
        })
    }
}

/// Terminal taking either world, matching on the input at runtime.
struct TermAny;
impl Layer for TermAny {
    fn ports(&self) -> Ports {
        Ports::TERMINAL_ANY
    }
    fn call<'a>(&'a self, i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            match i {
                Input::Stream(mut s) => {
                    let mut buf = Vec::new();
                    s.read_to_end(&mut buf).await?;
                    record(&buf);
                }
                Input::Datagram(mut s) => {
                    let mut buf = vec![0u8; 64];
                    let mut rb = ReadBuf::new(&mut buf);
                    poll_fn(|cx| Pin::new(&mut s).poll_recv(cx, &mut rb))
                        .await
                        .map_err(|e| anyhow::anyhow!("{e:#}"))?;
                    record(rb.filled());
                }
                Input::None => bail!("termany: no input"),
            }
            Ok(Output::Done)
        })
    }
}

/// Typed stream protocol stage: relays everything it read through the
/// pipe dialer from its `Cx`, tagged with `|staged`.
struct StageStream;
impl Layer for StageStream {
    fn ports(&self) -> Ports {
        Ports::TERMINAL
    }
    fn call<'a>(&'a self, i: Input, cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let mut up = i.stream()?;
            let mut buf = Vec::new();
            up.read_to_end(&mut buf).await?;
            let dialer = cx
                .get::<Dialer>()
                .cloned()
                .ok_or_else(|| anyhow::anyhow!("no Dialer in Cx"))?;
            let mut down = dialer.dial_to_stream(cx).await?;
            down.write_all(&buf).await?;
            down.write_all(b"|staged").await?;
            down.shutdown().await?;
            Ok(Output::Done)
        })
    }
}

/// Typed datagram protocol stage, datagram twin of `StageStream`.
struct StageDgram;
impl Layer for StageDgram {
    fn ports(&self) -> Ports {
        Ports::TERMINAL_DGRAM
    }
    fn call<'a>(&'a self, i: Input, cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let mut up = i.datagram()?;
            let mut buf = vec![0u8; 64];
            let mut rb = ReadBuf::new(&mut buf);
            poll_fn(|cx| Pin::new(&mut up).poll_recv(cx, &mut rb))
                .await
                .map_err(|e| anyhow::anyhow!("{e:#}"))?;
            let mut msg = rb.filled().to_vec();
            msg.extend_from_slice(b"|staged");
            let dialer = cx
                .get::<Dialer>()
                .cloned()
                .ok_or_else(|| anyhow::anyhow!("no Dialer in Cx"))?;
            let mut down = dialer.dial_to_datagram(cx).await?;
            down.send(&msg).await?;
            Ok(Output::Done)
        })
    }
}

/// Outbound filler for full chains (never dialed by these tests).
struct DstStream;
impl Layer for DstStream {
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

struct DstDgram;
impl Layer for DstDgram {
    fn ports(&self) -> Ports {
        Ports::SOURCE_DGRAM
    }
    fn call<'a>(&'a self, _i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let (a, _b) = DatagramDuplex::new(8);
            Ok(Output::Datagram(Box::pin(a)))
        })
    }
}

fn b<L: Layer>(l: L) -> Result<Box<dyn Layer>> {
    Ok(Box::new(l))
}

fn reg() -> Registry {
    let mut r = Registry::new();
    r.add("srcstream", |_, _| b(SrcStream));
    r.add("srcdgram", |_, _| b(SrcDgram));
    r.add("srcanystream", |_, _| b(SrcAnyStream));
    r.add("srcanydgram", |_, _| b(SrcAnyDgram));
    r.add("anywrap", |_, _| b(AnyWrap));
    r.add("convstream", |_, _| b(ConvStream));
    r.add("convdgram", |_, _| b(ConvDgram));
    r.add("wrapstream", |_, _| b(WrapStream));
    r.add("termstream", |_, _| b(TermStream));
    r.add("termdgram", |_, _| b(TermDgram));
    r.add("termany", |_, _| b(TermAny));
    r.add("stagestream", |_, _| b(StageStream));
    r.add("stagedgram", |_, _| b(StageDgram));
    r.add("dststream", |_, _| b(DstStream));
    r.add("dstdgram", |_, _| b(DstDgram));
    r
}

fn layers_toml(kind: &str, layers: &[&str]) -> String {
    let mut s = String::new();
    for name in layers {
        s.push_str(&format!("[[chains.{kind}.layers]]\ntype = \"{name}\"\n"));
    }
    s
}

fn parse_first(toml: &str) -> ChainConf {
    AppConfig::parse(toml)
        .unwrap()
        .chains
        .into_iter()
        .next()
        .unwrap()
}

fn inbound_leg(layers: &[&str]) -> ChainConf {
    parse_first(&format!(
        "[[chains]]\nname = \"leg\"\n{}",
        layers_toml("inbound", layers)
    ))
}

fn outbound_leg(layers: &[&str]) -> ChainConf {
    parse_first(&format!(
        "[[chains]]\nname = \"leg\"\n{}",
        layers_toml("outbound", layers)
    ))
}

fn full_chain(inbound: &[&str], outbound: &[&str]) -> ChainConf {
    parse_first(&format!(
        "[[chains]]\nname = \"main\"\n{}{}",
        layers_toml("inbound", inbound),
        layers_toml("outbound", outbound)
    ))
}

fn bcx(side: Side) -> BuildCx {
    BuildCx {
        side,
        chains: Default::default(),
        reg: Default::default(),
    }
}

fn err(e: Result<Engine>) -> String {
    match e {
        Ok(_) => panic!("expected a build error"),
        Err(e) => format!("{e:#}"),
    }
}

// --- build: Any takers accept either world ------------------------------

#[test]
fn stream_source_to_any_wrap_builds_via_converter() {
    let _g = lock_mu();
    Engine::build_leg(
        &inbound_leg(&["srcstream", "anywrap", "convstream", "termstream"]),
        &reg(),
        bcx,
    )
    .unwrap();
}

#[test]
fn datagram_source_to_any_wrap_builds_via_converter() {
    let _g = lock_mu();
    Engine::build_leg(
        &inbound_leg(&["srcdgram", "anywrap", "convdgram", "termdgram"]),
        &reg(),
        bcx,
    )
    .unwrap();
}

#[test]
fn any_source_to_any_wrap_builds_via_converter() {
    let _g = lock_mu();
    // An `Any` giver feeding an `Any` taker is fine; the converter after
    // it narrows back to the typed port the terminal expects.
    Engine::build_leg(
        &inbound_leg(&["srcanystream", "anywrap", "convstream", "termstream"]),
        &reg(),
        bcx,
    )
    .unwrap();
    Engine::build_leg(
        &inbound_leg(&["srcanydgram", "anywrap", "convdgram", "termdgram"]),
        &reg(),
        bcx,
    )
    .unwrap();
}

// --- build: Any givers must not feed typed takers directly ---------------

#[test]
fn any_wrap_to_typed_terminal_is_rejected() {
    let _g = lock_mu();
    let e = err(Engine::build_leg(
        &inbound_leg(&["srcstream", "anywrap", "termstream"]),
        &reg(),
        bcx,
    ));
    assert!(e.contains("anywrap") && e.contains("Any"), "{e}");
}

#[test]
fn any_wrap_to_typed_wrap_is_rejected() {
    let _g = lock_mu();
    let e = err(Engine::build_leg(
        &inbound_leg(&["srcstream", "anywrap", "wrapstream", "termstream"]),
        &reg(),
        bcx,
    ));
    assert!(e.contains("anywrap") && e.contains("wrapstream"), "{e}");
    assert!(e.contains("Any"), "{e}");
}

#[test]
fn outbound_leg_any_giver_without_converter_is_rejected() {
    let _g = lock_mu();
    // In a dial chain the Any layer would be the last giver before the
    // terminal: dial layers must hand out a single typed port.
    let e = err(Engine::build_leg(
        &outbound_leg(&["srcstream", "anywrap", "termstream"]),
        &reg(),
        bcx,
    ));
    assert!(e.contains("must give a single"), "{e}");
}

#[test]
fn outbound_leg_any_via_converter_builds() {
    let _g = lock_mu();
    Engine::build_leg(
        &outbound_leg(&["srcstream", "anywrap", "convstream", "termstream"]),
        &reg(),
        bcx,
    )
    .unwrap();
}

// --- build: branches must end on a typed port ----------------------------

#[test]
fn branch_any_wrap_ending_typed_builds() {
    let _g = lock_mu();
    Engine::build_branch(
        &inbound_leg(&["srcstream", "anywrap", "convstream"]),
        &reg(),
        bcx,
    )
    .unwrap();
}

#[test]
fn branch_any_wrap_without_converter_is_rejected() {
    let _g = lock_mu();
    let e = err(Engine::build_branch(
        &inbound_leg(&["srcstream", "anywrap"]),
        &reg(),
        bcx,
    ));
    assert!(e.contains("must give a single"), "{e}");
}

// --- runtime: one Any layer, both worlds ---------------------------------

#[tokio::test]
async fn any_wrap_passes_stream_at_runtime() {
    let _g = lock_mu();
    OUT.lock().unwrap().clear();
    let eng = Arc::new(
        Engine::build(
            &full_chain(
                &["srcanystream", "anywrap", "convstream", "termstream"],
                &["dststream"],
            ),
            &reg(),
            bcx,
        )
        .unwrap(),
    );
    eng.run(Input::None, &Cx::default()).await.unwrap();
    assert_eq!(out(), "hello-stream");
}

#[tokio::test]
async fn any_wrap_passes_datagram_at_runtime() {
    let _g = lock_mu();
    OUT.lock().unwrap().clear();
    let eng = Arc::new(
        Engine::build(
            &full_chain(
                &["srcanydgram", "anywrap", "convdgram", "termdgram"],
                &["dstdgram"],
            ),
            &reg(),
            bcx,
        )
        .unwrap(),
    );
    eng.run(Input::None, &Cx::default()).await.unwrap();
    assert_eq!(out(), "hello-dgram");
}

#[tokio::test]
async fn any_terminal_runs_stream_end_to_end() {
    let _g = lock_mu();
    OUT.lock().unwrap().clear();
    let eng = Arc::new(
        Engine::build_leg(&inbound_leg(&["srcanystream", "termany"]), &reg(), bcx).unwrap(),
    );
    eng.run(Input::None, &Cx::default()).await.unwrap();
    assert_eq!(out(), "hello-stream");
}

#[tokio::test]
async fn any_terminal_runs_datagram_end_to_end() {
    let _g = lock_mu();
    OUT.lock().unwrap().clear();
    let eng = Arc::new(
        Engine::build_leg(&inbound_leg(&["srcanydgram", "termany"]), &reg(), bcx).unwrap(),
    );
    eng.run(Input::None, &Cx::default()).await.unwrap();
    assert_eq!(out(), "hello-dgram");
}

#[tokio::test]
async fn any_terminal_after_stream_stage_runs() {
    let _g = lock_mu();
    OUT.lock().unwrap().clear();
    // The stage pipe into termany must be built for the world the stage
    // speaks (stream), not for the terminal's declared `Any`.
    let eng = Arc::new(
        Engine::build_leg(
            &inbound_leg(&["srcstream", "stagestream", "termany"]),
            &reg(),
            bcx,
        )
        .unwrap(),
    );
    eng.run(Input::None, &Cx::default()).await.unwrap();
    assert_eq!(out(), "hello-stream|staged");
}

#[tokio::test]
async fn any_terminal_after_datagram_stage_runs() {
    let _g = lock_mu();
    OUT.lock().unwrap().clear();
    let eng = Arc::new(
        Engine::build_leg(
            &inbound_leg(&["srcdgram", "stagedgram", "termany"]),
            &reg(),
            bcx,
        )
        .unwrap(),
    );
    eng.run(Input::None, &Cx::default()).await.unwrap();
    assert_eq!(out(), "hello-dgram|staged");
}
