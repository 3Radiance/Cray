//! ANY ports: a layer taking `Any` accepts either a stream or a datagram
//! at runtime (it matches on `Input`), and a layer giving `Any` may
//! produce either at runtime. Pairwise `feeds` permits `Any` in both
//! directions; `check_world_flow` then propagates the one concrete
//! world fixed by typed ports through each segment (`Any` passthroughs
//! preserve it), terminals are checked against it, and legs/branches
//! store it as their engine `world` for sub-engine boundary checks.

use anyhow::{Result, bail};
use cray_core::config::Chain as ChainConf;
use cray_core::*;
use std::collections::HashMap;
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

/// Concrete cross-world bridge: one datagram in, its payload as a stream out.
struct BridgeDgramStream;
impl Layer for BridgeDgramStream {
    fn ports(&self) -> Ports {
        Ports::DGRAM_STREAM
    }
    fn call<'a>(&'a self, i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let mut d = i.datagram()?;
            let mut buf = vec![0u8; 64];
            let mut rb = ReadBuf::new(&mut buf);
            poll_fn(|cx| Pin::new(&mut d).poll_recv(cx, &mut rb))
                .await
                .map_err(|e| anyhow::anyhow!("{e:#}"))?;
            let (a, mut b) = duplex(64);
            b.write_all(rb.filled()).await?;
            b.shutdown().await?;
            Ok(Output::Stream(Box::pin(a)))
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
            let mut down = dialer.dial_to(cx).await?.stream()?;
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
            let mut down = dialer.dial_to(cx).await?.datagram()?;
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

/// Layer holding a sub-engine (router-style): builds a tagged leg/branch
/// in `build()` and checks that the world flowing into it (`bcx.input`,
/// threaded by `build_entries` as the previous layer's normalized
/// `gives`) fits the sub-engine's declared world.
struct HolderLeg;
impl Layer for HolderLeg {
    fn ports(&self) -> Ports {
        Ports::WRAP_ANY
    }
    fn call<'a>(&'a self, i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            match i {
                Input::Stream(s) => Ok(Output::Stream(s)),
                Input::Datagram(d) => Ok(Output::Datagram(d)),
                Input::None => bail!("holder: no input"),
            }
        })
    }
}

fn holder_check(bcx: &BuildCx, world: Port) -> Result<()> {
    fn concrete(p: Port) -> Option<Port> {
        match p {
            Port::Stream | Port::Streams => Some(Port::Stream),
            Port::Datagram | Port::Datagrams => Some(Port::Datagram),
            _ => None,
        }
    }
    if let (Some(input), Some(want)) = (concrete(bcx.input), concrete(world))
        && input != want
    {
        anyhow::bail!("holder: input world {input:?} does not fit engine world {want:?}");
    }
    Ok(())
}

fn holder_leg_factory(params: &toml::Table, bcx: &BuildCx) -> Result<Box<dyn Layer>> {
    let tag = params
        .get("tag")
        .and_then(|v| v.as_str())
        .ok_or_else(|| anyhow::anyhow!("holderleg needs 'tag'"))?;
    let eng = bcx.built_leg(tag.to_string())?;
    let world = match eng.as_ref() {
        Engine::InLeg { world, .. } | Engine::OutLeg { world, .. } => *world,
        other => anyhow::bail!("holderleg: expected a leg, got {:?}", other.kind()),
    };
    holder_check(bcx, world)?;
    Ok(Box::new(HolderLeg))
}

fn holder_branch_factory(params: &toml::Table, bcx: &BuildCx) -> Result<Box<dyn Layer>> {
    let tag = params
        .get("tag")
        .and_then(|v| v.as_str())
        .ok_or_else(|| anyhow::anyhow!("holderbranch needs 'tag'"))?;
    let eng = bcx.built_branch(tag.to_string())?;
    let world = match eng.as_ref() {
        Engine::InBranch { world, .. } | Engine::OutBranch { world, .. } => *world,
        other => anyhow::bail!("holderbranch: expected a branch, got {:?}", other.kind()),
    };
    holder_check(bcx, world)?;
    Ok(Box::new(HolderLeg))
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
    r.add("bridge", |_, _| b(BridgeDgramStream));
    r.add("wrapstream", |_, _| b(WrapStream));
    r.add("termstream", |_, _| b(TermStream));
    r.add("termdgram", |_, _| b(TermDgram));
    r.add("termany", |_, _| b(TermAny));
    r.add("stagestream", |_, _| b(StageStream));
    r.add("stagedgram", |_, _| b(StageDgram));
    r.add("holderleg", holder_leg_factory);
    r.add("holderbranch", holder_branch_factory);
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
        input: Port::Nothing,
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
fn any_source_to_any_wrap_via_converter_is_rejected() {
    let _g = lock_mu();
    // An Any source chooses its world at runtime, so the whole chain
    // above it must stay Any: a converter to a concrete world is a
    // build error too.
    for (src, conv, term) in [
        ("srcanystream", "convstream", "termstream"),
        ("srcanydgram", "convdgram", "termdgram"),
    ] {
        let e = err(Engine::build_leg(
            &inbound_leg(&[src, "anywrap", conv, term]),
            &reg(),
            bcx,
        ));
        assert!(e.contains(conv), "{e}");
    }
}

// --- build: Any givers must not feed typed takers directly ---------------

#[test]
fn any_wrap_to_typed_terminal_is_rejected() {
    let _g = lock_mu();
    // Any -> typed is allowed only when the typed side matches the
    // world fixed upstream: datagram source vs stream terminal.
    let e = err(Engine::build_leg(
        &inbound_leg(&["srcdgram", "anywrap", "termstream"]),
        &reg(),
        bcx,
    ));
    assert!(e.contains("termstream") && e.contains("Datagram"), "{e}");
}

#[test]
fn any_wrap_to_typed_wrap_is_rejected() {
    let _g = lock_mu();
    // Same mismatch, caught at the typed wrap inside the leg head.
    let e = err(Engine::build_leg(
        &inbound_leg(&["srcdgram", "anywrap", "wrapstream", "termstream"]),
        &reg(),
        bcx,
    ));
    assert!(e.contains("wrapstream") && e.contains("Datagram"), "{e}");
}

#[test]
fn outbound_leg_any_giver_without_converter_is_rejected() {
    let _g = lock_mu();
    // In a dial chain the Any layer would be the last giver before the
    // terminal: dial layers must hand out a single typed port.
    let e = err(Engine::build_leg(
        &outbound_leg(&["termstream", "anywrap", "srcstream"]),
        &reg(),
        bcx,
    ));
    assert!(e.contains("must give a single"), "{e}");
}

#[test]
fn outbound_leg_any_via_converter_builds() {
    let _g = lock_mu();
    Engine::build_leg(
        &outbound_leg(&["termstream", "convstream", "anywrap", "srcstream"]),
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
            &full_chain(&["srcanystream", "anywrap", "termany"], &["dststream"]),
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
            &full_chain(&["srcanydgram", "anywrap", "termany"], &["dstdgram"]),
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

// --- world propagation: Any passthrough preserves the upstream world ---

#[test]
fn stream_passthrough_to_typed_wrap_builds() {
    let _g = lock_mu();
    Engine::build_leg(
        &inbound_leg(&["srcstream", "anywrap", "wrapstream", "termstream"]),
        &reg(),
        bcx,
    )
    .unwrap();
}

#[test]
fn stream_passthrough_to_datagram_terminal_is_rejected() {
    let _g = lock_mu();
    let e = err(Engine::build_leg(
        &inbound_leg(&["srcstream", "anywrap", "termdgram"]),
        &reg(),
        bcx,
    ));
    assert!(e.contains("termdgram") && e.contains("Datagram"), "{e}");
}

#[test]
fn datagram_passthrough_to_stream_terminal_is_rejected() {
    let _g = lock_mu();
    let e = err(Engine::build_leg(
        &inbound_leg(&["srcdgram", "anywrap", "termstream"]),
        &reg(),
        bcx,
    ));
    assert!(e.contains("termstream") && e.contains("Datagram"), "{e}");
}

#[test]
fn stream_passthrough_to_wrong_converter_is_rejected() {
    let _g = lock_mu();
    // ConvDgram takes Any but gives Datagram while the world flowing
    // into it is Stream.
    let e = err(Engine::build_leg(
        &inbound_leg(&["srcstream", "anywrap", "convdgram", "termdgram"]),
        &reg(),
        bcx,
    ));
    assert!(e.contains("convdgram"), "{e}");
}

#[test]
fn branch_stream_passthrough_to_wrong_converter_is_rejected() {
    let _g = lock_mu();
    let e = err(Engine::build_branch(
        &inbound_leg(&["srcstream", "anywrap", "convdgram"]),
        &reg(),
        bcx,
    ));
    assert!(e.contains("convdgram"), "{e}");
}

#[test]
fn datagram_bridge_to_stream_builds() {
    let _g = lock_mu();
    Engine::build_leg(
        &inbound_leg(&["srcdgram", "bridge", "termstream"]),
        &reg(),
        bcx,
    )
    .unwrap();
}

#[test]
fn stream_into_datagram_bridge_is_rejected() {
    let _g = lock_mu();
    let e = err(Engine::build_leg(
        &inbound_leg(&["srcstream", "bridge", "termstream"]),
        &reg(),
        bcx,
    ));
    assert!(e.contains("bridge") && e.contains("Datagram"), "{e}");
}

#[test]
fn any_source_to_typed_wrap_is_rejected() {
    let _g = lock_mu();
    // An Any source picks stream/datagram at runtime, so a concrete
    // Stream -> Stream layer above it is a build error.
    let e = err(Engine::build_leg(
        &inbound_leg(&["srcanystream", "wrapstream", "termstream"]),
        &reg(),
        bcx,
    ));
    assert!(e.contains("wrapstream") && e.contains("Any"), "{e}");
}

// --- world flow: Nothing -> Any feeding Stream -> Stream ----------------

#[test]
fn nothing_to_any_source_alone_keeps_any_world() {
    let _g = lock_mu();
    for src in ["srcanystream", "srcanydgram"] {
        let eng = Engine::build_leg(&inbound_leg(&[src, "termany"]), &reg(), bcx).unwrap();
        assert_eq!(
            eng.world(),
            Some(Port::Any),
            "{src}: Nothing -> Any source without a concrete taker must keep Any world"
        );
    }
}

#[test]
fn nothing_to_any_then_stream_to_stream_is_rejected() {
    let _g = lock_mu();
    // Nothing -> Any picks its world at runtime, so a typed Stream ->
    // Stream layer above it cannot be accepted statically.
    for src in ["srcanystream", "srcanydgram"] {
        let e = err(Engine::build_leg(
            &inbound_leg(&[src, "wrapstream", "termstream"]),
            &reg(),
            bcx,
        ));
        assert!(e.contains("wrapstream") && e.contains("Any"), "{src}: {e}");
    }
}

#[test]
fn nothing_to_any_source_through_any_wrap_to_termany_builds() {
    let _g = lock_mu();
    for src in ["srcanystream", "srcanydgram"] {
        let eng =
            Engine::build_leg(&inbound_leg(&[src, "anywrap", "termany"]), &reg(), bcx).unwrap();
        assert_eq!(eng.world(), Some(Port::Any));
    }
}

#[tokio::test]
async fn stream_passthrough_to_typed_terminal_runs() {
    let _g = lock_mu();
    OUT.lock().unwrap().clear();
    let eng = Arc::new(
        Engine::build_leg(
            &inbound_leg(&["srcstream", "anywrap", "termstream"]),
            &reg(),
            bcx,
        )
        .unwrap(),
    );
    eng.run(Input::None, &Cx::default()).await.unwrap();
    assert_eq!(out(), "hello-stream");
}

#[tokio::test]
async fn datagram_bridge_to_stream_terminal_runs() {
    let _g = lock_mu();
    OUT.lock().unwrap().clear();
    let eng = Arc::new(
        Engine::build_leg(
            &inbound_leg(&["srcdgram", "bridge", "termstream"]),
            &reg(),
            bcx,
        )
        .unwrap(),
    );
    eng.run(Input::None, &Cx::default()).await.unwrap();
    assert_eq!(out(), "hello-dgram");
}

// --- holder layer: sub-engine input world check at build time -----------

fn build_outer(toml: &str) -> Result<Engine> {
    let app = AppConfig::parse(toml).unwrap();
    let mut chains = HashMap::new();
    for c in &app.chains {
        if let Some(tag) = &c.tag {
            chains.insert(tag.to_lowercase(), c.clone());
        }
    }
    let main = app
        .chains
        .iter()
        .find(|c| c.name.eq_ignore_ascii_case("main"))
        .expect("main chain")
        .clone();
    let reg = reg();
    let bcx = |side: Side| BuildCx {
        side,
        chains: chains.clone(),
        reg: reg.clone(),
        input: Port::Nothing,
    };
    Engine::build_leg(&main, &reg, bcx)
}

const LEG_STREAM: &str = r#"
[[chains]]
name = "leg1"
tag = "leg1"
[[chains.inbound.layers]]
type = "srcstream"
[[chains.inbound.layers]]
type = "wrapstream"
[[chains.inbound.layers]]
type = "termstream"
"#;

const LEG_ANY: &str = r#"
[[chains]]
name = "legany"
tag = "legany"
[[chains.inbound.layers]]
type = "srcanystream"
[[chains.inbound.layers]]
type = "anywrap"
[[chains.inbound.layers]]
type = "termany"
"#;

const BRANCH_DGRAM: &str = r#"
[[chains]]
name = "br1"
tag = "br1"
[[chains.inbound.layers]]
type = "srcdgram"
[[chains.inbound.layers]]
type = "convdgram"
"#;

#[test]
fn holder_leg_accepts_matching_input() {
    let _g = lock_mu();
    let toml = format!(
        r#"
[[chains]]
name = "main"
[[chains.inbound.layers]]
type = "srcstream"
[[chains.inbound.layers]]
type = "holderleg"
tag = "leg1"
[[chains.inbound.layers]]
type = "termstream"
{LEG_STREAM}"#
    );
    build_outer(&toml).unwrap();
}

#[test]
fn holder_leg_rejects_mismatching_input() {
    let _g = lock_mu();
    let toml = format!(
        r#"
[[chains]]
name = "main"
[[chains.inbound.layers]]
type = "srcdgram"
[[chains.inbound.layers]]
type = "holderleg"
tag = "leg1"
[[chains.inbound.layers]]
type = "termdgram"
{LEG_STREAM}"#
    );
    let e = match build_outer(&toml) {
        Ok(_) => panic!("expected holder input/world mismatch"),
        Err(e) => format!("{e:#}"),
    };
    assert!(
        e.contains("holderleg") && e.contains("Datagram") && e.contains("Stream"),
        "{e}"
    );
}

#[test]
fn holder_leg_accepts_any_input() {
    let _g = lock_mu();
    let toml = format!(
        r#"
[[chains]]
name = "main"
[[chains.inbound.layers]]
type = "srcanystream"
[[chains.inbound.layers]]
type = "holderleg"
tag = "leg1"
[[chains.inbound.layers]]
type = "termany"
{LEG_STREAM}"#
    );
    build_outer(&toml).unwrap();
}

#[test]
fn holder_leg_any_world_accepts_datagram_input() {
    let _g = lock_mu();
    let toml = format!(
        r#"
[[chains]]
name = "main"
[[chains.inbound.layers]]
type = "srcdgram"
[[chains.inbound.layers]]
type = "holderleg"
tag = "legany"
[[chains.inbound.layers]]
type = "termdgram"
{LEG_ANY}"#
    );
    build_outer(&toml).unwrap();
}

#[test]
fn holder_branch_rejects_mismatching_input() {
    let _g = lock_mu();
    let toml = format!(
        r#"
[[chains]]
name = "main"
[[chains.inbound.layers]]
type = "srcstream"
[[chains.inbound.layers]]
type = "holderbranch"
tag = "br1"
[[chains.inbound.layers]]
type = "termstream"
{BRANCH_DGRAM}"#
    );
    let e = match build_outer(&toml) {
        Ok(_) => panic!("expected holder input/world mismatch"),
        Err(e) => format!("{e:#}"),
    };
    assert!(e.contains("holderbranch"), "{e}");
}

#[test]
fn holder_branch_accepts_matching_input() {
    let _g = lock_mu();
    let toml = format!(
        r#"
[[chains]]
name = "main"
[[chains.inbound.layers]]
type = "srcdgram"
[[chains.inbound.layers]]
type = "holderbranch"
tag = "br1"
[[chains.inbound.layers]]
type = "termdgram"
{BRANCH_DGRAM}"#
    );
    build_outer(&toml).unwrap();
}

#[test]
fn any_source_datagram_into_typed_stream_terminal_is_rejected() {
    let _g = lock_mu();
    // Any source + typed terminal is a build error: the whole chain
    // above an Any source must stay Any.
    let e = err(Engine::build_leg(
        &inbound_leg(&["srcanydgram", "termstream"]),
        &reg(),
        bcx,
    ));
    assert!(e.contains("termstream") && e.contains("Any"), "{e}");
}
