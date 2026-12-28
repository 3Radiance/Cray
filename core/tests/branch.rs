//! Tests for `Engine::build_branch` (socket in, socket out, no protos).
//!
//! Branch contract: the chain takes Nothing, a Stream or a Datagram,
//! links singular ports only, and must return a single Stream/Datagram.

use anyhow::Result;
use cray_core::config::Chain as ChainConf;
use cray_core::*;
use std::future::poll_fn;
use std::pin::Pin;
use std::sync::Mutex;
use tokio::io::{AsyncReadExt, AsyncWriteExt, duplex};

static TEST_MU: Mutex<()> = Mutex::new(());

fn lock_mu() -> std::sync::MutexGuard<'static, ()> {
    TEST_MU.lock().unwrap_or_else(|e| e.into_inner())
}

struct Src;
impl Layer for Src {
    fn ports(&self) -> Ports {
        Ports::LISTENER
    }
    fn call<'a>(&'a self, _i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move { Ok(Output::Consumed) })
    }
}

struct Wrap;
impl Layer for Wrap {
    fn ports(&self) -> Ports {
        Ports::WRAP
    }
    fn call<'a>(&'a self, i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move { Ok(Output::Stream(i.stream()?)) })
    }
}

struct FakeDial;
impl Layer for FakeDial {
    fn ports(&self) -> Ports {
        Ports::SOURCE
    }
    fn call<'a>(&'a self, _i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move { Ok(Output::Consumed) })
    }
}

struct Term;
impl Layer for Term {
    fn ports(&self) -> Ports {
        Ports::TERMINAL
    }
    fn call<'a>(&'a self, i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let _ = i.stream()?;
            Ok(Output::Done)
        })
    }
}

struct DgramDial;
impl Layer for DgramDial {
    fn ports(&self) -> Ports {
        Ports::SOURCE_DGRAM
    }
    fn call<'a>(&'a self, _i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let (a, mut b) = DatagramDuplex::new(8);
            tokio::spawn(async move {
                let _ = poll_fn(|cx| Pin::new(&mut b).poll_send(cx, b"dgram-reply")).await;
            });
            Ok(Output::Datagram(Box::pin(a)))
        })
    }
}

struct Secret;

struct PutSecret;
impl Layer for PutSecret {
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

struct CheckSecret;
impl Layer for CheckSecret {
    fn ports(&self) -> Ports {
        Ports::WRAP
    }
    fn requires(&self) -> Vec<Key> {
        vec![key::<Secret>()]
    }
    fn call<'a>(&'a self, i: Input, cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            if cx.get::<Secret>().is_none() {
                anyhow::bail!("Secret missing in Cx");
            }
            Ok(Output::Stream(i.stream()?))
        })
    }
}

struct Needy;
impl Layer for Needy {
    fn ports(&self) -> Ports {
        Ports::WRAP
    }
    fn requires(&self) -> Vec<Key> {
        vec![key::<Secret>()]
    }
    fn call<'a>(&'a self, i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move { Ok(Output::Stream(i.stream()?)) })
    }
}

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
                Input::None => anyhow::bail!("anywrap: no input"),
            }
        })
    }
}

static LAZY_LOG: Mutex<Vec<String>> = Mutex::new(Vec::new());

struct LazyWrapLog;
impl Layer for LazyWrapLog {
    fn ports(&self) -> Ports {
        Ports::WRAP
    }
    fn call<'a>(&'a self, i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            LAZY_LOG.lock().unwrap().push("wrap".to_string());
            Ok(Output::Stream(i.stream()?))
        })
    }
}

struct LazyDropOwn;
impl Layer for LazyDropOwn {
    fn ports(&self) -> Ports {
        Ports::WRAP
    }
    fn call<'a>(&'a self, i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            LAZY_LOG.lock().unwrap().push("drop".to_string());
            drop(i);
            let (a, mut b) = duplex(64);
            tokio::spawn(async move {
                let _ = b.write_all(b"own-branch").await;
                let _ = b.shutdown().await;
            });
            Ok(Output::Stream(Box::pin(a)))
        })
    }
}

fn b<L: Layer>(l: L) -> Result<Box<dyn Layer>> {
    Ok(Box::new(l))
}

fn reg() -> Registry {
    let mut r = Registry::new();
    r.add("src", |_, _| b(Src));
    r.add("wrap", |_, _| b(Wrap));
    r.add("fakedial", |_, _| b(FakeDial));
    r.add("term", |_, _| b(Term));
    r.add("dgramdial", |_, _| b(DgramDial));
    r.add("needy", |_, _| b(Needy));
    r.add("putsecret", |_, _| b(PutSecret));
    r.add("checksecret", |_, _| b(CheckSecret));
    r.add("anywrap", |_, _| b(AnyWrap));
    r.add("lazywrap", |_, _| b(LazyWrapLog));
    r.add("lazydrop", |_, _| b(LazyDropOwn));
    r
}

fn layers_toml(kind: &str, layers: &[&str]) -> String {
    let mut s = String::new();
    for name in layers {
        s.push_str(&format!("[[chains.{kind}.layers]]\ntype = \"{name}\"\n"));
    }
    s
}

fn inbound_branch(layers: &[&str]) -> ChainConf {
    let toml = format!(
        "[[chains]]\nname = \"branch\"\n{}",
        layers_toml("inbound", layers)
    );
    AppConfig::parse(&toml)
        .unwrap()
        .chains
        .into_iter()
        .next()
        .unwrap()
}

fn outbound_branch(layers: &[&str]) -> ChainConf {
    let toml = format!(
        "[[chains]]\nname = \"branch\"\n{}",
        layers_toml("outbound", layers)
    );
    AppConfig::parse(&toml)
        .unwrap()
        .chains
        .into_iter()
        .next()
        .unwrap()
}

fn err(e: Result<Engine>) -> String {
    match e {
        Ok(_) => panic!("expected a build error"),
        Err(e) => format!("{e:#}"),
    }
}

fn bcx(side: Side) -> BuildCx {
    BuildCx {
        side,
        chains: Default::default(),
        reg: Default::default(),
        input: Port::Nothing,
    }
}

fn dummy_stream() -> Input {
    let (a, _b) = duplex(64);
    Input::Stream(Box::pin(a))
}

fn stream_with(payload: &'static [u8]) -> Input {
    let (a, mut b) = duplex(64);
    tokio::spawn(async move {
        let _ = b.write_all(payload).await;
        let _ = b.shutdown().await;
    });
    Input::Stream(Box::pin(a))
}

fn dgram_with(payload: &'static [u8]) -> Input {
    let (a, mut b) = DatagramDuplex::new(8);
    tokio::spawn(async move {
        let _ = b.send(payload).await;
    });
    Input::Datagram(Box::pin(a))
}

#[test]
fn branch_inbound_pipe_builds() {
    let _g = lock_mu();
    let eng = Engine::build_branch(&inbound_branch(&["wrap"]), &reg(), bcx).unwrap();
    assert!(matches!(eng, Engine::InBranch { .. }));
}

#[test]
fn branch_outbound_pipe_builds() {
    let _g = lock_mu();
    let eng = Engine::build_branch(&outbound_branch(&["wrap", "fakedial"]), &reg(), bcx).unwrap();
    assert!(matches!(eng, Engine::OutBranch { .. }));
}

#[test]
fn branch_outbound_datagram_pipe_builds() {
    let _g = lock_mu();
    let eng = Engine::build_branch(&outbound_branch(&["dgramdial"]), &reg(), bcx).unwrap();
    assert!(matches!(eng, Engine::OutBranch { .. }));
}

#[test]
fn branch_routed_from_build_entry() {
    let _g = lock_mu();
    // one-sided chain without protos routes to Branch through build
    let eng = Engine::build(&inbound_branch(&["wrap"]), &reg(), bcx).unwrap();
    assert!(matches!(eng, Engine::InBranch { .. }));
}

#[test]
fn branch_lone_listener_is_rejected() {
    let _g = lock_mu();
    // a bare listener gives Streams, not a socket
    let e = err(Engine::build_branch(&inbound_branch(&["src"]), &reg(), bcx));
    assert!(e.contains("last layer 'src' must be a passthrough"), "{e}");
}

#[test]
fn branch_outbound_source_builds() {
    let _g = lock_mu();
    let eng = Engine::build_branch(&outbound_branch(&["fakedial"]), &reg(), bcx).unwrap();
    assert!(matches!(eng, Engine::OutBranch { .. }));
}

#[test]
fn branch_bad_link_is_rejected() {
    let _g = lock_mu();
    // listener gives Streams (plural), wrap takes a single Stream
    let e = err(Engine::build_branch(
        &inbound_branch(&["src", "wrap"]),
        &reg(),
        bcx,
    ));
    assert!(e.contains("gives"), "{e}");
}

#[test]
fn branch_with_protos_is_rejected() {
    let _g = lock_mu();
    // Done-giving layers belong to legs, not branches
    let e = err(Engine::build_branch(
        &inbound_branch(&["wrap", "term"]),
        &reg(),
        bcx,
    ));
    assert!(e.contains("must not define protocol layers"), "{e}");
}

#[test]
fn branch_requires_are_reported_not_rejected() {
    let _g = lock_mu();
    // needy takes a Stream (fine as first layer) but requires Secret,
    // which no branch layer provides: the branch now builds and reports
    // the unsatisfied key in its `requires` instead of failing the build.
    let eng = Engine::build_branch(&inbound_branch(&["needy"]), &reg(), bcx).unwrap();
    match eng {
        Engine::InBranch {
            requires, provided, ..
        } => {
            assert_eq!(requires, vec![key::<Secret>()]);
            assert!(provided.is_empty(), "{provided:?}");
        }
        other => panic!("expected InBranch, got {:?}", other.kind()),
    }
}

#[test]
fn branch_requires_satisfied_earlier_are_not_reported() {
    let _g = lock_mu();
    let eng = Engine::build_branch(&inbound_branch(&["putsecret", "needy"]), &reg(), bcx).unwrap();
    match eng {
        Engine::InBranch {
            requires, provided, ..
        } => {
            assert!(requires.is_empty(), "{requires:?}");
            assert_eq!(provided, vec![key::<Secret>()]);
        }
        other => panic!("expected InBranch, got {:?}", other.kind()),
    }
}

#[test]
fn branch_later_provider_nets_earlier_need() {
    let _g = lock_mu();
    // Branch semantics are order-insensitive netting: a provider anywhere
    // in the branch removes the key from `requires`, and everything put
    // lands in `provided` (Cx never deletes).
    let eng = Engine::build_branch(&inbound_branch(&["needy", "putsecret"]), &reg(), bcx).unwrap();
    match eng {
        Engine::InBranch {
            requires, provided, ..
        } => {
            assert!(requires.is_empty(), "{requires:?}");
            assert_eq!(provided, vec![key::<Secret>()]);
        }
        other => panic!("expected InBranch, got {:?}", other.kind()),
    }
}

#[tokio::test]
async fn branch_apply_runs_stream_pipeline() {
    let eng = {
        let _g = lock_mu();
        Engine::build_branch(&inbound_branch(&["wrap"]), &reg(), bcx).unwrap()
    };
    let out = eng.apply(&mut Cx::default(), dummy_stream()).await.unwrap();
    assert!(
        matches!(out, Input::Stream(_)),
        "wrap must pass the stream through"
    );
}

#[tokio::test]
async fn branch_cx_put_survives_apply_in() {
    let _g = lock_mu();
    let eng = Engine::build_branch(&inbound_branch(&["putsecret", "wrap"]), &reg(), bcx).unwrap();
    assert!(matches!(eng, Engine::InBranch { .. }));

    let mut cx = Cx::default();
    let out = eng.apply_in(&mut cx, dummy_stream()).await.unwrap();
    assert!(matches!(out, Input::Stream(_)));
    assert!(
        cx.get::<Secret>().is_some(),
        "value put inside the branch must survive in the caller's Cx"
    );
}

#[tokio::test]
async fn branch_cx_visible_to_later_layers() {
    let _g = lock_mu();
    let eng =
        Engine::build_branch(&inbound_branch(&["putsecret", "checksecret"]), &reg(), bcx).unwrap();

    let mut cx = Cx::default();
    eng.apply(&mut cx, dummy_stream())
        .await
        .expect("later layer must see the earlier put");
}

#[tokio::test]
async fn branch_cx_put_survives_apply_out() {
    let _g = lock_mu();
    let eng = Engine::build_branch(&outbound_branch(&["putsecret"]), &reg(), bcx).unwrap();
    assert!(matches!(eng, Engine::OutBranch { .. }));

    let mut cx = Cx::default();
    eng.apply_out(&mut cx, dummy_stream()).await.unwrap();
    assert!(cx.get::<Secret>().is_some());
}

#[tokio::test]
async fn branch_apply_in_on_outbound_bails() {
    let _g = lock_mu();
    let eng = Engine::build_branch(&outbound_branch(&["wrap"]), &reg(), bcx).unwrap();

    let mut cx = Cx::default();
    match eng.apply_in(&mut cx, dummy_stream()).await {
        Ok(_) => panic!("apply_in on outbound branch must bail"),
        Err(e) => assert!(format!("{e:#}").contains("apply_in"), "{e:#}"),
    }
}

#[tokio::test]
async fn branch_apply_out_on_inbound_bails() {
    let _g = lock_mu();
    let eng = Engine::build_branch(&inbound_branch(&["wrap"]), &reg(), bcx).unwrap();

    let mut cx = Cx::default();
    match eng.apply_out(&mut cx, dummy_stream()).await {
        Ok(_) => panic!("apply_out on inbound branch must bail"),
        Err(e) => assert!(format!("{e:#}").contains("apply_out"), "{e:#}"),
    }
}

// --- lazy outbound branch --------------------------------------------------

#[tokio::test]
async fn lazy_outbound_branch_any_wrap_stream_uses_input_world() {
    let _g = lock_mu();
    let eng = Engine::build_branch(&outbound_branch(&["anywrap", "anywrap"]), &reg(), bcx).unwrap();
    let out = eng
        .apply(&mut Cx::default(), stream_with(b"branch-stream"))
        .await
        .expect("Any branch uses the concrete input stream as its world");
    let mut s = out.stream().expect("stream input");
    let mut resp = Vec::new();
    s.read_to_end(&mut resp).await.expect("read payload");
    assert_eq!(resp, b"branch-stream");
}

#[tokio::test]
async fn lazy_outbound_branch_any_wrap_datagram_uses_input_world() {
    let _g = lock_mu();
    let eng = Engine::build_branch(&outbound_branch(&["anywrap", "anywrap"]), &reg(), bcx).unwrap();
    let out = eng
        .apply_out(&mut Cx::default(), dgram_with(b"branch-dgram"))
        .await
        .expect("Any branch uses the concrete input datagram as its world");
    let mut d = out.datagram().expect("datagram input");
    let mut buf = [0u8; 64];
    let n = d.recv(&mut buf).await.expect("recv payload");
    assert_eq!(&buf[..n], b"branch-dgram");
}

#[tokio::test]
async fn lazy_outbound_branch_drop_never_polls_lower_layer() {
    let _g = lock_mu();
    LAZY_LOG.lock().unwrap().clear();
    // Config is top-down: the dropping layer sits above the wrapping one.
    let eng =
        Engine::build_branch(&outbound_branch(&["lazydrop", "lazywrap"]), &reg(), bcx).unwrap();
    let out = eng
        .apply_out(&mut Cx::default(), dummy_stream())
        .await
        .expect("branch");
    let mut s = out.stream().expect("stream input");
    let mut resp = Vec::new();
    s.read_to_end(&mut resp).await.expect("read payload");
    assert_eq!(resp, b"own-branch");
    assert_eq!(
        LAZY_LOG.lock().unwrap_or_else(|e| e.into_inner()).clone(),
        vec!["drop".to_string()],
        "higher branch layer dropped the lazy lower chain unpolled"
    );
}
