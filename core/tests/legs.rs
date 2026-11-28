use anyhow::Result;
use cray_core::config::{Chain as ChainConf, ChainConfig};
use cray_core::engine::TAG;
use cray_core::*;
use std::sync::Mutex;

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
    fn call<'a>(&'a self, _i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move { Ok(Output::Done) })
    }
}

/// Takes nothing, gives a stream: only valid as the very first layer.
struct TakesNothing;
impl Layer for TakesNothing {
    fn ports(&self) -> Ports {
        Ports {
            takes: Port::Nothing,
            gives: Port::Stream,
        }
    }
    fn call<'a>(&'a self, _i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move { Ok(Output::Consumed) })
    }
}

struct BadTerm;
impl Layer for BadTerm {
    fn ports(&self) -> Ports {
        Ports {
            takes: Port::Nothing,
            gives: Port::Done,
        }
    }
    fn call<'a>(&'a self, _i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move { Ok(Output::Done) })
    }
}

struct Secret;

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

fn b<L: Layer>(l: L) -> Result<Box<dyn Layer>> {
    Ok(Box::new(l))
}

fn reg() -> Registry {
    let mut r = Registry::new();
    r.add("src", |_, _| b(Src));
    r.add("wrap", |_, _| b(Wrap));
    r.add("fakedial", |_, _| b(FakeDial));
    r.add("term", |_, _| b(Term));
    r.add("takesnothing", |_, _| b(TakesNothing));
    r.add("badterm", |_, _| b(BadTerm));
    r.add("needy", |_, _| b(Needy));
    r
}

fn spec(name: &str) -> LayerSpec {
    LayerSpec {
        name: name.to_owned(),
        timeout: None,
        params: toml::Table::new(),
    }
}

fn inbound_leg(layers: &[&str]) -> ChainConf {
    ChainConf {
        name: "leg".to_owned(),
        inbound: Some(ChainConfig {
            layers: layers.iter().map(|n| spec(n)).collect(),
        }),
        outbound: None,
        timeouts: Default::default(),
        tag: None,
    }
}

fn outbound_leg(layers: &[&str]) -> ChainConf {
    ChainConf {
        name: "leg".to_owned(),
        inbound: None,
        outbound: Some(ChainConfig {
            layers: layers.iter().map(|n| spec(n)).collect(),
        }),
        timeouts: Default::default(),
        tag: None,
    }
}

fn err(e: Result<Engine>) -> String {
    match e {
        Ok(_) => panic!("expected a build error"),
        Err(e) => format!("{e:#}"),
    }
}

// --- inbound halves ------------------------------------------------------

#[test]
fn inbound_leg_from_source_builds() {
    let _g = lock_mu();
    Engine::build_leg(&inbound_leg(&["src", "term"]), &reg()).unwrap();
}

#[test]
fn inbound_leg_from_stream_builds() {
    let _g = lock_mu();
    // a leg continuing someone else's stream starts with takes = Stream
    Engine::build_leg(&inbound_leg(&["wrap", "term"]), &reg()).unwrap();
}

#[test]
fn inbound_leg_with_stage_builds() {
    let _g = lock_mu();
    Engine::build_leg(&inbound_leg(&["src", "term", "term"]), &reg()).unwrap();
}

#[test]
fn inbound_leg_without_terminal_is_rejected() {
    let _g = lock_mu();
    let e = err(Engine::build_leg(&inbound_leg(&["src"]), &reg()));
    assert!(e.contains("terminal"), "{e}");
}

#[test]
fn inbound_leg_terminal_must_take_a_stream() {
    let _g = lock_mu();
    let e = err(Engine::build_leg(&inbound_leg(&["src", "badterm"]), &reg()));
    assert!(e.contains("must take a stream"), "{e}");
}

#[test]
fn inbound_leg_bad_link_is_rejected() {
    let _g = lock_mu();
    // takesnothing can only be first; after src it breaks the stream feed
    let e = err(Engine::build_leg(
        &inbound_leg(&["src", "takesnothing", "term"]),
        &reg(),
    ));
    assert!(e.contains("takes"), "{e}");
}

#[test]
fn inbound_leg_stage_must_take_a_stream() {
    let _g = lock_mu();
    let e = err(Engine::build_leg(
        &inbound_leg(&["src", "badterm", "term"]),
        &reg(),
    ));
    assert!(e.contains("stage"), "{e}");
}

#[test]
fn inbound_leg_requires_are_checked() {
    let _g = lock_mu();
    let e = err(Engine::build_leg(&inbound_leg(&["needy", "term"]), &reg()));
    assert!(e.contains("requires") && e.contains("Secret"), "{e}");
}

// --- outbound halves -----------------------------------------------------

#[test]
fn outbound_leg_builds() {
    let _g = lock_mu();
    Engine::build_leg(&outbound_leg(&["fakedial", "term"]), &reg()).unwrap();
}

#[test]
fn outbound_leg_without_terminal_is_rejected() {
    let _g = lock_mu();
    let e = err(Engine::build_leg(&outbound_leg(&["fakedial"]), &reg()));
    assert!(e.contains("terminal"), "{e}");
}

#[test]
fn outbound_leg_protos_must_be_contiguous() {
    let _g = lock_mu();
    let e = err(Engine::build_leg(
        &outbound_leg(&["term", "fakedial"]),
        &reg(),
    ));
    assert!(e.contains("contiguous"), "{e}");
}

#[test]
fn outbound_leg_bad_link_is_rejected() {
    let _g = lock_mu();
    let e = err(Engine::build_leg(
        &outbound_leg(&["wrap", "fakedial", "term"]),
        &reg(),
    ));
    assert!(e.contains("takes"), "{e}");
}

// --- halves through build_chains -----------------------------------------

fn main_conf() -> ChainConf {
    ChainConf {
        name: "main".to_owned(),
        inbound: Some(ChainConfig {
            layers: vec![spec("src"), spec("term")],
        }),
        outbound: Some(ChainConfig {
            layers: vec![spec("fakedial")],
        }),
        timeouts: Default::default(),
        tag: None,
    }
}

#[test]
fn tagged_inbound_half_lands_in_tag_map() {
    let _g = lock_mu();
    let mut leg = inbound_leg(&["src", "term"]);
    leg.name = "worker".to_owned();
    leg.tag = Some("half-in".to_owned());
    let cfg = AppConfig {
        chains: vec![main_conf(), leg],
    };
    build_chains(&cfg, &reg()).unwrap();
    assert!(TAG.contains_key("half-in"));
}

#[test]
fn tagged_outbound_half_lands_in_tag_map() {
    let _g = lock_mu();
    let mut leg = outbound_leg(&["fakedial", "term"]);
    leg.name = "worker".to_owned();
    leg.tag = Some("half-out".to_owned());
    let cfg = AppConfig {
        chains: vec![main_conf(), leg],
    };
    build_chains(&cfg, &reg()).unwrap();
    assert!(TAG.contains_key("half-out"));
}
