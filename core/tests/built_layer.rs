//! `BuildCx::built_layer`: a layer factory building another layer by
//! name from the registry, params passed through, caller's `BuildCx`
//! (side / chains / registry) inherited by the built layer's factory.

use anyhow::{Result, anyhow};
use cray_core::config::Chain as ChainConf;
use cray_core::*;
use std::collections::HashMap;
use std::sync::Mutex;

static LOCK: Mutex<()> = Mutex::new(());
static SEEN: Mutex<Vec<String>> = Mutex::new(Vec::new());

fn lock() -> std::sync::MutexGuard<'static, ()> {
    LOCK.lock().unwrap_or_else(|e| e.into_inner())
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

fn probe_factory(params: &toml::Table, bcx: &BuildCx) -> Result<Box<dyn Layer>> {
    let answer = params
        .get("answer")
        .and_then(|v| v.as_integer())
        .unwrap_or(-1);
    let mut tags: Vec<String> = bcx.chains.keys().cloned().collect();
    tags.sort();
    SEEN.lock().unwrap().push(format!(
        "side={:?} answer={answer} chains={tags:?}",
        bcx.side
    ));
    Ok(Box::new(Wrap))
}

fn boom_factory(_params: &toml::Table, _bcx: &BuildCx) -> Result<Box<dyn Layer>> {
    Err(anyhow!("kaboom"))
}

fn reg() -> Registry {
    let mut r = Registry::new();
    r.add("probe", probe_factory);
    r.add("boom", boom_factory);
    r
}

fn bcx_with_chains(side: Side) -> BuildCx {
    let parsed = AppConfig::parse("[[chains]]\nname = \"bg\"\ntag = \"bg\"\n").unwrap();
    let chains: HashMap<String, ChainConf> = parsed
        .chains
        .into_iter()
        .map(|c| (c.tag.clone().unwrap().to_lowercase(), c))
        .collect();
    BuildCx {
        side,
        chains,
        reg: reg(),
        input: Port::Nothing,
    }
}

fn err_text(e: anyhow::Error) -> String {
    format!("{e:#}")
}

#[test]
fn built_layer_unknown_layer_is_named() {
    let _g = lock();
    let bcx = bcx_with_chains(Side::Inbound);
    let e = match bcx.built_layer("nope", &toml::Table::new()) {
        Ok(_) => panic!("unknown layer must fail"),
        Err(e) => err_text(e),
    };
    assert!(e.contains("unknown layer 'nope'"), "{e}");
}

#[test]
fn built_layer_passes_params_and_inherits_caller_bcx() {
    let _g = lock();
    let mut params = toml::Table::new();
    params.insert("answer".to_string(), toml::Value::Integer(42));

    for (side, want) in [
        (Side::Outbound, "side=Outbound answer=42 chains=[\"bg\"]"),
        (Side::Inbound, "side=Inbound answer=42 chains=[\"bg\"]"),
    ] {
        SEEN.lock().unwrap().clear();
        let bcx = bcx_with_chains(side);
        let layer = bcx.built_layer("probe", &params).unwrap();
        assert_eq!(layer.ports(), Ports::WRAP);
        let seen = SEEN.lock().unwrap().clone();
        assert_eq!(seen, vec![want.to_string()]);
    }
}

#[test]
fn built_layer_wraps_factory_error_with_name() {
    let _g = lock();
    let bcx = bcx_with_chains(Side::Inbound);
    let e = match bcx.built_layer("boom", &toml::Table::new()) {
        Ok(_) => panic!("factory error must propagate"),
        Err(e) => err_text(e),
    };
    assert!(e.contains("layer 'boom': kaboom"), "{e}");
}
