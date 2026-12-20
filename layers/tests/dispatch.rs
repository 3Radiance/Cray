use anyhow::Result;
use cray_core::*;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt, duplex};

static TEST_MU: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
static BG_HIT: Mutex<Vec<String>> = Mutex::new(Vec::new());

fn lock_mu() -> tokio::sync::MutexGuard<'static, ()> {
    TEST_MU.blocking_lock()
}

async fn lock_mu_async() -> tokio::sync::MutexGuard<'static, ()> {
    TEST_MU.lock().await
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

struct BgTerm(&'static str);
impl Layer for BgTerm {
    fn ports(&self) -> Ports {
        Ports::TERMINAL
    }
    fn call<'a>(&'a self, i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let mut s = i.stream()?;
            let mut buf = Vec::new();
            let _ = s.read_to_end(&mut buf).await;
            BG_HIT
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(self.0.to_owned());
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
            let (a, mut b) = duplex(64);
            b.write_all(b"dialed").await?;
            b.shutdown().await?;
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
    r.add("term", |_, _| b(Term));
    r.add("bgterm", |_, _| b(BgTerm("bg-ran")));
    r.add("bgterm1", |_, _| b(BgTerm("w1-ran")));
    r.add("bgterm2", |_, _| b(BgTerm("w2-ran")));
    r.add("fakedial", |_, _| b(FakeDial));
    r.add("dispatch", cray_layers::dispatch::build);
    r
}

fn nested_ok() -> String {
    r#"
[[chains]]
name = "main"
[[chains.inbound.layers]]
type = "src"
[[chains.inbound.layers]]
type = "dispatch"
tags = ["first"]
[[chains.inbound.layers]]
type = "term"
[[chains.outbound.layers]]
type = "fakedial"

# half-leg: dispatch inside it points at "second", declared below
[[chains]]
name = "middle"
tag = "first"
[[chains.inbound.layers]]
type = "src"
[[chains.inbound.layers]]
type = "dispatch"
tags = ["second"]
[[chains.inbound.layers]]
type = "term"

[[chains]]
name = "last"
tag = "second"
[[chains.inbound.layers]]
type = "src"
[[chains.inbound.layers]]
type = "bgterm"
[[chains.outbound.layers]]
type = "fakedial"
"#
    .to_owned()
}

#[test]
fn nested_dispatch_forward_reference_builds() {
    let _g = lock_mu();
    // "first" is declared before "second" in the config, and it is an
    // inbound leg, not a full chain: dispatch accepts any chain kind, and
    // the forward reference resolves because all tagged confs are collected
    // into the tag map before main is built.
    let cfg = AppConfig::parse(&nested_ok()).unwrap();
    build_chains(&cfg, &reg()).unwrap();
}

#[tokio::test]
async fn nested_dispatch_leg_runs_end_to_end() {
    let _g = lock_mu_async().await;
    BG_HIT.lock().unwrap_or_else(|e| e.into_inner()).clear();
    let cfg = AppConfig::parse(&nested_ok()).unwrap();
    let main: Arc<Engine> = build_chains(&cfg, &reg()).unwrap();
    main.run(Input::None, &Cx::default()).await.unwrap();
    for _ in 0..200 {
        if BG_HIT
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(&"bg-ran".to_owned())
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("nested leg chain never ran");
}

fn bg_ok() -> String {
    r#"
[[chains]]
name = "main"
[[chains.inbound.layers]]
type = "src"
[[chains.inbound.layers]]
type = "dispatch"
tags = ["bg"]
[[chains.inbound.layers]]
type = "term"
[[chains.outbound.layers]]
type = "fakedial"

[[chains]]
name = "worker"
tag = "bg"
[[chains.inbound.layers]]
type = "src"
[[chains.inbound.layers]]
type = "bgterm"
[[chains.outbound.layers]]
type = "fakedial"
"#
    .to_owned()
}

fn build_err(cfg: &AppConfig, reg: &Registry) -> String {
    match build_chains(cfg, reg) {
        Ok(_) => panic!("expected a build error"),
        Err(e) => format!("{e:#}"),
    }
}

#[test]
fn dispatch_unknown_tag_is_rejected_at_build() {
    let _g = lock_mu();
    let toml = r#"
[[chains]]
name = "main"
[[chains.inbound.layers]]
type = "src"
[[chains.inbound.layers]]
type = "dispatch"
tags = ["nope"]
[[chains.inbound.layers]]
type = "term"
[[chains.outbound.layers]]
type = "fakedial"
"#;
    let cfg = AppConfig::parse(toml).unwrap();
    let e = build_err(&cfg, &reg());
    assert!(e.contains("not found"), "{e}");
}

#[test]
fn dispatch_only_inbound() {
    let _g = lock_mu();
    // dispatch in outbound must fail with side check
    let toml = r#"
[[chains]]
name = "main"
[[chains.inbound.layers]]
type = "src"
[[chains.inbound.layers]]
type = "term"
[[chains.outbound.layers]]
type = "fakedial"
[[chains.outbound.layers]]
type = "dispatch"
tags = ["bg"]
"#;
    let cfg = AppConfig::parse(toml).unwrap();
    // outbound dispatch is rejected by the layer itself (side check),
    // surfaced as layer 'dispatch' error
    let e = build_err(&cfg, &reg());
    assert!(e.contains("Dispatch only in inbound"), "{e}");
}

#[tokio::test]
async fn dispatch_tag_lookup_is_case_insensitive() {
    let _g = lock_mu_async().await;
    BG_HIT.lock().unwrap_or_else(|e| e.into_inner()).clear();
    // bg chain tagged "bG", main refers as "BG" — must resolve and run.
    let toml = r#"
[[chains]]
name = "MAIN"
[[chains.inbound.layers]]
type = "src"
[[chains.inbound.layers]]
type = "dispatch"
tags = ["BG"]
[[chains.inbound.layers]]
type = "term"
[[chains.outbound.layers]]
type = "fakedial"

[[chains]]
name = "worker"
tag = "bG"
[[chains.inbound.layers]]
type = "src"
[[chains.inbound.layers]]
type = "bgterm"
[[chains.outbound.layers]]
type = "fakedial"
"#;
    let cfg = AppConfig::parse(toml).unwrap();
    let main: Arc<Engine> = build_chains(&cfg, &reg()).unwrap();
    main.run(Input::None, &Cx::default()).await.unwrap();
    for _ in 0..200 {
        if BG_HIT
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(&"bg-ran".to_owned())
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("bg chain never ran: mixed-case tag lookup failed");
}

#[tokio::test]
async fn dispatch_spawns_tagged_chain() {
    let _g = lock_mu_async().await;
    BG_HIT.lock().unwrap_or_else(|e| e.into_inner()).clear();
    let cfg = AppConfig::parse(&bg_ok()).unwrap();
    let main: Arc<Engine> = build_chains(&cfg, &reg()).unwrap();
    main.run(Input::None, &Cx::default()).await.unwrap();
    for _ in 0..200 {
        if BG_HIT
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(&"bg-ran".to_owned())
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("bg chain never ran");
}

#[tokio::test]
async fn dispatch_spawns_several_tagged_chains() {
    let _g = lock_mu_async().await;
    BG_HIT.lock().unwrap_or_else(|e| e.into_inner()).clear();
    let toml = r#"
[[chains]]
name = "main"
[[chains.inbound.layers]]
type = "src"
[[chains.inbound.layers]]
type = "dispatch"
tags = ["w1", "w2"]
[[chains.inbound.layers]]
type = "term"
[[chains.outbound.layers]]
type = "fakedial"

[[chains]]
name = "worker1"
tag = "w1"
[[chains.inbound.layers]]
type = "src"
[[chains.inbound.layers]]
type = "bgterm1"
[[chains.outbound.layers]]
type = "fakedial"

[[chains]]
name = "worker2"
tag = "w2"
[[chains.inbound.layers]]
type = "src"
[[chains.inbound.layers]]
type = "bgterm2"
[[chains.outbound.layers]]
type = "fakedial"
"#;
    let cfg = AppConfig::parse(toml).unwrap();
    let main: Arc<Engine> = build_chains(&cfg, &reg()).unwrap();
    main.run(Input::None, &Cx::default()).await.unwrap();
    for _ in 0..200 {
        let done = BG_HIT
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(&"w1-ran".to_owned())
            && BG_HIT
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .contains(&"w2-ran".to_owned());
        if done {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("both chains must run, got {:?}", BG_HIT.lock().unwrap());
}
