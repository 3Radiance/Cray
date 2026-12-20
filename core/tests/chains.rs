use anyhow::Result;
use cray_core::*;
use std::sync::Mutex;
use tokio::io::{AsyncReadExt, AsyncWriteExt, duplex};

static TEST_MU: Mutex<()> = Mutex::new(());

fn lock_mu() -> std::sync::MutexGuard<'static, ()> {
    TEST_MU.lock().unwrap_or_else(|e| e.into_inner())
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
            s.read_to_end(&mut buf).await?;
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

static PROBED_TAGS: Mutex<Vec<String>> = Mutex::new(Vec::new());

/// WRAP probe: records which chain tags are registered at build time.
struct TagProbe;
impl Layer for TagProbe {
    fn ports(&self) -> Ports {
        Ports::WRAP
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
    r.add("term", |_, _| b(Term));
    r.add("fakedial", |_, _| b(FakeDial));
    r.add("tagprobe", |_, bcx| {
        PROBED_TAGS
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .extend(bcx.chains.iter().map(|(tag, _conf)| tag.clone()));
        b(TagProbe)
    });
    r
}

fn build_err(toml_cfg: &AppConfig, reg: &Registry) -> String {
    match build_chains(toml_cfg, reg) {
        Ok(_) => panic!("expected a build error"),
        Err(e) => format!("{e:#}"),
    }
}

fn chains_toml(main_name: &str) -> String {
    format!(
        r#"
[[chains]]
name = "{main_name}"
[[chains.inbound.layers]]
type = "src"
[[chains.inbound.layers]]
type = "term"
[[chains.outbound.layers]]
type = "fakedial"
[[chains.outbound.layers]]
type = "term"
"#
    )
}

#[test]
fn main_found_case_insensitive() {
    let _g = lock_mu();
    for name in ["main", "MAIN", "MaIn", "Main"] {
        let cfg = AppConfig::parse(&chains_toml(name)).unwrap();
        let eng = build_chains(&cfg, &reg());
        assert!(eng.is_ok(), "name={name}");
    }
}

#[test]
fn missing_main_is_rejected() {
    let _g = lock_mu();
    let toml = r#"
[[chains]]
name = "bg"
tag = "bg"
[[chains.inbound.layers]]
type = "src"
[[chains.inbound.layers]]
type = "term"
[[chains.outbound.layers]]
type = "fakedial"
"#;
    let cfg = AppConfig::parse(toml).unwrap();
    let e = build_err(&cfg, &reg());
    assert!(e.contains("no chain named 'main'"), "{e}");
}

#[test]
fn main_with_tag_is_rejected() {
    let _g = lock_mu();
    let toml = r#"
[[chains]]
name = "main"
tag = "m"
[[chains.inbound.layers]]
type = "src"
[[chains.inbound.layers]]
type = "term"
[[chains.outbound.layers]]
type = "fakedial"
"#;
    let cfg = AppConfig::parse(toml).unwrap();
    let e = build_err(&cfg, &reg());
    assert!(e.contains("must not have a tag"), "{e}");
}

#[test]
fn tagged_chains_land_in_tag_map_lowercased() {
    let _g = lock_mu();
    PROBED_TAGS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clear();
    let toml = r#"
[[chains]]
name = "main"
[[chains.inbound.layers]]
type = "src"
[[chains.inbound.layers]]
type = "tagprobe"
[[chains.inbound.layers]]
type = "term"
[[chains.outbound.layers]]
type = "fakedial"
[[chains.outbound.layers]]
type = "term"

[[chains]]
name = "bg"
tag = "Bg-Service"
[[chains.inbound.layers]]
type = "src"
[[chains.inbound.layers]]
type = "term"
[[chains.outbound.layers]]
type = "fakedial"
[[chains.outbound.layers]]
type = "term"
"#;
    let cfg = AppConfig::parse(toml).unwrap();
    build_chains(&cfg, &reg()).unwrap();
    let probed = PROBED_TAGS.lock().unwrap_or_else(|e| e.into_inner());
    assert!(probed.contains(&"bg-service".to_owned()), "{probed:?}");
    // original case must not be there — lookup is lowercased
    assert!(!probed.contains(&"Bg-Service".to_owned()));
}

#[test]
fn duplicate_tag_is_rejected_case_insensitive() {
    let _g = lock_mu();
    let toml = r#"
[[chains]]
name = "main"
[[chains.inbound.layers]]
type = "src"
[[chains.inbound.layers]]
type = "term"
[[chains.outbound.layers]]
type = "fakedial"

[[chains]]
name = "a"
tag = "Bg"
[[chains.inbound.layers]]
type = "src"
[[chains.inbound.layers]]
type = "term"
[[chains.outbound.layers]]
type = "fakedial"

[[chains]]
name = "b"
tag = "bg"
[[chains.inbound.layers]]
type = "src"
[[chains.inbound.layers]]
type = "term"
[[chains.outbound.layers]]
type = "fakedial"
"#;
    let cfg = AppConfig::parse(toml).unwrap();
    let e = build_err(&cfg, &reg());
    assert!(e.contains("duplicate tag"), "{e}");
}

#[test]
fn untagged_non_main_is_rejected() {
    let _g = lock_mu();
    let toml = r#"
[[chains]]
name = "main"
[[chains.inbound.layers]]
type = "src"
[[chains.inbound.layers]]
type = "term"
[[chains.outbound.layers]]
type = "fakedial"

[[chains]]
name = "extra"
[[chains.inbound.layers]]
type = "src"
[[chains.inbound.layers]]
type = "term"
[[chains.outbound.layers]]
type = "fakedial"
"#;
    let cfg = AppConfig::parse(toml).unwrap();
    let e = build_err(&cfg, &reg());
    assert!(e.contains("need tag") && e.contains("extra"), "{e}");
}

#[test]
fn successive_builds_do_not_share_tag_state() {
    let _g = lock_mu();
    let with_tag = r#"
[[chains]]
name = "main"
[[chains.inbound.layers]]
type = "src"
[[chains.inbound.layers]]
type = "tagprobe"
[[chains.inbound.layers]]
type = "term"
[[chains.outbound.layers]]
type = "fakedial"
[[chains.outbound.layers]]
type = "term"

[[chains]]
name = "bg"
tag = "stale"
[[chains.inbound.layers]]
type = "src"
[[chains.inbound.layers]]
type = "term"
[[chains.outbound.layers]]
type = "fakedial"
[[chains.outbound.layers]]
type = "term"
"#;
    let cfg = AppConfig::parse(with_tag).unwrap();
    build_chains(&cfg, &reg()).unwrap();
    assert!(
        PROBED_TAGS
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(&"stale".to_owned())
    );

    // next build has only main: it must succeed on a fresh tag map,
    // with no stale entries leaking in from the previous build.
    let cfg2 = AppConfig::parse(&chains_toml("main")).unwrap();
    build_chains(&cfg2, &reg()).unwrap();
}
