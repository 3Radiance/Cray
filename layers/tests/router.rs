use anyhow::Result;
use cray_core::config::{Chain as ChainConf, ChainConfig};
use cray_core::*;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt, duplex};

static TEST_MU: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
static LEG_LOG: Mutex<Vec<String>> = Mutex::new(Vec::new());

fn lock_mu() -> tokio::sync::MutexGuard<'static, ()> {
    TEST_MU.blocking_lock()
}

async fn lock_mu_async() -> tokio::sync::MutexGuard<'static, ()> {
    TEST_MU.lock().await
}

fn leg_log() -> Vec<String> {
    LEG_LOG.lock().unwrap_or_else(|e| e.into_inner()).clone()
}

fn clear_state() {
    LEG_LOG.lock().unwrap_or_else(|e| e.into_inner()).clear();
}

fn bcx(side: Side) -> BuildCx {
    BuildCx {
        side,
        chains: Default::default(),
        reg: Default::default(),
        input: Port::Nothing,
    }
}

fn bcx_for(side: Side, tag: &str, conf: ChainConf) -> BuildCx {
    BuildCx {
        side,
        chains: std::collections::HashMap::from([(tag.to_owned(), conf)]),
        reg: reg(),
        input: Port::Nothing,
    }
}

struct OneShot(Option<BoxedStream>);
impl IncomingStream for OneShot {
    fn accept(&mut self) -> BoxFuture<'_, Option<BoxedStream>> {
        Box::pin(async move { self.0.take() })
    }
}

/// LISTENER source for main chains: yields one "hello" stream.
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

/// WRAP passthrough for leg heads.
struct Pass;
impl Layer for Pass {
    fn ports(&self) -> Ports {
        Ports::WRAP
    }
    fn call<'a>(&'a self, i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move { Ok(Output::Stream(i.stream()?)) })
    }
}

/// SOURCE dial target: answers every dial with "example.com".
struct FakeDial;
impl Layer for FakeDial {
    fn ports(&self) -> Ports {
        Ports::SOURCE
    }
    fn call<'a>(&'a self, _i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let (a, mut b) = duplex(128);
            tokio::spawn(async move {
                let mut req = Vec::new();
                let _ = b.read_to_end(&mut req).await;
                let _ = b.write_all(b"example.com").await;
                let _ = b.shutdown().await;
            });
            Ok(Output::Stream(Box::pin(a)))
        })
    }
}

/// TERMINAL for inbound legs (uuid-server style): consumes the handed stream,
/// dials out through the runtime Dialer and records what went both ways.
struct LegTerm;
impl Layer for LegTerm {
    fn ports(&self) -> Ports {
        Ports::TERMINAL
    }
    fn requires(&self) -> Vec<Key> {
        vec![key::<Dialer>()]
    }
    fn call<'a>(&'a self, i: Input, cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let mut s = i.stream()?;
            let mut buf = Vec::new();
            s.read_to_end(&mut buf).await?;
            let dialer = cx
                .get::<Dialer>()
                .ok_or_else(|| anyhow::anyhow!("no Dialer in Cx"))?;
            cx.put(ConnectRequest {
                addr: "example.com".into(),
                port: 443,
            });
            let mut w = dialer.dial_to(cx).await?.stream()?;
            w.write_all(&buf).await?;
            w.shutdown().await?;
            let mut resp = Vec::new();
            w.read_to_end(&mut resp).await?;
            LEG_LOG
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(format!(
                    "in|{}|{}",
                    String::from_utf8_lossy(&buf),
                    String::from_utf8_lossy(&resp)
                ));
            Ok(Output::Done)
        })
    }
}

/// TERMINAL for outbound legs (client style): dials through the leg's own
/// dialer and forwards the reply into the handed stream.
struct OutTerm;
impl Layer for OutTerm {
    fn ports(&self) -> Ports {
        Ports::TERMINAL
    }
    fn requires(&self) -> Vec<Key> {
        vec![key::<Dialer>()]
    }
    fn call<'a>(&'a self, i: Input, cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let mut up = i.stream()?;
            let dialer = cx
                .get::<Dialer>()
                .ok_or_else(|| anyhow::anyhow!("no Dialer in Cx"))?;
            cx.put(ConnectRequest {
                addr: "example.com".into(),
                port: 443,
            });
            let mut w = dialer.dial_to(cx).await?.stream()?;
            w.write_all(b"ping").await?;
            w.shutdown().await?;
            let mut resp = Vec::new();
            w.read_to_end(&mut resp).await?;
            up.write_all(&resp).await?;
            up.shutdown().await?;
            LEG_LOG
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(format!("out|{}", String::from_utf8_lossy(&resp)));
            Ok(Output::Done)
        })
    }
}

/// Broken terminal: takes Nothing, must be rejected at build.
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

/// SOURCE dial layer requiring the dial target, like tcp without addr.
struct CrDial;
impl Layer for CrDial {
    fn ports(&self) -> Ports {
        Ports::SOURCE
    }
    fn requires(&self) -> Vec<Key> {
        vec![key::<ConnectRequest>()]
    }
    fn call<'a>(&'a self, _i: Input, cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let addr = cx
                .get::<ConnectRequest>()
                .ok_or_else(|| anyhow::anyhow!("no ConnectRequest in Cx"))?
                .addr
                .clone();
            let (a, mut b) = duplex(64);
            tokio::spawn(async move {
                let _ = b.write_all(addr.as_bytes()).await;
                let _ = b.shutdown().await;
            });
            Ok(Output::Stream(Box::pin(a)))
        })
    }
}

/// WRAP layer requiring `ConnectRequest`, for inbound legs.
struct CrWrap;
impl Layer for CrWrap {
    fn ports(&self) -> Ports {
        Ports::WRAP
    }
    fn requires(&self) -> Vec<Key> {
        vec![key::<ConnectRequest>()]
    }
    fn call<'a>(&'a self, i: Input, cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            if cx.get::<ConnectRequest>().is_none() {
                anyhow::bail!("no ConnectRequest in Cx");
            }
            Ok(Output::Stream(i.stream()?))
        })
    }
}

/// WRAP layer putting a fake `ConnectRequest` and declaring it — stands in
/// for a real inbound protocol (uuid/http-proxy) in the main head.
struct FakeCr;
impl Layer for FakeCr {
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

/// WRAP layer declaring `Dialer` — an inbound leg's terminal/stages need it
/// from the parent (router puts the real one at runtime; build-only here).
struct DialerProv;
impl Layer for DialerProv {
    fn ports(&self) -> Ports {
        Ports::WRAP
    }
    fn provides(&self) -> Vec<Key> {
        vec![key::<Dialer>()]
    }
    fn call<'a>(&'a self, i: Input, cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let (a, _b) = duplex(64);
            cx.put(Dialer::Once(Arc::new(Mutex::new(Some(Box::pin(a))))));
            Ok(Output::Stream(i.stream()?))
        })
    }
}

fn b<L: Layer>(l: L) -> Result<Box<dyn Layer>> {
    Ok(Box::new(l))
}

fn reg() -> Registry {
    let mut r = Registry::new();
    r.add("src", |_, _| b(Src));
    r.add("pass", |_, _| b(Pass));
    r.add("fakedial", |_, _| b(FakeDial));
    r.add("legterm", |_, _| b(LegTerm));
    r.add("outterm", |_, _| b(OutTerm));
    r.add("badterm", |_, _| b(BadTerm));
    r.add("router", cray_layers::router::build);
    r.add("crdial", |_, _| b(CrDial));
    r.add("crwrap", |_, _| b(CrWrap));
    r.add("fakecr", |_, _| b(FakeCr));
    r.add("dialerprov", |_, _| b(DialerProv));
    r.add("pipe", cray_layers::protocol::pipe::build);
    r.add("uuid", cray_layers::protocol::uuid::build);
    r
}

fn spec(name: &str) -> LayerSpec {
    LayerSpec {
        name: name.to_owned(),
        timeout: None,
        params: toml::Table::new(),
    }
}

fn spec_with(name: &str, params: &str) -> LayerSpec {
    LayerSpec {
        name: name.to_owned(),
        timeout: None,
        params: params.parse().unwrap(),
    }
}

fn conf_with_specs(kind: &str, specs: Vec<LayerSpec>) -> ChainConf {
    let side = Some(ChainConfig { layers: specs });
    ChainConf {
        name: "leg".to_owned(),
        inbound: (kind == "inbound").then(|| side.clone().unwrap()),
        outbound: (kind == "outbound").then(|| side.unwrap()),
        timeouts: Default::default(),
        tag: None,
    }
}

fn inbound_conf(layers: &[&str]) -> ChainConf {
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

fn outbound_conf(layers: &[&str]) -> ChainConf {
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

fn fake_dialer() -> Dialer {
    Dialer::Chain(Arc::new(Chain {
        entries: vec![Entry {
            name: "fakedial".to_owned(),
            layer: Box::new(FakeDial),
            timeout: None,
        }],
    }))
}

async fn wait_for_log(needle: &str) {
    for _ in 0..200 {
        if leg_log().iter().any(|l| l.contains(needle)) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("timed out waiting for {needle:?}, got {:?}", leg_log());
}

// --- build-level: halves -----------------------------------------------

#[test]
fn inbound_leg_builds_with_head_and_terminal() {
    let _g = lock_mu();
    let eng = Engine::build_leg(&inbound_conf(&["pass", "legterm"]), &reg(), bcx);
    assert!(eng.is_ok(), "{:?}", eng.err());
}

#[test]
fn outbound_leg_builds_with_transport_and_terminal() {
    let _g = lock_mu();
    let eng = Engine::build_leg(&outbound_conf(&["outterm", "fakedial"]), &reg(), bcx);
    assert!(eng.is_ok(), "{:?}", eng.err());
}

#[test]
fn inbound_leg_pipe_reports_dialer_requirement() {
    let _g = lock_mu();
    let eng = Engine::build_leg(&inbound_conf(&["pass", "pipe"]), &reg(), bcx).unwrap();
    match eng {
        Engine::InLeg { requires, .. } => {
            assert!(
                requires.contains(&key::<Dialer>()),
                "inbound leg must report Dialer in requires, got {requires:?}"
            );
        }
        other => panic!("expected InLeg, got {:?}", other.kind()),
    }
}

#[test]
fn outbound_leg_pipe_dialer_is_internal_not_required() {
    let _g = lock_mu();
    let eng = Engine::build_leg(&outbound_conf(&["pipe", "fakedial"]), &reg(), bcx).unwrap();
    match eng {
        Engine::OutLeg { requires, .. } => {
            assert!(
                !requires.contains(&key::<Dialer>()),
                "Dialer is provided internally to an outbound leg, got {requires:?}"
            );
            assert!(requires.is_empty(), "unexpected requires: {requires:?}");
        }
        other => panic!("expected OutLeg, got {:?}", other.kind()),
    }
}

#[test]
fn inbound_leg_uuid_reports_dialer_requirement() {
    let _g = lock_mu();
    let conf = conf_with_specs(
        "inbound",
        vec![
            spec("pass"),
            spec_with("uuid", r#"uuid = "11111111-1111-4111-8111-111111111111""#),
        ],
    );
    let eng = Engine::build_leg(&conf, &reg(), bcx).unwrap();
    match eng {
        Engine::InLeg { requires, .. } => {
            assert!(
                requires.contains(&key::<Dialer>()),
                "inbound uuid leg must report Dialer, got {requires:?}"
            );
            assert!(
                !requires.contains(&key::<ConnectRequest>()),
                "inbound uuid provides ConnectRequest itself, got {requires:?}"
            );
        }
        other => panic!("expected InLeg, got {:?}", other.kind()),
    }
}

#[test]
fn outbound_leg_uuid_reports_connect_request_not_dialer() {
    let _g = lock_mu();
    let conf = conf_with_specs(
        "outbound",
        vec![
            spec_with("uuid", r#"uuid = "11111111-1111-4111-8111-111111111111""#),
            spec("fakedial"),
        ],
    );
    let eng = Engine::build_leg(&conf, &reg(), bcx).unwrap();
    match eng {
        Engine::OutLeg { requires, .. } => {
            assert!(
                requires.contains(&key::<ConnectRequest>()),
                "outbound uuid must report ConnectRequest, got {requires:?}"
            );
            assert!(
                !requires.contains(&key::<Dialer>()),
                "Dialer is internal to an outbound leg, got {requires:?}"
            );
        }
        other => panic!("expected OutLeg, got {:?}", other.kind()),
    }
}

#[test]
fn branch_single_wrap_builds() {
    let _g = lock_mu();
    // no protos: routed to branch. A lone passthrough takes a Stream
    // and returns a Stream, which is a valid branch pipeline.
    let eng = Engine::build_leg(&inbound_conf(&["pass"]), &reg(), bcx).unwrap();
    assert!(matches!(eng, Engine::InBranch { .. }));
}

#[test]
fn leg_terminal_must_take_a_stream() {
    let _g = lock_mu();
    let e = Engine::build_leg(&inbound_conf(&["pass", "badterm"]), &reg(), bcx)
        .err()
        .map(|e| format!("{e:#}"))
        .expect("expected a build error");
    assert!(e.contains("must take a stream"), "{e}");
}

// --- runtime: halves use the Dialer handed in at runtime ---------------

#[tokio::test]
async fn inbound_leg_uses_runtime_dialer() {
    let _g = lock_mu_async().await;
    clear_state();
    let eng =
        Arc::new(Engine::build_leg(&inbound_conf(&["pass", "legterm"]), &reg(), bcx).unwrap());

    let (a, mut b) = duplex(128);
    b.write_all(b"hello").await.unwrap();
    b.shutdown().await.unwrap();

    let mut cx = Cx::default();
    cx.put(fake_dialer());
    eng.run(Input::Stream(Box::pin(a)), &cx).await.unwrap();
    wait_for_log("in|hello|example.com").await;
}

#[tokio::test]
async fn outbound_leg_dials_through_own_dialer() {
    let _g = lock_mu_async().await;
    clear_state();
    let eng =
        Arc::new(Engine::build_leg(&outbound_conf(&["outterm", "fakedial"]), &reg(), bcx).unwrap());

    let (a, b) = duplex(128);
    eng.run(Input::Stream(Box::pin(b)), &Cx::default())
        .await
        .unwrap();

    let mut buf = Vec::new();
    let mut a = a;
    a.read_to_end(&mut buf).await.unwrap();
    assert_eq!(buf, b"example.com");
    assert!(leg_log().iter().any(|l| l == "out|example.com"));
}

// --- router handoff -----------------------------------------------------

#[tokio::test]
async fn router_inbound_spawns_leg_with_parent_dialer() {
    let _g = lock_mu_async().await;
    clear_state();
    let params: toml::Table = "tag = \"leg-in\"".parse().unwrap();
    let router = cray_layers::router::build(
        &params,
        &bcx_for(Side::Inbound, "leg-in", inbound_conf(&["pass", "legterm"])),
    )
    .unwrap();

    let (a, mut b) = duplex(128);
    b.write_all(b"hello").await.unwrap();
    b.shutdown().await.unwrap();

    let mut cx = Cx::default();
    cx.put(fake_dialer());
    match router
        .call(Input::Stream(Box::pin(a)), &mut cx)
        .await
        .unwrap()
    {
        Output::Consumed => {}
        other => panic!(
            "router must consume the stream, got {:?}",
            std::mem::discriminant(&other)
        ),
    }
    wait_for_log("in|hello|example.com").await;
}

#[tokio::test]
async fn router_outbound_returns_leg_stream() {
    let _g = lock_mu_async().await;
    clear_state();
    let params: toml::Table = "tag = \"leg-out\"".parse().unwrap();
    let router = cray_layers::router::build(
        &params,
        &bcx_for(
            Side::Outbound,
            "leg-out",
            outbound_conf(&["outterm", "fakedial"]),
        ),
    )
    .unwrap();

    let (a, mut b) = duplex(128);
    b.shutdown().await.unwrap();
    let mut cx = Cx::default();
    let stream = match router
        .call(Input::Stream(Box::pin(b)), &mut cx)
        .await
        .unwrap()
    {
        Output::Stream(s) => s,
        other => panic!(
            "router must return a stream, got {:?}",
            std::mem::discriminant(&other)
        ),
    };
    drop(a);

    let mut buf = Vec::new();
    let mut stream = stream;
    stream.read_to_end(&mut buf).await.unwrap();
    assert_eq!(buf, b"example.com");
    wait_for_log("out|example.com").await;
}

// --- main chain: router forwards leg requires ------------------------------

fn build_main(toml: &str) -> Result<Arc<Engine>> {
    let cfg = AppConfig::parse(toml).unwrap();
    build_chains(&cfg, &reg())
}

fn build_main_err(toml: &str) -> String {
    match build_main(toml) {
        Ok(_) => panic!("expected a build error"),
        Err(e) => format!("{e:#}"),
    }
}

#[test]
fn main_outbound_router_leg_needs_connect_request_and_nobody_puts_it() {
    let _g = lock_mu();
    // The outbound leg's dial layer requires ConnectRequest and nobody in
    // main provides it: router forwards the leg's requires, so the main
    // build must reject it at the outbound check.
    let toml = r#"
[[chains]]
name = "main"
[[chains.inbound.layers]]
type = "src"
[[chains.inbound.layers]]
type = "legterm"
[[chains.outbound.layers]]
type = "router"
tag = "outcr"
[[chains.outbound.layers]]
type = "fakedial"

[[chains]]
name = "outleg"
tag = "outcr"
[[chains.outbound.layers]]
type = "outterm"
[[chains.outbound.layers]]
type = "crdial"
"#;
    let e = build_main_err(toml);
    assert!(e.contains("router"), "{e}");
    assert!(
        e.contains("requires") && e.contains("ConnectRequest"),
        "{e}"
    );
}

#[test]
fn main_outbound_router_leg_with_head_provider_builds() {
    let _g = lock_mu();
    // Same leg, but `fakecr` in the inbound head declares
    // `provides: ConnectRequest`, satisfying the router's forwarded
    // requirement through the head-provided set.
    let toml = r#"
[[chains]]
name = "main"
[[chains.inbound.layers]]
type = "src"
[[chains.inbound.layers]]
type = "fakecr"
[[chains.inbound.layers]]
type = "legterm"
[[chains.outbound.layers]]
type = "router"
tag = "outcr"
[[chains.outbound.layers]]
type = "fakedial"

[[chains]]
name = "outleg"
tag = "outcr"
[[chains.outbound.layers]]
type = "outterm"
[[chains.outbound.layers]]
type = "crdial"
"#;
    build_main(toml).unwrap();
}

#[test]
fn main_inbound_router_leg_needs_connect_request_and_nobody_puts_it() {
    let _g = lock_mu();
    // Mirror image on the inbound side: the inbound leg's wrap requires
    // ConnectRequest, main head provides nothing -> build must fail at
    // the router layer in the inbound head check.
    let toml = r#"
[[chains]]
name = "main"
[[chains.inbound.layers]]
type = "src"
[[chains.inbound.layers]]
type = "router"
tag = "incr"
[[chains.inbound.layers]]
type = "legterm"
[[chains.outbound.layers]]
type = "fakedial"

[[chains]]
name = "inleg"
tag = "incr"
[[chains.inbound.layers]]
type = "src"
[[chains.inbound.layers]]
type = "crwrap"
[[chains.inbound.layers]]
type = "legterm"
"#;
    let e = build_main_err(toml);
    assert!(e.contains("router"), "{e}");
    assert!(
        e.contains("requires") && e.contains("ConnectRequest"),
        "{e}"
    );
}

#[test]
fn main_inbound_router_leg_with_head_providers_builds() {
    let _g = lock_mu();
    // Same inbound leg, but the head now provides both keys the leg
    // reported: ConnectRequest (fakecr) and Dialer (dialerprov — an
    // inbound leg's terminal needs it from the parent).
    let toml = r#"
[[chains]]
name = "main"
[[chains.inbound.layers]]
type = "src"
[[chains.inbound.layers]]
type = "fakecr"
[[chains.inbound.layers]]
type = "dialerprov"
[[chains.inbound.layers]]
type = "router"
tag = "incr"
[[chains.inbound.layers]]
type = "legterm"
[[chains.outbound.layers]]
type = "fakedial"

[[chains]]
name = "inleg"
tag = "incr"
[[chains.inbound.layers]]
type = "src"
[[chains.inbound.layers]]
type = "crwrap"
[[chains.inbound.layers]]
type = "legterm"
"#;
    build_main(toml).unwrap();
}
