use anyhow::Result;
use cray_core::config::Chain as ChainConf;
use cray_core::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt, duplex};

fn b<L: Layer>(l: L) -> Result<Box<dyn Layer>> {
    Ok(Box::new(l))
}

/// Marker never provided by any layer here unless stated otherwise.
struct Secret;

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
            struct OneShot(Option<BoxedStream>);
            impl IncomingStream for OneShot {
                fn accept(&mut self) -> BoxFuture<'_, Option<BoxedStream>> {
                    Box::pin(async move { self.0.take() })
                }
            }
            Ok(Output::Streams(Box::new(OneShot(Some(Box::pin(a))))))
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

/// Terminal that requires something nobody provides.
struct NeedyTerm;
impl Layer for NeedyTerm {
    fn ports(&self) -> Ports {
        Ports::TERMINAL
    }
    fn requires(&self) -> Vec<Key> {
        vec![key::<Secret>()]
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

/// Terminal that only requires what the engine injects for it.
struct DialerTerm;
impl Layer for DialerTerm {
    fn ports(&self) -> Ports {
        Ports::TERMINAL
    }
    fn requires(&self) -> Vec<Key> {
        vec![key::<Dialer>()]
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

/// Terminal requiring `ConnectRequest`: unlike stages, the terminal is NOT
/// handed it for free, it must come from the inbound head.
struct CrTerm;
impl Layer for CrTerm {
    fn ports(&self) -> Ports {
        Ports::TERMINAL
    }
    fn requires(&self) -> Vec<Key> {
        vec![key::<ConnectRequest>()]
    }
    fn call<'a>(&'a self, _i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move { Ok(Output::Done) })
    }
}

/// WRAP layer feeding the terminal a value it requires.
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
    r.add("fakedial", |_, _| b(FakeDial));
    r.add("needyterm", |_, _| b(NeedyTerm));
    r.add("dialerterm", |_, _| b(DialerTerm));
    r.add("crterm", |_, _| b(CrTerm));
    r.add("secretprovider", |_, _| b(SecretProvider));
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

// --- full chains (Engine::build) -------------------------------------------

fn build_full(toml: &str) -> Result<Engine> {
    let cfg = AppConfig::parse(toml)?;
    let main = cfg.main_chain()?;
    Engine::build(main, &reg(), bcx)
}

fn build_full_err(toml: &str) -> String {
    match build_full(toml) {
        Ok(_) => panic!("expected a build error"),
        Err(e) => format!("{e:#}"),
    }
}

#[test]
fn full_chain_terminal_requires_missing_key_is_rejected() {
    // Nothing provides `Secret`, so the terminal's requirement must fail at
    // build time with the "terminal" label. If the terminal check in
    // `check_requirements_and_stage_ports` is commented out, this builds
    // fine and the test goes red.
    let toml = r#"
[[inbound.layers]]
type = "src"
[[inbound.layers]]
type = "needyterm"
[[outbound.layers]]
type = "fakedial"
"#;
    let e = build_full_err(toml);
    assert!(e.contains("terminal"), "{e}");
    assert!(e.contains("requires") && e.contains("Secret"), "{e}");
}

#[test]
fn full_chain_terminal_requiring_dialer_builds() {
    // The engine injects `Dialer` for the terminal, so requiring it is legal.
    let toml = r#"
[[inbound.layers]]
type = "src"
[[inbound.layers]]
type = "dialerterm"
[[outbound.layers]]
type = "fakedial"
"#;
    build_full(toml).unwrap();
}

#[test]
fn full_chain_terminal_sees_inbound_provides() {
    // A value provided by the inbound head must satisfy the terminal.
    let toml = r#"
[[inbound.layers]]
type = "src"
[[inbound.layers]]
type = "secretprovider"
[[inbound.layers]]
type = "needyterm"
[[outbound.layers]]
type = "fakedial"
"#;
    build_full(toml).unwrap();
}

#[test]
fn full_chain_terminal_requiring_connect_request_without_provider_is_rejected() {
    // Unlike stages, the terminal is NOT handed `ConnectRequest` for free:
    // only `Dialer` is injected, the rest must come from the inbound head.
    let toml = r#"
[[inbound.layers]]
type = "src"
[[inbound.layers]]
type = "crterm"
[[outbound.layers]]
type = "fakedial"
"#;
    let e = build_full_err(toml);
    assert!(e.contains("terminal"), "{e}");
    assert!(
        e.contains("requires") && e.contains("ConnectRequest"),
        "{e}"
    );
}

// --- half chains (Engine::build_leg) ----------------------------------------

fn leg_toml(kind: &str, layers: &[&str]) -> String {
    let mut s = String::from("[[chains]]\nname = \"leg\"\n");
    for name in layers {
        s.push_str(&format!("[[chains.{kind}.layers]]\ntype = \"{name}\"\n"));
    }
    s
}

fn leg_conf(kind: &str, layers: &[&str]) -> ChainConf {
    AppConfig::parse(&leg_toml(kind, layers))
        .unwrap()
        .chains
        .into_iter()
        .next()
        .unwrap()
}

#[test]
fn inbound_leg_terminal_requires_are_reported() {
    // `src` provides nothing, so the terminal's `Secret` requirement is now
    // reported in the leg's `requires` instead of failing the build.
    let eng = Engine::build_leg(&leg_conf("inbound", &["src", "needyterm"]), &reg(), bcx).unwrap();
    match eng {
        Engine::InLeg { requires, .. } => {
            assert!(
                requires.contains(&key::<Secret>()),
                "requires should contain Secret, got {requires:?}"
            );
        }
        other => panic!("expected InLeg, got {:?}", other.kind()),
    }
}

#[test]
fn inbound_leg_terminal_requiring_dialer_builds() {
    // For an inbound leg `Dialer` is external (the parent/router puts it),
    // so it must be reported in `requires`; the leg still builds.
    let eng = Engine::build_leg(&leg_conf("inbound", &["src", "dialerterm"]), &reg(), bcx).unwrap();
    match eng {
        Engine::InLeg { requires, .. } => {
            assert!(
                requires.contains(&key::<Dialer>()),
                "requires should contain Dialer, got {requires:?}"
            );
        }
        other => panic!("expected InLeg, got {:?}", other.kind()),
    }
}

#[test]
fn outbound_leg_terminal_requires_are_reported() {
    // `fakedial` provides nothing and there is no inbound head, so the
    // terminal's `Secret` requirement is reported in `requires`.
    let eng = Engine::build_leg(
        &leg_conf("outbound", &["fakedial", "needyterm"]),
        &reg(),
        bcx,
    )
    .unwrap();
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

#[test]
fn outbound_leg_terminal_requiring_dialer_builds() {
    // For an outbound leg `Dialer` is internal (the leg builds its own
    // dialer), so it must NOT be reported as an external requirement.
    let eng = Engine::build_leg(
        &leg_conf("outbound", &["fakedial", "dialerterm"]),
        &reg(),
        bcx,
    )
    .unwrap();
    match eng {
        Engine::OutLeg { requires, .. } => {
            assert!(
                !requires.contains(&key::<Dialer>()),
                "Dialer is internal to an outbound leg, got {requires:?}"
            );
        }
        other => panic!("expected OutLeg, got {:?}", other.kind()),
    }
}
