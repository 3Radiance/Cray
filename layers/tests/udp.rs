use anyhow::Result;
use cray_core::*;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

static UDP_LOG: Mutex<Vec<String>> = Mutex::new(Vec::new());

fn udp_log() -> Vec<String> {
    UDP_LOG.lock().unwrap_or_else(|e| e.into_inner()).clone()
}

fn bcx(side: Side) -> BuildCx {
    BuildCx {
        side,
        chains: Default::default(),
        reg: Default::default(),
    }
}

async fn wait_for_log(needle: &str) {
    for _ in 0..200 {
        if udp_log().iter().any(|l| l == needle) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("timed out waiting for {needle:?}, got {:?}", udp_log());
}

/// UDP terminal for tests: records one inbound datagram and finishes.
struct DgTerm;
impl Layer for DgTerm {
    fn ports(&self) -> Ports {
        Ports::TERMINAL_DGRAM
    }
    fn call<'a>(&'a self, i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let mut s = i.datagram()?;
            let mut buf = vec![0u8; 65535];
            let n = s
                .recv(&mut buf)
                .await
                .map_err(|e| anyhow::anyhow!("{e:#}"))?;
            UDP_LOG
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(format!("udp-in|{}", String::from_utf8_lossy(&buf[..n])));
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
            let (a, mut b) = tokio::io::duplex(64);
            tokio::spawn(async move {
                use tokio::io::{AsyncReadExt, AsyncWriteExt};
                let mut req = Vec::new();
                let _ = b.read_to_end(&mut req).await;
                let _ = b.write_all(b"dialed").await;
                let _ = b.shutdown().await;
            });
            Ok(Output::Stream(Box::pin(a)))
        })
    }
}

fn b<L: Layer>(l: L) -> Result<Box<dyn Layer>> {
    Ok(Box::new(l))
}

struct OneShot(Option<BoxedStream>);
impl IncomingStream for OneShot {
    fn accept(&mut self) -> BoxFuture<'_, Option<BoxedStream>> {
        Box::pin(async move { self.0.take() })
    }
}

/// LISTENER source for the main chain: yields one "hello" stream.
struct Src;
impl Layer for Src {
    fn ports(&self) -> Ports {
        Ports::LISTENER
    }
    fn call<'a>(&'a self, _i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let (a, mut b) = tokio::io::duplex(64);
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

/// UDP echo terminal for tests: reads one datagram, sends it back.
struct EchoTerm;
impl Layer for EchoTerm {
    fn ports(&self) -> Ports {
        Ports::TERMINAL_DGRAM
    }
    fn call<'a>(&'a self, i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let mut s = i.datagram()?;
            let mut buf = vec![0u8; 65535];
            let n = s
                .recv(&mut buf)
                .await
                .map_err(|e| anyhow::anyhow!("{e:#}"))?;
            let owned = buf[..n].to_vec();
            s.send(&owned).await.map_err(|e| anyhow::anyhow!("{e:#}"))?;
            Ok(Output::Done)
        })
    }
}

fn reg() -> Registry {
    let mut r = Registry::new();
    cray_layers::register(&mut r);
    r.add("dgterm", |_, _| b(DgTerm));
    r.add("fakedial", |_, _| b(FakeDial));
    r.add("src", |_, _| b(Src));
    r.add("term", |_, _| b(Term));
    r.add("echoterm", |_, _| b(EchoTerm));
    r.add("dterm", |_, _| b(DialTerm));
    r
}

/// Dials the echo listener through the chain dialer, sends and verifies echo.
struct DialTerm;
impl Layer for DialTerm {
    fn ports(&self) -> Ports {
        Ports::TERMINAL
    }
    fn requires(&self) -> Vec<Key> {
        vec![key::<Dialer>()]
    }
    fn call<'a>(&'a self, i: Input, cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let mut up = i.stream()?;
            let mut tmp = Vec::new();
            let _ = up.read_to_end(&mut tmp).await;
            let dialer = cx
                .get::<Dialer>()
                .ok_or_else(|| anyhow::anyhow!("no Dialer in Cx"))?
                .clone();
            // outbound udp has a fixed addr: the target is ignored.
            let mut d = dialer
                .dial_to_datagram(
                    cx,
                    Some(ConnectRequest {
                        addr: "127.0.0.1".into(),
                        port: 0,
                    }),
                )
                .await
                .map_err(|e| anyhow::anyhow!("{e:#}"))?;
            let mut buf = [0u8; 64];
            for _ in 0..50 {
                d.send(b"dial-echo")
                    .await
                    .map_err(|e| anyhow::anyhow!("{e:#}"))?;
                match tokio::time::timeout(Duration::from_millis(100), d.recv(&mut buf)).await {
                    Ok(Ok(n)) => {
                        UDP_LOG
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .push(format!("udp-dial|{}", String::from_utf8_lossy(&buf[..n])));
                        return Ok(Output::Done);
                    }
                    _ => continue,
                }
            }
            Err(anyhow::anyhow!("echo listener never answered"))
        })
    }
}

/// Ask the OS for a free UDP port (bind :0, read it back, drop).
async fn free_port() -> u16 {
    UdpSocket::bind("127.0.0.1:0")
        .await
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

async fn echo_server() -> std::net::SocketAddr {
    let s = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let addr = s.local_addr().unwrap();
    tokio::spawn(async move {
        let mut buf = [0u8; 65535];
        loop {
            let Ok((n, peer)) = s.recv_from(&mut buf).await else {
                break;
            };
            if s.send_to(&buf[..n], peer).await.is_err() {
                break;
            }
        }
    });
    addr
}

#[test]
fn inbound_requires_addr() {
    let params: toml::Table = "".parse().unwrap();
    let e = cray_layers::udp::build(&params, &bcx(Side::Inbound))
        .err()
        .map(|e| format!("{e:#}"))
        .expect("expected a build error");
    assert!(e.contains("need addr"), "{e}");
}

#[test]
fn outbound_without_addr_requires_connect_request() {
    let params: toml::Table = "".parse().unwrap();
    let layer = cray_layers::udp::build(&params, &bcx(Side::Outbound)).unwrap();
    assert!(!layer.requires().is_empty());
    let inbound = cray_layers::udp::build(&params, &bcx(Side::Inbound));
    assert!(inbound.is_err());
}

#[tokio::test]
async fn inbound_receives_datagram_end_to_end() {
    UDP_LOG.lock().unwrap_or_else(|e| e.into_inner()).clear();
    let port = free_port().await;
    let toml = format!(
        r#"
[[chains]]
name = "main"
[[chains.inbound.layers]]
type = "udp"
addr = "127.0.0.1:{port}"
gc_inerval_secs = 1
idle_timeout_secs = 120
max_sessions = 1000
[[chains.inbound.layers]]
type = "dgterm"
[[chains.outbound.layers]]
type = "fakedial"
"#
    );
    let cfg = AppConfig::parse(&toml).unwrap();
    let main: Arc<Engine> = build_chains(&cfg, &reg()).unwrap();
    tokio::spawn(async move {
        main.run(Input::None, &Cx::default()).await.unwrap();
    });

    let mut client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    client.connect(format!("127.0.0.1:{port}")).await.unwrap();
    client.send(b"hello-udp").await.unwrap();
    wait_for_log("udp-in|hello-udp").await;
}

#[tokio::test]
async fn outbound_domain_without_resolver_initialized_dials_via_system() {
    // Echo server on whatever family `localhost` resolves to first.
    let first_ip = tokio::net::lookup_host(("localhost", 0))
        .await
        .unwrap()
        .next()
        .unwrap()
        .ip();
    let echo = UdpSocket::bind((first_ip, 0)).await.unwrap();
    let echo_addr = echo.local_addr().unwrap();
    tokio::spawn(async move {
        let mut buf = [0u8; 65535];
        loop {
            let Ok((n, peer)) = echo.recv_from(&mut buf).await else {
                break;
            };
            if echo.send_to(&buf[..n], peer).await.is_err() {
                break;
            }
        }
    });

    // No resolver layer anywhere in this binary: building the outbound
    // udp layer with a domain addr must succeed (Domain fallback) and
    // dialing must resolve via the system resolver.
    let params: toml::Table = format!("addr = \"localhost:{}\"", echo_addr.port())
        .parse()
        .unwrap();
    let layer = cray_layers::udp::build(&params, &bcx(Side::Outbound)).unwrap();
    let mut cx = Cx::default();
    match layer.call(Input::None, &mut cx).await.unwrap() {
        Output::Datagram(mut s) => {
            s.send(b"ping-udp-noinit").await.unwrap();
            let mut buf = [0u8; 64];
            let n = tokio::time::timeout(Duration::from_secs(3), s.recv(&mut buf))
                .await
                .expect("echo reply timed out")
                .unwrap();
            assert_eq!(&buf[..n], b"ping-udp-noinit");
        }
        other => panic!(
            "expected Datagram output, got {:?}",
            std::mem::discriminant(&other)
        ),
    }
}

#[tokio::test]
async fn outbound_dials_fixed_addr_and_echoes() {
    let echo = echo_server().await;
    let params: toml::Table = format!("addr = \"{echo}\"").parse().unwrap();
    let layer = cray_layers::udp::build(&params, &bcx(Side::Outbound)).unwrap();
    let mut dgram = match layer.call(Input::None, &mut Cx::default()).await.unwrap() {
        Output::Datagram(d) => d,
        other => panic!(
            "expected datagram, got {:?}",
            std::mem::discriminant(&other)
        ),
    };

    dgram.send(b"ping").await.unwrap();
    let mut buf = [0u8; 64];
    let n = tokio::time::timeout(Duration::from_secs(2), dgram.recv(&mut buf))
        .await
        .expect("echo timed out")
        .unwrap();
    assert_eq!(&buf[..n], b"ping");
}

#[tokio::test]
async fn outbound_uses_connect_request_without_fixed_addr() {
    let echo = echo_server().await;
    let params: toml::Table = "".parse().unwrap();
    let layer = cray_layers::udp::build(&params, &bcx(Side::Outbound)).unwrap();
    let mut cx = Cx::default();
    cx.put(ConnectRequest {
        addr: echo.ip().to_string(),
        port: echo.port(),
    });
    let mut dgram = match layer.call(Input::None, &mut cx).await.unwrap() {
        Output::Datagram(d) => d,
        other => panic!(
            "expected datagram, got {:?}",
            std::mem::discriminant(&other)
        ),
    };

    dgram.send(b"via-cx").await.unwrap();
    let mut buf = [0u8; 64];
    let n = tokio::time::timeout(Duration::from_secs(2), dgram.recv(&mut buf))
        .await
        .expect("echo timed out")
        .unwrap();
    assert_eq!(&buf[..n], b"via-cx");
}

#[tokio::test]
async fn dispatch_echo_over_two_chains_with_sockets() {
    // main chain dispatches to the "echo" worker leg; the worker binds UDP
    // and echoes back. No external servers — everything runs in-engine.
    let port = free_port().await;
    let toml = format!(
        r#"
[[chains]]
name = "main"
[[chains.inbound.layers]]
type = "src"
[[chains.inbound.layers]]
type = "dispatch"
tags = ["echo"]
[[chains.inbound.layers]]
type = "term"
[[chains.outbound.layers]]
type = "fakedial"

[[chains]]
name = "worker"
tag = "echo"
[[chains.inbound.layers]]
type = "udp"
addr = "127.0.0.1:{port}"
gc_inerval_secs = 1
idle_timeout_secs = 120
max_sessions = 1000
[[chains.inbound.layers]]
type = "echoterm"
"#
    );
    let cfg = AppConfig::parse(&toml).unwrap();
    let main: Arc<Engine> = build_chains(&cfg, &reg()).unwrap();
    tokio::spawn(async move {
        main.run(Input::None, &Cx::default()).await.unwrap();
    });

    // the worker binds lazily after dispatch spawns it: retry until it answers.
    let mut client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    client.connect(format!("127.0.0.1:{port}")).await.unwrap();
    let mut buf = [0u8; 64];
    for _ in 0..50 {
        client.send(b"echo-me").await.unwrap();
        match tokio::time::timeout(Duration::from_millis(100), client.recv(&mut buf)).await {
            Ok(Ok(n)) if &buf[..n] == b"echo-me" => return,
            _ => continue,
        }
    }
    panic!("echo worker never answered");
}

#[tokio::test]
async fn second_chain_dials_first_chain_listener() {
    // chain 1 listens on UDP and echoes; chain 2 dials that socket through
    // its own outbound and must get back what it sent.
    let port = free_port().await;

    let leg_toml = format!(
        r#"
[[chains]]
name = "listener"
[[chains.inbound.layers]]
type = "udp"
addr = "127.0.0.1:{port}"
gc_inerval_secs = 1
idle_timeout_secs = 120
max_sessions = 1000
[[chains.inbound.layers]]
type = "echoterm"
"#
    );
    let leg_cfg = AppConfig::parse(&leg_toml).unwrap();
    let leg = Arc::new(Engine::build_leg(&leg_cfg.chains[0], &reg(), bcx).unwrap());
    tokio::spawn(async move {
        leg.run(Input::None, &Cx::default()).await.unwrap();
    });

    let toml = format!(
        r#"
[[chains]]
name = "main"
[[chains.inbound.layers]]
type = "src"
[[chains.inbound.layers]]
type = "dterm"
[[chains.outbound.layers]]
type = "udp"
addr = "127.0.0.1:{port}"
"#
    );
    let cfg = AppConfig::parse(&toml).unwrap();
    let main: Arc<Engine> = build_chains(&cfg, &reg()).unwrap();
    main.run(Input::None, &Cx::default()).await.unwrap();

    wait_for_log("udp-dial|dial-echo").await;
}
