//! Tcp outbound with the resolver machinery never initialized (no modes,
//! no map in this binary): domain and IP-literal fixed addresses must
//! build and dial through the system-resolver fallback in `lookup_host`,
//! exactly like the udp counterpart. `localhost` resolves from
//! /etc/hosts, so no network is needed beyond loopback.

use cray_core::{BuildCx, Cx, Input, Layer, Output, Side};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn bcx(side: Side) -> BuildCx {
    BuildCx {
        side,
        chains: Default::default(),
        reg: Default::default(),
        input: cray_core::Port::Nothing,
    }
}

/// TCP echo server on the family `localhost` resolves to first.
async fn echo_server() -> std::net::SocketAddr {
    let ip = tokio::net::lookup_host(("localhost", 0))
        .await
        .unwrap()
        .next()
        .unwrap()
        .ip();
    let listener = tokio::net::TcpListener::bind((ip, 0)).await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((mut s, _)) = listener.accept().await else {
                break;
            };
            tokio::spawn(async move {
                let mut buf = [0u8; 64];
                loop {
                    let Ok(n) = s.read(&mut buf).await else { break };
                    if n == 0 {
                        break;
                    }
                    if s.write_all(&buf[..n]).await.is_err() {
                        break;
                    }
                }
            });
        }
    });
    addr
}

async fn dial_and_ping(layer: Box<dyn Layer>, payload: &[u8]) -> Vec<u8> {
    let mut cx = Cx::default();
    match layer.call(Input::None, &mut cx).await.unwrap() {
        Output::Stream(mut s) => {
            s.write_all(payload).await.unwrap();
            let mut buf = vec![0u8; payload.len()];
            tokio::time::timeout(Duration::from_secs(3), s.read_exact(&mut buf))
                .await
                .expect("echo reply timed out")
                .unwrap();
            buf
        }
        other => panic!(
            "expected Stream output, got {:?}",
            std::mem::discriminant(&other)
        ),
    }
}

#[tokio::test]
async fn tcp_domain_without_resolver_initialized_dials_via_system() {
    let echo = echo_server().await;

    // Domain form: build must fall back to storing Domain (register_domain
    // has no modes/map to register into) and dial via system lookup.
    let params: toml::Table = format!("addr = \"localhost:{}\"", echo.port())
        .parse()
        .unwrap();
    let layer = cray_layers::source::tcp::build(&params, &bcx(Side::Outbound)).unwrap();
    let got = dial_and_ping(layer, b"ping-tcp-noinit").await;
    assert_eq!(got, b"ping-tcp-noinit");

    // IP-literal form: same, through the IpAddr variant.
    let params: toml::Table = format!("addr = \"{echo}\"").parse().unwrap();
    let layer = cray_layers::source::tcp::build(&params, &bcx(Side::Outbound)).unwrap();
    let got = dial_and_ping(layer, b"ping-tcp-ip").await;
    assert_eq!(got, b"ping-tcp-ip");
}
