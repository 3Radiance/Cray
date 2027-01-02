use cray_core::{
    AsyncDatagramReadExt, AsyncDatagramWriteExt, BuildCx, ConnectRequest, Cx, Input, Layer, Output,
    Ports, Registry, Side, World, key,
};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn bcx(side: Side) -> BuildCx {
    let mut reg = Registry::new();
    cray_layers::register(&mut reg);
    BuildCx {
        side,
        chains: Default::default(),
        reg,
        input: Ports::SOURCE_ANY.gives,
    }
}

async fn tcp_echo_server() -> std::net::SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((mut s, _)) = listener.accept().await else {
                break;
            };
            tokio::spawn(async move {
                let mut buf = [0u8; 256];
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

async fn udp_echo_server() -> std::net::SocketAddr {
    let sock = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let addr = sock.local_addr().unwrap();
    tokio::spawn(async move {
        let mut buf = [0u8; 65535];
        loop {
            let Ok((n, peer)) = sock.recv_from(&mut buf).await else {
                break;
            };
            let _ = sock.send_to(&buf[..n], peer).await;
        }
    });
    addr
}

fn build_freedom(addr: &str, side: Side) -> anyhow::Result<Box<dyn Layer>> {
    let params: toml::Table = format!("addr = \"{addr}\"").parse().unwrap();
    cray_layers::source::freedom::build(&params, &bcx(side))
}

#[test]
fn freedom_builds_outbound_only() {
    let err = build_freedom("127.0.0.1:9", Side::Inbound)
        .err()
        .expect("freedom must reject inbound builds");
    assert!(
        format!("{err:#}").contains("outbound-only"),
        "unexpected error: {err:#}"
    );
}

#[test]
fn freedom_is_any_source_and_requires_world() {
    let layer = build_freedom("127.0.0.1:9", Side::Outbound).expect("build freedom");
    assert_eq!(layer.ports(), Ports::SOURCE_ANY);
    let requires = layer.requires();
    assert!(
        requires.contains(&key::<World>()),
        "freedom must require World, got {requires:?}"
    );
    assert_eq!(layer.default_timeout(), Some(Duration::from_secs(5)));
    assert!(layer.provides().is_empty());
    assert!(
        !requires.contains(&key::<ConnectRequest>()),
        "fixed addr must not require ConnectRequest, got {requires:?}"
    );

    let params = toml::Table::new();
    let layer = cray_layers::source::freedom::build(&params, &bcx(Side::Outbound))
        .expect("build freedom without addr");
    let requires = layer.requires();
    assert!(requires.contains(&key::<World>()), "got {requires:?}");
    assert!(
        requires.contains(&key::<ConnectRequest>()),
        "no addr must require ConnectRequest, got {requires:?}"
    );
}

#[tokio::test]
async fn freedom_stream_delegates_to_tcp() {
    let echo = tcp_echo_server().await;
    let layer = build_freedom(&echo.to_string(), Side::Outbound).expect("build freedom");

    let mut cx = Cx::default();
    cx.put(World::Stream);
    let mut stream = match layer
        .call(Input::None, &mut cx)
        .await
        .expect("freedom stream")
    {
        Output::Stream(s) => s,
        _ => panic!("expected Output::Stream"),
    };
    let payload = b"freedom-tcp-ping";
    stream.write_all(payload).await.unwrap();
    let mut buf = vec![0u8; payload.len()];
    tokio::time::timeout(Duration::from_secs(3), stream.read_exact(&mut buf))
        .await
        .expect("tcp echo timed out")
        .unwrap();
    assert_eq!(&buf, payload);
}

#[tokio::test]
async fn freedom_datagram_delegates_to_udp() {
    let echo = udp_echo_server().await;
    let layer = build_freedom(&echo.to_string(), Side::Outbound).expect("build freedom");

    let mut cx = Cx::default();
    cx.put(World::Datagram);
    let mut datagram = match layer
        .call(Input::None, &mut cx)
        .await
        .expect("freedom datagram")
    {
        Output::Datagram(d) => d,
        _ => panic!("expected Output::Datagram"),
    };
    let payload = b"freedom-udp-ping";
    datagram.send(payload).await.unwrap();
    let mut buf = [0u8; 256];
    let n = tokio::time::timeout(Duration::from_secs(3), datagram.recv(&mut buf))
        .await
        .expect("udp echo timed out")
        .unwrap();
    assert_eq!(&buf[..n], payload);
}

#[tokio::test]
async fn freedom_without_world_errors() {
    let layer = build_freedom("127.0.0.1:9", Side::Outbound).expect("build freedom");
    let mut cx = Cx::default();
    let err = layer
        .call(Input::None, &mut cx)
        .await
        .err()
        .expect("missing World must fail");
    assert!(
        format!("{err:#}").contains("World is missing from Cx"),
        "unexpected error: {err:#}"
    );
}
