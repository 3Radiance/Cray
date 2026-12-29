use cray_core::*;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream, duplex};
use tokio::time::{Duration, timeout};

fn bcx(side: Side) -> BuildCx {
    BuildCx {
        side,
        chains: Default::default(),
        reg: Default::default(),
        input: Port::Nothing,
    }
}

fn proxy_layer(side: Side, params: &str) -> anyhow::Result<Box<dyn Layer>> {
    let mut reg = Registry::new();
    cray_layers::register(&mut reg);
    let f = reg.get("http-proxy").expect("http-proxy registered");
    let params: toml::Table = params.parse().unwrap();
    f(&params, &bcx(side))
}

fn inbound_layer() -> Box<dyn Layer> {
    proxy_layer(Side::Inbound, "").expect("inbound http-proxy builds")
}

fn outbound_layer(addr: &str) -> Box<dyn Layer> {
    proxy_layer(Side::Outbound, &format!("addr = \"{addr}\"")).expect("outbound http-proxy builds")
}

/// Feed one complete request head (+ optional trailing bytes, in a
/// single write) through the inbound layer on a duplex pair.
async fn inbound(
    request: &[u8],
) -> anyhow::Result<(Arc<ConnectRequest>, BoxedStream, DuplexStream)> {
    let (mut peer, sock) = duplex(65536);
    peer.write_all(request).await?;

    let mut cx = Cx::default();
    let out = inbound_layer()
        .call(Input::Stream(Box::pin(sock) as BoxedStream), &mut cx)
        .await?;
    let cr = cx
        .get::<ConnectRequest>()
        .expect("inbound http-proxy must put ConnectRequest in Cx");
    let stream = match out {
        Output::Stream(s) => s,
        _ => panic!("http-proxy must give Stream"),
    };
    Ok((cr, stream, peer))
}

async fn inbound_err(request: &[u8]) -> String {
    let (mut peer, sock) = duplex(65536);
    peer.write_all(request).await.unwrap();

    let mut cx = Cx::default();
    match inbound_layer()
        .call(Input::Stream(Box::pin(sock) as BoxedStream), &mut cx)
        .await
    {
        Err(e) => format!("{e:#}"),
        Ok(_) => panic!("expected http-proxy to reject the request"),
    }
}

/// Read whatever is available without blocking forever: stop on EOF,
/// error, or a short idle timeout (the peer stays open in tests).
async fn collect<S>(stream: &mut S) -> Vec<u8>
where
    S: tokio::io::AsyncRead + Unpin,
{
    let mut out = Vec::new();
    let mut buf = [0u8; 4096];
    loop {
        match timeout(Duration::from_millis(200), stream.read(&mut buf)).await {
            Ok(Ok(0)) | Ok(Err(_)) | Err(_) => break,
            Ok(Ok(n)) => out.extend_from_slice(&buf[..n]),
        }
    }
    out
}

#[tokio::test]
async fn connect_uses_request_target_not_host() {
    let req = b"CONNECT example.com:8443 HTTP/1.1\r\nHost: other.example:443\r\n\r\n";
    let (cr, _stream, mut peer) = inbound(req).await.unwrap();
    assert_eq!((cr.addr.as_str(), cr.port), ("example.com", 8443));

    let resp = collect(&mut peer).await;
    assert!(
        String::from_utf8_lossy(&resp).contains("200 Connection Established"),
        "{resp:?}"
    );
}

#[tokio::test]
async fn connect_falls_back_to_host_when_target_has_no_authority() {
    let req = b"CONNECT * HTTP/1.1\r\nHost: example.com:8443\r\n\r\n";
    let (cr, _stream, _peer) = inbound(req).await.unwrap();
    assert_eq!((cr.addr.as_str(), cr.port), ("example.com", 8443));
}

#[tokio::test]
async fn connect_ipv6_bracketed() {
    let req = b"CONNECT [::1]:8443 HTTP/1.1\r\nHost: [::1]:8443\r\n\r\n";
    let (cr, _stream, _peer) = inbound(req).await.unwrap();
    assert_eq!((cr.addr.as_str(), cr.port), ("::1", 8443));
}

#[tokio::test]
async fn connect_ipv6_without_port_is_error() {
    let req = b"CONNECT [::1] HTTP/1.1\r\nHost: [::1]\r\n\r\n";
    let err = inbound_err(req).await;
    assert!(err.contains("missing port"), "{err}");
}

#[tokio::test]
async fn connect_bad_port_is_error_even_with_good_host() {
    let req = b"CONNECT example.com:abc HTTP/1.1\r\nHost: example.com:443\r\n\r\n";
    let err = inbound_err(req).await;
    assert!(err.contains("bad port"), "{err}");
}

#[tokio::test]
async fn connect_bare_ipv6_is_error() {
    let req = b"CONNECT ::1:8443 HTTP/1.1\r\nHost: [::1]:8443\r\n\r\n";
    let err = inbound_err(req).await;
    assert!(err.contains("bad authority"), "{err}");
}

#[tokio::test]
async fn connect_replays_tunnel_bytes_from_same_read() {
    let req = b"CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\n\r\nHELLO";
    let (cr, mut stream, _peer) = inbound(req).await.unwrap();
    assert_eq!((cr.addr.as_str(), cr.port), ("example.com", 443));
    let replayed = collect(&mut stream).await;
    assert!(
        String::from_utf8_lossy(&replayed).contains("HELLO"),
        "{replayed:?}"
    );
}

#[tokio::test]
async fn absolute_form_rewrites_to_origin() {
    let req = b"GET http://127.0.0.1:10812/path?q=1 HTTP/1.1\r\nHost: 127.0.0.1:10812\r\nUser-Agent: hey\r\n\r\n";
    let (cr, mut stream, _peer) = inbound(req).await.unwrap();
    assert_eq!((cr.addr.as_str(), cr.port), ("127.0.0.1", 10812));

    let head = String::from_utf8_lossy(&collect(&mut stream).await).into_owned();
    assert!(head.starts_with("GET /path?q=1 HTTP/1.1\r\n"), "{head}");
    assert!(head.contains("User-Agent: hey\r\n"), "{head}");
}

#[tokio::test]
async fn absolute_form_defaults_port_80_and_root() {
    let req = b"GET http://example.com HTTP/1.1\r\nHost: example.com\r\n\r\n";
    let (cr, mut stream, _peer) = inbound(req).await.unwrap();
    assert_eq!((cr.addr.as_str(), cr.port), ("example.com", 80));
    let head = String::from_utf8_lossy(&collect(&mut stream).await).into_owned();
    assert!(head.starts_with("GET / HTTP/1.1\r\n"), "{head}");
}

#[tokio::test]
async fn absolute_form_strips_userinfo() {
    let req = b"GET http://user:pass@example.com:8080/x HTTP/1.1\r\nHost: example.com:8080\r\n\r\n";
    let (cr, _stream, _peer) = inbound(req).await.unwrap();
    assert_eq!((cr.addr.as_str(), cr.port), ("example.com", 8080));
}

#[tokio::test]
async fn absolute_form_ipv6() {
    let req = b"GET http://[::1]:8080/x HTTP/1.1\r\nHost: [::1]:8080\r\n\r\n";
    let (cr, _stream, _peer) = inbound(req).await.unwrap();
    assert_eq!((cr.addr.as_str(), cr.port), ("::1", 8080));
}

#[tokio::test]
async fn origin_form_uses_host_header() {
    let req = b"GET /a/b HTTP/1.1\r\nHost: example.com:8080\r\n\r\n";
    let (cr, mut stream, _peer) = inbound(req).await.unwrap();
    assert_eq!((cr.addr.as_str(), cr.port), ("example.com", 8080));
    let head = String::from_utf8_lossy(&collect(&mut stream).await).into_owned();
    assert!(head.starts_with("GET /a/b HTTP/1.1\r\n"), "{head}");
}

#[tokio::test]
async fn plain_replays_rewritten_request_then_body_from_same_read() {
    let req = b"GET http://127.0.0.1:10812/ HTTP/1.1\r\nHost: 127.0.0.1:10812\r\n\r\nBODY";
    let (cr, mut stream, _peer) = inbound(req).await.unwrap();
    assert_eq!((cr.addr.as_str(), cr.port), ("127.0.0.1", 10812));

    let out = String::from_utf8_lossy(&collect(&mut stream).await).into_owned();
    assert!(out.contains("GET / HTTP/1.1\r\n"), "{out:?}");
    assert!(out.contains("BODY"), "{out:?}");
    assert!(
        out.find("GET /").unwrap() < out.find("BODY").unwrap(),
        "body must follow the rewritten head: {out:?}"
    );
}

#[tokio::test]
async fn rejects_non_http_absolute_form() {
    let req = b"GET https://example.com/ HTTP/1.1\r\nHost: example.com\r\n\r\n";
    let err = inbound_err(req).await;
    assert!(err.contains("only CONNECT or absolute-form"), "{err}");
}

#[tokio::test]
async fn inbound_head_split_across_reads() {
    let (mut peer, sock) = duplex(65536);
    let writer = tokio::spawn(async move {
        peer.write_all(b"CONNECT example.co").await.unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        peer.write_all(b"m:443 HTTP/1.1\r\nHost: example.com:443\r\n\r\n")
            .await
            .unwrap();
        peer
    });

    let mut cx = Cx::default();
    let out = timeout(
        Duration::from_secs(3),
        inbound_layer().call(Input::Stream(Box::pin(sock) as BoxedStream), &mut cx),
    )
    .await
    .expect("inbound parse timed out")
    .unwrap();
    assert!(matches!(out, Output::Stream(_)));
    let cr = cx.get::<ConnectRequest>().unwrap();
    assert_eq!((cr.addr.as_str(), cr.port), ("example.com", 443));
    let _peer = writer.await.unwrap();
}

#[tokio::test]
async fn oversized_head_is_rejected() {
    let mut req = b"GET / HTTP/1.1\r\nHost: example.com\r\nX-Pad: ".to_vec();
    req.extend_from_slice(&[b'a'; 17 * 1024]);
    req.extend_from_slice(b"\r\n\r\n");
    let err = inbound_err(&req).await;
    assert!(err.contains("headers too large"), "{err}");
}

#[tokio::test]
async fn outbound_sends_connect_and_replays_tunnel_bytes() {
    let (mut peer, sock) = duplex(65536);
    // Response head and the first tunneled bytes in a single write,
    // buffered before the outbound layer reads.
    peer.write_all(b"HTTP/1.1 200 Connection Established\r\n\r\nTUNNEL")
        .await
        .unwrap();

    let mut cx = Cx::default();
    let out = outbound_layer("proxy.example:3128")
        .call(Input::Stream(Box::pin(sock) as BoxedStream), &mut cx)
        .await
        .unwrap();
    let mut stream = match out {
        Output::Stream(s) => s,
        _ => panic!("http-proxy must give Stream"),
    };

    let sent = String::from_utf8_lossy(&collect(&mut peer).await).into_owned();
    assert!(
        sent.starts_with("CONNECT proxy.example:3128 HTTP/1.1\r\n"),
        "{sent:?}"
    );

    let replayed = collect(&mut stream).await;
    assert!(
        String::from_utf8_lossy(&replayed).contains("TUNNEL"),
        "{replayed:?}"
    );
}

#[tokio::test]
async fn outbound_non_200_is_error() {
    let (mut peer, sock) = duplex(65536);
    peer.write_all(b"HTTP/1.1 407 Proxy Authentication Required\r\n\r\n")
        .await
        .unwrap();

    let mut cx = Cx::default();
    let err = match outbound_layer("proxy.example:3128")
        .call(Input::Stream(Box::pin(sock) as BoxedStream), &mut cx)
        .await
    {
        Ok(_) => panic!("expected non-200 proxy response to be rejected"),
        Err(e) => e,
    };
    assert!(format!("{err:#}").contains("expected 200"), "{err:#}");
}

#[test]
fn outbound_requires_addr() {
    let err = proxy_layer(Side::Outbound, "")
        .err()
        .expect("outbound http-proxy without addr must fail to build");
    assert!(format!("{err:#}").contains("Need addr"), "{err:#}");
}
