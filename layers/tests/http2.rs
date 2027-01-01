use bytes::Bytes;
use cray_core::*;
use http::Request;
use std::path::PathBuf;
use tokio::io::{AsyncReadExt, AsyncWriteExt, duplex};

fn bcx(side: Side) -> BuildCx {
    BuildCx {
        side,
        chains: Default::default(),
        reg: Default::default(),
        input: Port::Nothing,
    }
}

const FP_TOML: &str = r#"
[settings]
header_table_size = 4096
enable_push = false
initial_window_size = 65535
max_frame_size = 16384
"#;

fn write_two(tag: &str, fp_content: &str, hdr_content: &str) -> (PathBuf, PathBuf) {
    let dir = std::env::temp_dir().join(format!(
        "cray-h2-test-{tag}-{}-{}",
        std::process::id(),
        rand::random::<u64>()
    ));
    std::fs::create_dir_all(&dir).expect("create temp dir");
    let fp_path = dir.join("fingerprint.toml");
    let hdr_path = dir.join("headers.toml");
    std::fs::write(&fp_path, fp_content).expect("write fingerprint");
    std::fs::write(&hdr_path, hdr_content).expect("write headers");
    (fp_path, hdr_path)
}

fn write_profile(tag: &str, headers_content: &str) -> (PathBuf, PathBuf) {
    write_two(tag, FP_TOML, headers_content)
}

fn make_flat_profile(tag: &str) -> (PathBuf, PathBuf) {
    write_profile(
        tag,
        r#"
[http_headers]
"user-agent" = "cray-test"
"#,
    )
}

fn make_response_reject_profile(tag: &str, body_path: &str) -> (PathBuf, PathBuf) {
    write_profile(
        tag,
        &format!(
            r#"
reject_status = 505

[response]
headers_order = ["server", "content-type"]

[response.http_headers]
server = "cray-test"
content-type = "application/grpc"

[reject]
headers_order = ["x-reject", "content-type"]
body_path = "{body_path}"

[reject.http_headers]
x-reject = "cray-page"
content-type = "text/html"
"#
        ),
    )
}

fn build_http2(
    host: &str,
    path: &str,
    method: &str,
    mode: &str,
    fp: Option<&str>,
    hdr: Option<&str>,
    side: Side,
) -> anyhow::Result<Box<dyn Layer>> {
    let mut reg = Registry::new();
    cray_layers::register(&mut reg);
    let factory = reg.get("http2").expect("http2 is registered");
    let mut toml_str = format!(
        r#"
host = "{host}"
path = "{path}"
method = "{method}"
mode = "{mode}"
"#
    );
    if let Some(fp) = fp {
        toml_str.push_str(&format!("config = \"{fp}\"\n"));
    }
    if let Some(hdr) = hdr {
        toml_str.push_str(&format!("headers = \"{hdr}\"\n"));
    }
    let params: toml::Table = toml_str.parse().unwrap();
    factory(&params, &bcx(side))
}

async fn read_body(mut body: http2::RecvStream) -> Vec<u8> {
    let mut out = Vec::new();
    loop {
        let done = std::future::poll_fn(|cx| match body.poll_data(cx) {
            std::task::Poll::Pending => std::task::Poll::Pending,
            std::task::Poll::Ready(None) => std::task::Poll::Ready(true),
            std::task::Poll::Ready(Some(Err(_))) => std::task::Poll::Ready(true),
            std::task::Poll::Ready(Some(Ok(chunk))) => {
                let _ = body.flow_control().release_capacity(chunk.len());
                out.extend_from_slice(&chunk);
                std::task::Poll::Ready(false)
            }
        })
        .await;
        if done {
            break;
        }
    }
    out
}

fn assert_header(resp: &http::Response<http2::RecvStream>, name: &str, expected: &str) {
    let got = resp
        .headers()
        .get(name)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_else(|| panic!("missing header '{name}'"));
    assert_eq!(got, expected, "unexpected value of header '{name}'");
}

#[tokio::test]
async fn test_http2_roundtrip_data() {
    let (fp, hdr) = make_flat_profile("roundtrip");
    let (fp_str, hdr_str) = (fp.to_str().unwrap(), hdr.to_str().unwrap());

    let server_layer = build_http2(
        "127.0.0.1",
        "/tun",
        "POST",
        "Tunnel",
        Some(fp_str),
        Some(hdr_str),
        Side::Inbound,
    )
    .expect("server build");
    let client_layer = build_http2(
        "127.0.0.1",
        "/tun",
        "POST",
        "Tunnel",
        Some(fp_str),
        Some(hdr_str),
        Side::Outbound,
    )
    .expect("client build");

    let (client_wire, server_wire) = duplex(1 << 20);

    let server_handle = tokio::spawn(async move {
        let mut cx = Cx::default();
        let output = server_layer
            .call(Input::Stream(Box::pin(server_wire)), &mut cx)
            .await
            .expect("server handshake");
        match output {
            Output::Streams(inc) => inc,
            _ => panic!("expected Output::Streams"),
        }
    });

    let client_handle = tokio::spawn(async move {
        let mut cx = Cx::default();
        let output = client_layer
            .call(Input::Stream(Box::pin(client_wire)), &mut cx)
            .await
            .expect("client handshake");
        match output {
            Output::Stream(s) => s,
            _ => panic!("expected Output::Stream"),
        }
    });

    let (mut incoming, mut client_stream) = tokio::try_join!(
        async { server_handle.await.map_err(|e| anyhow::anyhow!(e)) },
        async { client_handle.await.map_err(|e| anyhow::anyhow!(e)) }
    )
    .expect("handshakes finished");

    let mut server_stream =
        tokio::time::timeout(std::time::Duration::from_secs(5), incoming.accept())
            .await
            .expect("accept timed out")
            .expect("accepted stream");

    let msg_from_client = b"hello from client over h2!";
    client_stream
        .write_all(msg_from_client)
        .await
        .expect("client write");

    let mut buf = vec![0u8; msg_from_client.len()];
    server_stream
        .read_exact(&mut buf)
        .await
        .expect("server read");
    assert_eq!(buf, msg_from_client);

    let msg_from_server = b"hello back from server over h2!";
    server_stream
        .write_all(msg_from_server)
        .await
        .expect("server write");

    let mut buf2 = vec![0u8; msg_from_server.len()];
    client_stream
        .read_exact(&mut buf2)
        .await
        .expect("client read");
    assert_eq!(buf2, msg_from_server);
}

#[tokio::test]
async fn test_http2_response_headers_and_reject_page() {
    let html = "<html><body>cray says no</body></html>";
    let body_path = std::env::temp_dir().join(format!(
        "cray-h2-reject-{}-{}.html",
        std::process::id(),
        rand::random::<u64>()
    ));
    std::fs::write(&body_path, html).expect("write reject page");

    let (fp, hdr) = make_response_reject_profile("resp-reject", body_path.to_str().unwrap());
    let (fp_str, hdr_str) = (
        fp.to_str().unwrap().to_string(),
        hdr.to_str().unwrap().to_string(),
    );

    let server_layer = build_http2(
        "127.0.0.1",
        "/tun",
        "POST",
        "Tunnel",
        Some(&fp_str),
        Some(&hdr_str),
        Side::Inbound,
    )
    .expect("server build");

    let (client_wire, server_wire) = duplex(1 << 20);
    tokio::spawn(async move {
        let mut cx = Cx::default();
        let output = server_layer
            .call(Input::Stream(Box::pin(server_wire)), &mut cx)
            .await
            .expect("server handshake");
        match output {
            Output::Streams(mut incoming) => {
                // Keep the acceptor alive so the server keeps answering probes.
                while incoming.accept().await.is_some() {}
            }
            _ => panic!("expected Output::Streams"),
        }
    });

    let (send_req, conn) = http2::client::handshake(client_wire)
        .await
        .expect("client handshake");
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let mut sr = send_req.ready().await.expect("client ready");

    // Matching request -> 200 with the [response] headers.
    let req = Request::builder()
        .method("POST")
        .uri("https://127.0.0.1/tun")
        .body(())
        .unwrap();
    let (resp, _stream) = sr.send_request(req, true).expect("send matching probe");
    let resp = resp.await.expect("success response");

    assert_eq!(resp.status().as_u16(), 200);
    assert_header(&resp, "server", "cray-test");
    assert_header(&resp, "content-type", "application/grpc");

    // Non-matching request -> reject_status with the [reject] headers and body.
    let req = Request::builder()
        .method("GET")
        .uri("https://127.0.0.1/wrong")
        .body(())
        .unwrap();
    let (resp2, _stream) = sr.send_request(req, true).expect("send reject probe");
    let resp2 = resp2.await.expect("reject response");

    assert_eq!(resp2.status().as_u16(), 505);
    assert_header(&resp2, "x-reject", "cray-page");
    assert_header(&resp2, "content-type", "text/html");
    assert_eq!(read_body(resp2.into_body()).await, html.as_bytes());
}

#[tokio::test]
async fn test_http2_unary_mode_validation() {
    let (fp, hdr) = write_profile(
        "unary-validation",
        "[http_headers]\n\"user-agent\" = \"cray-test\"\n",
    );
    let (fp_str, hdr_str) = (fp.to_str().unwrap(), hdr.to_str().unwrap());

    assert!(
        build_http2(
            "example.com",
            "/tun",
            "POST",
            "Tunnel",
            Some(fp_str),
            Some(hdr_str),
            Side::Outbound
        )
        .is_ok()
    );
    assert!(
        build_http2(
            "example.com",
            "/tun",
            "POST",
            "Unary",
            Some(fp_str),
            Some(hdr_str),
            Side::Outbound
        )
        .is_ok()
    );
    assert!(
        build_http2(
            "example.com",
            "/tun",
            "POST",
            "nope",
            Some(fp_str),
            Some(hdr_str),
            Side::Outbound
        )
        .is_err()
    );
    // inbound supports tunnel only
    assert!(
        build_http2(
            "example.com",
            "/tun",
            "POST",
            "Tunnel",
            Some(fp_str),
            Some(hdr_str),
            Side::Inbound
        )
        .is_ok()
    );
    assert!(
        build_http2(
            "example.com",
            "/tun",
            "POST",
            "Unary",
            Some(fp_str),
            Some(hdr_str),
            Side::Inbound
        )
        .is_err()
    );

    // missing mode field
    let mut reg = Registry::new();
    cray_layers::register(&mut reg);
    let factory = reg.get("http2").unwrap();
    let no_mode: toml::Table = format!(
        r#"host = "example.com"
path = "/tun"
method = "POST"
config = "{fp_str}"
headers = "{hdr_str}""#
    )
    .parse()
    .unwrap();
    match factory(&no_mode, &bcx(Side::Outbound)) {
        Ok(_) => panic!("missing mode must be rejected"),
        Err(e) => assert!(
            format!("{e:#}").contains("mode"),
            "missing mode must be named, got: {e:#}"
        ),
    }
}

/// Raw H2 server speaking unary: one request -> one 200 echo response.
async fn run_unary_echo_server(wire: tokio::io::DuplexStream) {
    let mut conn = http2::server::handshake(wire)
        .await
        .expect("server handshake");
    while let Some(res) = conn.accept().await {
        let Ok((req, mut respond)) = res else {
            break;
        };
        assert_eq!(req.method(), http::Method::POST);
        assert_eq!(req.uri().path(), "/dns");
        assert_eq!(
            req.headers()
                .get("content-type")
                .and_then(|v| v.to_str().ok()),
            Some("application/dns-message"),
            "unary must carry profile headers"
        );
        let mut body = req.into_body();
        let mut buf = Vec::new();
        while let Some(chunk) = body.data().await {
            let chunk = chunk.expect("body data");
            body.flow_control()
                .release_capacity(chunk.len())
                .expect("release");
            buf.extend_from_slice(&chunk);
        }
        let r = http::Response::builder().status(200).body(()).unwrap();
        let mut send = respond.send_response(r, false).expect("send response head");
        send.send_data(Bytes::from(buf), true).expect("send echo");
    }
}

async fn unary_client_stream(fp: &str, hdr: &str, wire: tokio::io::DuplexStream) -> BoxedDatagram {
    let client_layer = build_http2(
        "127.0.0.1",
        "/dns",
        "POST",
        "Unary",
        Some(fp),
        Some(hdr),
        Side::Outbound,
    )
    .expect("client build");
    let mut cx = Cx::default();
    match client_layer
        .call(Input::Stream(Box::pin(wire)), &mut cx)
        .await
        .expect("client handshake")
    {
        Output::Datagram(s) => s,
        _ => panic!("expected Output::Datagram"),
    }
}

fn dns_headers(tag: &str) -> (std::path::PathBuf, std::path::PathBuf) {
    write_profile(
        tag,
        r#"
[http_headers]
"content-type" = "application/dns-message"
"user-agent" = "cray-test"
"#,
    )
}

#[tokio::test]
async fn test_http2_unary_single_request_response() {
    let (fp, hdr) = dns_headers("unary-single");
    let (fp_str, hdr_str) = (fp.to_str().unwrap(), hdr.to_str().unwrap());
    let (client_wire, server_wire) = duplex(1 << 20);
    tokio::spawn(async move { run_unary_echo_server(server_wire).await });

    let mut stream = unary_client_stream(fp_str, hdr_str, client_wire).await;
    let query = b"\x12\x34\x01\x00query-payload";
    stream.send(query).await.expect("send query");
    let mut buf = vec![0u8; query.len()];
    let n = stream.recv(&mut buf).await.expect("recv answer");
    assert_eq!(n, query.len());
    assert_eq!(&buf, query, "unary answer must equal the query echo");
}

#[tokio::test]
async fn test_http2_unary_sequential_responses_in_order() {
    let (fp, hdr) = dns_headers("unary-order");
    let (fp_str, hdr_str) = (fp.to_str().unwrap(), hdr.to_str().unwrap());
    let (client_wire, server_wire) = duplex(1 << 20);
    tokio::spawn(async move { run_unary_echo_server(server_wire).await });

    let mut stream = unary_client_stream(fp_str, hdr_str, client_wire).await;
    for query in [b"first-query".as_slice(), b"second-query-longer".as_slice()] {
        stream.send(query).await.expect("send query");
        let mut buf = vec![0u8; query.len()];
        let n = stream.recv(&mut buf).await.expect("recv answer");
        assert_eq!(n, query.len());
        assert_eq!(&buf, query, "answers must come back in request order");
    }
}

#[tokio::test]
async fn test_http2_unary_non200_is_read_error() {
    let (fp, hdr) = dns_headers("unary-reject");
    let (fp_str, hdr_str) = (fp.to_str().unwrap(), hdr.to_str().unwrap());
    let (client_wire, server_wire) = duplex(1 << 20);
    tokio::spawn(async move {
        let mut conn = http2::server::handshake(server_wire)
            .await
            .expect("server handshake");
        while let Some(res) = conn.accept().await {
            let Ok((_req, mut respond)) = res else {
                break;
            };
            let r = http::Response::builder().status(500).body(()).unwrap();
            let _ = respond.send_response(r, true);
        }
    });

    let mut stream = unary_client_stream(fp_str, hdr_str, client_wire).await;
    stream.send(b"query").await.expect("send query");
    let mut buf = [0u8; 5];
    assert!(
        stream.recv(&mut buf).await.is_err(),
        "non-200 unary response must surface as a receive error"
    );
}

#[tokio::test]
async fn test_http2_unary_multiframe_response_glued_into_one_read() {
    let (fp, hdr) = dns_headers("unary-multiframe");
    let (fp_str, hdr_str) = (fp.to_str().unwrap(), hdr.to_str().unwrap());
    let (client_wire, server_wire) = duplex(1 << 20);
    tokio::spawn(async move {
        let mut conn = http2::server::handshake(server_wire)
            .await
            .expect("server handshake");
        while let Some(res) = conn.accept().await {
            let Ok((req, mut respond)) = res else { break };
            let mut body = req.into_body();
            while let Some(chunk) = body.data().await {
                let chunk = chunk.expect("body data");
                body.flow_control()
                    .release_capacity(chunk.len())
                    .expect("release");
            }
            let r = http::Response::builder().status(200).body(()).unwrap();
            let mut send = respond.send_response(r, false).expect("send head");
            send.send_data(Bytes::from_static(b"hello-"), false)
                .expect("send frame 1");
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            let _ = send.send_data(Bytes::from_static(b"world"), true);
        }
    });

    let mut stream = unary_client_stream(fp_str, hdr_str, client_wire).await;
    stream.send(b"query").await.expect("send query");
    // One recv() must return the whole glued response, not just frame 1.
    let mut buf = vec![0u8; 11];
    let n = tokio::time::timeout(std::time::Duration::from_secs(3), stream.recv(&mut buf))
        .await
        .expect("recv timed out")
        .expect("recv answer");
    assert_eq!(n, 11, "one recv must return the glued response");
    assert_eq!(&buf, b"hello-world");
}

#[tokio::test]
async fn test_http2_unary_small_buffer_is_error_not_split() {
    let (fp, hdr) = dns_headers("unary-small-buf");
    let (fp_str, hdr_str) = (fp.to_str().unwrap(), hdr.to_str().unwrap());
    let (client_wire, server_wire) = duplex(1 << 20);
    tokio::spawn(async move { run_unary_echo_server(server_wire).await });

    let mut dgram = unary_client_stream(fp_str, hdr_str, client_wire).await;
    dgram.send(b"hello").await.expect("send query");
    let mut small = [0u8; 2];
    let err = dgram
        .recv(&mut small)
        .await
        .expect_err("oversized datagram must fail");
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);

    // The oversized response was dropped as one message; the next response
    // is delivered whole and not glued to its tail.
    dgram.send(b"ok").await.expect("send second query");
    let mut buf = [0u8; 2];
    let n = dgram.recv(&mut buf).await.expect("recv second answer");
    assert_eq!(n, 2);
    assert_eq!(&buf, b"ok");
}

#[tokio::test]
async fn test_http2_unary_get_sends_no_body() {
    let (fp, hdr) = dns_headers("unary-get");
    let (fp_str, hdr_str) = (fp.to_str().unwrap(), hdr.to_str().unwrap());
    let (client_wire, server_wire) = duplex(1 << 20);
    tokio::spawn(async move {
        let mut conn = http2::server::handshake(server_wire)
            .await
            .expect("server handshake");
        while let Some(res) = conn.accept().await {
            let Ok((req, mut respond)) = res else { break };
            assert_eq!(req.method(), http::Method::GET);
            let mut body = req.into_body();
            assert!(
                body.data().await.is_none(),
                "unary GET must end the stream with no body"
            );
            let r = http::Response::builder().status(200).body(()).unwrap();
            let mut send = respond.send_response(r, false).expect("send head");
            let _ = send.send_data(Bytes::from_static(b"ok"), true);
        }
    });

    let client_layer = build_http2(
        "127.0.0.1",
        "/dns",
        "GET",
        "Unary",
        Some(fp_str),
        Some(hdr_str),
        Side::Outbound,
    )
    .expect("client build");
    let mut cx = Cx::default();
    let mut stream = match client_layer
        .call(Input::Stream(Box::pin(client_wire)), &mut cx)
        .await
        .expect("client handshake")
    {
        Output::Datagram(s) => s,
        _ => panic!("expected Output::Datagram"),
    };
    stream.send(b"ignored").await.expect("send");
    let mut buf = [0u8; 2];
    let n = tokio::time::timeout(std::time::Duration::from_secs(3), stream.recv(&mut buf))
        .await
        .expect("recv timed out")
        .expect("recv answer");
    assert_eq!(n, 2);
    assert_eq!(&buf, b"ok");
}
