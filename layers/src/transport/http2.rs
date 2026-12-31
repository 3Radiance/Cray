use super::chunk::{ChunkRx, ChunkStream, ChunkTx};
use crate::profiles::{
    HeaderProfile, HttpHeadersConfig, get_http_headers, get_http2, get_or_build_http2,
};
use anyhow::{Result, anyhow, bail};
use bytes::Bytes;
use cray_core::{
    AsyncDatagramRead, AsyncDatagramWrite, BoxFuture, BoxedIncomingStream, BoxedStream, BuildCx,
    Cx, IncomingStream as CoreIncoming, Input, Layer, Output, Ports, Side, log_tag,
};
use http::{HeaderMap, Method, Request, Response};
use http2::client::{ResponseFuture, SendRequest};
use http2::{RecvStream, SendStream};
use serde::Deserialize;
use std::collections::VecDeque;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::task::{Context, Poll, ready};
use std::time::Duration;
use tokio::sync::mpsc;

use crate::{submit_docs, submit_layer};

submit_layer!("http2", build);
submit_docs!(
    "http2",
    "eng",
    include_str!("../../../docs/eng/transport/http2.md")
);
submit_docs!(
    "http2",
    "ru",
    include_str!("../../../docs/ru/transport/http2.md")
);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct H2Cfg {
    path: Option<String>,
    host: Option<String>,
    method: Option<String>,
    config: Option<String>,
    headers: Option<String>,
    mode: String,
}

enum Mode {
    Unary,
    Tunnel,
}

pub struct H2 {
    method: http::Method,
    authority: String,
    path: String,
    mode: Mode,
    profile: Option<String>,
    headers: Option<String>,
    side: Side,
}

pub fn build(params: &toml::Table, bcx: &BuildCx) -> Result<Box<dyn Layer>> {
    let cfg: H2Cfg = params.clone().try_into()?;
    let (Some(path), Some(host), Some(method)) = (cfg.path, cfg.host, cfg.method) else {
        bail!("http2 requires 'path', 'host' and 'method'");
    };

    if bcx.side == Side::Outbound {
        let Some(profile) = cfg.config.as_deref() else {
            bail!("http2 outbound requires 'config' (profile path)");
        };
        get_or_build_http2(profile).map_err(|e| anyhow!("http2 profile '{profile}': {e:#}"))?;
        get_http2(profile).map_err(|e| anyhow!("http2 profile '{profile}': {e:#}"))?;
        if let Some(h) = cfg.headers.as_deref() {
            get_http_headers(h).map_err(|e| anyhow!("http2 headers '{h}': {e:#}"))?;
        }
    } else if let Some(h) = cfg.headers.as_deref() {
        get_http_headers(h).map_err(|e| anyhow!("http2 headers '{h}': {e:#}"))?;
    }

    let method: http::Method = method
        .parse()
        .map_err(|e| anyhow!("http2: invalid method '{method}': {e}"))?;
    let mode = if bcx.side == Side::Outbound {
        let mode = match cfg.mode.as_str() {
            "unary" => Mode::Unary,
            "tunnel" => Mode::Tunnel,
            m => bail!("mode '{m}' dont support"),
        };
        mode
    } else {
        let mode = match cfg.mode.as_str() {
            "tunnel" => Mode::Tunnel,
            m => bail!("mode '{m}' dont support in inbound"),
        };
        mode
    };
    Ok(Box::new(H2 {
        method,
        authority: host,
        path,
        profile: cfg.config,
        headers: cfg.headers,
        side: bcx.side,
        mode,
    }))
}

fn headers_for(path: Option<&str>) -> Result<Arc<HttpHeadersConfig>> {
    match path {
        Some(p) => get_http_headers(p),
        None => Ok(Arc::new(HttpHeadersConfig::default())),
    }
}

async fn client_handshake(wire: BoxedStream, h2: &H2) -> Result<Output> {
    let sock = match h2.mode {
        Mode::Tunnel => tunnel_handshake(wire, h2).await?,
        Mode::Unary => unary_handshake(wire, h2).await?,
    };
    Ok(sock)
}

async fn tunnel_handshake(wire: BoxedStream, h2: &H2) -> Result<Output> {
    let profile = h2.profile.as_deref().expect("checked at build");
    log_tag!(
        trace,
        "H2",
        "Starting HTTP/2 client handshake for profile {}",
        profile
    );
    let builder = get_or_build_http2(profile)?;
    let headers = headers_for(h2.headers.as_deref())?;

    let (send_req, conn) = builder
        .handshake::<_, Bytes>(wire)
        .await
        .map_err(|e| anyhow!("h2 handshake failed: {e}"))?;

    tokio::spawn(async move {
        let _ = conn.await;
    });

    let req = build_request(
        &h2.method,
        h2.authority.as_str(),
        h2.path.as_str(),
        headers.clone(),
    )?;
    let mut send_req = send_req.ready().await?;
    let (resp_fut, send_stream) = send_req.send_request(req.body(())?, false)?;
    drop(send_req);

    log_tag!(
        trace,
        "H2",
        "HTTP/2 client connected to {}{}",
        h2.authority,
        h2.path
    );
    Ok(Output::Stream(Box::pin(ChunkStream::new(
        H2Rx::Pending(resp_fut),
        H2Tx(send_stream),
    ))))
}

async fn unary_handshake(wire: BoxedStream, h2: &H2) -> Result<Output> {
    let profile = h2.profile.as_deref().expect("checked at build");
    log_tag!(
        trace,
        "H2",
        "Starting HTTP/2 client handshake for profile {}",
        profile
    );
    let builder = get_or_build_http2(profile)?;
    let headers = headers_for(h2.headers.as_deref())?;

    let (send_req, conn) = builder
        .handshake::<_, Bytes>(wire)
        .await
        .map_err(|e| anyhow!("h2 handshake failed: {e}"))?;

    tokio::spawn(async move {
        let _ = conn.await;
    });

    let u = Unary::new(
        send_req,
        h2.method.clone(),
        h2.authority.clone(),
        h2.path.clone(),
        headers,
    );

    Ok(Output::Datagram(Box::pin(UnaryDatagram::new(u))))
}

struct UnaryIo {
    sr: SendRequest<Bytes>,
    open: VecDeque<ResponseFuture>,
    body: Option<RecvStream>,
    acc: Vec<u8>,
    method: http::Method,
    authority: String,
    path: String,
    headers: Arc<HttpHeadersConfig>,
}

impl UnaryIo {
    pub fn new(
        sr: SendRequest<Bytes>,
        method: http::Method,
        authority: String,
        path: String,
        headers: Arc<HttpHeadersConfig>,
    ) -> Self {
        Self {
            sr,
            open: VecDeque::new(),
            body: None,
            acc: Vec::new(),
            method,
            authority,
            path,
            headers,
        }
    }
}

#[derive(Clone)]
struct Unary {
    io: Arc<Mutex<UnaryIo>>,
}

impl Unary {
    pub fn new(
        sr: SendRequest<Bytes>,
        method: http::Method,
        authority: String,
        path: String,
        headers: Arc<HttpHeadersConfig>,
    ) -> Self {
        Self {
            io: Arc::new(Mutex::new(UnaryIo::new(
                sr, method, authority, path, headers,
            ))),
        }
    }
}

enum Step {
    Retry,
    Future(ResponseFuture),
}

impl ChunkRx for Unary {
    // One response = one chunk: frames of a single response are glued into
    // `acc` and only handed out whole when the body ends.
    fn poll_chunk(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<Option<Bytes>>> {
        loop {
            let step = {
                let mut guard = self.io.lock().unwrap_or_else(|e| e.into_inner());
                match guard.body.as_mut() {
                    Some(body) => match body.poll_data(cx) {
                        Poll::Ready(Some(Ok(c))) => {
                            let _ = body.flow_control().release_capacity(c.len());
                            guard.acc.extend_from_slice(&c);
                            Step::Retry
                        }
                        Poll::Ready(Some(Err(e))) => return Poll::Ready(Err(io_err(e))),
                        Poll::Ready(None) => {
                            guard.body = None;
                            if guard.acc.is_empty() {
                                return Poll::Ready(Err(io_err("unary: empty body")));
                            }
                            return Poll::Ready(Ok(Some(Bytes::from(std::mem::take(
                                &mut guard.acc,
                            )))));
                        }
                        Poll::Pending => return Poll::Pending,
                    },
                    None => match guard.open.pop_front() {
                        Some(f) => Step::Future(f),
                        None => return Poll::Pending,
                    },
                }
            };
            let mut fut = match step {
                Step::Retry => continue,
                Step::Future(f) => f,
            };
            let resp = match Pin::new(&mut fut).poll(cx) {
                Poll::Pending => {
                    self.io
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .open
                        .push_front(fut);
                    return Poll::Pending;
                }
                Poll::Ready(Err(e)) => return Poll::Ready(Err(io_err(e))),
                Poll::Ready(Ok(r)) => r,
            };

            if !resp.status().is_success() {
                return Poll::Ready(Err(io_err(format!("unary status {}", resp.status()))));
            }

            {
                let mut guard = self.io.lock().unwrap_or_else(|e| e.into_inner());
                guard.body = Some(resp.into_body());
                guard.acc.clear();
            }
            // loop: drain the stored body into acc until it ends
        }
    }
}

impl ChunkTx for Unary {
    fn poll_send(&mut self, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        let mut io = self.io.lock().unwrap_or_else(|e| e.into_inner());
        if io.method != Method::GET {
            if buf.is_empty() {
                return Poll::Ready(Ok(0));
            }
        }
        let _ = ready!(io.sr.poll_ready(cx)).map_err(io_err)?;
        let req = build_request(
            &io.method,
            io.authority.as_str(),
            io.path.as_str(),
            io.headers.clone(),
        )
        .map_err(io_err)?;
        let resp = if io.method != Method::GET {
            let (resp, mut stream) = io
                .sr
                .send_request(req.body(()).map_err(io_err)?, false)
                .map_err(io_err)?;
            stream
                .send_data(Bytes::copy_from_slice(buf), true)
                .map_err(io_err)?;
            resp
        } else {
            let (resp, _) = io
                .sr
                .send_request(req.body(()).map_err(io_err)?, true)
                .map_err(io_err)?;
            resp
        };
        log_tag!(
            trace,
            "H2",
            "HTTP/2 client connected to {}{}",
            io.authority,
            io.path
        );
        io.open.push_back(resp);
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_finish(&mut self, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

struct UnaryDatagram {
    inner: Unary,
}

impl UnaryDatagram {
    pub fn new(inner: Unary) -> Self {
        Self { inner }
    }
}

impl AsyncDatagramRead for UnaryDatagram {
    fn poll_recv(
        &mut self,
        cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match ready!(self.inner.poll_chunk(cx))? {
            Some(data) => {
                if data.len() > buf.remaining() {
                    return Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "unary datagram too large: {} > remaining {}",
                            data.len(),
                            buf.remaining()
                        ),
                    )));
                }
                buf.put_slice(&data);
                Poll::Ready(Ok(()))
            }
            None => Poll::Ready(Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "unary datagram closed",
            ))),
        }
    }
}

impl AsyncDatagramWrite for UnaryDatagram {
    fn poll_send(&mut self, cx: &mut Context<'_>, buf: &[u8]) -> Poll<std::io::Result<()>> {
        let n = ready!(self.inner.poll_send(cx, buf))?;
        if n != buf.len() {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::WriteZero,
                format!("unary short send: {n} of {}", buf.len()),
            )));
        }
        Poll::Ready(Ok(()))
    }
}

fn io_err(e: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> io::Error {
    io::Error::new(io::ErrorKind::Other, e)
}

struct Channel(mpsc::Receiver<BoxedStream>);

impl CoreIncoming for Channel {
    fn accept(&mut self) -> cray_core::BoxFuture<'_, Option<BoxedStream>> {
        Box::pin(async move { self.0.recv().await })
    }
}

fn build_request(
    method: &http::Method,
    authority: &str,
    path: &str,
    headers: Arc<HttpHeadersConfig>,
) -> Result<http::request::Builder> {
    let mut req = Request::builder()
        .method(method.clone())
        .uri(format!("https://{}{}", authority, path));
    for (k, v) in headers.apply_http_headers(method, &HeaderMap::new())? {
        req = req.header(k, v);
    }
    Ok(req)
}

fn build_reject_response(
    cfg: Option<&HttpHeadersConfig>,
    status: u16,
    body: Option<&[u8]>,
) -> anyhow::Result<Response<()>> {
    let mut b = Response::builder().status(status);
    let mut content_type = false;
    if let Some(cfg) = cfg {
        for (k, v) in cfg.apply_reject_headers()? {
            if k == http::header::CONTENT_TYPE {
                content_type = true;
            }
            b = b.header(k.as_str(), v.as_ref());
        }
    }
    if body.is_some() && !content_type {
        b = b.header("content-type", "text/html");
    }
    Ok(b.body(()).unwrap())
}

fn build_response(cfg: Option<&HttpHeadersConfig>) -> anyhow::Result<Response<()>> {
    let mut b = Response::builder().status(200);
    let mut content_type = false;
    if let Some(cfg) = cfg {
        for (k, v) in cfg.apply_response_headers(&http::Method::POST)? {
            if k == http::header::CONTENT_TYPE {
                content_type = true;
            }
            b = b.header(k.as_str(), v.as_ref());
        }
    }
    if !content_type {
        b = b.header("content-type", "application/octet-stream");
    }
    Ok(b.body(()).unwrap())
}

async fn server_handshake(plain: BoxedStream, h2: &H2) -> Result<BoxedIncomingStream> {
    log_tag!(
        trace,
        "H2",
        "Starting HTTP/2 server for path {} method {}",
        h2.path,
        h2.method
    );
    let mut builder = http2::server::Builder::new();
    builder
        .max_concurrent_streams(128)
        .initial_window_size(1 << 20)
        .initial_connection_window_size(4 << 20);

    let mut conn = builder
        .handshake::<_, Bytes>(plain)
        .await
        .map_err(|e| anyhow!("h2 handshake failed: {e}"))?;

    let headers = match h2.headers.as_deref() {
        Some(p) => Some(get_http_headers(p)?),
        None => None,
    };
    let reject_status = headers.as_ref().map(|c| c.reject_status()).unwrap_or(404);
    let reject_body = headers
        .as_ref()
        .and_then(|c| c.reject_body().map(|b| b.to_vec()));

    let (tx, rx) = mpsc::channel(64);
    let (method, path, authority) = (h2.method.clone(), h2.path.clone(), h2.authority.clone());
    log_tag!(debug, "H2", "HTTP/2 listener ready");

    tokio::spawn(async move {
        while let Some(res) = conn.accept().await {
            let Ok((req, mut respond)) = res else { break };

            if req.method() != method
                || req.uri().path() != path
                || req.uri().host().is_none_or(|h| h != authority)
            {
                let Ok(r) = build_reject_response(
                    headers.as_deref(),
                    reject_status,
                    reject_body.as_deref(),
                ) else {
                    continue;
                };
                let _ = match reject_body.as_deref() {
                    Some(body) => {
                        let Ok(mut stream) = respond.send_response(r, false) else {
                            continue;
                        };
                        stream.send_data(Bytes::copy_from_slice(body), true)
                    }
                    None => respond.send_response(r, true).map(|_| ()),
                };
                continue;
            }

            let r = match build_response(headers.as_deref()) {
                Ok(r) => r,
                Err(e) => {
                    log_tag!(trace, "H2", "failed to build response: {e}");
                    continue;
                }
            };
            let Ok(send) = respond.send_response(r, false) else {
                continue;
            };

            let stream: BoxedStream =
                Box::pin(ChunkStream::new(H2Rx::Body(req.into_body()), H2Tx(send)));

            if tx.send(stream).await.is_err() {
                break;
            }
        }
    });

    Ok(Box::new(Channel(rx)))
}

impl Layer for H2 {
    fn ports(&self) -> Ports {
        match self.side {
            Side::Outbound => match self.mode {
                Mode::Tunnel => Ports::WRAP,
                Mode::Unary => Ports::STREAM_DGRAM,
            },
            Side::Inbound => Ports::ACCEPT,
        }
    }

    fn default_timeout(&self) -> Option<Duration> {
        Some(Duration::from_secs(5))
    }

    fn call<'a>(&'a self, input: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let stream = input.stream()?;
            match self.side {
                Side::Inbound => Ok(Output::Streams(server_handshake(stream, self).await?)),
                Side::Outbound => Ok(client_handshake(stream, self).await?),
            }
        })
    }
}

enum H2Rx {
    Pending(ResponseFuture),
    Body(RecvStream),
    Done,
}

impl ChunkRx for H2Rx {
    fn poll_chunk(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<Option<Bytes>>> {
        loop {
            match self {
                H2Rx::Pending(fut) => {
                    let resp = ready!(Pin::new(fut).poll(cx)).map_err(io::Error::other)?;
                    if !resp.status().is_success() {
                        log_tag!(warn, "H2", "unexpected status {}", resp.status());
                        return Poll::Ready(Err(io::Error::other(format!(
                            "status {}",
                            resp.status()
                        ))));
                    }
                    *self = H2Rx::Body(resp.into_body());
                }
                H2Rx::Body(body) => match ready!(body.poll_data(cx)) {
                    Some(Ok(chunk)) => {
                        let _ = body.flow_control().release_capacity(chunk.len());
                        return Poll::Ready(Ok(Some(chunk)));
                    }
                    Some(Err(e)) => return Poll::Ready(Err(io::Error::other(e))),
                    None => {
                        *self = H2Rx::Done;
                        return Poll::Ready(Ok(None));
                    }
                },
                H2Rx::Done => return Poll::Ready(Ok(None)),
            }
        }
    }
}

struct H2Tx(SendStream<Bytes>);

impl ChunkTx for H2Tx {
    fn poll_send(&mut self, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        self.0.reserve_capacity(buf.len());
        match ready!(self.0.poll_capacity(cx)) {
            None => Poll::Ready(Err(io::ErrorKind::BrokenPipe.into())),
            Some(Err(e)) => Poll::Ready(Err(io::Error::other(e))),
            Some(Ok(n)) => {
                if n == 0 {
                    cx.waker().wake_by_ref();
                    return Poll::Pending;
                }
                let n = n.min(buf.len());
                self.0
                    .send_data(Bytes::copy_from_slice(&buf[..n]), false)
                    .map_err(io::Error::other)?;
                Poll::Ready(Ok(n))
            }
        }
    }
    fn poll_finish(&mut self, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.0
            .send_data(Bytes::new(), true)
            .map_err(io::Error::other)?;
        Poll::Ready(Ok(()))
    }
}
