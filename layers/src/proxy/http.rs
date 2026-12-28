use anyhow::{Result, anyhow, bail};
use cray_core::{
    BoxFuture, BoxedStream, BuildCx, ConnectRequest, Cx, Input, Key, Layer, Output, Ports, Side,
    key, log_tag,
};
use serde::Deserialize;
use std::io::Cursor;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::time::Duration;

use crate::dns::register_domain;

use crate::{submit_docs, submit_layer};

submit_layer!("http-proxy", build);
submit_docs!(
    "http-proxy",
    "eng",
    include_str!("../../../docs/eng/proxy/http-proxy.md")
);
submit_docs!(
    "http-proxy",
    "ru",
    include_str!("../../../docs/ru/proxy/http-proxy.md")
);

pub const MAX_HEADER_BYTES: usize = 16 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HTTPConnectCfg {
    addr: Option<String>,
}

pub fn build(params: &toml::Table, bcx: &BuildCx) -> Result<Box<dyn Layer>> {
    let cfg: HTTPConnectCfg = params.clone().try_into()?;
    if cfg.addr.is_none() && bcx.side == Side::Outbound {
        return Err(anyhow!("Client HTTPConnect Need addr"));
    }
    Ok(Box::new(HTTPConnect {
        addr: cfg.addr.unwrap_or_default(),
        side: bcx.side,
    }))
}

pub struct HTTPConnect {
    addr: String,
    side: Side,
}

impl Layer for HTTPConnect {
    fn ports(&self) -> Ports {
        Ports::WRAP
    }

    fn requires(&self) -> Vec<Key> {
        Vec::new()
    }

    fn default_timeout(&self) -> Option<Duration> {
        Some(Duration::from_secs(5))
    }

    fn provides(&self) -> Vec<Key> {
        match self.side {
            Side::Inbound => vec![key::<ConnectRequest>()],
            _ => Vec::new(),
        }
    }

    fn call<'a>(&'a self, input: Input, cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            match self.side {
                Side::Inbound => {
                    let s = input.stream()?;
                    let (cr, stream) = Self::server(s).await?;
                    log_tag!(info, "HTTP-PROXY", "CONNECT {}:{}", cr.addr, cr.port);
                    let _ = register_domain(&cr.addr, false);
                    cx.put(cr);
                    Ok(Output::Stream(stream))
                }
                Side::Outbound => {
                    log_tag!(debug, "HTTP-PROXY", "CONNECT via proxy to {}", self.addr);
                    let s = input.stream()?;
                    let s = self.client(s, &self.addr).await?;
                    Ok(Output::Stream(s))
                }
            }
        })
    }
}

impl HTTPConnect {
    async fn server(mut s: BoxedStream) -> Result<(ConnectRequest, BoxedStream)> {
        let (parsed, tail) = read_head(&mut s, server_parse).await?;
        match parsed {
            ParsedInbound::Connect(cr) => {
                s.write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                    .await?;
                Ok((cr, with_prefix(tail, s)))
            }
            ParsedInbound::Plain { cr, mut prefix } => {
                prefix.extend_from_slice(&tail);
                Ok((cr, Box::pin(PrefixStream::new(prefix, s))))
            }
        }
    }

    async fn client(&self, mut s: BoxedStream, host: &str) -> Result<BoxedStream> {
        s.write_all(format!("CONNECT {host} HTTP/1.1\r\nHost: {host}\r\n\r\n").as_bytes())
            .await?;
        let ((), tail) = read_head(&mut s, client_parse).await?;
        Ok(with_prefix(tail, s))
    }
}

async fn read_head<T>(
    s: &mut BoxedStream,
    parse: impl Fn(&[u8]) -> Result<Option<(T, usize)>>,
) -> Result<(T, Vec<u8>)> {
    let mut buff = Vec::with_capacity(1024);
    let mut tmp = [0u8; 1024];

    loop {
        let n = s.read(&mut tmp).await?;
        if n == 0 {
            bail!("connection closed");
        }
        buff.extend_from_slice(&tmp[..n]);

        if buff.len() > MAX_HEADER_BYTES {
            bail!("headers too large");
        }

        if let Some((head, used)) = parse(&buff)? {
            return Ok((head, buff[used..].to_vec()));
        }
    }
}

fn with_prefix(tail: Vec<u8>, s: BoxedStream) -> BoxedStream {
    if tail.is_empty() {
        s
    } else {
        Box::pin(PrefixStream::new(tail, s))
    }
}

enum ParsedInbound {
    Connect(ConnectRequest),
    Plain { cr: ConnectRequest, prefix: Vec<u8> },
}

fn server_parse(buff: &[u8]) -> Result<Option<(ParsedInbound, usize)>> {
    let mut headers = [httparse::EMPTY_HEADER; 64];
    let mut req = httparse::Request::new(&mut headers);

    let used = match req.parse(buff) {
        Ok(httparse::Status::Complete(used)) => used,
        Ok(httparse::Status::Partial) => return Ok(None),
        Err(e) => bail!("failed to parse request: {e:?}"),
    };

    let method = req.method.ok_or_else(|| anyhow!("no method"))?;
    let path = req.path.ok_or_else(|| anyhow!("no path"))?;

    // CONNECT: target is the authority-form request-target
    // (`CONNECT host:port`, RFC 9110 §9.3.6). Fall back to the Host
    // header only when the target carries no authority.
    if method == "CONNECT" {
        let target = match path {
            p if !p.is_empty() && p != "*" => p,
            _ => host_header(&req)?,
        };
        let cr = parse_authority(target, None)?;
        return Ok(Some((ParsedInbound::Connect(cr), used)));
    }

    // Plain HTTP: clients (curl/hey) send absolute-form
    // `GET http://host:port/path HTTP/1.1` to a proxy. Extract the
    // authority as the target and rewrite the request line to
    // origin-form for the origin server.
    let version = req.version.unwrap_or(1);

    let (cr, origin) = if let Some(rest) = strip_http_scheme(path) {
        let end = rest.find(['/', '?']).unwrap_or(rest.len());
        let (authority, tail) = rest.split_at(end);
        let origin = if tail.starts_with('/') {
            tail.to_string()
        } else if tail.starts_with('?') {
            format!("/{tail}")
        } else {
            "/".to_string()
        };
        (parse_authority(authority, Some(80))?, origin)
    } else if path.starts_with('/') {
        (
            parse_authority(host_header(&req)?, Some(80))?,
            path.to_string(),
        )
    } else {
        bail!("only CONNECT or absolute-form http:// requests are supported");
    };

    let mut prefix = format!("{method} {origin} HTTP/1.{version}\r\n").into_bytes();
    for h in req.headers.iter().filter(|h| !h.name.is_empty()) {
        prefix.extend_from_slice(h.name.as_bytes());
        prefix.extend_from_slice(b": ");
        prefix.extend_from_slice(h.value);
        prefix.extend_from_slice(b"\r\n");
    }
    prefix.extend_from_slice(b"\r\n");

    Ok(Some((ParsedInbound::Plain { cr, prefix }, used)))
}

fn client_parse(buff: &[u8]) -> Result<Option<((), usize)>> {
    let mut headers = [httparse::EMPTY_HEADER; 64];
    let mut req = httparse::Response::new(&mut headers);

    match req.parse(buff) {
        Ok(httparse::Status::Complete(used)) => {
            if req.code != Some(200) {
                bail!("expected 200 response, got {:?}", req.code);
            }
            Ok(Some(((), used)))
        }
        Ok(httparse::Status::Partial) => Ok(None),
        Err(e) => bail!("failed to parse response: {e:?}"),
    }
}

fn host_header<'b>(req: &httparse::Request<'_, 'b>) -> Result<&'b str> {
    let host = req
        .headers
        .iter()
        .find(|h| h.name.eq_ignore_ascii_case("host"))
        .ok_or_else(|| anyhow!("no Host header"))?;
    Ok(std::str::from_utf8(host.value)?.trim())
}

fn strip_http_scheme(path: &str) -> Option<&str> {
    path.get(..7)
        .filter(|s| s.eq_ignore_ascii_case("http://"))
        .map(|_| &path[7..])
}

fn parse_authority(authority: &str, default_port: Option<u16>) -> Result<ConnectRequest> {
    let authority = authority.trim();
    if authority.is_empty()
        || authority
            .bytes()
            .any(|b| b <= b' ' || matches!(b, b'/' | b'?' | b'#'))
    {
        bail!("bad authority: {authority}");
    }

    let authority = authority
        .rsplit_once('@')
        .map_or(authority, |(_, rest)| rest);
    if authority.is_empty() {
        bail!("bad authority: {authority}");
    }

    if let Some(rest) = authority.strip_prefix('[') {
        let (addr, tail) = rest
            .split_once(']')
            .ok_or_else(|| anyhow!("bad authority: {authority}"))?;
        if addr.is_empty() {
            bail!("bad authority: {authority}");
        }
        let port = match tail {
            "" => require_port(default_port, authority)?,
            _ => parse_port(
                tail.strip_prefix(':')
                    .ok_or_else(|| anyhow!("bad authority: {authority}"))?,
                default_port,
                authority,
            )?,
        };
        return Ok(ConnectRequest {
            addr: addr.to_string(),
            port,
        });
    }
    if authority.contains(['[', ']']) {
        bail!("bad authority: {authority}");
    }

    match authority.rsplit_once(':') {
        Some((addr, port)) => {
            if addr.is_empty() || addr.contains(':') {
                bail!("bad authority: {authority}");
            }
            Ok(ConnectRequest {
                addr: addr.to_string(),
                port: parse_port(port, default_port, authority)?,
            })
        }
        None => Ok(ConnectRequest {
            addr: authority.to_string(),
            port: require_port(default_port, authority)?,
        }),
    }
}

fn require_port(default_port: Option<u16>, authority: &str) -> Result<u16> {
    default_port.ok_or_else(|| anyhow!("missing port in authority: {authority}"))
}

fn parse_port(port: &str, default_port: Option<u16>, authority: &str) -> Result<u16> {
    if port.is_empty() {
        return require_port(default_port, authority);
    }
    port.parse::<u16>()
        .map_err(|_| anyhow!("bad port in authority: {authority}"))
}

struct PrefixStream<S> {
    prefix: Cursor<Vec<u8>>,
    inner: S,
}

impl<S> PrefixStream<S> {
    fn new(prefix: Vec<u8>, inner: S) -> Self {
        Self {
            prefix: Cursor::new(prefix),
            inner,
        }
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for PrefixStream<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let this = self.as_mut().get_mut();
        if this.prefix.position() < this.prefix.get_ref().len() as u64 {
            return Pin::new(&mut this.prefix).poll_read(cx, buf);
        }
        Pin::new(&mut this.inner).poll_read(cx, buf)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for PrefixStream<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.as_mut().get_mut().inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.as_mut().get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.as_mut().get_mut().inner).poll_shutdown(cx)
    }
}
