use anyhow::{Context, Result, anyhow, bail};
use cray_core::log_tag;
use cray_core::{
    BoxFuture, BoxedStream, BuildCx, ConnectRequest, Cx, IncomingStream, Input, Key, Layer, Output,
    Ports, Side, key,
};
use libc::c_void;
use serde::Deserialize;
use std::net::{IpAddr, SocketAddr};
use std::os::fd::BorrowedFd;
use std::os::fd::{AsFd, AsRawFd};
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;
use tokio::net::TcpSocket;

use crate::dns::{LookupTarget, lookup_host, register_domain, strip_host_port};

use crate::{submit_docs, submit_layer};

submit_layer!("tcp", build);
submit_docs!(
    "tcp",
    "eng",
    include_str!("../../../docs/eng/source/tcp.md")
);
submit_docs!("tcp", "ru", include_str!("../../../docs/ru/source/tcp.md"));

pub static PROTECT: Mutex<Option<Arc<dyn SocketProtect>>> = Mutex::new(None);

pub fn set_protect<T: SocketProtect + 'static>(protect: T) {
    *PROTECT.lock().unwrap() = Some(Arc::new(protect));
}

pub fn get_protect() -> Option<Arc<dyn SocketProtect>> {
    PROTECT.lock().unwrap().clone()
}

pub fn clear_protect() {
    *PROTECT.lock().unwrap() = None
}

pub trait SocketProtect: Send + Sync {
    fn protect(&self, fd: BorrowedFd<'_>) -> Result<()>;
}

async fn connect_protected(target: &IpAddr, port: u16) -> Result<tokio::net::TcpStream> {
    log_tag!(info, "TCP", "Dialing {} (protected)", target);
    let socket = if target.is_ipv4() {
        TcpSocket::new_v4()?
    } else {
        TcpSocket::new_v6()?
    };
    if let Some(protect) = get_protect() {
        protect.protect(socket.as_fd())?;
    } else {
        return Err(anyhow!("Protect dont found exit"));
    }
    let addr = SocketAddr::new(target.clone(), port);
    Ok(socket.connect(addr).await?)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TcpCfg {
    addr: Option<String>,
    protect: Option<bool>,
    mode: Option<String>,
    mark: Option<u32>,
}

pub struct Tcp {
    addr: Option<LookupTarget>,
    protect: Option<bool>,
    side: Side,
    port: Option<u16>,
}

struct TcpIncoming {
    listener: tokio::net::TcpListener,
}

impl IncomingStream for TcpIncoming {
    fn accept(&mut self) -> BoxFuture<'_, Option<BoxedStream>> {
        Box::pin(async move {
            loop {
                match self.listener.accept().await {
                    Ok((s, peer)) => {
                        let _ = s.set_nodelay(true);
                        log_tag!(info, "TCP", "Accepted TCP connection from {}", peer);
                        return Some(Box::pin(s) as BoxedStream);
                    }
                    Err(e) => {
                        log_tag!(warn, "TCP", "accept failed: {}", e);
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                }
            }
        })
    }
}

impl Layer for Tcp {
    fn ports(&self) -> Ports {
        match self.side {
            Side::Inbound => Ports::LISTENER, // Nothing -> Streams
            Side::Outbound => Ports::SOURCE,  // Nothing -> Stream
        }
    }

    fn requires(&self) -> Vec<Key> {
        match self.side {
            Side::Outbound if self.addr.is_none() => vec![key::<ConnectRequest>()],
            _ => Vec::new(),
        }
    }

    fn default_timeout(&self) -> Option<Duration> {
        Some(Duration::from_secs(5))
    }

    fn call<'a>(&'a self, _input: Input, cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            match self.side {
                Side::Inbound => {
                    let addr = self
                        .addr
                        .clone()
                        .expect("checked at build")
                        .ip()
                        .expect("checked at build");
                    let port = self.port.clone().expect("checked at build");
                    let listener = tokio::net::TcpListener::bind((addr.clone(), port)).await?;
                    log_tag!(info, "TCP", "Listening on {}", addr);
                    Ok(Output::Streams(Box::new(TcpIncoming { listener })))
                }
                Side::Outbound => {
                    if self.protect.unwrap_or(false) {
                        let s = if let Some(fixed) = &self.addr {
                            let port = self.port.clone().expect("checked at build");
                            let (ip, _) = lookup_host(fixed.clone(), false).await?;
                            connect_protected(&ip, port).await?
                        } else {
                            let t = cx
                                .get::<ConnectRequest>()
                                .ok_or_else(|| anyhow::anyhow!("no ConnectRequest in Cx"))?;
                            let (ip, _) = lookup_host(t.addr.clone(), false).await?;
                            connect_protected(&ip, t.port).await?
                        };
                        s.set_nodelay(true)?;
                        return Ok(Output::Stream(Box::pin(s)));
                    }
                    let s = if let Some(fixed) = &self.addr {
                        log_tag!(
                            info,
                            "TCP",
                            "Dialing {}",
                            fixed
                                .domain()
                                .unwrap_or_else(|| fixed.ip().expect("Impossible").to_string())
                        );
                        let port = self.port.clone().expect("checked at build");
                        let (ip, _) = lookup_host(fixed.clone(), false).await?;
                        tokio::net::TcpStream::connect((ip, port)).await?
                    } else {
                        let t = cx
                            .get::<ConnectRequest>()
                            .ok_or_else(|| anyhow::anyhow!("no ConnectRequest in Cx"))?;
                        log_tag!(info, "TCP", "Dialing {}:{}", t.addr, t.port);
                        let (ip, _) = lookup_host(t.addr.clone(), false).await?;
                        tokio::net::TcpStream::connect((ip, t.port)).await?
                    };
                    s.set_nodelay(true)?;
                    Ok(Output::Stream(Box::pin(s)))
                }
            }
        })
    }
}

pub(crate) fn setup_protect(mode: Option<&str>, mark: Option<u32>) -> Result<()> {
    match mode {
        #[cfg(not(target_os = "android"))]
        Some("Create") => {
            let mark = mark.ok_or_else(|| anyhow!("failed protect mode need mark"))?;
            set_protect(TunProtect::new(mark));
        }
        Some("Fd") => {}
        #[cfg(target_os = "android")]
        Some(m) => bail!("protect mode {m} is not available on Android"),
        #[cfg(not(target_os = "android"))]
        Some(m) => bail!("unknown protect mode: {m}"),
        None => bail!("protect mode need 'Create' or 'Fd'"),
    }
    Ok(())
}

fn fixed_target(addr: &str, side: Side) -> Result<(LookupTarget, u16)> {
    let (host, port) = strip_host_port(addr);
    let port: u16 = port
        .parse()
        .with_context(|| anyhow!("tcp addr '{addr}' needs a valid port"))?;
    if side == Side::Inbound {
        let ip: IpAddr = host.parse()?;
        return Ok((LookupTarget::IpAddr(ip), port));
    }
    if let Ok(req) = register_domain(host, false) {
        Ok((LookupTarget::Req(req), port))
    } else {
        match host.parse::<IpAddr>() {
            Ok(ip) => Ok((LookupTarget::IpAddr(ip), port)),
            Err(_) => Ok((LookupTarget::Domain(host.to_string()), port)),
        }
    }
}

pub fn build(params: &toml::Table, bcx: &BuildCx) -> Result<Box<dyn Layer>> {
    let cfg: TcpCfg = params.clone().try_into()?;
    if bcx.side == Side::Inbound && cfg.addr.is_none() {
        bail!("tcp inbound needs 'addr'");
    }
    if bcx.side == Side::Inbound && cfg.protect.unwrap_or(false) {
        bail!("tcp protect its only outbound");
    }
    if bcx.side == Side::Outbound && cfg.protect.unwrap_or(false) {
        setup_protect(cfg.mode.as_deref(), cfg.mark)?;
    }

    let (addr, port) = match &cfg.addr {
        Some(addr) => {
            let (target, port) = fixed_target(addr, bcx.side)?;
            (Some(target), Some(port))
        }
        None => (None, None),
    };

    Ok(Box::new(Tcp {
        addr,
        port,
        protect: cfg.protect,
        side: bcx.side,
    }))
}

pub struct TunProtect {
    pub mark: u32,
}

impl TunProtect {
    pub fn new(mark: u32) -> Self {
        Self { mark }
    }

    pub fn set_mark(&self, fd: BorrowedFd<'_>) -> Result<()> {
        let ret = unsafe {
            libc::setsockopt(
                fd.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_MARK,
                &self.mark as *const u32 as *const c_void,
                std::mem::size_of::<u32>() as libc::socklen_t,
            )
        };
        if ret == -1 {
            return Err(anyhow!("Failed to set mark"));
        }
        Ok(())
    }
}

impl SocketProtect for TunProtect {
    fn protect(&self, fd: BorrowedFd<'_>) -> Result<()> {
        self.set_mark(fd)?;
        Ok(())
    }
}
