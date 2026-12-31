use super::{get_protect, setup_protect};
use crate::DurationSecs;
use crate::dns::{LookupTarget, lookup_host, register_domain, strip_host_port};
use crate::{submit_docs, submit_layer};
use anyhow::{Context, Result, anyhow, bail};
use cray_core::log_tag;
use cray_core::{
    BoxFuture, BoxedDatagram, BuildCx, ConnectRequest, Cx, IncomingDgram, Input, Key, Layer,
    Output, Ports, Side, UdpListener, UdpSocket, key,
};
use serde::Deserialize;
use std::net::IpAddr;
use std::time::Duration;

submit_layer!("udp", build);
submit_docs!(
    "udp",
    "eng",
    include_str!("../../../docs/eng/source/udp.md")
);
submit_docs!("udp", "ru", include_str!("../../../docs/ru/source/udp.md"));

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UdpCfg {
    addr: Option<String>,
    gc_inerval_secs: Option<DurationSecs>,
    idle_timeout_secs: Option<DurationSecs>,
    max_sessions: Option<usize>,
    protect: Option<bool>,
    mode: Option<String>,
    mark: Option<u32>,
}

struct Udp {
    addr: Option<LookupTarget>,
    port: Option<u16>,
    protect: Option<bool>,
    side: Side,
    gc_inerval: Option<Duration>,
    idle_timeout: Option<Duration>,
    max_sessions: Option<usize>,
}

struct UdpIncoming {
    listener: UdpListener,
}

impl IncomingDgram for UdpIncoming {
    fn accept(&mut self) -> BoxFuture<'_, Option<BoxedDatagram>> {
        Box::pin(async move {
            match self.listener.accept().await {
                Ok((peer, s)) => {
                    log_tag!(info, "UDP", "Accepted UDP connection from {}", peer);
                    return Some(Box::pin(s) as BoxedDatagram);
                }
                Err(e) => {
                    log_tag!(warn, "UDP", "accept failed: {}", e);
                    return None;
                }
            }
        })
    }
}

fn fixed_target(addr: &str, side: Side) -> Result<(LookupTarget, u16)> {
    let (host, port) = strip_host_port(addr);
    let port: u16 = port
        .parse()
        .with_context(|| anyhow!("udp addr '{addr}' needs a valid port"))?;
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

fn apply_protect(sock: &UdpSocket) -> Result<()> {
    let protect = get_protect().ok_or_else(|| anyhow!("Protect dont found exit"))?;
    protect.protect(sock.as_fd())?;
    Ok(())
}

pub fn build(params: &toml::Table, bcx: &BuildCx) -> Result<Box<dyn Layer>> {
    let cfg: UdpCfg = params.clone().try_into()?;
    if bcx.side == Side::Inbound
        && (cfg.addr.is_none()
            || cfg.gc_inerval_secs.is_none()
            || cfg.idle_timeout_secs.is_none()
            || cfg.max_sessions.is_none())
    {
        bail!("udp inbound need addr/gc_inerval/idle_timeout/max_sessions")
    }
    if bcx.side == Side::Inbound && cfg.protect.unwrap_or(false) {
        bail!("udp protect its only outbound");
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

    match bcx.side {
        Side::Outbound => Ok(Box::new(Udp {
            addr,
            port,
            protect: cfg.protect,
            side: bcx.side,
            gc_inerval: None,
            idle_timeout: None,
            max_sessions: cfg.max_sessions,
        })),
        Side::Inbound => Ok(Box::new(Udp {
            addr,
            port,
            protect: cfg.protect,
            side: bcx.side,
            gc_inerval: Some(cfg.gc_inerval_secs.unwrap().to_duration()?),
            idle_timeout: Some(cfg.idle_timeout_secs.unwrap().to_duration()?),
            max_sessions: cfg.max_sessions,
        })),
    }
}

impl Layer for Udp {
    fn ports(&self) -> Ports {
        match self.side {
            Side::Inbound => Ports::LISTENER_DGRAM,
            Side::Outbound => Ports::SOURCE_DGRAM,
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
                    let ip = self
                        .addr
                        .clone()
                        .expect("checked at build")
                        .ip()
                        .expect("checked at build");
                    let port = self.port.clone().expect("checked at build");
                    let gc = self.gc_inerval.clone().expect("checked at build");
                    let idle = self.idle_timeout.clone().expect("checked at build");
                    let max = self.max_sessions.clone().expect("checked at build");
                    log_tag!(info, "UDP", "Listening on {}:{}", ip, port);
                    let lis =
                        UdpListener::bind_with_timeouts_and_capacity((ip, port), gc, idle, max)
                            .await?;
                    return Ok(Output::Datagrams(Box::new(UdpIncoming { listener: lis })));
                }
                Side::Outbound => {
                    let protect = self.protect.unwrap_or(false);
                    let sock = if let Some(fixed) = &self.addr {
                        log_tag!(
                            info,
                            "UDP",
                            "Dialing {}",
                            fixed
                                .domain()
                                .unwrap_or_else(|| fixed.ip().expect("Impossible").to_string())
                        );
                        let port = self.port.clone().expect("checked at build");
                        let (ip, _) = lookup_host(fixed.clone(), false).await?;
                        let sock = if ip.is_ipv4() {
                            UdpSocket::bind("0.0.0.0:0").await?
                        } else {
                            UdpSocket::bind("[::]:0").await?
                        };
                        if protect {
                            apply_protect(&sock)?;
                        }
                        sock.connect((ip, port)).await?;
                        sock
                    } else {
                        let t = cx
                            .get::<ConnectRequest>()
                            .ok_or_else(|| anyhow::anyhow!("no ConnectRequest in Cx"))?;
                        log_tag!(info, "UDP", "Dialing {}:{}", t.addr, t.port);
                        let (ip, _) = lookup_host(t.addr.clone(), false).await?;
                        let sock = if ip.is_ipv4() {
                            UdpSocket::bind("0.0.0.0:0").await?
                        } else {
                            UdpSocket::bind("[::]:0").await?
                        };
                        if protect {
                            apply_protect(&sock)?;
                        }
                        sock.connect((ip, t.port)).await?;
                        sock
                    };
                    Ok(Output::Datagram(Box::pin(sock)))
                }
            }
        })
    }
}
