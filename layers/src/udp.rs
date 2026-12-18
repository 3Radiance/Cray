use crate::submit_layer;
use anyhow::{Result, bail};
use cray_core::log_tag;
use cray_core::{
    BoxFuture, BoxedDatagram, BuildCx, ConnectRequest, Cx, IncomingDgram, Input, Key, Layer,
    Output, Ports, Side, UdpListener, UdpSocket, key,
};
use serde::Deserialize;
use std::time::Duration;

submit_layer!("udp", build);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UdpCfg {
    addr: Option<String>,
    gc_inerval_secs: Option<u64>,
    idle_timeout_secs: Option<u64>,
    max_sessions: Option<usize>,
}

struct Udp {
    addr: Option<String>,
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

    if bcx.side == Side::Outbound {
        Ok(Box::new(Udp {
            addr: cfg.addr,
            side: bcx.side,
            gc_inerval: None,
            idle_timeout: None,
            max_sessions: cfg.max_sessions,
        }))
    } else {
        Ok(Box::new(Udp {
            addr: cfg.addr,
            side: bcx.side,
            gc_inerval: Some(Duration::from_secs(cfg.gc_inerval_secs.unwrap())),
            idle_timeout: Some(Duration::from_secs(cfg.idle_timeout_secs.unwrap())),
            max_sessions: cfg.max_sessions,
        }))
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
                    let addr = self.addr.clone().expect("checked at build");
                    let gc = self.gc_inerval.clone().expect("checked at build");
                    let idle = self.idle_timeout.clone().expect("checked at build");
                    let max = self.max_sessions.clone().expect("checked at build");
                    let lis =
                        UdpListener::bind_with_timeouts_and_capacity(addr, gc, idle, max).await?;
                    return Ok(Output::Datagrams(Box::new(UdpIncoming { listener: lis })));
                }
                Side::Outbound => {
                    let s = if let Some(fixed) = &self.addr {
                        log_tag!(info, "UDP", "Dialing {}", fixed);
                        let sock = UdpSocket::bind("0.0.0.0:0").await?;
                        sock.connect(fixed).await?;
                        sock
                    } else {
                        let t = cx
                            .get::<ConnectRequest>()
                            .ok_or_else(|| anyhow::anyhow!("no ConnectRequest in Cx"))?;
                        log_tag!(info, "UDP", "Dialing {}:{}", t.addr, t.port);
                        let sock = UdpSocket::bind("0.0.0.0:0").await?;
                        sock.connect((t.addr.clone(), t.port)).await?;
                        sock
                    };
                    Ok(Output::Datagram(Box::pin(s)))
                }
            }
        })
    }
}
