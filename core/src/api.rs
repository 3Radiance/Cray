use crate::Engine;
use crate::config::Chain as ChainConf;
use crate::cx::{Cx, Key};
use crate::engine::EngineKind;
use crate::registry::Registry;
use anyhow::{Result, anyhow, bail};
use std::collections::HashMap;
use std::io;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::{
    future::{Future, poll_fn},
    pin::Pin,
    time::Duration,
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub trait AsyncReadWrite: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> AsyncReadWrite for T {}
pub type BoxedStream = Pin<Box<dyn AsyncReadWrite + Send + Sync + 'static>>;

pub trait IncomingStream: Send {
    fn accept(&mut self) -> BoxFuture<'_, Option<BoxedStream>>;
}
pub type BoxedIncomingStream = Box<dyn IncomingStream>;

pub trait IncomingDgram: Send {
    fn accept(&mut self) -> BoxFuture<'_, Option<BoxedDatagram>>;
}

pub type BoxedIncomingDgram = Box<dyn IncomingDgram>;

pub trait AsyncDatagramRead: Send {
    fn poll_recv(&mut self, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>>;
}

pub trait AsyncDatagramWrite: Send {
    fn poll_send(&mut self, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<()>>;
}

pub trait AsyncDatagramReadExt: AsyncDatagramRead {
    fn recv<'a>(
        &'a mut self,
        buf: &'a mut [u8],
    ) -> impl Future<Output = io::Result<usize>> + Send + 'a
    where
        Self: Unpin,
    {
        async move {
            let mut rb = ReadBuf::new(buf);
            poll_fn(|cx| Pin::new(&mut *self).poll_recv(cx, &mut rb)).await?;
            Ok(rb.filled().len())
        }
    }
}

pub trait AsyncDatagramWriteExt: AsyncDatagramWrite {
    fn send<'a>(&'a mut self, buf: &'a [u8]) -> impl Future<Output = io::Result<()>> + Send + 'a
    where
        Self: Unpin,
    {
        async move {
            poll_fn(|cx| Pin::new(&mut *self).poll_send(cx, buf)).await?;
            Ok(())
        }
    }
}

impl<T: AsyncDatagramRead + ?Sized> AsyncDatagramReadExt for T {}
impl<T: AsyncDatagramWrite + ?Sized> AsyncDatagramWriteExt for T {}

pub trait AsyncDatagram: AsyncDatagramRead + AsyncDatagramWrite + Unpin + Send {}
impl<T: AsyncDatagramRead + AsyncDatagramWrite + Unpin + Send> AsyncDatagram for T {}

pub type BoxedDatagram = Pin<Box<dyn AsyncDatagram + Send + Sync + 'static>>;

#[derive(Debug, Clone)]
pub struct ConnectRequest {
    pub addr: String,
    pub port: u16,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Side {
    Inbound,
    Outbound,
}

#[derive(Clone)]
pub struct BuildCx {
    pub side: Side,
    pub chains: HashMap<String, ChainConf>,
    pub reg: Registry,
}

impl BuildCx {
    pub fn built(&self, tag: String) -> Result<Arc<Engine>> {
        let conf = self
            .chains
            .get(&tag)
            .ok_or_else(|| anyhow!("chain tag '{tag}' not found"))?;

        let bcx = |side| BuildCx {
            side,
            chains: self.chains.clone(),
            reg: self.reg.clone(),
        };
        Ok(Arc::new(Engine::build(&conf, &self.reg, &bcx)?))
    }

    pub fn built_full(&self, tag: String) -> Result<Arc<Engine>> {
        let conf = self
            .chains
            .get(&tag)
            .ok_or_else(|| anyhow!("chain tag '{tag}' not found"))?;

        let bcx = |side| BuildCx {
            side,
            chains: self.chains.clone(),
            reg: self.reg.clone(),
        };
        let eng = Engine::build(&conf, &self.reg, &bcx)?;
        if eng.kind() != EngineKind::Full {
            bail!(
                "chain tag '{tag}' points to a {:?} chain, expected a full chain",
                eng.kind()
            );
        }
        Ok(Arc::new(eng))
    }

    pub fn built_in_leg(&self, tag: String) -> Result<Arc<Engine>> {
        let conf = self
            .chains
            .get(&tag)
            .ok_or_else(|| anyhow!("chain tag '{tag}' not found"))?;

        let bcx = |side| BuildCx {
            side,
            chains: self.chains.clone(),
            reg: self.reg.clone(),
        };
        let eng = Engine::build_leg(&conf, &self.reg, &bcx)?;
        if eng.kind() != EngineKind::InLeg {
            bail!(
                "chain tag '{tag}' points to a {:?} chain, expected an {:?} chain",
                eng.kind(),
                EngineKind::InLeg
            );
        }
        Ok(Arc::new(eng))
    }

    pub fn built_out_leg(&self, tag: String) -> Result<Arc<Engine>> {
        let conf = self
            .chains
            .get(&tag)
            .ok_or_else(|| anyhow!("chain tag '{tag}' not found"))?;

        let bcx = |side| BuildCx {
            side,
            chains: self.chains.clone(),
            reg: self.reg.clone(),
        };
        let eng = Engine::build_leg(&conf, &self.reg, &bcx)?;
        if eng.kind() != EngineKind::OutLeg {
            bail!(
                "chain tag '{tag}' points to a {:?} chain, expected an {:?} chain",
                eng.kind(),
                EngineKind::OutLeg
            );
        }
        Ok(Arc::new(eng))
    }

    pub fn built_in_branch(&self, tag: String) -> Result<Arc<Engine>> {
        let conf = self
            .chains
            .get(&tag)
            .ok_or_else(|| anyhow!("chain tag '{tag}' not found"))?;

        let bcx = |side| BuildCx {
            side,
            chains: self.chains.clone(),
            reg: self.reg.clone(),
        };
        let eng = Engine::build_branch(&conf, &self.reg, &bcx)?;
        if eng.kind() != EngineKind::InBranch {
            bail!(
                "chain tag '{tag}' points to a {:?} chain, expected an {:?} chain",
                eng.kind(),
                EngineKind::InBranch
            );
        }
        Ok(Arc::new(eng))
    }

    pub fn built_out_branch(&self, tag: String) -> Result<Arc<Engine>> {
        let conf = self
            .chains
            .get(&tag)
            .ok_or_else(|| anyhow!("chain tag '{tag}' not found"))?;

        let bcx = |side| BuildCx {
            side,
            chains: self.chains.clone(),
            reg: self.reg.clone(),
        };
        let eng = Engine::build_branch(&conf, &self.reg, &bcx)?;
        if eng.kind() != EngineKind::OutBranch {
            bail!(
                "chain tag '{tag}' points to a {:?} chain, expected an {:?} chain",
                eng.kind(),
                EngineKind::OutBranch
            );
        }
        Ok(Arc::new(eng))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Port {
    Nothing,
    Stream,
    Streams,
    Datagram,
    Datagrams,
    Done,
    Any,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ports {
    pub takes: Port,
    pub gives: Port,
}

impl Ports {
    pub const SOURCE: Ports = Ports {
        takes: Port::Nothing,
        gives: Port::Stream,
    };
    pub const LISTENER: Ports = Ports {
        takes: Port::Nothing,
        gives: Port::Streams,
    };
    pub const WRAP: Ports = Ports {
        takes: Port::Stream,
        gives: Port::Stream,
    };
    pub const ACCEPT: Ports = Ports {
        takes: Port::Stream,
        gives: Port::Streams,
    };
    pub const TERMINAL: Ports = Ports {
        takes: Port::Stream,
        gives: Port::Done,
    };
    pub const INIT: Ports = Ports {
        takes: Port::Nothing,
        gives: Port::Nothing,
    };
    // Datagram world: same roles, _DGRAM suffix.
    pub const SOURCE_DGRAM: Ports = Ports {
        takes: Port::Nothing,
        gives: Port::Datagram,
    };
    pub const LISTENER_DGRAM: Ports = Ports {
        takes: Port::Nothing,
        gives: Port::Datagrams,
    };
    pub const WRAP_DGRAM: Ports = Ports {
        takes: Port::Datagram,
        gives: Port::Datagram,
    };
    pub const ACCEPT_DGRAM: Ports = Ports {
        takes: Port::Datagram,
        gives: Port::Datagrams,
    };
    pub const TERMINAL_DGRAM: Ports = Ports {
        takes: Port::Datagram,
        gives: Port::Done,
    };
    // Bridges between worlds: FROM_TO.
    pub const DGRAM_STREAM: Ports = Ports {
        takes: Port::Datagram,
        gives: Port::Stream,
    };
    pub const DGRAM_STREAMS: Ports = Ports {
        takes: Port::Datagram,
        gives: Port::Streams,
    };
    pub const STREAM_DGRAM: Ports = Ports {
        takes: Port::Stream,
        gives: Port::Datagram,
    };
    pub const STREAM_DGRAMS: Ports = Ports {
        takes: Port::Stream,
        gives: Port::Datagrams,
    };

    // Any world: same roles, _ANY suffix.
    pub const SOURCE_ANY: Ports = Ports {
        takes: Port::Nothing,
        gives: Port::Any,
    };
    pub const WRAP_ANY: Ports = Ports {
        takes: Port::Any,
        gives: Port::Any,
    };

    pub const TERMINAL_ANY: Ports = Ports {
        takes: Port::Any,
        gives: Port::Done,
    };

    // Any bridges between worlds: FROM_TO
    pub const ANY_STREAM: Ports = Ports {
        takes: Port::Any,
        gives: Port::Stream,
    };
    pub const ANY_DGRAM: Ports = Ports {
        takes: Port::Any,
        gives: Port::Datagram,
    };
    pub const STREAM_ANY: Ports = Ports {
        takes: Port::Stream,
        gives: Port::Any,
    };
    pub const DGRAM_ANY: Ports = Ports {
        takes: Port::Datagram,
        gives: Port::Any,
    };
}

pub enum Input {
    None,
    Stream(BoxedStream),
    Datagram(BoxedDatagram),
}

impl Input {
    pub fn stream(self) -> Result<BoxedStream> {
        match self {
            Input::Stream(s) => Ok(s),
            Input::Datagram(_) => bail!("expected stream input, got datagram"),
            Input::None => bail!("expected stream input, got none"),
        }
    }
    pub fn datagram(self) -> Result<BoxedDatagram> {
        match self {
            Input::Stream(_) => bail!("expected datagram input, got stream"),
            Input::Datagram(s) => Ok(s),
            Input::None => bail!("expected datagram input, got none"),
        }
    }
}

pub enum Output {
    Stream(BoxedStream),
    Streams(BoxedIncomingStream),
    Datagram(BoxedDatagram),
    Datagrams(BoxedIncomingDgram),
    Done,
    Consumed,
    Skip(Input),
}

pub trait Layer: Send + Sync + 'static {
    fn ports(&self) -> Ports;

    fn requires(&self) -> Vec<Key> {
        Vec::new()
    }

    fn provides(&self) -> Vec<Key> {
        Vec::new()
    }

    fn default_timeout(&self) -> Option<Duration> {
        None
    }

    fn call<'a>(&'a self, input: Input, cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>>;
}

pub type Factory = fn(&toml::Table, &BuildCx) -> Result<Box<dyn Layer>>;
