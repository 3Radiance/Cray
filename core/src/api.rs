use crate::cx::{Cx, Key};
use crate::log_tag;
use anyhow::{Result, bail};
use bytes::Bytes;
use std::io;
use std::task::{Context, Poll};
use std::{future::Future, pin::Pin, time::Duration};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::mpsc;
use tokio_util::sync::PollSender;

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

pub trait AsyncDatagramRead {
    fn poll_recv(&mut self, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>>;
}

pub trait AsyncDatagramWrite {
    fn poll_send(&mut self, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<()>>;
}

pub struct DatagramDuplex {
    tx: PollSender<Bytes>,
    rx: mpsc::Receiver<Bytes>,
}

impl DatagramDuplex {
    pub fn new(bound: usize) -> (Self, Self) {
        let (a_tx, a_rx) = mpsc::channel(bound);
        let (b_tx, b_rx) = mpsc::channel(bound);
        (
            Self {
                tx: PollSender::new(a_tx),
                rx: b_rx,
            },
            Self {
                tx: PollSender::new(b_tx),
                rx: a_rx,
            },
        )
    }
}

impl AsyncDatagramRead for DatagramDuplex {
    fn poll_recv(&mut self, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        match Pin::new(&mut self.rx).poll_recv(cx) {
            Poll::Ready(Some(msg)) => {
                let n = msg.len().min(buf.remaining());
                buf.put_slice(&msg[..n]);
                Poll::Ready(Ok(()))
            }
            Poll::Ready(None) => Poll::Ready(Ok(())),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl AsyncDatagramWrite for DatagramDuplex {
    fn poll_send(&mut self, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<()>> {
        match Pin::new(&mut self.tx).poll_reserve(cx) {
            Poll::Ready(Ok(())) => {
                let bytes = Bytes::copy_from_slice(buf);
                if let Err(e) = Pin::new(&mut self.tx).send_item(bytes) {
                    log_tag!(error, "DGRAM", "mpsc channel closed: {e}");
                    Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::BrokenPipe,
                        format!("DatagramDuplex mpsc channel closed: {e}"),
                    )))
                } else {
                    Poll::Ready(Ok(()))
                }
            }
            Poll::Ready(Err(e)) => {
                log_tag!(error, "DGRAM", "mpsc send error: {e}");
                Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    format!("DatagramDuplex mpsc send error: {e}"),
                )))
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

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

#[derive(Debug, Clone, Copy)]
pub struct BuildCx {
    pub side: Side,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Port {
    Nothing,
    Stream,
    Streams,
    Datagram,
    Datagrams,
    Done,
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
