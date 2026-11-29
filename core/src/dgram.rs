use crate::api::{AsyncDatagramRead, AsyncDatagramWrite};
use crate::log_tag;
use anyhow::Result;
use bytes::Bytes;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::ReadBuf;
use tokio::net::{ToSocketAddrs, UdpSocket as TokioUdpSocket};
use tokio::sync::mpsc;
use tokio_util::sync::PollSender;

impl AsyncDatagramRead for TokioUdpSocket {
    fn poll_recv(&mut self, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        Self::poll_recv(self, cx, buf)
    }
}

impl AsyncDatagramWrite for TokioUdpSocket {
    fn poll_send(&mut self, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<()>> {
        match Self::poll_send(self, cx, buf) {
            Poll::Ready(Ok(n)) if n == buf.len() => Poll::Ready(Ok(())),
            Poll::Ready(Ok(n)) => Poll::Ready(Err(io::Error::new(
                io::ErrorKind::WriteZero,
                format!("short datagram send: {n} of {} bytes", buf.len()),
            ))),
            Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
            Poll::Pending => Poll::Pending,
        }
    }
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

pub struct UdpSocket {
    inner: TokioUdpSocket,
}

impl UdpSocket {
    pub fn new(socket: TokioUdpSocket) -> Self {
        Self { inner: socket }
    }

    pub async fn bind(addr: impl ToSocketAddrs + Send) -> Result<Self> {
        let socket = TokioUdpSocket::bind(addr).await?;
        Ok(Self::new(socket))
    }

    pub fn local_addr(&self) -> io::Result<std::net::SocketAddr> {
        self.inner.local_addr()
    }

    pub fn peer_addr(&self) -> io::Result<std::net::SocketAddr> {
        self.inner.peer_addr()
    }

    pub async fn recv_from(&self, buf: &mut [u8]) -> io::Result<(usize, std::net::SocketAddr)> {
        self.inner.recv_from(buf).await
    }

    pub async fn send_to(
        &self,
        buf: &[u8],
        target: impl ToSocketAddrs + Send,
    ) -> io::Result<usize> {
        self.inner.send_to(buf, target).await
    }

    pub fn poll_recv_from(
        &self,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<std::net::SocketAddr>> {
        self.inner.poll_recv_from(cx, buf)
    }

    pub fn poll_send_to(
        &self,
        cx: &mut Context<'_>,
        buf: &[u8],
        target: std::net::SocketAddr,
    ) -> Poll<io::Result<usize>> {
        self.inner.poll_send_to(cx, buf, target)
    }

    pub async fn connect(&self, addr: impl ToSocketAddrs + Send) -> Result<()> {
        let _ = TokioUdpSocket::connect(&self.inner, addr).await?;
        Ok(())
    }
}

impl AsyncDatagramRead for UdpSocket {
    fn poll_recv(&mut self, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_recv(cx, buf)
    }
}

impl AsyncDatagramWrite for UdpSocket {
    fn poll_send(&mut self, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<()>> {
        match Pin::new(&mut self.inner).poll_send(cx, buf) {
            Poll::Ready(Ok(n)) if n == buf.len() => Poll::Ready(Ok(())),
            Poll::Ready(Ok(n)) => Poll::Ready(Err(io::Error::new(
                io::ErrorKind::WriteZero,
                format!("short datagram send: {n} of {} bytes", buf.len()),
            ))),
            Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
            Poll::Pending => Poll::Pending,
        }
    }
}
