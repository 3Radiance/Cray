use crate::api::{AsyncDatagramRead, AsyncDatagramWrite};
use crate::bounded::BoundedDashMap;
use crate::log_tag;
use anyhow::Result;
use bytes::Bytes;
use std::fmt::Display;
use std::io;
use std::net::SocketAddr;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, RawFd};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio::io::ReadBuf;
use tokio::net::{ToSocketAddrs, UdpSocket as TokioUdpSocket};
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TrySendError;
use tokio::task::JoinSet;
use tokio::time::{Duration, Instant};
use tokio_util::sync::PollSender;

pub struct DatagramDuplex {
    tx: DatagramTx,
    rx: DatagramRx,
}

#[derive(Clone)]
pub struct DatagramTx {
    tx: PollSender<Bytes>,
}

impl DatagramTx {
    pub fn try_send(&self, data: &[u8]) -> Result<(), TrySendError<()>> {
        let Some(tx) = self.tx.get_ref() else {
            return Err(TrySendError::Closed(()));
        };
        tx.try_reserve()?.send(Bytes::copy_from_slice(data));
        Ok(())
    }
}

pub struct DatagramRx {
    rx: mpsc::Receiver<Bytes>,
}

impl DatagramDuplex {
    pub fn new(bound: usize) -> (Self, Self) {
        let (a_tx, a_rx) = mpsc::channel(bound);
        let (b_tx, b_rx) = mpsc::channel(bound);
        (
            Self {
                tx: DatagramTx {
                    tx: PollSender::new(a_tx),
                },
                rx: DatagramRx { rx: b_rx },
            },
            Self {
                tx: DatagramTx {
                    tx: PollSender::new(b_tx),
                },
                rx: DatagramRx { rx: a_rx },
            },
        )
    }
    pub fn into_parts(self) -> (DatagramTx, DatagramRx) {
        let Self { tx, rx } = self;
        (tx, rx)
    }
}

impl AsyncDatagramRead for DatagramDuplex {
    fn poll_recv(&mut self, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.rx).poll_recv(cx, buf)
    }
}

impl AsyncDatagramWrite for DatagramDuplex {
    fn poll_send(&mut self, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<()>> {
        Pin::new(&mut self.tx).poll_send(cx, buf)
    }
}

impl AsyncDatagramWrite for DatagramTx {
    fn poll_send(&mut self, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<()>> {
        match Pin::new(&mut self.tx).poll_reserve(cx) {
            Poll::Ready(Ok(())) => {
                let bytes = Bytes::copy_from_slice(buf);
                if let Err(e) = Pin::new(&mut self.tx).send_item(bytes) {
                    Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::BrokenPipe,
                        format!("DatagramDuplex mpsc channel closed: {e}"),
                    )))
                } else {
                    Poll::Ready(Ok(()))
                }
            }
            Poll::Ready(Err(e)) => Poll::Ready(Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                format!("DatagramDuplex mpsc send error: {e}"),
            ))),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl AsyncDatagramRead for DatagramRx {
    fn poll_recv(&mut self, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        match Pin::new(&mut self.rx).poll_recv(cx) {
            Poll::Ready(Some(msg)) => {
                let n = msg.len();
                if n > buf.remaining() {
                    return Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("datagram too large: {n} > remaining {}", buf.remaining()),
                    )));
                }
                buf.put_slice(&msg);
                Poll::Ready(Ok(()))
            }
            Poll::Ready(None) => Poll::Ready(Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "DatagramDuplex mpsc channel closed",
            ))),
            Poll::Pending => Poll::Pending,
        }
    }
}

pub struct UdpSocket {
    inner: TokioUdpSocket,
}

impl UdpSocket {
    fn new(socket: TokioUdpSocket) -> Self {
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
        self.inner.connect(addr).await?;
        Ok(())
    }

    pub fn as_raw_fd(&self) -> RawFd {
        self.inner.as_raw_fd()
    }
    pub fn as_fd(&self) -> BorrowedFd<'_> {
        self.inner.as_fd()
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

pub struct UdpListener {
    socket: Arc<UdpSocket>,
    sessions: Arc<BoundedDashMap<SocketAddr, Session>>,
    accept_rx: mpsc::Receiver<(SocketAddr, DatagramDuplex)>,
    tasks: JoinSet<()>,
}

struct Session {
    tx: DatagramTx,
    last: Instant,
}

impl Session {
    pub fn new(dup: DatagramTx) -> Self {
        Self {
            tx: dup,
            last: Instant::now(),
        }
    }

    pub fn elapsed(&self) -> Duration {
        self.last.elapsed()
    }

    pub fn touch(&mut self) {
        self.last = Instant::now()
    }
}

impl UdpListener {
    fn new_with_capacity(
        sock: UdpSocket,
        cap: usize,
    ) -> (Self, mpsc::Sender<(SocketAddr, DatagramDuplex)>) {
        let (tx, rx) = mpsc::channel(64);
        (
            Self {
                socket: Arc::new(sock),
                sessions: Arc::new(BoundedDashMap::new(cap)),
                accept_rx: rx,
                tasks: JoinSet::new(),
            },
            tx,
        )
    }
    pub async fn bind(addr: impl ToSocketAddrs + Send) -> Result<Self> {
        Self::bind_with_timeouts_and_capacity(
            addr,
            Duration::from_secs(10),
            Duration::from_secs(120),
            1000,
        )
        .await
    }

    pub async fn bind_with_timeouts_and_capacity(
        addr: impl ToSocketAddrs + Send,
        gc_interval: Duration,
        idle_timeout: Duration,
        cap: usize,
    ) -> Result<Self> {
        let socket = UdpSocket::bind(addr).await?;
        let (mut l, tx) = Self::new_with_capacity(socket, cap);
        l.start_accept(tx);
        l.gc_with(gc_interval, idle_timeout);
        Ok(l)
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.socket.local_addr()
    }

    fn start_accept(&mut self, tx: mpsc::Sender<(SocketAddr, DatagramDuplex)>) {
        let sock = self.socket.clone();
        let sessions = self.sessions.clone();
        self.tasks.spawn(async move {
            let mut vec = [0u8; 65535];
            let mut senders = JoinSet::new();
            loop {
                while senders.try_join_next().is_some() {}
                if let Some((n, addr)) = unpack_or_log(sock.recv_from(&mut vec).await) {
                    let existing = sessions.get(&addr).map(|t| t.tx.clone());
                    if let Some(s) = existing {
                        match s.try_send(&vec[..n]) {
                            Ok(()) => {
                                if let Some(mut s) = sessions.get_mut(&addr) {
                                    s.touch();
                                }
                            }
                            Err(TrySendError::Full(())) => {}
                            Err(TrySendError::Closed(())) => {
                                sessions.remove(&addr);
                            }
                        }
                        continue;
                    }

                    let (a, b) = DatagramDuplex::new(64);
                    let (ses_tx, ses_rx) = a.into_parts();
                    let session = Session::new(ses_tx);
                    if session.tx.try_send(&vec[..n]).is_err() {
                        continue;
                    }

                    if sessions.insert(addr, session).is_err() {
                        continue;
                    }
                    if tx.try_send((addr, b)).is_err() {
                        sessions.remove(&addr);
                        continue;
                    }
                    start_send(sock.clone(), ses_rx, addr, sessions.clone(), &mut senders);
                }
            }
        });
    }

    pub async fn accept(&mut self) -> Result<(SocketAddr, DatagramDuplex)> {
        if let Some((addr, dup)) = self.accept_rx.recv().await {
            Ok((addr, dup))
        } else {
            Err(anyhow::anyhow!("udp listener closed"))
        }
    }

    fn gc_with(&mut self, interval: Duration, timeout: Duration) {
        let sessions = self.sessions.clone();
        self.tasks.spawn(async move {
            let mut tick = tokio::time::interval(interval);
            loop {
                tick.tick().await;
                sessions.retain(|_, s| s.elapsed() < timeout);
            }
        });
    }
}

fn start_send(
    sock: Arc<UdpSocket>,
    mut a: DatagramRx,
    target: SocketAddr,
    sessions: Arc<BoundedDashMap<SocketAddr, Session>>,
    tasks: &mut JoinSet<()>,
) {
    tasks.spawn(async move {
        loop {
            let Some(data) = a.rx.recv().await else {
                sessions.remove_if(&target, |_, t| {
                    t.tx.tx.get_ref().is_none_or(|s| s.is_closed())
                });
                break;
            };
            if unpack_or_log(sock.send_to(&data, target).await).is_none() {
                sessions.remove(&target);
                break;
            }
            if let Some(mut s) = sessions.get_mut(&target) {
                s.touch();
            }
        }
    });
}

fn unpack_or_log<T, E: Display>(r: Result<T, E>) -> Option<T> {
    match r {
        Err(e) => {
            log_tag!(error, "UOL", "Error: {e}");
            None
        }

        Ok(v) => Some(v),
    }
}
