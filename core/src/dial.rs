use crate::api::{
    AsyncDatagramRead, AsyncDatagramWrite, BoxedDatagram, BoxedStream, Input, Output,
};
use crate::chain::{Chain, Entry};
use crate::cx::Cx;
use crate::dgram::DatagramDuplex;
use crate::engine::with_timeout;
use crate::log_tag;
use anyhow::{Ok, Result, anyhow, bail};
use std::collections::VecDeque;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

#[derive(Clone)]
pub enum Dialer {
    Chain(Arc<Chain>),
    Stage {
        below: Arc<Dialer>,
        stage: Arc<Entry>,
    },
    Once(Arc<Mutex<Option<BoxedStream>>>),
    DgramStage {
        below: Arc<Dialer>,
        stage: Arc<Entry>,
    },
    DgramOnce(Arc<Mutex<Option<BoxedDatagram>>>),
}
impl Dialer {
    fn lazy_chain(chain: &Arc<Chain>, cx: &Cx) -> (Input, Arc<Mutex<Option<Cx>>>) {
        let cell: Arc<Mutex<Option<Cx>>> = Arc::new(Mutex::new(None));
        let mut input = Input::None;
        for i in 0..chain.entries.len() {
            let chain = chain.clone();
            let cell = cell.clone();
            let captured = cx.clone();
            let fut = async move {
                log_tag!(debug, "DIALER", "calling layer: {}", chain.entries[i].name);
                let mut cx = cell.lock().unwrap().take().unwrap_or(captured);
                let result = match with_timeout(
                    &chain.entries[i].name,
                    chain.entries[i].timeout,
                    chain.entries[i].layer.call(input, &mut cx),
                )
                .await
                {
                    std::result::Result::Ok(Output::Stream(s)) => Ok(Input::Stream(s)),
                    std::result::Result::Ok(Output::Datagram(s)) => Ok(Input::Datagram(s)),
                    std::result::Result::Ok(Output::Skip(inp)) => Ok(inp),
                    std::result::Result::Ok(_) => bail!(
                        "dial chain: layer '{}' must give a single",
                        chain.entries[i].name
                    ),
                    Err(e) => Err(e),
                };
                *cell.lock().unwrap() = Some(cx);
                result
            };
            input = Input::Lazy(Box::new(LazyInput::new(Box::pin(fut))));
        }
        (input, cell)
    }

    fn write_back(cx: &mut Cx, cell: &Arc<Mutex<Option<Cx>>>) {
        if let Some(final_cx) = cell.lock().unwrap().take() {
            *cx = final_cx;
        }
    }

    fn ensure_lazy(input: Input) -> LazyInput {
        match input {
            Input::Lazy(l) => *l,
            Input::Stream(s) => LazyInput::new(Box::pin(async move { Ok(Input::Stream(s)) })),
            Input::Datagram(s) => LazyInput::new(Box::pin(async move { Ok(Input::Datagram(s)) })),
            Input::None => LazyInput::new(Box::pin(async { Ok(Input::None) })),
        }
    }
    async fn flush_lazy(lazy: &mut LazyInput) -> Result<()> {
        std::future::poll_fn(|cx| Pin::new(&mut *lazy).poll_flush(cx))
            .await
            .map_err(anyhow::Error::from)
    }

    fn thawed_stream(lazy: LazyInput) -> Result<BoxedStream> {
        match &lazy.state {
            LazyState::Up(Input::Stream(_)) => Ok(Box::pin(lazy)),
            LazyState::Up(Input::Datagram(_)) => bail!("expected stream input, got datagram"),
            _ => bail!("dial chain gave no stream"),
        }
    }

    fn thawed_datagram(lazy: LazyInput) -> Result<BoxedDatagram> {
        match &lazy.state {
            LazyState::Up(Input::Datagram(_)) => Ok(Box::pin(lazy)),
            LazyState::Up(Input::Stream(_)) => bail!("expected datagram input, got stream"),
            _ => bail!("dial chain gave no datagram"),
        }
    }

    fn thawed_input(lazy: LazyInput) -> Result<Input> {
        match lazy.state {
            LazyState::Up(input) => Ok(input),
            _ => bail!("dial chain gave no output"),
        }
    }

    pub async fn dial_to<'a>(&self, cx: &'a mut Cx) -> Result<Input> {
        match self {
            Dialer::Chain(chain) => {
                let (input, cell) = Self::lazy_chain(chain, cx);
                let mut lazy = Self::ensure_lazy(input);
                let flushed = Self::flush_lazy(&mut lazy).await;
                Self::write_back(cx, &cell);
                flushed?;
                Self::thawed_input(lazy)
            }
            Dialer::Stage { below, stage } => {
                let (a, b) = tokio::io::duplex(32 * 1024);
                let mut cx = cx.clone();
                cx.put((**below).clone());
                let st = stage.clone();
                tokio::spawn(async move {
                    log_tag!(debug, "DIALER", "calling stage: {}", st.name);
                    if let Err(e) = st.layer.call(Input::Stream(Box::pin(b)), &mut cx).await {
                        log_tag!(error, "DIALER", "stage '{}': {:#}", st.name, e);
                    }
                });
                Ok(Input::Stream(Box::pin(a)))
            }
            Dialer::Once(slot) => {
                let slot = slot
                    .lock()
                    .unwrap()
                    .take()
                    .ok_or_else(|| anyhow!("Once dialer: stream already taken"))?;
                Ok(Input::Stream(slot))
            }

            Dialer::DgramStage { below, stage } => {
                let (a, b) = DatagramDuplex::new(64);
                let mut cx = cx.clone();
                cx.put((**below).clone());
                let st = stage.clone();
                tokio::spawn(async move {
                    log_tag!(debug, "DIALER", "calling stage: {}", st.name);
                    if let Err(e) = st.layer.call(Input::Datagram(Box::pin(b)), &mut cx).await {
                        log_tag!(error, "DIALER", "stage '{}': {:#}", st.name, e);
                    }
                });
                Ok(Input::Datagram(Box::pin(a)))
            }
            Dialer::DgramOnce(once) => {
                let once = once
                    .lock()
                    .unwrap()
                    .take()
                    .ok_or_else(|| anyhow!("Once dialer: datagram already taken"))?;
                Ok(Input::Datagram(once))
            }
        }
    }
    pub async fn dial_to_stream<'a>(&self, cx: &'a mut Cx) -> Result<BoxedStream> {
        match self {
            Dialer::Chain(chain) => {
                let (input, cell) = Self::lazy_chain(chain, cx);
                let mut lazy = Self::ensure_lazy(input);
                let flushed = Self::flush_lazy(&mut lazy).await;
                Self::write_back(cx, &cell);
                flushed?;
                Self::thawed_stream(lazy)
            }
            Dialer::Stage { below, stage } => {
                let (a, b) = tokio::io::duplex(32 * 1024);
                let mut cx = cx.clone();
                cx.put((**below).clone());
                let st = stage.clone();
                tokio::spawn(async move {
                    log_tag!(debug, "DIALER", "calling stage: {}", st.name);
                    if let Err(e) = st.layer.call(Input::Stream(Box::pin(b)), &mut cx).await {
                        log_tag!(error, "DIALER", "stage '{}': {:#}", st.name, e);
                    }
                });
                Ok(Box::pin(a))
            }
            Dialer::Once(slot) => slot
                .lock()
                .unwrap()
                .take()
                .ok_or_else(|| anyhow!("Once dialer: stream already taken")),

            _ => bail!("dial_to called on datagram dialer, use dial_to_datagram"),
        }
    }

    pub async fn dial_to_datagram<'a>(&self, cx: &'a mut Cx) -> Result<BoxedDatagram> {
        match &self {
            Dialer::Chain(chain) => {
                let (input, cell) = Self::lazy_chain(chain, cx);
                let mut lazy = Self::ensure_lazy(input);
                let flushed = Self::flush_lazy(&mut lazy).await;
                Self::write_back(cx, &cell);
                flushed?;
                Self::thawed_datagram(lazy)
            }
            Dialer::DgramStage { below, stage } => {
                let (a, b) = DatagramDuplex::new(64);
                let mut cx = cx.clone();
                cx.put((**below).clone());
                let st = stage.clone();
                tokio::spawn(async move {
                    log_tag!(debug, "DIALER", "calling stage: {}", st.name);
                    if let Err(e) = st.layer.call(Input::Datagram(Box::pin(b)), &mut cx).await {
                        log_tag!(error, "DIALER", "stage '{}': {:#}", st.name, e);
                    }
                });
                Ok(Box::pin(a))
            }
            Dialer::DgramOnce(once) => once
                .lock()
                .unwrap()
                .take()
                .ok_or_else(|| anyhow!("Once dialer: datagram already taken")),
            _ => bail!("dial_to_datagram called on stream dialer, use dial_to"),
        }
    }
}

pub struct LazyInput {
    state: LazyState,
    pending: Vec<u8>,
    pending_dgrams: VecDeque<Vec<u8>>,
}

// SAFETY: LazyInput is only ever polled through Pin<&mut Self>;
// the stored future is never polled concurrently.
unsafe impl Sync for LazyInput {}

enum LazyState {
    Idle(Pin<Box<dyn Future<Output = Result<Input>> + Send>>),
    Busy(Pin<Box<dyn Future<Output = Result<Input>> + Send>>),
    Up(Input),
    Dead,
}

const PENDING_CAP: usize = 64 * 1024;

impl LazyInput {
    pub fn new(fut: Pin<Box<dyn Future<Output = Result<Input>> + Send>>) -> Self {
        Self {
            state: LazyState::Idle(fut),
            pending: Vec::new(),
            pending_dgrams: VecDeque::new(),
        }
    }

    fn drive(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        loop {
            match &mut self.state {
                LazyState::Up(_) => return Poll::Ready(std::result::Result::Ok(())),
                LazyState::Dead => {
                    return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
                }
                LazyState::Idle(_) => {
                    let old = std::mem::replace(&mut self.state, LazyState::Dead);
                    let LazyState::Idle(fut) = old else {
                        unreachable!()
                    };
                    self.state = LazyState::Busy(fut);
                }
                LazyState::Busy(fut) => match fut.as_mut().poll(cx) {
                    Poll::Ready(res) => match res {
                        std::result::Result::Ok(input) => {
                            self.state = LazyState::Up(input);
                            return Poll::Ready(std::result::Result::Ok(()));
                        }
                        Err(e) => {
                            self.state = LazyState::Dead;
                            return Poll::Ready(Err(io::Error::new(io::ErrorKind::InvalidData, e)));
                        }
                    },
                    Poll::Pending => return Poll::Pending,
                },
            }
        }
    }

    fn drain_bytes(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if self.pending.is_empty() {
            return Poll::Ready(std::result::Result::Ok(()));
        }
        match &mut self.state {
            LazyState::Up(Input::Stream(s)) => loop {
                match Pin::new(&mut **s).poll_write(cx, &self.pending) {
                    Poll::Ready(std::result::Result::Ok(0)) => {
                        self.state = LazyState::Dead;
                        return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
                    }
                    Poll::Ready(std::result::Result::Ok(n)) => {
                        self.pending.drain(..n);
                        if self.pending.is_empty() {
                            return Poll::Ready(std::result::Result::Ok(()));
                        }
                    }
                    Poll::Ready(Err(e)) => {
                        self.state = LazyState::Dead;
                        return Poll::Ready(Err(e));
                    }
                    Poll::Pending => return Poll::Pending,
                }
            },
            _ => Poll::Ready(Err(io::ErrorKind::InvalidInput.into())),
        }
    }

    fn drain_dgrams(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match &mut self.state {
            LazyState::Up(Input::Datagram(d)) => loop {
                let Some(front) = self.pending_dgrams.front() else {
                    return Poll::Ready(std::result::Result::Ok(()));
                };
                match Pin::new(&mut **d).poll_send(cx, front) {
                    Poll::Ready(std::result::Result::Ok(())) => {
                        self.pending_dgrams.pop_front();
                    }
                    Poll::Ready(Err(e)) => {
                        self.state = LazyState::Dead;
                        return Poll::Ready(Err(e));
                    }
                    Poll::Pending => return Poll::Pending,
                }
            },
            _ => {
                if self.pending_dgrams.is_empty() {
                    Poll::Ready(std::result::Result::Ok(()))
                } else {
                    Poll::Ready(Err(io::ErrorKind::InvalidInput.into()))
                }
            }
        }
    }

    fn thaw_drain(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.drive(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
            Poll::Ready(std::result::Result::Ok(())) => {}
        }
        match self.drain_bytes(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
            Poll::Ready(std::result::Result::Ok(())) => {}
        }
        match self.drain_dgrams(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
            Poll::Ready(std::result::Result::Ok(())) => Poll::Ready(std::result::Result::Ok(())),
        }
    }

    fn pending_dgram_bytes(&self) -> usize {
        self.pending_dgrams.iter().map(|d| d.len()).sum()
    }

    fn cancel(&mut self) {
        self.state = LazyState::Dead;
    }
}

impl AsyncWrite for LazyInput {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        if matches!(self.state, LazyState::Dead) {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        match &self.state {
            LazyState::Up(Input::Stream(_)) => {
                if !self.pending.is_empty() {
                    match self.drain_bytes(cx) {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                        Poll::Ready(std::result::Result::Ok(())) => {}
                    }
                }
                match &mut self.state {
                    LazyState::Up(Input::Stream(s)) => Pin::new(&mut **s).poll_write(cx, buf),
                    _ => Poll::Ready(Err(io::ErrorKind::InvalidInput.into())),
                }
            }
            LazyState::Up(_) => Poll::Ready(Err(io::ErrorKind::InvalidInput.into())),
            _ => {
                if self.pending.len() + buf.len() <= PENDING_CAP {
                    self.pending.extend_from_slice(buf);
                    return Poll::Ready(std::result::Result::Ok(buf.len()));
                }
                match self.thaw_drain(cx) {
                    Poll::Pending => Poll::Pending,
                    Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
                    Poll::Ready(std::result::Result::Ok(())) => match &mut self.state {
                        LazyState::Up(Input::Stream(s)) => Pin::new(&mut **s).poll_write(cx, buf),
                        _ => Poll::Ready(Err(io::ErrorKind::InvalidInput.into())),
                    },
                }
            }
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if matches!(self.state, LazyState::Dead) {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }

        match self.thaw_drain(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
            Poll::Ready(std::result::Result::Ok(())) => match &mut self.state {
                LazyState::Up(Input::Stream(s)) => Pin::new(&mut **s).poll_flush(cx),
                LazyState::Up(Input::Datagram(_)) => Poll::Ready(std::result::Result::Ok(())),
                LazyState::Up(Input::None) => Poll::Ready(std::result::Result::Ok(())),
                _ => Poll::Ready(Err(io::ErrorKind::InvalidInput.into())),
            },
        }
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if matches!(self.state, LazyState::Dead) {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        if !matches!(self.state, LazyState::Up(_))
            && self.pending.is_empty()
            && self.pending_dgrams.is_empty()
        {
            self.cancel();
            return Poll::Ready(std::result::Result::Ok(()));
        }
        match self.thaw_drain(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
            Poll::Ready(std::result::Result::Ok(())) => match &mut self.state {
                LazyState::Up(Input::Stream(s)) => Pin::new(&mut **s).poll_shutdown(cx),
                LazyState::Up(Input::None) => {
                    self.state = LazyState::Dead;
                    Poll::Ready(std::result::Result::Ok(()))
                }
                LazyState::Up(Input::Datagram(_)) => {
                    self.state = LazyState::Dead;
                    Poll::Ready(std::result::Result::Ok(()))
                }
                _ => Poll::Ready(Err(io::ErrorKind::InvalidInput.into())),
            },
        }
    }
}

impl AsyncRead for LazyInput {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if matches!(self.state, LazyState::Dead) {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        match self.thaw_drain(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
            Poll::Ready(std::result::Result::Ok(())) => match &mut self.state {
                LazyState::Up(Input::Stream(s)) => Pin::new(&mut **s).poll_read(cx, buf),
                _ => Poll::Ready(Err(io::ErrorKind::InvalidInput.into())),
            },
        }
    }
}

impl AsyncDatagramWrite for LazyInput {
    fn poll_send(&mut self, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<()>> {
        if matches!(self.state, LazyState::Dead) {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        match &self.state {
            LazyState::Up(Input::Datagram(_)) => {
                match self.drain_dgrams(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                    Poll::Ready(std::result::Result::Ok(())) => {}
                }
                match &mut self.state {
                    LazyState::Up(Input::Datagram(d)) => Pin::new(&mut **d).poll_send(cx, buf),
                    _ => Poll::Ready(Err(io::ErrorKind::InvalidInput.into())),
                }
            }
            LazyState::Up(_) => Poll::Ready(Err(io::ErrorKind::InvalidInput.into())),
            _ => {
                if self.pending_dgram_bytes() + buf.len() <= PENDING_CAP {
                    self.pending_dgrams.push_back(buf.to_vec());
                    return Poll::Ready(std::result::Result::Ok(()));
                }
                match self.thaw_drain(cx) {
                    Poll::Pending => Poll::Pending,
                    Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
                    Poll::Ready(std::result::Result::Ok(())) => match &mut self.state {
                        LazyState::Up(Input::Datagram(d)) => Pin::new(&mut **d).poll_send(cx, buf),
                        _ => Poll::Ready(Err(io::ErrorKind::InvalidInput.into())),
                    },
                }
            }
        }
    }
}

impl AsyncDatagramRead for LazyInput {
    fn poll_recv(&mut self, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        if matches!(self.state, LazyState::Dead) {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        match self.thaw_drain(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
            Poll::Ready(std::result::Result::Ok(())) => match &mut self.state {
                LazyState::Up(Input::Datagram(d)) => Pin::new(&mut **d).poll_recv(cx, buf),
                _ => Poll::Ready(Err(io::ErrorKind::InvalidInput.into())),
            },
        }
    }
}
