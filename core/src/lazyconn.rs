use crate::api::{AsyncDatagramRead, AsyncDatagramWrite, Input};
use anyhow::Result;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use crate::api::{AsyncDatagram, AsyncReadWrite, Output, Port, World};
use crate::chain::{Chain, at_world};
use crate::cx::Cx;
use crate::engine::with_timeout;
use crate::log_tag;
use anyhow::{anyhow, bail};
use std::future::poll_fn;
use std::sync::{Arc, Mutex};

pub async fn lazy_chain<'a>(
    chain: Arc<Chain>,
    cx: &'a mut Cx,
    input: Option<Input>,
    label: &'static str,
) -> Result<Input> {
    let (input, cell) = build_lazy(chain, cx, input, label)?;
    let mut lazy = input;
    let flushed = {
        match &mut lazy {
            &mut Input::Datagram(ref mut v) => flush_lazy_dgram(v).await,
            &mut Input::Stream(ref mut v) => flush_lazy_stream(v).await,
            _ => unreachable!(),
        }
    };
    write_back(cx, &cell);
    flushed?;
    Ok(lazy)
}

fn build_lazy(
    chain: Arc<Chain>,
    cx: &Cx,
    input: Option<Input>,
    label: &'static str,
) -> Result<(Input, Arc<Mutex<Option<Cx>>>)> {
    let cell: Arc<Mutex<Option<Cx>>> = Arc::new(Mutex::new(None));
    let mut input = input.unwrap_or(Input::None);
    for i in 0..chain.entries.len() {
        let chain = chain.clone();
        let cell = cell.clone();
        let captured = cx.clone();
        let know = match at_world(chain.clone(), i)? {
            Some(Port::Stream) => Port::Stream,
            Some(Port::Datagram) => Port::Datagram,
            Some(other) => bail!(
                "{}: layer '{}' has unexpected world {:?}",
                label,
                chain.entries[i].name,
                other
            ),
            None => {
                let choice = cx.get::<World>().cloned().ok_or_else(|| {
                    anyhow!("full-Any {} chain: no world descriptor in Cx", label)
                })?;
                match choice {
                    World::Datagram => Port::Datagram,
                    World::Stream => Port::Stream,
                }
            }
        };
        let fut = async move {
            log_tag!(debug, "LAZY", "calling layer: {}", chain.entries[i].name);
            let mut cx = cell.lock().unwrap().take().unwrap_or(captured);
            let result = match with_timeout(
                &chain.entries[i].name,
                chain.entries[i].timeout,
                chain.entries[i].layer.call(input, &mut cx),
            )
            .await
            {
                Result::Ok(Output::Stream(s)) => Ok(Input::Stream(s)),
                Result::Ok(Output::Datagram(s)) => Ok(Input::Datagram(s)),
                Result::Ok(Output::Skip(inp)) => Ok(inp),
                Result::Ok(_) => bail!(
                    "{}: layer '{}' must give a single",
                    label,
                    chain.entries[i].name
                ),
                Err(e) => Err(e),
            };
            *cell.lock().unwrap() = Some(cx);
            result
        };
        input = match know {
            Port::Datagram => Input::Datagram(Box::pin(LazyInputDgram::new(Box::pin(fut)))),
            Port::Stream => Input::Stream(Box::pin(LazyInputStream::new(Box::pin(fut)))),
            _ => unreachable!(),
        };
    }
    Ok((input, cell))
}

fn write_back(cx: &mut Cx, cell: &Arc<Mutex<Option<Cx>>>) {
    if let Some(final_cx) = cell.lock().unwrap().take() {
        *cx = final_cx;
    }
}

async fn flush_lazy_dgram(
    lazy: &mut Pin<Box<dyn AsyncDatagram + Send + Sync + 'static>>,
) -> Result<()> {
    poll_fn(|cx| Pin::new(&mut *lazy).poll_flush(cx))
        .await
        .map_err(anyhow::Error::from)
}
async fn flush_lazy_stream(
    lazy: &mut Pin<Box<dyn AsyncReadWrite + Send + Sync + 'static>>,
) -> Result<()> {
    poll_fn(|cx| Pin::new(&mut *lazy).poll_flush(cx))
        .await
        .map_err(anyhow::Error::from)
}

pub struct LazyInputStream {
    state: LazyState,
}

pub struct LazyInputDgram {
    state: LazyState,
}

// SAFETY: LazyInput is only ever polled through Pin<&mut Self>;
// the stored future is never polled concurrently.
unsafe impl Sync for LazyInputDgram {}
unsafe impl Sync for LazyInputStream {}

type Fut = Pin<Box<dyn Future<Output = Result<Input>> + Send>>;

enum LazyState {
    Pending(Fut),
    Up(Input),
    Dead,
}

impl LazyInputStream {
    pub fn new(fut: Fut) -> Self {
        Self {
            state: LazyState::Pending(fut),
        }
    }

    fn drive(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        loop {
            match &mut self.state {
                LazyState::Up(_) => return Poll::Ready(Result::Ok(())),
                LazyState::Dead => {
                    return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
                }
                LazyState::Pending(fut) => match fut.as_mut().poll(cx) {
                    Poll::Ready(res) => match res {
                        Result::Ok(input) => {
                            self.state = LazyState::Up(input);
                            return Poll::Ready(Result::Ok(()));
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

    fn cancel(&mut self) {
        self.state = LazyState::Dead;
    }
}

impl LazyInputDgram {
    pub fn new(fut: Fut) -> Self {
        Self {
            state: LazyState::Pending(fut),
        }
    }

    fn drive(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        loop {
            match &mut self.state {
                LazyState::Up(_) => return Poll::Ready(Ok(())),
                LazyState::Dead => {
                    return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
                }
                LazyState::Pending(fut) => match fut.as_mut().poll(cx) {
                    Poll::Ready(res) => match res {
                        Ok(input) => {
                            self.state = LazyState::Up(input);
                            return Poll::Ready(Ok(()));
                        }
                        Err(e) => {
                            self.cancel();
                            return Poll::Ready(Err(io::Error::new(io::ErrorKind::InvalidData, e)));
                        }
                    },
                    Poll::Pending => return Poll::Pending,
                },
            }
        }
    }

    fn cancel(&mut self) {
        self.state = LazyState::Dead;
    }
}

impl AsyncWrite for LazyInputStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        if matches!(self.state, LazyState::Dead) {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        match &mut self.state {
            LazyState::Up(Input::Stream(s)) => Pin::new(&mut **s).poll_write(cx, buf),
            LazyState::Up(_) => Poll::Ready(Err(io::ErrorKind::InvalidInput.into())),
            _ => match self.drive(cx) {
                Poll::Pending => Poll::Pending,
                Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
                Poll::Ready(Result::Ok(())) => match &mut self.state {
                    LazyState::Up(Input::Stream(s)) => Pin::new(&mut **s).poll_write(cx, buf),
                    _ => Poll::Ready(Err(io::ErrorKind::InvalidInput.into())),
                },
            },
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if matches!(self.state, LazyState::Dead) {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }

        match self.drive(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
            Poll::Ready(Result::Ok(())) => match &mut self.state {
                LazyState::Up(Input::Stream(s)) => Pin::new(&mut **s).poll_flush(cx),
                _ => Poll::Ready(Err(io::ErrorKind::InvalidInput.into())),
            },
        }
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if matches!(self.state, LazyState::Dead) {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        if !matches!(self.state, LazyState::Up(_)) {
            self.cancel();
            return Poll::Ready(Result::Ok(()));
        }
        match self.drive(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
            Poll::Ready(Result::Ok(())) => match &mut self.state {
                LazyState::Up(Input::Stream(s)) => Pin::new(&mut **s).poll_shutdown(cx),
                LazyState::Up(_) => {
                    self.cancel();
                    Poll::Ready(Result::Ok(()))
                }
                _ => Poll::Ready(Err(io::ErrorKind::InvalidInput.into())),
            },
        }
    }
}

impl AsyncRead for LazyInputStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if matches!(self.state, LazyState::Dead) {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        match self.drive(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
            Poll::Ready(Result::Ok(())) => match &mut self.state {
                LazyState::Up(Input::Stream(s)) => Pin::new(&mut **s).poll_read(cx, buf),
                _ => Poll::Ready(Err(io::ErrorKind::InvalidInput.into())),
            },
        }
    }
}

impl AsyncDatagramWrite for LazyInputDgram {
    fn poll_send(&mut self, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<()>> {
        if matches!(self.state, LazyState::Dead) {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        match &mut self.state {
            LazyState::Up(Input::Datagram(s)) => Pin::new(&mut **s).poll_send(cx, buf),
            LazyState::Up(_) => Poll::Ready(Err(io::ErrorKind::InvalidInput.into())),
            _ => match self.drive(cx) {
                Poll::Pending => Poll::Pending,
                Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
                Poll::Ready(Ok(())) => match &mut self.state {
                    LazyState::Up(Input::Datagram(d)) => Pin::new(&mut **d).poll_send(cx, buf),
                    _ => Poll::Ready(Err(io::ErrorKind::InvalidInput.into())),
                },
            },
        }
    }

    fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if matches!(self.state, LazyState::Dead) {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }

        match self.drive(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
            Poll::Ready(Ok(())) => match &mut self.state {
                LazyState::Up(Input::Datagram(s)) => Pin::new(&mut **s).poll_flush(cx),
                _ => Poll::Ready(Err(io::ErrorKind::InvalidInput.into())),
            },
        }
    }
}

impl AsyncDatagramRead for LazyInputDgram {
    fn poll_recv(&mut self, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        if matches!(self.state, LazyState::Dead) {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        match self.drive(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
            Poll::Ready(Ok(())) => match &mut self.state {
                LazyState::Up(Input::Datagram(d)) => Pin::new(&mut **d).poll_recv(cx, buf),
                _ => Poll::Ready(Err(io::ErrorKind::InvalidInput.into())),
            },
        }
    }
}
