use anyhow::Result;
use cray_core::{
    AsyncDatagramRead, AsyncDatagramWrite, BoxFuture, BuildCx, Cx, Input, Layer, Output, Ports,
};
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite};

use crate::{submit_docs, submit_layer};
submit_layer!("dgram-bridge", build);
submit_docs!(
    "dgram-bridge",
    "eng",
    include_str!("../../../docs/eng/bridge/dgram-bridge.md")
);
submit_docs!(
    "dgram-bridge",
    "ru",
    include_str!("../../../docs/ru/bridge/dgram-bridge.md")
);

pub fn build(_params: &toml::Table, _bcx: &BuildCx) -> Result<Box<dyn Layer>> {
    Ok(Box::new(DgramBridge))
}

pub struct DgramBridge;

impl Layer for DgramBridge {
    fn ports(&self) -> Ports {
        Ports::STREAM_DGRAM
    }

    fn call<'a>(&'a self, input: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let stream = input.stream()?;
            Ok(Output::Datagram(Box::pin(DgramBridgeWrap::new(stream))))
        })
    }
}

struct DgramBridgeWrap<S> {
    inner: S,
}

impl<S> DgramBridgeWrap<S> {
    pub fn new(inner: S) -> Self {
        Self { inner }
    }
}

impl<S: AsyncRead + Unpin> AsyncDatagramRead for DgramBridgeWrap<S> {
    fn poll_recv(
        &mut self,
        cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl<S: AsyncWrite + Unpin> AsyncDatagramWrite for DgramBridgeWrap<S> {
    fn poll_send(&mut self, cx: &mut Context<'_>, buf: &[u8]) -> Poll<std::io::Result<()>> {
        match Pin::new(&mut self.inner).poll_write(cx, buf) {
            Poll::Ready(Ok(_)) => Poll::Ready(Ok(())),
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
        }
    }
}
