# Datagram types and traits

Datagram layers do not work with streams: one poll is one packet, boundaries are
never split or merged.

```rust
pub trait AsyncDatagramRead {
    fn poll_recv(&mut self, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>)
        -> Poll<io::Result<()>>;
}

pub trait AsyncDatagramWrite {
    fn poll_send(&mut self, cx: &mut Context<'_>, buf: &[u8])
        -> Poll<io::Result<()>>;

    fn poll_flush(&mut self, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

pub trait AsyncDatagram: AsyncDatagramRead + AsyncDatagramWrite + Unpin + Send {}
pub type BoxedDatagram = Pin<Box<dyn AsyncDatagram + Send + Sync + 'static>>;
```

`AsyncDatagramReadExt` and `AsyncDatagramWriteExt` add async helpers:

```rust
let n = socket.recv(&mut buf).await?; // usize: bytes in one datagram
socket.send(&packet).await?;          // whole buffer = one datagram
socket.flush().await?;
```

## Semantics

* One `poll_send` sends the whole `buf` as one packet; never split it.
* One `poll_recv` returns exactly one packet in `ReadBuf::filled()`. Size the
  buffer for the largest packet you accept (up to 65535 bytes for UDP).
* `BoxedDatagram` is an endpoint: send/receive many packets through it, unlike
  a one-shot packet value.
* `IncomingDgram::accept()` returns `Option<BoxedDatagram>` for listening
  datagram sources.

Implementation details for the in-memory duplex and UDP helpers are in
[../dgram.md](../dgram.md).
