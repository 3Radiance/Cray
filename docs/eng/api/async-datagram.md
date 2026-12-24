# Async datagram traits

[Читать на русском ->](../../ru/api/async-datagram.md)

> **Stability:** the engine API is not frozen yet. This page is kept
> deliberately minimal — trait shapes and semantics that layer authors
> need today. Anything deeper (dialer variants, listener internals) is
> documented only in code and tests until the API settles.

Datagram layers don't work with streams: one poll is one datagram.
The traits live in `core/src/api.rs`:

```rust
pub trait AsyncDatagramRead: Send {
    fn poll_recv(&mut self, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>)
        -> Poll<io::Result<()>>;
}

pub trait AsyncDatagramWrite: Send {
    fn poll_send(&mut self, cx: &mut Context<'_>, buf: &[u8])
        -> Poll<io::Result<()>>;
}

pub trait AsyncDatagram: AsyncDatagramRead + AsyncDatagramWrite + Unpin + Send {}
pub type BoxedDatagram = Pin<Box<dyn AsyncDatagram + Send + Sync + 'static>>;
```

Blanket async helpers (`AsyncDatagramReadExt` / `AsyncDatagramWriteExt`,
auto-implemented for every `Unpin` implementor):

```rust
let n = socket.recv(&mut buf).await?;   // -> usize: bytes of one datagram
socket.send(&packet).await?;            // whole buffer = one datagram
```

## Semantics

- **One `poll_send` = one datagram.** The whole `buf` goes out as a
  single datagram; implementations must not split it. The core UDP
  socket wrapper errors with `WriteZero` on a short send.
- **One `poll_recv` = one datagram.** `ReadBuf::filled()` after a
  `Ready(Ok)` is exactly one received datagram — there are no partial
  reads like on streams. Size your buffer for the largest datagram you
  accept (up to 65535 bytes for UDP).
- `DatagramDuplex` (in-memory pair, `core/src/dgram.rs`) delivers whole
  datagrams through an mpsc channel and errors with `InvalidData` if a
  datagram does not fit the remaining buffer. Split it with
  `into_parts()` into `DatagramTx` (write half) / `DatagramRx` (read
  half) when a layer needs them separately.
- The core `UdpSocket` wraps a connected tokio UDP socket and adds
  address-taking helpers (`recv_from`, `send_to`, `poll_recv_from`,
  `poll_send_to`, `connect`) for listener-style code.
- Listeners yield datagram sockets through
  `IncomingDgram::accept() -> Option<BoxedDatagram>` (the `udp` layer's
  per-peer sessions ride on this). See [writing-layers.md](writing-layers.md)
  for the port roles (`SOURCE_DGRAM`, `LISTENER_DGRAM`, bridges).
