# Stream types

Streams are ordinary Tokio streams with the trait object bounds the engine needs.

```rust
pub trait AsyncReadWrite: AsyncRead + AsyncWrite + Unpin + Send {}
pub type BoxedStream = Pin<Box<dyn AsyncReadWrite + Send + Sync + 'static>>;
```

Every `AsyncRead + AsyncWrite + Unpin + Send` type implements `AsyncReadWrite`
through the blanket impl.

## Incoming streams

```rust
pub trait IncomingStream: Send {
    fn accept(&mut self) -> BoxFuture<'_, Option<BoxedStream>>;
}
pub type BoxedIncomingStream = Box<dyn IncomingStream>;
```

This is the `Streams` half of `Output`: a listener returns an acceptor, and the
engine calls `accept()` in a loop, spawning the rest of the chain for each
accepted stream. `None` means the listener is finished.

For wrappers that transform an existing stream, see
[Writing a stream wrapper](../stream-wrappers.md).
