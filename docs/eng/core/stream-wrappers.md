# Writing a stream wrapper

[Читать на русском ->](../../ru/core/stream-wrappers.md)

A wrapper holds the inner stream and implements `AsyncRead` and `AsyncWrite`.
Forward everything you do not change.

```rust
impl<S: AsyncWrite + Unpin> AsyncWrite for MyStream<S> {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8])
        -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}
```

## Rules

1. Return the number of bytes taken **from the caller's buffer**.
2. If you already took some bytes and the inner stream is `Pending`, return them.
3. Keep state in the struct: a poll can be repeated at any step.
4. If you add framing, keep the frame in your own buffer and send all of it
   before taking new data, and also in `poll_flush` and `poll_shutdown`.
5. On read, a frame can arrive in pieces. Use a state machine. End of stream
   inside a frame is an error.

## Examples in the code

| File | Shows |
|---|---|
| `jitter.rs` | a timer before each write |
| `fragment.rs` | partial writes |
| `pad.rs` | framing, write buffer, read state machine |
| `auth.rs` | checking each record |

`layers/tests/pad.rs` shows how to test with a tiny pipe that forces partial writes.
