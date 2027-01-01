# `dial.rs`: outbound connections

A terminal or stage gets a `Dialer` from `Cx`:

```rust
let dialer = cx.get::<Dialer>().ok_or_else(|| anyhow!("no Dialer"))?;
let remote = dialer.dial_to(cx).await?.stream()?;
```

`dial_to` returns an `Input`: a stream or a datagram endpoint, whatever the
outbound chain gives.

| Variant | `dial_to` |
|---|---|
| `Chain` | runs the outbound layers lazily, see [lazyconn.md](lazyconn.md) |
| `Stage` | starts a stream stage in its own task with `cx.fork()` and returns the other end of a 32 KiB duplex |
| `DgramStage` | starts a datagram stage with a 64-packet `DatagramDuplex` |
| `Once` | returns a ready stream once; the second call fails |
| `DgramOnce` | returns a ready datagram endpoint once; the second call fails |
