# `jitter`

Plain stream wrapper: sleeps a random time before every write is passed on. Changes **when** packets leave, not their sizes. Reads pass through untouched, so each side shapes only the traffic it sends.

- **Ports:** `WRAP` (`Stream → Stream`)
- **Side:** both.

## Config

`stages` is required and must not be empty. Each stage is a `{ bytes, delay }` pair:

| Field | Meaning |
|---|---|
| `bytes` | Optional upper bound in total bytes already written through the layer; once reached, the next stage takes over. The last stage omits `bytes` and runs to the end of the connection. |
| `delay` | String of milliseconds: `"15"` fixed, `"10-20"` random per write inclusive, `"0"` no delay. `min` must not exceed `max`. |

```toml
[[chains]]
name = "main"

[[chains.outbound.layers]]
type = "jitter"
stages = [
    { bytes = 2000, delay = "0" },
    { delay = "10-20" },
]
```

## Behavior

- The delay is applied **per write call**, and the caller waits during it (backpressure); nothing is buffered.
- Throughput is bounded by `write size / delay`: 16 KiB writes with ~25 ms average delay cap one direction at roughly 640 KiB/s. Keep delays small, or accept the cost on bulk traffic.
- Randomness is a per-connection `SmallRng`, uniform and not cryptographic. Jitter breaks naive timing correlation; it does not imitate any real application.
- With `fragment` below it (outbound `protocol → fragment → jitter → tcp`), every cut piece gets its own delay — fine cuts (e.g. 1 byte at a time) plus jitter blow up the handshake time. Zero the jitter on finely cut ranges; see [fragment.md](fragment.md).

## Server side: shaping responses

Stages govern only the writes of the side that owns them, so a server shapes its **responses** with its own inbound `jitter`: every write the terminal makes back to the client is delayed per write call, while requests being read stay untouched. Stage `bytes` counters count response payload the server has written. Unlike `pad` framing (see [pad.md](pad.md)), this is not mandatory on both ends — without a server-side `jitter` the responses simply go out immediately, and the client side does not care either way. The throughput cap (`write size / delay`) applies to the response direction here.

```toml
[[chains]]
name = "main"

[[chains.inbound.layers]]
type = "tcp"
addr = "0.0.0.0:443"

[[chains.inbound.layers]]
type = "jitter"
stages = [
    { bytes = 2000, delay = "0" },
    { delay = "5-15" },
]
```
