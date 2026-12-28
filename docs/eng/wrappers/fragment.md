# `fragment`

Plain stream wrapper: cuts every write into smaller pieces within a single write call. Adds no pauses — whether neighboring pieces become separate TCP segments is up to the kernel, so pair it with `jitter` to separate them in time.

- **Ports:** `WRAP` (`Stream → Stream`)
- **Side:** both.

## Config

`stages` is required and must not be empty. Each stage is a `{ bytes, size }` pair:

| Field | Meaning |
|---|---|
| `bytes` | Optional upper bound in total bytes already written through the layer (same as `jitter`); the last stage omits it and runs to the end. |
| `size` | String: `"1400"` pieces of at most 1400 bytes, `"500-1000"` each piece random in `[500, 1000)` (upper bound exclusive, `min` above 0), `"50%"` each piece is that percentage of the write (1–100). |

```toml
[[chains]]
name = "main"

[[chains.outbound.layers]]
type = "fragment"
stages = [
    { bytes = 2000, size = "1-1" },
    { size = "600-1000" },
]
```

## Where to put it

The position decides what gets cut:

Outbound chains are written top-down:

| Outbound chain | Effect |
|---|---|
| `protocol → ... → tls → fragment → tcp` | cuts TLS output, including the **ClientHello**, across several TCP writes |
| `protocol → ... → fragment → tls → tcp` | cuts plaintext before TLS, so TLS produces smaller records |
| `protocol → fragment → tcp` | splits the protocol's own bytes, for chains without TLS |

## Server side: cutting responses

A server shapes its **responses** with its own inbound `fragment`: every write the terminal makes back to the client is cut into pieces on its way out, while requests being read stay untouched. Stage `bytes` counters count response payload the server has written. Unlike `pad` framing (see [pad.md](pad.md)), this is not mandatory on both ends — the client just reads a stream arriving in pieces; without a server-side `fragment` the responses go out as single writes. On the response path the position table mirrors:

| Server inbound chain | Effect on responses |
|---|---|
| `tcp → tls → fragment → protocol` | cuts plaintext responses before TLS encrypts them into smaller records |
| `tcp → fragment → tls → protocol` | cuts TLS output (response records) across several TCP writes |

```toml
[[chains]]
name = "main"

[[chains.inbound.layers]]
type = "tcp"
addr = "0.0.0.0:443"

[[chains.inbound.layers]]
type = "fragment"
stages = [
    { bytes = 2000, size = "1-1" },
    { size = "600-1000" },
]
```

## Gotchas

- This is a splitting technique only: no fake packets, no TTL tweaks, no segment reordering, no TCP-option games — it does not replace raw-packet tools.
- Fine cuts plus jitter below (`protocol → fragment → jitter → tcp`, or jitter on the same range) multiply delays by the piece count: 2000 bytes cut 1-by-1 with 1–10 ms jitter adds ~10 s to the ClientHello alone. Zero the jitter on finely cut ranges (`delay = "0"` for the first `bytes`, jitter only later on large chunks).
- Writes already smaller than the sampled size pass through unchanged; a size above your MTU has no visible effect, because the kernel splits large writes anyway.
