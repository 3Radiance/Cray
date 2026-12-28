# `pad`

Plain stream wrapper: size equalization. Every frame on the wire is `[payload_len:2 | pad_len:2 | payload | pad]`. `pad` is a pure shaper and does **not** authenticate — put `auth` under it (outbound `protocol → pad → auth → tls → tcp`, see [auth.md](auth.md)), otherwise anyone who can reach the port controls the lengths the reader trusts.

- **Ports:** `WRAP` (`Stream → Stream`)
- **Side:** both ends must run `pad`; the reader needs no config (`pad_len` is in the header). One side may stay bare with `upto = "0"`.

## Config

`stages` is required; each stage is in exactly one mode:

| Field | Meaning |
|---|---|
| `size` | Always inflate the frame to S (fixed, range, or percent overhead on top of arrival). |
| `upto` | Only pad up to the cap. `"0"` disables padding: the frame is just the 4-byte header plus payload. |
| `bytes` | Stage boundary in **arrived payload** bytes (what `write()` accepted), not frame bytes. Stages must increase; only the last may omit `bytes`. |

```toml
[[chains]]
name = "main"

[[chains.outbound.layers]]
type = "pad"
stages = [
  { bytes = 2000, size = "1200-1400" },
  { size = "1400" },
]
```

Frame sizes at or below the 4-byte header, or above 16388, are rejected at startup (`0` means no padding). A stage with both or neither of `size`/`upto` is also a startup error.

## Server side (mandatory)

`pad` must be present on **both** ends — a peer without the layer sends/receives bare bytes where the other side expects frames, and the connection dies at the first header. But the two ends configure their padding independently: stages govern only **writes**, while the reader follows the lengths in the frame header. So the client's `pad` config shapes what the client sends, and the server's `pad` config shapes what the server sends back — responses included.

Server example — padded responses (stage boundaries count response payload the terminal writes back):

```toml
# server inbound: tcp -> tls -> auth -> pad -> uuid
[[chains]]
name = "main"

[[chains.inbound.layers]]
type = "pad"
stages = [
  { bytes = 2000, upto = "1200-1400" },
  { upto = "1400" },
]
```

Want no padding on the server's replies? Keep the layer (the framing is still mandatory) and zero it out — frames go out bare, `pad_len = 0`, and the client reader accepts them as-is:

```toml
[[chains]]
name = "main"

[[chains.inbound.layers]]
type = "pad"
stages = [
  { upto = "0" },
]
```

The same trick works in the other direction: a client that wants bare requests against a padding server sets `upto = "0"` on its own outbound `pad`.

## Placement

In outbound config, `pad → tls → tcp` hides padding inside the encryption (recommended). `tls → pad → tcp` also works, but exposes the framing to DPI. `jitter` and `fragment` below `pad` count the frames they receive; `pad` stages count arrived payload.

## Gotchas

- `pad` present on one side only gives garbage at the first header: length checks fail or the reader above sees broken data and the connection closes. Check both ends.
- `pad` on one side while the other sends bare: use `upto = "0"` on the bare side.
- Logging: every write is logged at `trace` under the `PAD` tag.
