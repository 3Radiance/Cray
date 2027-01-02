# `freedom`

Outbound dual-world source: delegates to the regular `tcp` source when the world is a
stream and to `udp` when the world is datagrams. It is the "freedom/direct" source
for chains that must work with either transport without listing two separate sources.

- **Ports:** `SOURCE_ANY` (`Nothing → Any`)
- **Side:** outbound only; building it inbound fails with `freedom: layer is outbound-only (inbound is not supported)`.

## Config

`freedom` builds an embedded `tcp` and `udp` layer from the same parameter table, so
it accepts the outbound fields of both (`tcp` and `udp` source docs):

| Field | Required | Meaning |
|---|---|---|
| `addr` | no | Fixed `host:port` target. Without it, the layer uses the `ConnectRequest` target from `Cx`; with it, dials that target directly (domains resolve through the internal DNS when a resolver is present). |
| `protect` | no | Outbound only: exclude the raw socket from the tunnel via `SO_MARK` before connect. |
| `mode` | with `protect` | `Create` (creates and registers the protector here; needs `mark`) or `Fd` (external protector, e.g. Android). |
| `mark` | with `mode = "Create"` | fwmark value for `SO_MARK`. |

## Example

```toml
[[chains.outbound.layers]]
type = "freedom"
# addr = "example.com:443"   # fixed TCP/UDP target; omit to use ConnectRequest
# protect = true
# mode = "Create"
# mark = 1234
```

## Notes

- The world is read from `World` in `Cx` on every `call()`: `World::Stream` runs the
  embedded `tcp` layer, `World::Datagram` runs the embedded `udp` layer. Without
  `World` the call fails with `freedom: World is missing from Cx (put World::Stream or World::Datagram)`.
- Stream-side terminal layers (for example `pipe`/`uuid`) put `World::Stream` before
  dialing; datagram callers must put `World::Datagram` themselves.
- `requires()` forwards the embedded layers' requirements and always adds
  `key::<World>()`: with a fixed `addr` it needs only `World`; without `addr` it also
  needs `ConnectRequest`.
- Both embedded layers are built during `build()`, so config errors for either
  transport are reported at startup. `freedom` itself creates no sockets until
  `call()`.
