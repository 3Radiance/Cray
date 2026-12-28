# `pipe`

Terminal protocol with no config and no handshake: dials through the outbound `Dialer` from `Cx`, spawns a bidirectional copy between the client stream and the dialed stream, and returns `Done` immediately (the relay keeps running in the spawned task).

- **Ports:** `TERMINAL` (`Stream → Done`)
- **Side:** both (same behavior).

## Config

None. `build()` ignores params. There is no target flag: `pipe` never reads `ConnectRequest` itself — the target is whatever the outbound chain below it dials, so if those layers need one, someone upstream must put it in `Cx` (e.g. inbound `http-proxy`). `Dialer` in `Cx` is always required.

## Example

```toml
[[chains.inbound.layers]]
type = "tcp"
addr = "127.0.0.1:10810"

[[chains.inbound.layers]]
type = "pipe"

[[chains.outbound.layers]]
type = "tcp"
addr = "127.0.0.1:10811"
```

## Notes

- The relay task outlives the entry timeout: setup (`dial_to` + `.stream()`) returns fast, the spawned `copy_bidirectional` keeps running after the layer timeout expires.
- Typical use: a plain port-forward terminal — fixed outbound `tcp` below, no protocol framing at all.
