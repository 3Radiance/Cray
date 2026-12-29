# `unix`

Unix-domain socket source/listener — the local-socket twin of `tcp`, for talking to a process on the same machine instead of a network port.

- **Ports:** outbound `SOURCE` (`Nothing → Stream`), inbound `LISTENER` (`Nothing → Streams`)
- **Side:** both. `addr` is always required: there is no direct-target mode, the peer path is the destination.

## Config

| Field | Required | Meaning |
|---|---|---|
| `addr` | yes | Path of the Unix socket: listened on inbound, connected to outbound. |

## Example

```toml
[[chains.inbound.layers]]
type = "unix"
addr = "/tmp/cray.sock"

[[chains.outbound.layers]]
type = "unix"
addr = "/run/app.sock"
```
