# `udp`

UDP source/listener: one virtual **datagram** socket instead of a stream. Outbound it dials a fixed peer (or the `ConnectRequest` target); inbound it binds an address and accepts virtual datagram sessions per peer address.

- **Ports:** outbound `SOURCE_DGRAM` (`Nothing → Datagram`), inbound `LISTENER_DGRAM` (`Nothing → Datagrams`)
- **Side:** both.

## Config

| Field | Required | Meaning |
|---|---|---|
| `addr` | inbound: yes; outbound: no | `host:port`. Inbound must be an IP literal. Outbound without `addr` uses the `ConnectRequest` target from `Cx`; a fixed outbound address goes through the internal DNS like `tcp`. |
| `gc_inerval_secs` | inbound: yes | Idle-session GC sweep period, seconds. (Spelled exactly like this in the config — `inerval`, no second `t`.) |
| `idle_timeout_secs` | inbound: yes | Sessions idle longer than this are dropped by the GC, seconds. |
| `max_sessions` | inbound: yes | Cap on concurrent virtual sessions; newcomers beyond the cap are dropped. |
| `protect` | no | Outbound only, same `SO_MARK` mechanics as `tcp`. |
| `mode` / `mark` | with `protect` | `Create` (needs `mark`) or `Fd` (external protector, e.g. Android). |

## Example

```toml
[[chains.inbound.layers]]
type = "udp"
addr = "127.0.0.1:10053"
gc_inerval_secs = 1
idle_timeout_secs = 30
max_sessions = 16

[[chains.outbound.layers]]
type = "udp"
addr = "8.8.8.8:53"
```

## Notes

- Inbound without any of `addr` / `gc_inerval_secs` / `idle_timeout_secs` / `max_sessions` fails the build.
- `protect` inbound is a build error.
- This layer is the datagram source/listener the internal DNS `forwarder` sits on top of — see [dns.md](dns.md).
