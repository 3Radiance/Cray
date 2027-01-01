# `tcp`

TCP source/listener: the usual socket at the bottom (outbound) or the front door (inbound) of a chain.

- **Ports:** outbound `SOURCE` (`Nothing → Stream`), inbound `LISTENER` (`Nothing → Streams`)
- **Side:** both. Inbound `addr` is required and must be an IP literal; outbound `addr` is optional.

## Config

| Field | Required | Meaning |
|---|---|---|
| `addr` | inbound: yes; outbound: no | `host:port`. Outbound without `addr` dials the `ConnectRequest` target from `Cx` (plain direct/freedom-style dial). A fixed outbound address goes through the internal DNS (`register_domain`/`lookup_host`) when a `resolver` layer is present, with IP-literal and system-resolution fallbacks. |
| `protect` | no | Outbound only: pull the raw socket out of the tunnel via `SO_MARK` before connect. |
| `mode` | with `protect` | `Create` (builds and registers the protector here, needs `mark`) or `Fd` (protector supplied from outside, e.g. Android). |
| `mark` | with `mode = "Create"` | fwmark value for `SO_MARK`. |

## Example

```toml
[[chains.inbound.layers]]
type = "tcp"
addr = "127.0.0.1:10810"

[[chains.outbound.layers]]
type = "tcp"          # no addr: dial the ConnectRequest target
# addr = "example.com:443"   # fixed target instead (resolved via internal DNS)
```

## Notes

- `protect` in an inbound config is a build error.
- The DoH branch of the internal DNS must use an IP literal (e.g. `8.8.8.8:443`): resolving its own host through the resolver would deadlock. See [dns.md](../core/dns.md).
