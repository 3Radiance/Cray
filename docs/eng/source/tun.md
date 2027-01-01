# `tun`

TUN device as a stream source (inbound only): hands the engine a virtual L3 interface instead of a listening socket, so packets from the OS itself enter the chain.

- **Ports:** `SOURCE` (`Nothing → Stream`)
- **Side:** inbound only; building it outbound fails.

## Config

| Field | Required | Meaning |
|---|---|---|
| `mode` | yes | `Create` — create the device here (not on Android); `Fd` — adopt an externally supplied fd (taken once, e.g. from Android). |
| `name` | with `Create` | Interface name, e.g. `tun0`. |
| `address` | with `Create` | Interface IP address. |
| `prefix` | with `Create` | Prefix length. |
| `mtu` | with `Create` | MTU. |

## Example

```toml
[[chains.inbound.layers]]
type = "tun"
mode = "Create"
name = "tun0"
address = "10.0.0.1"
prefix = 24
mtu = 1400
```

## Notes

- Routing the engine's own outbound traffic back into the TUN is the classic loop: outbound source sockets must be protected (`protect` on `tcp`/`udp`, or a `MarkProtect` protector) before connect. Setting up routes/firewall rules is the operator's job — the engine ships no routing.
- On Android only `mode = "Fd"` works.
- `mode` is case-sensitive (`Create` / `Fd`); an unknown value fails config parsing.
