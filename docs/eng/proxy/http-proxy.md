# `http-proxy`

HTTP CONNECT proxy layer, both directions of the proxy handshake:

- **Inbound:** accepts an HTTP CONNECT from a browser/client, extracts the destination address, and puts it into `Cx` as `ConnectRequest` for the protocol below.
- **Outbound:** sends CONNECT to a fixed proxy `addr` through the previous stream, chaining through that proxy.

- **Ports:** `WRAP` (`Stream → Stream`)
- **Side:** both. Outbound `addr` is required; inbound takes none.

## Config

| Field | Required | Meaning |
|---|---|---|
| `addr` | outbound: yes; inbound: no | Fixed proxy address (`host:port`) for outbound chaining. |

## Example

```toml
[[chains.inbound.layers]]
type = "tcp"
addr = "127.0.0.1:10810"

[[chains.inbound.layers]]
type = "http-proxy"

[[chains.outbound.layers]]
type = "tcp"
addr = "127.0.0.1:10811"
```

## Notes

- Inbound, the parsed target is what downstream protocol layers (e.g. `uuid` outbound) read from `Cx` to address their framing — `http-proxy` itself does not dial.
- Registering the target domain early (`register_domain`) warms the internal DNS cache before the dial happens; see [dns.md](../dns.md).
