# `resolver` layer

INIT layer that initializes the global DNS map/modes and spawns the resolver loop — the **sole DoH client** in the process. It owns one outbound branch (tcp → tls → http2 unary) and fills the shared `DashMap<DNSReq, DNSRes>` that `forwarder` and other layers read. Full mechanics (modes, map, retries, TTL): see [dns.md](../dns.md).

- **Ports:** `INIT` (`Nothing → Nothing`)
- **Side:** inbound only; building it outbound fails.

## Config

| Field | Required | Meaning |
|---|---|---|
| `domain_mode` | yes | Which address families are served: `OnlyIpv4` (A records), `OnlyIpv6` (AAAA records), `DualStack` (plain lookups ask A+AAAA and prefer A, then AAAA; with ECH requested, HTTPS records take over). |
| `resolver_mode` | yes | Failure policy: `Strict` (no fallback — a failed resolution is an error) or `Chilled` (fall back to the system resolver). See [dns.md](../dns.md) Modes. |
| `interval` | yes | Tick interval in seconds; must be `> 0`. |
| `request_timeout` | no (default `5`) | Per-query DoH timeout, seconds. |
| `branch` | yes | Tag of the outbound **branch** chain used for DoH. Must be an outbound branch; dial it by IP literal (resolving dns.google through the resolver itself would deadlock). |
| `domains` | no | Optional static entries `{ domain = "local.example.", ip = "192.0.2.55" }`, served forever and never re-queried. |

## Example

```toml
[[chains.inbound.layers]]
type = "resolver"
domain_mode = "DualStack"
resolver_mode = "Strict"
interval = 1
request_timeout = 2
branch = "doh"
domains = [
  { domain = "local.example.", ip = "192.0.2.55" },
]
```

## Notes

- Modes and the map are process-wide singletons initialized once at this layer's `build()`; layers never initialize them themselves.
- The outbound branch must be a branch (no protocols inside): tcp → tls → http2 `unary`. See the `doh` chain in `conf/examples/client/02-resolver-branch.toml`.
