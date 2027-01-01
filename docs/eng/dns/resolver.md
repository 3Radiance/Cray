# `resolver` layer

INIT layer that initializes the global DNS map/modes and spawns the resolver loop — the **sole upstream DNS client** in the process. It owns one outbound branch that yields a datagram endpoint (`send`/`recv`); for DoH the branch starts with unary HTTP/2 (written top-down: `http2 unary → tls → tcp`), which exposes a `Datagram` endpoint and fills the shared bounded map (`BoundedDashMap<DNSReq, DNSRes>`) that `forwarder` and other layers read. Full mechanics (modes, map, retries, TTL): see [dns.md](../core/dns.md).

- **Ports:** `INIT` (`Nothing → Nothing`)
- **Side:** inbound only; building it outbound fails.

## Config

| Field | Required | Meaning |
|---|---|---|
| `domain_mode` | yes | Which address families are served: `OnlyIpv4` (A records), `OnlyIpv6` (AAAA records), `DualStack` (plain lookups ask A+AAAA and prefer A, then AAAA; with ECH requested, HTTPS records take over). |
| `resolver_mode` | yes | Failure policy: `Strict` (no fallback — a failed resolution is an error) or `Chilled` (fall back to the system resolver). See [dns.md](../core/dns.md) Modes. |
| `interval` | no (default `1`) | Tick interval; seconds (integer or float) or `{ secs = N, nanos = N }`; must be `> 0`. |
| `request_timeout` | no (default `5`) | Per-query upstream exchange timeout; seconds (integer or float) or `{ secs = N, nanos = N }`; must be `> 0`. |
| `gc_interval` | no (default `3`) | GC sweep interval; same duration format; must be `> 0`. |
| `unresolved_ttl` | no (default `6`) | Lifetime of `NonResolved` and `Incorrect` entries before GC removes them; same duration format; must be `> 0`. |
| `max_record` | no (default `1000`) | Capacity of the resolver map (`BoundedDashMap`); new unique domains are rejected when full until GC frees space. |
| `branch` | yes | Tag of the outbound **branch** chain used for upstream DNS. Must be an outbound branch whose output is a `Datagram` endpoint (unary HTTP/2 gives one for DoH). For DoH dial it by IP literal (resolving dns.google through the resolver itself would deadlock). |
| `domains` | no | Optional static entries `{ domain = "local.example.", ip = "192.0.2.55" }`, served forever and never re-queried. |

All duration fields (`interval`, `request_timeout`, `gc_interval`, `unresolved_ttl`) accept an integer/float number of seconds or an exact table:
`interval = { secs = 0, nanos = 500_000_000 }` (`nanos < 1_000_000_000`, value must be `> 0`).
Tokio timers still have practical ~1 ms resolution.

## Example

```toml
[[chains.inbound.layers]]
type = "resolver"
domain_mode = "DualStack"
resolver_mode = "Strict"
interval = 1
request_timeout = 2
gc_interval = 1
unresolved_ttl = 2
max_record = 1000
branch = "doh"
domains = [
  { domain = "local.example.", ip = "192.0.2.55" },
]
```

## Notes

- Modes and the map are process-wide singletons initialized once at this layer's `build()`; layers never initialize them themselves.
- The resolver loop only queries `NonResolved` entries. The GC removes `Incorrect` and stale `NonResolved` entries after `unresolved_ttl`, and removes `Resolved`/`ResolvedHTTPS` entries once their `expires_at` passes; `ConstResolved` entries never expire. A lookup after eviction registers a fresh `NonResolved` entry and triggers a new upstream query.
- The map is bounded by `max_record`; when it is full, inserts are rejected until GC frees slots.
- When `unresolved_ttl <= request_timeout`, build logs a warning (pending entries may be evicted before the upstream exchange completes), but the config is still accepted.
- The outbound branch must be a branch (no protocols inside) and give a `Datagram` endpoint: for DoH use `http2 unary → tls → tcp` (unary HTTP/2 itself exposes a `Datagram` endpoint; a UDP/DNS upstream would do so directly). See the `doh` chain in `conf/examples/client/02-resolver-branch.toml`.
