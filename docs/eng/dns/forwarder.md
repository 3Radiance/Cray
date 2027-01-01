# `forwarder` layer

Terminal datagram layer: a local DNS server front-end that answers queries **only from the resolver map** — it never talks upstream itself (the `resolver` loop is the sole upstream DNS client). On a miss it registers the name as pending, waits for the resolver to fill and wake the slot (5 s timeout), and answers NXDOMAIN on timeout/`Incorrect`. Full mechanics: see [dns.md](../core/dns.md).

- **Ports:** `TERMINAL_DGRAM` (`Datagram → Done`)
- **Side:** inbound (as the terminal of a datagram leg behind a `udp` listener).

## Config

None. The layer is a pure terminal: it reads the query datagram, consults the shared map, and replies. Point your OS/browser DNS at the `udp` listener in front of it (e.g. `127.0.0.1:10053`, or `:53` in production).

## Example

```toml
[[chains.inbound.layers]]
type = "udp"
addr = "127.0.0.1:10053"
gc_inerval_secs = 1
idle_timeout_secs = 30
max_sessions = 1024

[[chains.inbound.layers]]
type = "forwarder"
```

## Notes

- Put it at the end of a datagram leg whose listener you control. The `resolver` layer that owns the map must be initialized in the same process (typically the same chain, e.g. `conf/examples/client/03-dns-forwarder-leg.toml`, where `main` itself is the inbound leg).
- Wire format is hickory-proto; `Incorrect` slots and timeouts surface as NXDOMAIN, SERVFAIL stays pending for the resolver's retry.
