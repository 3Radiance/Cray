# Internal DNS: resolver, forwarder, lookup

Cray resolves names through its own DNS layer instead of the system
resolver. One component talks to upstream DNS (in the examples below over
HTTP/2 DoH in unary mode, which exposes a `Datagram` endpoint), the others only read the shared map it
fills.

## Who owns what

| Piece | Role |
|---|---|
| `resolver` layer (`Ports::INIT`) | The **sole upstream DNS client**. On build it initializes the global map/modes and spawns the resolver loop, which owns one datagram endpoint through the outbound branch named by `branch` (send/recv; for DoH the branch starts with unary HTTP/2, which exposes the datagram endpoint) and fills the map. |
| `forwarder` layer (`Ports::TERMINAL_DGRAM`) | Serves DNS clients from the map. Never talks upstream: on a miss it registers the name as pending and waits for the resolver to fill and wake it. |
| `lookup_host()` / `register_domain()` (`layers/src/dns/mod.rs`) | Public API for other layers (`tcp`, `udp`, …) that need a destination IP (and optionally ECH) without speaking DNS wire format. |
| Global map + modes (`layers/src/dns/maps.rs`) | `BoundedDashMap<DNSReq, DNSRes>` plus the two mode singletons. Initialized once by the resolver layer's `build()`; capacity is set by `max_record`. |

Data flow for a cold name:

```
client query ──▶ forwarder ──miss──▶ map[req] = NonResolved { wakers }
                    ▲                      │ resolver loop picks it up
                    │                      ▼
                    └── wake ◀── map[req] = Resolved ── DoH branch (http2 unary→tls→tcp)
```

Identical concurrent questions coalesce: they all register wakers on the
same `NonResolved` entry and one upstream query fills the slot for
everyone (single-flight).

## Map types

`DNSReq` is the map key — question type plus domain (FQDN form):

```rust
enum DNSReq {
    A     { domain: String },
    AAAA  { domain: String },
    HTTPS { domain: String },
}

enum DNSRes {
    NonResolved { waker: Vec<Waker>, since: Instant }, // pending; resolver fills + wakes
    Resolved { ip, expires_at },           // A/AAAA answer
    ResolvedHTTPS { ip4, ip6, ech, expires_at },
    ConstResolved { ip },                  // static config entry, never expires, never re-queried
    Incorrect { since: Instant },          // NXDOMAIN / unusable answer; GC evicts after unresolved_ttl
}
```

## Modes

Both modes are process-wide singletons set once by the `resolver` layer
config (initializing twice is a build error):

- **`domain_mode`** — which address families the engine serves:
  `OnlyIpv4` (A records, IPv4 hints), `OnlyIpv6` (AAAA, IPv6 hints),
  `DualStack` (plain lookups ask **A and AAAA** and prefer A, then AAAA;
  with ECH requested, HTTPS records take over, IPv4 hint preferred,
  IPv6 as fallback). It decides which `DNSReq` a plain domain lookup
  builds (`choice_record` for the single-record modes and **ech=true**,
  the A+AAAA pair otherwise) and filters answers (`check_domain_ip`).
- **`resolver_mode`** — failure policy: `Strict` (no fallback: a failed
  resolution is a build/runtime error) or `Chilled` (on failure, fall back
  to the system resolver via tokio's `lookup_host` and take whatever it
  returns first).

## The `resolver` layer

INIT layer, inbound only. Typical placement: first layer of the `main`
inbound side, next to `dispatch` — it runs once at startup, spawns the
resolver loop in the background and passes the input through.

```toml
[[chains.inbound.layers]]
type = "resolver"
domain_mode = "DualStack"      # OnlyIpv4 | OnlyIpv6 | DualStack
resolver_mode = "Strict"       # Strict | Chilled
interval = 1                   # seconds or { secs, nanos }, > 0 (required)
request_timeout = 2            # seconds or { secs, nanos }, default 5
gc_interval = 1                # GC sweep interval, default 30s
unresolved_ttl = 2             # GC TTL for NonResolved/Incorrect, default 2s
max_record = 1000              # bounded map capacity, default 1000
branch = "doh"                 # tag of the outbound branch below
# all duration fields also accept floats or { secs = N, nanos = N }

# Optional static entries, served forever and never re-queried:
# domains = [
#   { domain = "local.example.", ip = "192.0.2.55" },
# ]
```

The resolver itself is transport-agnostic: it talks to its `branch` through a
datagram endpoint (`send`/`recv`), not a stream. For DoH the branch is a plain
outbound pipeline written top-down: `http2 unary → tls → tcp`. The unary
HTTP/2 layer exposes a `Datagram` endpoint (`STREAM_DGRAM`) itself: one message
= one POST per query, one response = one message, read back in order:

```toml
[[chains]]
name = "doh"
tag = "doh"

[[chains.outbound.layers]]
type = "http2"
host = "dns.google"
path = "/dns-query"
method = "POST"
mode = "unary"
config = "./conf/fingerprint/chrome/v153/http2.toml"
headers = "./conf/dns-headers.toml"   # application/dns-message

[[chains.outbound.layers]]
type = "tls"
sni = "dns.google"
config = "./conf/fingerprint/chrome/v153/tls.toml"
http2 = "./conf/fingerprint/chrome/v153/http2.toml"

[[chains.outbound.layers]]
type = "tcp"
addr = "8.8.8.8:443"           # IP literal on purpose (see below)
```

> The DoH branch must dial an **IP literal**, not a domain: resolving
> `dns.google` would go through this same resolver — a self-deadlock.
> SNI/Host still carry the real name, so the certificate validates.

Or pin the resolver's own hostname as a const domain: `register_domain`
under `DualStack` (without ECH) registers both A and AAAA and returns A —
exactly the request tcp stores — so a const IPv4 entry satisfies it
without upstream (the const entry overwrites the pending slot tcp
registered at build). An IPv6 pin lands under AAAA and is covered too: `lookup_host` applies
DualStack handling to every input form (string or `DNSReq`), preferring
A and falling back to AAAA, so tcp's stored `Req(A)` still reaches the
AAAA const entry when no A exists.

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
  { domain = "dns.google", ip = "8.8.8.8" },
]
```

```toml
[[chains]]
name = "doh"
tag = "doh"

[[chains.outbound.layers]]
type = "http2"
host = "dns.google"
path = "/dns-query"
method = "POST"
mode = "unary"
config = "./conf/fingerprint/chrome/v153/http2.toml"
headers = "./conf/dns-headers.toml"   # application/dns-message

[[chains.outbound.layers]]
type = "tls"
sni = "dns.google"
config = "./conf/fingerprint/chrome/v153/tls.toml"
http2 = "./conf/fingerprint/chrome/v153/http2.toml"

[[chains.outbound.layers]]
type = "tcp"
addr = "dns.google:443"
```

Resolver loop behavior (`start_resolver`):

- every `interval` queries only `NonResolved` entries; `Resolved`,
  `ResolvedHTTPS`, `ConstResolved` and `Incorrect` are not sent
  upstream by the loop;
- a separate GC task runs every `gc_interval`: it drops `Incorrect` and
  `NonResolved` entries older than `unresolved_ttl` (waking pending
  waiters) and drops `Resolved`/`ResolvedHTTPS` entries whose
  `expires_at` has passed; `ConstResolved` stays forever. After eviction,
  the next lookup registers a fresh `NonResolved` and the resolver
  queries upstream again; entries live in a `BoundedDashMap` capped by
  `max_record`;
- connects the branch lazily, keeps one upstream datagram endpoint
  (`send`/`recv`), reconnects on the next tick after any
  transport/parse failure (nothing in the loop may panic — a dead loop
  would silently stop filling the map);
- per-exchange timeout `request_timeout`; a malformed domain is parked
  as `Incorrect` instead of being retried forever;
- answers: `NXDomain` → `Incorrect` (terminal), other error codes
  (SERVFAIL etc.) → stays `NonResolved` and is retried next tick,
  `NoError` without a usable record → `Incorrect`; response ids are
  verified against the request.

## The `forwarder` layer

Terminal datagram layer answering one DNS packet per step from the map.
No upstream socket of its own. Place it at the end of a datagram leg,
e.g. behind a `udp` listener (`127.0.0.1:10000` → forwarder) started by
`dispatch`, or downstream of a TUN datagram input.

TUN-flavored wiring — `main` carries the `resolver` INIT layer and a
`dispatch` that spawns the `dns` leg; the DoH branch dials out protected
(`SO_MARK`) so its own traffic never loops back into the tunnel:

```toml
[[chains]]
name = "main"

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
  { domain = "dns.google", ip = "8.8.8.8" },
]

[[chains.inbound.layers]]
type = "dispatch"
tags = ["dns-worker"]

# ... rest of the main chain (inbound listener + terminal, outbound dial)

[[chains]]
name = "doh"
tag = "doh"

[[chains.outbound.layers]]
type = "http2"
host = "dns.google"
path = "/dns-query"
method = "POST"
mode = "unary"
config = "./conf/fingerprint/chrome/v153/http2.toml"
headers = "./conf/dns-headers.toml"

[[chains.outbound.layers]]
type = "tls"
sni = "dns.google"
config = "./conf/fingerprint/chrome/v153/tls.toml"
http2 = "./conf/fingerprint/chrome/v153/http2.toml"

[[chains.outbound.layers]]
type = "tcp"
addr = "dns.google:443"
protect = true
mode = "Create"
mark = 15

[[chains]]
name = "dns"
tag = "dns-worker"

[[chains.inbound.layers]]
type = "udp"
addr = "127.0.0.1:53"   # or the TUN subnet resolver address, e.g. "10.0.0.1:53"
gc_inerval_secs = 1
idle_timeout_secs = 30
max_sessions = 1024

[[chains.inbound.layers]]
type = "forwarder"
```

Per query:

1. parse the wire question (hickory-proto `Message`);
2. map the question to a `DNSReq` honoring `domain_mode` — AAAA under
   `OnlyIpv4`, A under `OnlyIpv6`, and any non-A/AAAA/HTTPS type get an
   immediate NXDOMAIN answer;
3. slot present and usable → build the answer from it (A/AAAA records,
   or an HTTPS record rebuilt from hints + ECH, hints filtered by mode;
   TTL is the remaining lifetime — stale entries are served while the
   resolver refreshes them in the background);
4. slot missing/`NonResolved` → register pending, wait on a future the
   resolver wakes (5 s timeout); timeout or `Incorrect` → NXDOMAIN.

## Using it from other layers

```rust
use cray_layers::dns::{lookup_host, register_domain};

// Resolve (registers a pending entry on first use, waits for the
// resolver loop when the entry is not ready yet):
let (ip, ech) = lookup_host("example.com:443", false).await?;
// `addr` may be a String, &str, or a pre-built DNSReq (LookupTarget).
// With ech = true the result must carry an ECH config, or it errors.

// Pre-register interest in a name without resolving synchronously:
let req = register_domain("example.com.", false)?;
```

- `lookup_host` accepts `String`, `&str` and `DNSReq` (via
  `LookupTarget`). String input may carry a `:port` suffix (stripped via
  `strip_host_port`, which also returns the port) and IP literals
  short-circuit without touching the map.
- `register_domain` rejects IP literals (there is nothing to resolve),
  is idempotent (registering an existing key returns it unchanged), and
  under `DualStack` without ECH registers **both** A and AAAA pending
  entries, returning the A request.
- With `ech = true`, only an HTTPS record carrying an ECH config
  satisfies the lookup; without it, the call errors.
- Under `DualStack` without ECH, a lookup registers both
  A and AAAA, waits for both slots to settle (resolved or `Incorrect`),
  then prefers A over AAAA; an already-resolved HTTPS slot is also
  honoured as a fast path. Mode handling is uniform across input forms:
  a `DNSReq` input under DualStack (without ECH) follows the same
  A+AAAA priority path — only its domain is taken; the requested record
  type is not honoured on that path. (With `ech = true`, the HTTPS
  record is used as given.)
- On resolver failure the mode decides: `Strict` errors out, `Chilled`
  falls back to the system resolver and takes its first answer. The
  the same system fallback happens when the mode is `Chilled` but the
  domain mode/map are missing, and when no mode was ever set (no
  `resolver` layer in the chain): lookup degrades to the system
  resolver. Only an initialized `Strict` mode makes missing pieces an
  error.

Layers that dial (`tcp`, `udp`) resolve their fixed `addr` and their
`ConnectRequest` target through `lookup_host`, so a single resolver
configuration serves the whole engine.
