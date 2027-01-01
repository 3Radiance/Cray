<p align="center">
  <img src="assets/cray.svg" alt="Cray" width="160">
</p>

<h1 align="center">Cray</h1>

<p align="center">
  <b>A composable proxy engine written in Rust.</b>
</p>

<p align="center">
  English | <a href="README.ru.md">Русский</a>
</p>

<p align="center">
  <a href="https://github.com/3Radiance/Cray/actions/workflows/ci.yml">
    <img src="https://github.com/3Radiance/Cray/actions/workflows/ci.yml/badge.svg" alt="CI">
  </a>
  <a href="LICENSE">
    <img src="https://img.shields.io/badge/License-GPL--3.0--or--later-blue.svg" alt="License: GPL-3.0-or-later">
  </a>
</p>

Cray builds a connection out of independent layers declared in a TOML file. Inbound is listed source-first (listener → handlers); outbound is listed top-down (protocol → transports → socket source). Transport and protocol know nothing about each other, so a new protocol works over every transport, and a new transport carries every protocol.

This is not marketing composability with presets. In Cray the layers are building blocks and the config is your recipe: you don't choose a ready-made bundle, you build your own chain. A chain in config goes `inbound(layers) -> outbound(layers)`; outbound is written top-down:

```text
<your protocol> → <any layers> → tls → tcp
<your protocol> → http2 → tls → tcp
<your protocol> → auth → xhttp2 → tls → tcp
<your protocol> → <any layers> → udp
uuid → http2 → tls → tcp
```

Swap, reorder, insert or remove a layer — including your own. The protocol on top does not care what you put under it.

> 🚧 Under active development. The layered core works; see [Status](#status) for what is still missing.

---

## Overview

### What it is

A proxy engine rather than a finished VPN: a small core that runs a chain of layers, and a set of layers built on top of it. The same binary acts as a client or as a server depending only on the config.

### Why

In most proxy cores, a protocol either knows too much about its transport or reaches into transport-specific internals itself: a new transport means rewriting the protocol or piling on another hack, and how the traffic looks on the wire is the implementation author's decision. Cray separates the two: the protocol knows nothing about the transport, and every decision that shapes the traffic moves out of the code and into the configuration — headers, fingerprints, response pages, and the set of layers itself are yours to choose, not the author's.

### Principles

- **Composable.** Layers combine freely. A protocol reads and writes a stream and does not care what is underneath: raw TCP, TLS or HTTP/2.
- **Explicit.** Header names, fingerprints, response and rejection pages are values in the config and in profile files, not constants in the code.
- **Control.** Cray provides mechanisms, not policies: which layers to chain, how traffic is shaped and what it looks like on the wire is decided in your config.
  > *"Unix was not designed to stop its users from doing stupid things, as that would also stop them from doing clever things."*
  > — Doug Gwyn

---

## Concepts

### Chains and roles

The configuration is a TOML file with a list of chains — for example, a port forward:

```toml
[[chains]]
name = "main"   # entrypoint, case-insensitive, must not have a tag

[[chains.inbound.layers]]
type = "tcp"
addr = "127.0.0.1:10810"

[[chains.inbound.layers]]
type = "pipe"

[[chains.outbound.layers]]
type = "tcp"
addr = "127.0.0.1:10811"
```

Outbound is written top-down — the reverse of inbound, matching the lazy-outbound flow: protocol first, socket source last (`uuid → tls → tcp`). The outer layer starts first and pulls the layers below it lazily; the socket is created only when the chain actually thaws. Internally the engine reverses the list back for validation.

Chain names, tags, role rules and engine internals are covered in the API docs: [docs/eng/core/README.md](docs/eng/core/README.md).

### Layers

| Layer | outbound | inbound |
|---|---|---|
| `tcp` | Dials `addr` (domains resolve through the internal DNS `lookup_host` when a `resolver` layer is present); without `addr`, connects directly to the destination (like “freedom/direct”). `protect = true` (outbound only): raw socket excluded from the tunnel via `SO_MARK`, needs `mark` and `mode = "Create"` (builds and registers the protector here) or `mode = "Fd"` (protector comes from the outside, e.g. Android). | Listens on `addr`. |
| `unix` | Connects to `addr` (required). | Listens on `addr`. |
| `udp` | Dials `addr` (domains via the internal DNS `lookup_host`), or the `ConnectRequest` target from `Cx` when `addr` is omitted; gives one virtual **datagram** socket. `protect = true` (outbound only) works like on `tcp`: the raw socket is marked via `SO_MARK` before connect, needs `mark` and `mode = "Create"` or `"Fd"`. | Binds `addr` (required) and accepts virtual datagram sessions per peer address; `gc_inerval_secs` / `idle_timeout_secs` control the idle GC (integer/float seconds or `{ secs, nanos }`), and `max_sessions` caps concurrent sessions (newcomers beyond the cap are dropped). |
| `tun` | — (inbound only; building it outbound fails) | Creates a TUN device (`mode = "Create"`: needs `name`, `address`, `prefix`, `mtu`; not available on Android) or adopts an externally supplied fd (`mode = "Fd"`, taken once via `set_tun_fd`) and exposes it as a stream source. |
| `http-proxy` | Proxy chaining: sends CONNECT to a fixed `addr` through the previous stream. | Accepts HTTP CONNECT or plain HTTP (absolute-form/origin-form, rewritten to origin-form) from the browser and extracts the destination address. |
| `tls` | Outbound handshake: `sni` and a configurable fingerprint (`config` = TLS profile, `http2` = HTTP/2 fingerprint for ALPS). | Terminates TLS: picks the certificate by SNI (`certs`/`default`) and performs the handshake. |
| `http2` | `mode = "Tunnel"`: opens one streamed request and exposes a **virtual stream**. `mode = "Unary"` (outbound only): exposes a `Datagram` endpoint (`STREAM_DGRAM`): one message = one request, one response = one message, read back in order (request/response protocols like DoH). Configured by two files: fingerprint (`config`) and headers (`headers`, optional). | Accepts HTTP/2 requests and passes each matching one onward as a separate virtual stream; everything else gets a configurable rejection (status, headers, HTML page) from the headers file. |
| `xhttp2` | Splits a tunnel across upload (`POST`/`PUT`) and download (`GET`) requests and exposes one **virtual stream**. `mode`: `StreamUP` (one streamed `POST`) or `PacketUP` (one `POST` per chunk, ordered by a sequence number). Two files, both required: fingerprint (`config`) and headers/legs (`headers`). | Pairs the requests of a session by the configured session-ID header regardless of arrival order; in `PacketUP` also restores the packet order. |
| `jitter` | Adds a random delay before every write; see [docs/eng/wrappers/jitter.md](docs/eng/wrappers/jitter.md). | Same, on writes of this side. |
| `fragment` | Cuts every write into smaller pieces; see [docs/eng/wrappers/fragment.md](docs/eng/wrappers/fragment.md). | Same, on writes of this side. |
| `pad` | Size equalization, a pure shaper (`stages`, no keys; see [docs/eng/wrappers/pad.md](docs/eng/wrappers/pad.md)). | Same. |
| `auth` | Frame authentication: an HMAC-SHA256 tag over every record, one shared key, no handshake; see [docs/eng/wrappers/auth.md](docs/eng/wrappers/auth.md). | Same (identical key on both ends). |
| `uuid` | Protocol: wraps the stream in its own framing — a header authenticated by UUID (TCP command), the target address, then the payload. | Protocol: unwraps the framing, verifies the UUID, dials the target and pipes the two ends together. |
| `pipe` | Terminal protocol (no config): dials through the outbound `Dialer` from `Cx`, spawns a bidirectional copy between the client stream and the dialed stream, and returns `Done` immediately (the relay keeps running in the spawned task). It never reads `ConnectRequest` itself — the target is whatever the outbound chain below it dials, so if those layers need one, someone upstream must put it in `Cx`. Always requires `Dialer`. | Same |
| `dispatch` | Inbound only (`Ports::INIT`, building it outbound fails): starts the chains with `tags = [...]` in the background via `eng.run(Input::None, ...)` and passes the input through untouched (`Output::Skip`). Targets are built on demand by tag via `BuildCx::built()` (unknown tag = startup error). Note `run()` does not support branch engines yet, so dispatched targets must be full chains or legs. | — |
| `router` | `Ports::WRAP`, `tag = "..."` (explicit tag only, no rules yet): builds the tagged engine on demand (`built()`, any kind), forwards its `requires()`/`provides()` from its own, spawns it on one end of a fresh duplex pair and returns the other end as the stream. Same caveat: the target is driven with `run()`, so branch targets are not supported yet. | `Ports::WRAP`, `tag = "..."`: hands the accepted stream plus the parent `Dialer` (cloned into the target's `Cx`) to the spawned target engine and returns `Output::Consumed`. |
| `resolver` | — | INIT layer: initializes the global DNS map/modes and spawns the resolver loop — the sole upstream DNS client. It consumes a `Datagram` endpoint from the outbound branch named by `branch`; for DoH the branch is `http2 unary → tls → tcp` (unary HTTP/2 itself exposes a `Datagram` endpoint). `domains = [{ domain = "...", ip = "..." }]` pins static names as `ConstResolved` entries (served forever, never queried upstream). The map is a bounded `BoundedDashMap` (`max_record`); GC (`gc_interval`, `unresolved_ttl`) removes `Incorrect`/stale `NonResolved` and expired `Resolved`/`ResolvedHTTPS`, while `ConstResolved` never expires. See [docs/eng/core/dns.md](docs/eng/core/dns.md). |
| `forwarder` | — | Terminal datagram layer: answers DNS queries from the resolver map; on a miss it registers the name pending, waits for the resolver loop to fill and wake it (5 s timeout) and answers NXDOMAIN on timeout/`Incorrect`. See [docs/eng/core/dns.md](docs/eng/core/dns.md). |

> ⚠️ **Protect + DNS.** Name resolution goes through the internal DNS (`resolver` + `forwarder`, see [docs/eng/core/dns.md](docs/eng/core/dns.md)): intercepted queries are answered from the map and only the resolver talks upstream over DoH. The DoH branch itself must use unary HTTP/2 (which exposes a datagram endpoint, not a stream) and dial an **IP literal** (e.g. `8.8.8.8:443`) — resolving its hostname would deadlock through itself. Alternatively pin that hostname in `resolver.domains` (`{ domain = "dns.google", ip = "8.8.8.8" }`): the const entry overwrites the pending slot and `lookup_host` resolves it without upstream. With `resolver_mode = "Chilled"` the system resolver is the fallback; `Strict` disables it.

> ⚠️ **Where to put `INIT` layers (`dispatch` included).** An `INIT` layer placed at the very top of inbound — before the listener (`tcp`/`unix`/`udp`/`tun`) — runs once at startup. The same layer placed after the source runs once per accepted connection. So if it must fire once (start a tagged chain a single time), put `dispatch` first; in the middle of the chain it would spawn a new copy of the target chain per connection.

Placement matters for `pad`: on outbound, `pad → tls → tcp` hides padding inside the encryption (recommended); `tls → pad → tcp` also works, but exposes the framing to DPI. `pad` does not authenticate; put the `auth` layer under it (`protocol → pad → auth → tls → tcp` on outbound; inbound mirrors this as `tcp → tls → auth → pad → protocol`; see [docs/eng/wrappers/auth.md](docs/eng/wrappers/auth.md)).

`http2`, `xhttp2` and any other multiplexing transport take a socket and expose a virtual stream, so the protocol on top reads and writes a plain byte stream.

---

## Examples

### Client

```toml
# 1. Inbound: listen on a local port and parse HTTP CONNECT
[[chains]]
name = "main"

[[chains.inbound.layers]]
type = "tcp"
addr = "127.0.0.1:10810"

[[chains.inbound.layers]]
type = "http-proxy"

# 2. Outbound: tunnel to the server
[[chains.outbound.layers]]
type = "uuid"     # protocol on top
uuid = "11111111-1111-4111-8111-111111111111"   # placeholder, generate your own

[[chains.outbound.layers]]
type = "http2"
path = "/tun"
host = "idk.com"
method = "POST"
mode = "Tunnel"
config = "./http2.toml"          # fingerprint only
headers = "./http-headers.toml"  # request headers

[[chains.outbound.layers]]
type = "tls"
sni = "domain.com"
config = "./tls.toml"
http2 = "./http2.toml"   # fingerprint for ALPS, read only when alps = true

[[chains.outbound.layers]]
type = "tcp"
addr = "127.0.0.1:10811"
```

What happens:

1. `tcp` in inbound listens on the specified address (every inbound source does this).
2. `http-proxy` extracts the destination address from the request and passes it to the protocol so it can label packets. This completes the inbound chain. Instead of HTTP CONNECT you could write your own entry layer, such as SOCKS5; its only job would be to extract the destination address.
3. In outbound (listed protocol-first), `uuid` is the top protocol, `http2` wraps the stream into a virtual one, `tls` encrypts it, and `tcp` creates and connects the socket to the server.

### Server

```toml
[[chains]]
name = "main"

[[chains.inbound.layers]]
type = "tcp"
addr = "127.0.0.1:10811"

[[chains.inbound.layers]]
type = "tls"
certs = [
    { sni = "domain.com", cert = "/path/to/fullchain.pem", key = "/path/to/privkey.pem" },
]
default = "domain.com"
alpn = ["h2"]

[[chains.inbound.layers]]
type = "http2"
path = "/tun"
host = "idk.com"
method = "POST"
mode = "Tunnel"

[[chains.inbound.layers]]
type = "uuid"
uuid = "11111111-1111-4111-8111-111111111111"   # the same UUID as in the outbound config

[[chains.outbound.layers]]
type = "tcp"        # no address: connect to the destination requested by the protocol
```

The same layers act as acceptors here:

- `tls` accepts the socket, picks the certificate by the ClientHello SNI (`certs`/`default`), performs the handshake and passes it onward. `alpn` is set directly on the layer;
- `http2` is an HTTP/2 server: it accepts only requests whose `method`, `path` and `host` match and rejects the rest (404 by default, configurable in the headers file);
- the **inbound protocol** is then given the stream;
- `tcp` in outbound, when no address is specified, connects to the destination provided by the protocol.

### Splitting a tunnel with `xhttp2`

`xhttp2` replaces `http2` when a single streamed request is a problem, for example behind a CDN that buffers request bodies. The client below sends the download as one long `GET` and the upload as many short `POST`s; the server sits behind a reverse proxy that terminates TLS.

```toml
# client
[[chains]]
name = "main"

[[chains.outbound.layers]]
type = "uuid"
uuid = "11111111-1111-4111-8111-111111111111"

[[chains.outbound.layers]]
type = "xhttp2"
host = "cdn.example.com"
path = "/api/sync"
method = "POST"
config = "./http2.toml"             # fingerprint only
headers = "./xhttp2-headers.toml"   # defines the session-ID and sequence headers
mode = "PacketUP"          # or "StreamUP"

[[chains.outbound.layers]]
type = "tls"
sni = "cdn.example.com"
config = "./tls.toml"

[[chains.outbound.layers]]
type = "tcp"
addr = "cdn.example.com:443"
```

```toml
# server (behind a reverse proxy)
[[chains]]
name = "main"

[[chains.inbound.layers]]
type = "tcp"
addr = "127.0.0.1:10811"

[[chains.inbound.layers]]
type = "xhttp2"
host = "cdn.example.com"
path = "/api/sync"
method = "POST"
config = "./http2.toml"
headers = "./xhttp2-headers.toml"
mode = "PacketUP"          # must match the client

[[chains.inbound.layers]]
type = "uuid"
uuid = "11111111-1111-4111-8111-111111111111"

[[chains.outbound.layers]]
type = "tcp"
```

The modes, the `$id` and `$seq` header markers and the notes on running behind a CDN are in [docs/eng/transport/xhttp2.md](docs/eng/transport/xhttp2.md). Sample files: headers profile in [`conf/xhttp2-headers.toml`](conf/xhttp2-headers.toml), fingerprint in [`conf/fingerprint/chrome/v153/http2.toml`](conf/fingerprint/chrome/v153/http2.toml).

### Multiple chains with `dispatch`

`main` can start other chains by tag. All non-`main` configs are collected up front; `dispatch` (inbound only) builds the tagged chains on demand at build time and spawns them in the background when it fires.

```toml
[[chains]]
name = "main"

# dispatch first = runs once at startup; after tcp = once per connection
[[chains.inbound.layers]]
type = "dispatch"
tags = ["worker"]

[[chains.inbound.layers]]
type = "tcp"
addr = "127.0.0.1:10810"

[[chains.inbound.layers]]
type = "http-proxy"

[[chains.inbound.layers]]
type = "pipe"

[[chains.outbound.layers]]
type = "tcp"
addr = "127.0.0.1:10811"

# built at startup, started by dispatch
[[chains]]
name = "worker"
tag = "worker"

[[chains.inbound.layers]]
type = "tcp"
addr = "127.0.0.1:10811"

[[chains.inbound.layers]]
type = "uuid"
uuid = "11111111-1111-4111-8111-111111111111"

[[chains.outbound.layers]]
type = "tcp"
```

Rules: `main` matches case-insensitively and must not have a `tag`; every other chain must have a unique `tag` (lookup is lowercased). An unknown `tag` in `dispatch` fails the build at startup, not per connection. `dispatch` takes a list: `tags = ["a", "b"]` starts every listed chain.

---

## Profiles

TLS and HTTP/2 can be configured in full. Cray lets you set values manually, and ready-made presets are in [`conf/fingerprint/`](conf/fingerprint/README.md): browser profiles ported from wreq-util by a script, so they may contain inaccuracies.

```toml
# tls.toml
cipher_suites = [
    "TLS_AES_128_GCM_SHA256",
    "TLS_AES_256_GCM_SHA384",
    "TLS_CHACHA20_POLY1305_SHA256",
    "ECDHE-ECDSA-AES128-GCM-SHA256",
    "ECDHE-RSA-AES128-GCM-SHA256",
]
alpn = ["h2"]
curves = ["X25519", "P-256", "P-384"]
signature_algorithms = [
    "rsa_pkcs1_sha256",
    "rsa_pkcs1_sha384",
    "ecdsa_secp256r1_sha256",
]
permute_extensions = true
```

Fingerprints and headers live in separate files that the layers point to:

- `tls` layer: `config` = TLS profile, `http2` = HTTP/2 fingerprint (read for ALPS when the profile enables it);
- `http2`/`xhttp2` layers: `config` = the same HTTP/2 fingerprint file (SETTINGS, pseudo-header order, priorities) and `headers` = request headers, plus on the server responses and rejection pages (`xhttp2` headers additionally carry the `[uplink]`/`[downlink]` legs).

Layers load and validate their profiles when the chain is built (outbound always; inbound for the headers file when given), so a broken profile stops the program at startup.

Field-by-field references: [docs/eng/transport/tls.md](docs/eng/transport/tls.md), [docs/eng/transport/http2.md](docs/eng/transport/http2.md) and [docs/eng/transport/xhttp2.md](docs/eng/transport/xhttp2.md).

On the server the `tls` layer takes `alpn` directly; its `config` is ignored inbound (a warning is logged).

---

## Project Structure

| Path | Purpose |
|---|---|
| `core/` | The engine: layer contract (`Layer`), ports (`Stream`/`Datagram` worlds, cross-world bridges, `Any` kinds), `Registry`, chain/engine building and validation (`Full`/`InLeg`/`OutLeg`/`Branch`), the `drive` runner, `Cx` (typed and named keys), bounded maps (`BoundedMap`/`BoundedDashMap`) and datagram listening. Knows no layer names. |
| `layers/` | All layers, grouped by kind: `transport/` (`tls`, `http2`, `xhttp2`), `proxy/` (`http-proxy`), `protocol/` (`uuid`, `pipe`), `wrappers/` (`jitter`, `fragment`, `pad`, `auth`), `source/` (`tcp`, `unix`, `udp`, `tun`), plus `dispatch` and `router` at the crate root, `crypto/`, `fingerprint/` builders and `profiles/` loading. A new layer is one file with a `submit_layer!(...)` line — registration is automatic (inventory), there is no central registry to edit. Layer docs self-register the same way with `submit_docs!(name, lang, include_str!(...))`. |
| `cray/` | The binary: parses args, registers layers, builds the engine, runs. |
| `conf/` | Example configs and profiles; `conf/fingerprint/` holds browser presets generated from wreq-util. |
| `tools/` | `fetch_wreq_profiles.sh` downloads the wreq-util sources, `gen.py` turns them into `conf/fingerprint/`. |
| `docs/` | Layer and profile references in English (`eng/`) and Russian (`ru/`). |

---

## Build and Run

Building requires Rust, `cmake`, and a C/C++ compiler (TLS is built on BoringSSL through `btls`).

```bash
cargo build --release
cd conf          # profile paths such as ./tls.toml are relative to the working directory
../target/release/cray --config client.toml
../target/release/cray --config server.toml
```

The example configs and profiles live in [`conf/`](conf/).

Inspect the CLI:

```bash
cray --layers              # registered layer names
cray --docs                # documented layers and their languages
cray --docs tls --lang ru  # embedded doc for one layer (eng default)
```

Generate your own UUID with `cargo run -p cray --bin gen_uuid` and put it into the `uuid` field of the `uuid` layer on both sides. The UUIDs in the examples are placeholders, do not use them.

### Logging

The default level is `info`. Set `RUST_LOG` to change it, globally or per tag:

```bash
RUST_LOG=info ./cray --config server.toml
RUST_LOG=info,TLS=debug,FRAG=trace ./cray --config client.toml
```

Tags (one per layer, plus core tags): `MAIN`, `CHAIN`, `BRANCH`, `DIALER`, `LAZY`, `TCP`, `UNIX`, `UDP`, `UOL`, `TUN`, `HTTP-PROXY`, `TLS`, `CERT`, `H2`, `XH2`, `UUID`, `PIPE`, `ROUTER`, `DISPATCH`, `DNS`, `FORWARDER`, `JITTER`, `FRAG`, `PAD`, `AUTH`. Lifecycle and the access log (listening, accepted connections, dials, upstream targets, leg handoffs) go to `info`; per-connection details stay at `debug` and `trace`.

---

## Status

### Working

- Layers `tcp`, `unix`, `udp`, `tun`, `http-proxy`, `tls`, `http2`, `xhttp2`, `pipe` and `uuid`, the `jitter`, `fragment`, `pad` and `auth` wrappers, plus `dispatch` and `router` by tag, and the internal DNS (`resolver`/`forwarder`, see [docs/eng/core/dns.md](docs/eng/core/dns.md)).
- Multiple `[[chains]]` with `dispatch`: `main` starts tagged chains by name. Tagged chains are classified automatically: full chain, leg (`InLeg`/`OutLeg`) when one-sided with protocols, branch when one-sided without protocols.
- Building inbound and outbound chains from the config and validating ports/links and `Cx` requirements — stream and datagram worlds, cross-world single-stream/datagram links, and bounded maps (`BoundedMap`/`BoundedDashMap`: the DNS resolver map capped by `max_record` with GC, and the UDP listener's configurable `max_sessions` cap with drop-newcomer).
- `http2`: a profiled HTTP/2 client with `Tunnel` (one streamed request) and `Unary` (one request per write, e.g. DoH) modes, and a server with configurable responses and rejections; fingerprint and headers are separate files; see [docs/eng/transport/http2.md](docs/eng/transport/http2.md).
- `xhttp2`: upload and download split across separate HTTP/2 requests, correlated by a session-ID header of your choice. `StreamUP` streams the upload in one `POST`; `PacketUP` sends it as ordered `POST` packets restored by a per-session reorder buffer, and has been run through Cloudflare and nginx. Idle and never-paired sessions are expired by a background GC. See [docs/eng/transport/xhttp2.md](docs/eng/transport/xhttp2.md).
- `auth`: per-frame HMAC-SHA256 authentication; see [docs/eng/wrappers/auth.md](docs/eng/wrappers/auth.md).
- `uuid`: TCP command with UUID authentication.

### Known limitations

> ⚠️ Layers named after other people's protocols (`xhttp2`, `vless`, and the like) will **never be compatible** with Xray, sing-box, or other implementations. The differences are not in header details — they are architectural.
>
> In Cray, a layer neither knows nor needs to know what sits below it: a protocol runs on top of any transport, and a transport below any protocol. Everything is assembled from independent layers, so a protocol is not bound to a particular transport. `xhttp2` deliberately stays within what HTTP/2 itself provides — path, headers, requests — and nothing beyond that.
>
> Compatible layers could technically be made, but there is hardly any point in them: a working chain would degenerate into a single rigid `uuid → tls → tcp` bundle on the Cray side and lose everything Cray exists for — the freedom to swap layers below and above a protocol, to add padding, auth, fragmentation, and other wrappers. There are many reasons, but the main one is the architecture.

- `auth` v1 carries only the tag: no replay protection yet.
- `xhttp2` `PacketUP`: out-of-order packets go into a bounded per-session reorder buffer (default cap 100 pending packets; past the cap the packet is rejected and the session dropped). The session/pairing tables deliberately have no count limit — the background GC (15 s sweep / 30 s idle) is what bounds them, and that is considered enough. Every write goes out as its own request immediately — write-through by design, no write buffering.
- TLS and HTTP/2 presets in `conf/fingerprint/` are generated by a script and may contain mistakes. Only a few fields cannot be expressed and are left out (see [conf/fingerprint/README.md](conf/fingerprint/README.md)): the `TLS_AES_*_CCM*` ciphers (okhttp3_13), `pre_shared_key` (it needs a client session cache), and Firefox's `random_aes_hw_override` (a fork-btls API with no equivalent here; `aes_hw_override` itself is parsed but currently a no-op). Everything else — ML-DSA signature algorithms, `grease_sigalgs_enabled`, `psk_dhe_ke`, ECH GREASE — is supported.

### Later

Planned for later — no order or date promised, just "will do eventually":

- `auth`: replay protection (nonce cache and a masked timestamp, still no handshake) and an AEAD record mode (`[nonce:16 | ts':8 | len:2 | AEAD(payload)]`).
- External layers over IPC: run your own layer in another process (any language) and plug it into a chain as a regular `WRAP` layer (`type = "ipc"`). First over a Unix socket, later over shared memory (memfd/mmap rings with eventfd wakeups) — same config either way, so transports can live outside the main binary. Sketch: [ideas/ipc-shm.md](ideas/ipc-shm.md).
- HTTP/1.1 and WebSocket transports. (UDP as a datagram source/listener already exists — see the `udp` layer above; what is still missing is a datagram protocol/terminal on top of it.)
- A `split` layer (planned, sketch only): a transport that divides one logical stream into two independent physical ones. It takes two tags — `up` and `down` — each naming a tagged **branch** chain (an outbound branch is a pipeline of transports and shaping only, no protocol inside; branches are built on demand by tag, the same `built()` mechanism `dispatch`/`router` use — but executed through `Engine::apply`, the branch pipeline API, not `run()`: as noted above, no built-in layer consumes branches that way yet, so that wiring is part of the work). Each branch dials independently (own `tcp`/`tls`/proxy/shaping/...), `split` writes to the `up` branch stream and reads from the `down` branch stream, and the protocol above sees one ordinary stream. Server-side pairing of two independently accepted branches is still to be designed. Rough sketch:

```toml
[[chains.outbound.layers]]
type = "split"        # planned, not implemented yet
up = "split-up"       # tag of a branch chain
down = "split-down"   # tag of another branch chain

[[chains]]
name = "split-up"
tag = "split-up"

[[chains.outbound.layers]]
type = "tls"
sni = "up.example.com"
config = "./tls-up.toml"

[[chains.outbound.layers]]
type = "tcp"
addr = "up.example.com:443"

# ... shaping, auth, etc. go above the transport — no protocol inside a branch

[[chains]]
name = "split-down"
tag = "split-down"

[[chains.outbound.layers]]
type = "tls"
sni = "down.example.com"
config = "./tls-down.toml"

[[chains.outbound.layers]]
type = "tcp"
addr = "down.example.com:443"
```

- Connection multiplexing (lowest priority).

---

## Contributors

- **Maintainer:** [Three_Radiance](https://github.com/3Radiance) — author and maintainer

See the full list in [CONTRIBUTORS.md](CONTRIBUTORS.md) and the contribution guide in [CONTRIBUTING.md](CONTRIBUTING.md). All contributions are licensed under [GPL-3.0-or-later](LICENSE).

---

## License

[![License: GPL-3.0-or-later](https://img.shields.io/badge/License-GPL--3.0--or--later-blue.svg)](LICENSE)

Cray is licensed under the **GNU General Public License v3.0 or later**.

This program is free software: you can redistribute it and/or modify it under the terms of the GNU General Public License as published by the Free Software Foundation, either version 3 of the License, or (at your option) any later version. It is distributed in the hope that it will be useful, but **without any warranty**; see the [full license text](LICENSE) for details.

Third-party dependencies and their licenses are listed in [THIRD_PARTY_LICENSES.md](THIRD_PARTY_LICENSES.md).

