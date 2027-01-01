# The `xhttp2` Layer (Split HTTP/2)

The `xhttp2` layer implements a split-stream HTTP/2 transport over a single connection:
1. **Upload (client ──▶ server):** Request with the configured method (typically `POST`). The client writes outgoing bytes into the request body, and the server reads them (`RecvStream`).
2. **Download (server ──▶ client):** Request with `GET`. The server sends a response and streams bytes into the response body (`SendStream`), while the client reads them (`ResponseFuture`).

Both streams are correlated on the server using a unique, random 32-character hex Session ID (`sid`) passed inside a custom HTTP header.

The layer has two modes, selected by the required `mode` parameter:

- **`StreamUP`** — the upload is a single long-lived `POST` whose body is streamed. Lowest overhead, but it needs a path that does not buffer request bodies (see [Behind a CDN or reverse proxy](#behind-a-cdn-or-reverse-proxy)).
- **`PacketUP`** — every chunk of the upload is sent as its own short `POST` carrying a sequence number, and the server puts the packets back in order. Slower, but it works through intermediaries that buffer request bodies (for example a CDN).

---

## Custom Session ID Header (`$id`)

The `xhttp2` layer **does not hardcode the header name** used for the Session ID. The header name is determined entirely by the headers profile (`headers`) — the second config file that carries only HTTP headers and legs; the connection fingerprint (SETTINGS, priorities) lives separately in the `config` file (see [http2.md](http2.md)). In the headers profile, the special value `"$id"` is assigned to the chosen header in `[http_headers]`:

```toml
# conf/xhttp2-headers.toml
[http_headers]
"x-session-id" = "$id"          # Cray substitutes the generated Session ID here
"user-agent"   = "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"
"accept"       = "*/*"
```

### How it works:
- **The value `"$id"`** acts as a placeholder for Cray.
- **On client (`outbound`):** Before dispatching the `POST` and `GET` requests, the layer generates a random 32-hex character ID (`sid`) and replaces the value of this header with it.
- **On server (`inbound`):** The server inspects the headers profile for the header mapped to `"$id"` and retrieves the Session ID from incoming client requests to pair the `POST` and `GET` streams.
- **Header name can be arbitrary**, for example:
  - `"x-session-id" = "$id"`
  - `"x-correlation-id" = "$id"`
  - `"sec-ch-ua-session" = "$id"`
- **⚠️ Requirement:** Both client and server **must** specify a header with value `"$id"` for the uplink leg (the layer's method) and for the downlink leg (`GET`). The header is looked up in the corresponding headers-profile
  section (`[uplink]`/`[downlink]`) and falls back to the common top-level
  `headers_order`/`[http_headers]` set in the same headers file. If a leg has no header mapped to `"$id"`, layer configuration fails with: `XHTTP2 needs a header with the value $id (.../uplink|downlink)`.

---

## Sequence Number Header (`$seq`, PacketUP only)

In `PacketUP` mode the headers profile must also map a header to the special value `"$seq"` in the uplink leg. The client replaces it with the packet's sequence number (a decimal `u64`, starting at `0` and growing by one per `POST`); the server uses it to restore the order:

```toml
[uplink.http_headers]
"x-session-id" = "$id"
"x-seq"        = "$seq"
```

- The header name is arbitrary, just like for `$id`.
- Only the uplink leg carries it; the `GET` has no sequence number.
- **Build check (PacketUP):** both sides require **both** `$id` and `$seq` headers on the uplink leg (plus `$id` on the downlink); a profile missing either fails the layer build (`XHTTP2 needs a header with the value $seq (POST / uplink)`). Keep both sides' headers profiles in sync.
- A request with a missing or non-numeric `seq` is rejected like any other malformed request (see [Rejections](#rejections)).

---

## Layer Configuration

The `xhttp2` layer is configured symmetrically for client and server:

Client (full chain; profile paths are relative to the repo root):

```toml
[[chains]]
name = "main"

[[chains.inbound.layers]]
type = "tcp"
addr = "127.0.0.1:10810"

[[chains.inbound.layers]]
type = "http-proxy"

[[chains.outbound.layers]]
type = "uuid"
uuid = "11111111-1111-4111-8111-111111111111"   # placeholder — generate your own

[[chains.outbound.layers]]
type = "xhttp2"
host = "domain.com"
path = "/tun"
method = "POST"
config = "conf/fingerprint/chrome/v153/http2.toml"   # fingerprint: SETTINGS, priorities
headers = "conf/xhttp2-headers.toml"                  # headers + uplink/downlink legs
mode = "PacketUP"   # or "StreamUP"

[[chains.outbound.layers]]
type = "tls"
sni = "domain.com"
config = "conf/fingerprint/chrome/v153/tls.toml"
http2 = "conf/fingerprint/chrome/v153/http2.toml"

[[chains.outbound.layers]]
type = "tcp"
addr = "domain.com:443"
```

Server (the matching inbound side; replace the certificate paths with real ones):

```toml
[[chains]]
name = "main"

[[chains.inbound.layers]]
type = "tcp"
addr = "0.0.0.0:443"

[[chains.inbound.layers]]
type = "tls"
certs = [
    { sni = "domain.com", cert = "/path/to/fullchain.pem", key = "/path/to/privkey.pem" },
]
default = "domain.com"
alpn = ["h2"]

[[chains.inbound.layers]]
type = "xhttp2"
host = "domain.com"
path = "/tun"
method = "POST"
config = "conf/fingerprint/chrome/v153/http2.toml"
headers = "conf/xhttp2-headers.toml"
mode = "PacketUP"

[[chains.inbound.layers]]
type = "uuid"
uuid = "11111111-1111-4111-8111-111111111111"

[[chains.outbound.layers]]
type = "tcp"          # no addr: dials the target parsed by uuid
```

### Parameters

| Field | Type | Description |
|---|---|---|
| `host` | string | Required. Expected host / `:authority`. On server, requests targeting other hosts are rejected with the profile's `reject_status` (404 by default). |
| `path` | string | Required. Request `:path`. Requests with other paths receive `reject_status`. |
| `method` | string | Required. HTTP method for uplink (`POST`, `PUT`, etc.). Downlink leg always uses `GET`. |
| `config` | string | Required. Path to the fingerprint profile (`Http2Config`: SETTINGS, priorities, pseudo-header order) — the same format the `http2` layer uses, built by the shared fingerprint builder. |
| `headers` | string | Required. Path to the headers profile (`Xh2HeadersConfig`): request/response/reject headers plus the `[uplink]`/`[downlink]` legs. Both sides need it to identify the Session ID header. |
| `mode` | string | Required. `StreamUP` or `PacketUP` (case-sensitive, deserialized by variant name). Must be the same on client and server. A missing field or unknown value fails layer configuration (`missing field \`mode\`` / `unknown variant ..., expected \`StreamUP\` or \`PacketUP\``). |

---

## Headers profile: uplink and downlink, responses and rejections

Everything in this section lives in the **headers file** (`headers`), parsed by
the `xhttp2`-specific `Xh2HeadersConfig`. The fingerprint file (`config`) has
unchanged format and contains none of these tables (see [http2.md](http2.md)).

Request headers can be defined separately for the uplink leg (`[uplink]` — any
method except `GET`) and for the downlink leg (`[downlink]` — always `GET`). The
flat format still works: top-level `headers_order` and `[http_headers]`
serve as a common fallback for both legs. Inside each leg the same
`headers_order`/`http_headers` apply, and partially defined legs take the
missing part from the top level (`[uplink]` also has the `[post]`/`[put]`
aliases, `[downlink]` — `[get]`):

```toml
[uplink]
headers_order = ["x-session-id", "user-agent", "content-type"]

[uplink.http_headers]
"x-session-id" = "$id"
"user-agent" = "Mozilla/5.0"
"content-type" = "application/grpc"

[downlink]
headers_order = ["x-session-id", "user-agent"]

[downlink.http_headers]
"x-session-id" = "$id"
"user-agent" = "Mozilla/5.0"
```

### Server responses

- `[uplink.response]` / `[downlink.response]` — headers of the successful (200)
  responses for the corresponding request. Same format: `headers_order` +
  `http_headers`.
- If a leg has no `response`, the top-level `[response]` table is used as the
  common fallback; if that is absent too, the response contains only
  `content-type: application/octet-stream`.
- In response headers (like in request headers) a value of `"$id"` is replaced
  with the Session ID.
- If `content-type` is not set in the response headers, the layer adds
  `application/octet-stream`.

### Rejections

Requests that do not match the path, host or method, or that carry a missing or
malformed Session ID, are rejected:

- `reject_status` — the rejection code, any valid HTTP status (`404` by default);
  an invalid code fails headers-profile loading.
- `[reject]` — reject headers in the same format; without the table the
  rejection stays bare (status only).
- `body_path` inside `[reject]` — path to a file (usually HTML) served entirely
  as the rejection body. The file is read once when the headers profile is
  loaded; a missing file is a configuration error. With a body set and no
  explicit `content-type`, `text/html` is used.

```toml
reject_status = 505

[response]
headers_order = ["server"]

[response.http_headers]
server = "nginx"

[uplink.response]
headers_order = ["content-type", "data"]

[uplink.response.http_headers]
content-type = "application/grpc"
data = "$id"               # replaced with the Session ID

[reject]
headers_order = ["server", "content-type"]
body_path = "conf/reject.html"

[reject.http_headers]
server = "nginx"
content-type = "text/html; charset=utf-8"
```

`reject_status`, `[reject]` and `[response]` also work in the plain `http2`
layer's headers file (a single common set, no uplink/downlink split; see
[http2.md](http2.md)).

---

## Architecture: StreamUP

```
Client (Outbound)                                        Server (Inbound)
─────────────────                                        ────────────────
[ChunkStream]                                            [ChunkStream]
    │                                                        │
    ├─▶ TX: POST /split-tun (request body)  ───▶ RX (read)  ─┤
    │       Header: x-session-id: <sid>                      │
    │                                                        │
    └─◀ RX: GET  /split-tun (response body) ◀─── TX (write) ─┘
            Header: x-session-id: <sid>
```

- Request arrival order on the server is independent: if `POST` arrives first, its readable stream is buffered until `GET` arrives. If `GET` arrives first, its responder awaits the incoming `POST`.
- Data streams chunk by chunk (`ChunkStream`) without full in-memory buffering.
- HTTP/2 flow control windows are released dynamically as bytes are consumed.

---

## Architecture: PacketUP

```
Client (Outbound)                                           Server (Inbound)
─────────────────                                           ────────────────
[ChunkStream]                                               [ChunkStream]
    │                                                           │
    ├─▶ TX: POST seq=0 ┐                                        │
    │       POST seq=1 ├─ in parallel, any arrival order ─▶ Reorder (per sid) ─▶ RX
    │       POST seq=2 ┘                                        │
    │                                                           │
    └─◀ RX: GET (one long response body) ◀───────────── TX (write) ─┘
```

- The client sends the `GET` once. The server answers `200` immediately (headers from `[downlink.response]`) and streams the whole download in that response body; it never waits for a `POST`.
- Every write is cut into pieces of at most 16 KiB. Each piece is its own `POST` with its own `seq` and a closed request body (`END_STREAM`). Concurrency is bounded by HTTP/2 `max_concurrent_streams`: before the next `POST` the client waits for a free stream slot.
- The server keeps one session per `sid` in a process-wide table, so the `POST`s and the `GET` of one session may arrive on different HTTP/2 connections (this is what happens behind a reverse proxy that opens a connection per request).
- A background GC sweeps the session table every 15 seconds and removes sessions whose last activity is older than 30 seconds; sessions with an attached `GET` are never removed while the `GET` lives. In `StreamUP` the pairing table is swept the same way: a half without its pair is dropped after the timeout, a delivered pair at once.
- Packets go through a per-session reorder buffer, bounded at 100 pending packets by default: a packet with the expected `seq` is delivered at once together with every consecutive packet already buffered; a packet from the future is buffered until the gap is filled, and past the cap it is rejected (`Full`) and the session is dropped. The session table itself has no count limit by design — the background GC above is what bounds it.
- The server answers a `POST` with an empty `200` only after its packet has been accepted by the reorder buffer.
- End of stream: the client sends a `POST` with an empty body and the next `seq` (FIN). After all earlier data is delivered, the server closes the session and the read side sees EOF.
- Errors: a missing `seq`, or a body larger than 16 KiB, is rejected with `reject_status`. A duplicate or already delivered `seq` is acknowledged with `200` and dropped, so client retries are safe (idempotent).

### PacketUP reliability (client retries)

Every uplink `POST` is acknowledged: the server answers `200` once the packet
is accepted by the reorder buffer. The client logs each packet by short session
prefix, sequence number and length (`uplink ack/rejected/failed sid=.. seq=..
len=..`), so a lost packet is visible in the logs.

- Transient failures are retried with the same `seq` (the server deduplicates,
  so retries are safe): any non-`200` status **except** `reject_status`,
  a transport error, or a 3 s ACK timeout.
- A response with `reject_status` means the backend itself rejected the packet
  (bad `sid`/`seq`/body) and is **not** retried.
- Headers-profile knobs (client side, top level of the headers file; they are
  not part of the fingerprint):
  ```toml
  reject_status = 418      # default 404; must match the server's headers profile
  retries = 5              # default 3, total attempts = retries + 1
  retry_timeout_ms = 300   # default 200; pause before retry N is timeout_ms * N (linear backoff)
  ```
- Pick a `reject_status` a CDN/proxy almost never returns (e.g. `418`, `451`)
  so чужой `429/502/503/520` is retried while your own reject is not. The
  default `404` collides with intermediaries.

---

## Behind a CDN or reverse proxy

An intermediary can break each leg in its own way. Notes from running `xhttp2` behind Cloudflare → nginx → Cray:

- **Buffered request bodies (`StreamUP`).** A CDN may hold a `POST` body until it ends, so the server never sees the stream. `content-type = "application/grpc"` on the uplink `POST` (with gRPC enabled on the CDN) makes Cloudflare stream it. Put it **only** into `[uplink.http_headers]`: on the `GET` it makes the request look like broken gRPC and the `GET` never reaches the origin. If the CDN buffers anyway, use `PacketUP`.
- **Caching of the `GET`.** A CDN caches by file extension (Cloudflare caches `.css` and similar by default) and the cache key is just the URL, so your `x-session-id` does not matter: a cached copy is served and the tunnel `GET` never reaches the server. The symptom is that `POST`s arrive and the `GET` does not. To prevent it:
  - answer the `GET` with `cache-control: no-store` (`[downlink.response.http_headers]`);
  - never serve a cacheable decoy (`max-age`, `immutable`) from the same URL: any visitor without a session would put it into the CDN cache;
  - add a CDN rule that bypasses the cache for the tunnel path (Cloudflare: a Cache Rule with *Bypass cache*, or a Cache Response Rule that adds `no-store`) and purge the URL afterwards;
  - or use a path without a cacheable extension.

  Check: `curl -s -o /dev/null -D - --http2 -H "x-session-id: $(openssl rand -hex 16)" https://host/path | grep -iE 'cf-cache-status|age'` — the status must not be `HIT`.
- **Buffered download.** Recommended headers for the downlink response: `content-type: text/event-stream` and `x-accel-buffering: no` (see `conf/xhttp2-headers.toml`). In nginx also set `proxy_buffering off;` and `proxy_request_buffering off;`.
- **Masquerade in front of the layer.** A proxy may serve a decoy page to requests without a session; just make sure the decoy is not cacheable (see above) and that the session header name used by the proxy matches the one in the headers profile for **both** legs.
