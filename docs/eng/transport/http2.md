# HTTP/2 Fingerprint Customization 

HTTP/2 fingerprinting (the Akamai-style hash over SETTINGS, window sizes,
priorities and header order) is split across two files:

- the **fingerprint** (`config`): SETTINGS, priorities, pseudo-header order —
  everything about the connection itself;
- the **headers** (`headers`): request headers, response/reject tables and
  `reject_status` — everything HTTP-level.

Both layers (`http2` and `xhttp2`) share the one fingerprint builder
(`layers/src/fingerprint/http2/`); each layer parses the headers file its
own way through the `HeaderProfile` trait (`layers/src/profiles/headers.rs`):
`http2` reads a flat file, `xhttp2` additionally understands
`[uplink]`/`[downlink]` legs. The outbound `http2` layer shapes everything the
network can see: the connection preface, the SETTINGS frame, stream
priorities, pseudo-header order and header order
(`layers/src/fingerprint/http2/`).

Unlike a forwarding proxy, Cray **originates** the HTTP/2 request itself.
There are no incoming browser headers to pass through: the request is built
from the layer parameters (`method`, `host`, `path`) and the headers file
(`headers`, optional for `http2` — see below).

## How the layer works

Outbound (`outbound.layers`):

```
tls stream ──▶ http2 layer ──▶ virtual stream ──▶ protocol
                 1. HTTP/2 handshake with the profiled builder (built once per profile
                    file and cached, 5 second timeout by default, `timeout` field)
                 2. one request: method + :authority + :path from the layer,
                    headers from the profile, END_STREAM is NOT set on HEADERS
                 3. the request body is the upload direction,
                    the response body is the download direction
```

Inbound (`inbound.layers`):

```
tls stream ──▶ http2 layer ──▶ one virtual stream per accepted request ──▶ protocol
                 1. HTTP/2 inbound handshake (5 second timeout by default, `timeout` field)
                 2. every request whose method, path and host match is answered 200,
                    anything else is answered with `reject_status` (404 by default)
                 3. each accepted request becomes an independent byte stream
```

The layer takes the connection and hands a **virtual stream** outward. For the
protocol on top it is a plain byte stream, the same as a TCP socket: bytes
written go out as DATA frames in the request body (outbound) or the response body
(inbound), and bytes read come from the opposite direction. Flow control
(`WINDOW_UPDATE`) is handled inside the layer. Closing the write side sends an
empty DATA frame with `END_STREAM`.

Outbound uses both files (`config` shapes the wire fingerprint, `headers` the
request). Inbound ignores `config` and only uses the headers file —
`reject_status` and the `[response]`/`[reject]` tables. Technical server
settings are fixed (128 concurrent streams, 1 MiB stream window, 4 MiB connection
window).

The outbound `mode` selects how the virtual stream maps onto HTTP/2:

- `Tunnel` — one request for the whole connection; the request body is the
  upload direction, the response body the download direction. Headers do not
  end the stream.
- `Unary` (outbound only) — exposes a `Datagram` endpoint (`STREAM_DGRAM`): one
  message = one request. Each `poll_send` builds a fresh request with the headers
  from `headers`, sends the whole message as the body with `END_STREAM`, and
  queues the response future. Each `poll_recv` returns the first queued response
  as one whole message (FIFO): a non-2xx status or an empty body is an error; a
  response larger than the receive buffer is an error and the whole message is
  dropped, never split across calls. This fits request/response protocols such
  as DNS-over-HTTPS and makes message boundaries a property of the layer type.
  Inbound only supports `Tunnel`.

## Layer parameters

```toml
[[chains]]
name = "main"

[[chains.outbound.layers]]
type = "http2"
path = "/tun"
host = "example.com"
method = "POST"
mode = "Tunnel"          # or "Unary" (outbound only)
config = "./http2.toml"  # fingerprint: SETTINGS, priorities, pseudo-headers
headers = "./http-headers.toml"  # optional: request/response/reject headers
```

| Field | outbound | inbound |
|---|---|---|
| `path` | required: request `:path` | required: requests must match, others get `reject_status` |
| `method` | required: `POST` or `PUT` | required: requests must match, others get `reject_status` |
| `host` | required: request `:authority` | required: requests must match, others get `reject_status` |
| `config` | required: path to the fingerprint profile (`Http2Config`) | ignored (accepted for symmetry) |
| `headers` | optional: path to the headers file (`HttpHeadersConfig`); omitted = no configured headers | optional: same file, used for `reject_status`, `[response]`, `[reject]` |
| `mode` | required: `Tunnel` or `Unary` (case-sensitive) | required: only `Tunnel` (case-sensitive) |
| `timeout` | seconds (`timeout = 5`) or preset name (`timeout = "h2"`); default 5 | same; default 5 |
| scheme | always `https` | n/a |

Both profiles are separate files with only top-level keys (there is no `[http2]`
header). Relative paths are resolved against the process working directory.
Each file is loaded once and cached by path, so edits need a restart.

When they are loaded depends on the side. An outbound layer loads and validates
both files when the layer is built (the headers file, when given, is validated
at build time on both sides), so a broken profile stops the program at startup,
before any connection. Keys that are not part of the respective schema are an
error in either file: loading fails and the message names the offending key.
In particular the flat headers loader rejects `[uplink]`/`[downlink]` sections
— those only exist in the `xhttp2` headers format.

The `xhttp2` layer reads the same fingerprint format, and its headers format
extends the flat one with per-direction `[uplink]`/`[downlink]` sections
(see [xhttp2.md](xhttp2.md)).

`timeout` covers only the layer handshake, not the connection lifetime. A preset
name resolves through the `[timeouts]` table at the top of the config (details
and defaults in the "Timeouts" section of [tls.md](tls.md)):

```toml
[timeouts]
h2 = 4

[[chains]]
name = "main"

[[chains.outbound.layers]]
type = "http2"
path = "/tun"
host = "example.com"
method = "POST"
mode = "Tunnel"
config = "./http2.toml"
timeout = "h2"
```

## Example profiles (split into two files)

Fingerprint (`http2.toml`, pointed to by `config`) — connection only:

```toml
# http2.toml  (fingerprint)
connection_window_update = 15663105
settings_order = [
    "HEADER_TABLE_SIZE",
    "ENABLE_PUSH",
    "INITIAL_WINDOW_SIZE",
    "MAX_FRAME_SIZE",
]
pseudo_headers_order = [":method", ":authority", ":scheme", ":path"]
# initial_stream_id = 3             omit to derive it

[settings]
header_table_size = 65536
enable_push = false
initial_window_size = 6291456
max_frame_size = 16384

[headers_priority]
exclusive = true
depends_on = 0
weight = 255
```

Headers (`http-headers.toml`, pointed to by `headers`) — flat for `http2`:

```toml
# http-headers.toml
headers_order = ["user-agent", "accept", "accept-language", "priority"]

[http_headers]
user-agent = "Mozilla/5.0 (...)"
accept = "*/*"
accept-language = "en-US,en;q=0.6"
priority = "u=0, i"
```

TOML has no `null`. To leave an optional field unset, omit the key. Write
scalar keys before the first table header.

### `settings`: SETTINGS frame values

Values advertised in the SETTINGS frame. Omitted optional keys are not sent.
`enable_push` is an optional boolean; omit it to not send the setting at all:

| Field | Meaning |
|---|---|
| `header_table_size` | HPACK dynamic table size. Omit to leave it out. |
| `enable_push` | Server push on/off. Sent only when set **and** named in `settings_order`. |
| `max_concurrent_streams` | Max concurrently active streams. Omit to leave it out. |
| `initial_window_size` | Per-stream flow-control window. |
| `max_frame_size` | Max frame payload size. |
| `max_header_list_size` | Max header list size. Omit to leave it out. |
| `enable_connect_protocol` | Extended CONNECT (RFC 8441). Omit to leave it out. |
| `no_rfc7540_priorities` | RFC 9113 priorities instead of RFC 7540. Omit to leave it out. |

If the whole `[settings]` table is missing, no values are customized and
the library defaults apply.

### `settings_order`: SETTINGS parameter order

Order of parameters in the outgoing SETTINGS frame. Only parameters present in
`settings` are emitted, in exactly this order:

```
HEADER_TABLE_SIZE
ENABLE_PUSH
MAX_CONCURRENT_STREAMS
INITIAL_WINDOW_SIZE
MAX_FRAME_SIZE
MAX_HEADER_LIST_SIZE
ENABLE_CONNECT_PROTOCOL
NO_RFC7540_PRIORITIES
```

Names are case-insensitive. An unknown name is an error when the outbound layer
is built, so a typo stops startup instead of silently producing a wrong
fingerprint.

Ordering is preserved for parameters without a value in `[settings]`: if such a
parameter is ever enabled, it lands at its own position in the frame rather
than at the end. Browser profiles keep all eight names in the list but do not
assign values to all of them: `ENABLE_CONNECT_PROTOCOL` and
`NO_RFC7540_PRIORITIES` appear in the order for Chrome/Firefox/Opera/Safari and
OkHttp, while only Safari 18+ sets a value (both `true`).

### `connection_window_update`: connection window

The initial connection-level flow-control window, independent from the
per-stream `initial_window_size`. If omitted, the library default is used. Real
browsers use distinctive large values here (for example `15663105` for
Firefox), so this field matters more than it looks.

### `initial_stream_id`: first request stream

Explicit first outbound-initiated stream ID. When omitted, it is derived:

- no priority frames: `1`;
- with priority frames: the highest configured priority `stream_id` plus 2
  (priority frames occupy stream IDs before the first real request).

When you set it manually alongside `priority_frames`, pick an unused odd ID
past them. A collision breaks the connection.

### `priority_frames`: PRIORITY frames before the request

PRIORITY frames sent before the request stream (the classic Firefox priority
tree signal), written as an array of tables:

```toml
[[priority_frames]]
stream_id = 3
exclusive = false
depends_on = 0
weight = 201

[[priority_frames]]
stream_id = 5
exclusive = false
depends_on = 0
weight = 101
```

| Field | Meaning |
|---|---|
| `stream_id` | Stream the priority attaches to (outbound streams are odd). |
| `exclusive` | Whether the dependency is exclusive. |
| `depends_on` | Parent stream ID (`0` = connection root). |
| `weight` | Raw value, 0 to 255. |

Omit the key or leave it empty for no priority frames. With the example above
and no `initial_stream_id`, the request stream becomes `7`.

### `headers_priority`: HEADERS stream dependency

Priority attached to the request HEADERS frame:

```toml
[headers_priority]
exclusive = true
depends_on = 0
weight = 255
```

Same fields as a priority frame, minus `stream_id`. Omit the table for no
custom dependency.

### `pseudo_headers_order`: pseudo-header order

Order of `:method`, `:path`, `:authority`, `:scheme` in the request. An unknown
name is an error when the outbound layer is built. Browsers differ characteristically here; Firefox
sends `:method, :authority, :scheme, :path`:

```toml
pseudo_headers_order = [":method", ":authority", ":scheme", ":path"]
```

Set it explicitly. The values themselves come from the layer (`method`,
`host`, `path`) and the fixed `https` scheme.

### `headers_order` and `http_headers`: request headers (headers file)

The request header list is built from these two fields only:

1. Walk `headers_order` in order. For each name, take its value from
   `http_headers`. A name that is listed in the order but has no value in
   `http_headers` is **omitted**, because there is no incoming request to copy
   it from.
2. Append the headers that are present in `http_headers` but not in
   `headers_order`. Their relative order is **not defined**.

```toml
headers_order = ["user-agent", "accept", "accept-language", "priority"]

[http_headers]
user-agent = "Mozilla/5.0"
accept = "*/*"
accept-language = "en-US,en;q=0.6"
priority = "u=0, i"
```

Rules that follow from this:

- **List every header in `headers_order`.** Anything left out is appended in an
  undefined order.
- **Use lowercase keys in `http_headers`.** Names are looked up in lowercase,
  so a key such as `User-Agent` is never matched and the header is dropped.
- Values must be valid HTTP header values; an invalid name or value fails the
  connection.
- The layer adds no headers of its own, not even `content-type` or
  `content-length`. Add what you want to appear in `http_headers`.
- The special values `"$id"`/`"$seq"` have **no** meaning for the flat `http2`
  loader — they are plain literals there. They only act as markers in the
  `xhttp2` headers format (see [xhttp2.md](xhttp2.md)).

### `[response]`: successful response headers (headers file)

Inbound answers every accepted request with status 200, and the `[response]`
table defines the headers of that answer in the same format as the request
headers:

```toml
[response]
headers_order = ["content-type", "server"]

[response.http_headers]
content-type = "application/grpc"
server = "nginx"
```

- Keys must be lowercase; names listed in `headers_order` keep that order.
- If `content-type` is not set, the layer adds `application/octet-stream`
  itself. Set it explicitly to serve a different `content-type`.
- When the table is absent, the response contains only
  `application/octet-stream`, as before.

### `[reject]` and `reject_status`: rejections (headers file)

Requests whose `method`, `path` or `host` do not match are rejected. By default
this is a bare `404` without headers or body. The status code, headers and body
are configurable:

```toml
reject_status = 505             # any code 100–999; 404 by default

[reject]
headers_order = ["server", "content-type"]
body_path = "conf/reject.html"  # file served verbatim as the reject body

[reject.http_headers]
server = "nginx"
content-type = "text/html; charset=utf-8"
```

- `reject_status` is an arbitrary response code used for rejections. Values
  outside the valid HTTP status range fail profile loading.
- `[reject]` holds the reject headers in the usual format (`headers_order` +
  `[reject.http_headers]`, lowercase keys). Without the table the rejection
  stays bare (status only).
- `body_path` is a path to a file served entirely as the rejection body
  (usually an HTML page). The file is read once when the profile is loaded; a
  missing file is a configuration error. With a body set and no explicit
  `content-type`, the layer adds `text/html`. Write the scalar `body_path` key
  before the `[reject.http_headers]` sub-table.
- The reject body is sent as a single DATA frame with `END_STREAM`; the layer
  does not add `content-length`.

## Streaming

In `Tunnel` mode bodies stream in both directions and are never buffered as a
whole. One tunnel is one HTTP/2 stream, and one HTTP/2 connection carries one
tunnel from the outbound for now (multiplexing several tunnels over one
connection is planned). In `Unary` mode each message send is its own short-lived
stream and each receive returns one whole queued response in order — see above.

The outbound does not wait for the response headers before the first write.
They are read lazily on the first read from the stream, so a protocol that
sends first and listens later cannot deadlock against an inbound that replies
only after reading.

## ALPS coupling

When `alps = true` in the TLS profile, `settings` and `settings_order` from
the fingerprint are re-encoded as the TLS ALPS payload for `h2` (see
[tls.md](tls.md)). Browsers use that exact encoding, so one fingerprint drives
both places on the wire. The TLS layer finds it through its `http2` field;
point that at the same file as `config` on the `http2`/`xhttp2` layer (both use
the same `Http2Config`; an `xhttp2` fingerprint works too). The headers file
plays no role in ALPS. Keep them in sync with the browser you imitate: a
mismatch between the SETTINGS frame and the ALPS payload is itself a
fingerprint signal.

## Gotchas

- `settings_order` and `pseudo_headers_order` are validated when the outbound
  layer is built: unknown names stop startup instead of degrading silently.
  Check the spelling against the vocabularies above.
- Only settings named in `settings_order` are applied to the wire, even if
  present in `[settings]` (values outside the order are dropped, not
  appended). `enable_push` is optional. `connection_window_update` is the
  WINDOW_UPDATE increment itself; the builder adds 65535 internally.
- Ranges are checked at startup: `max_frame_size` must be in 16384–16777215,
  `initial_window_size` and `connection_window_update` must not exceed
  2147483647, and `initial_stream_id` must be odd.
- `initial_stream_id` colliding with `priority_frames` IDs kills the
  connection. Prefer to omit it and let it derive.
- `http_headers` keys must be lowercase, and every header must be listed in
  `headers_order` to get a defined position.
- Inbound accepts only requests whose method, path and host match the layer;
  everything else gets `reject_status` (404 by default). An outbound and an inbound with different `path`,
  `method` or `host` values never connect.
- Inbound compares `host` with the host part of `:authority`, without the
  port. Write `host = "example.com"`, not `"example.com:443"`. Behind a reverse
  proxy the value is whatever the proxy forwards as `:authority`.
- The outbound `http2` layer needs `config`; `headers` is optional (empty =
  no configured request headers, bare 404 rejections). The TLS layer needs its
  `http2` field only when `alps = true`; point it at the same fingerprint file
  as the `http2`/`xhttp2` layer's `config`.
- `mode` is required on both sides and case-sensitive (it is deserialized by variant name): outbound accepts `Tunnel`/`Unary`, inbound only `Tunnel`; a missing or unknown value is rejected at config parse.
- Unknown keys are rejected in both files: loading fails and the error names
  the key. This includes the former `end_stream_on_headers` key, which has to
  be removed from old profiles, and putting `headers_order`/`[http_headers]`
  into the fingerprint file (they live in the headers file now).
- To verify the result, capture the outbound's traffic (Wireshark) or log the
  JA3/JA4 and HTTP/2 fingerprint on the server side (for example in nginx),
  and compare it with a capture of the real browser you imitate.