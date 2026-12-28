# `dgram-bridge`

Stateless bridge adapter from the stream world to the datagram world.

- **Ports:** `STREAM_DGRAM` (`Stream → Datagram`)
- **Side:** both (same behavior); build ignores params.

## Config

None. `build()` ignores params.

## Behavior

Wraps the incoming stream in an `AsyncDatagramRead`/`AsyncDatagramWrite`
adapter without adding any framing of its own:

- `poll_send(buf)` maps to one stream `poll_write(buf)`;
- `poll_recv(buf)` maps to one stream `poll_read(buf)`.

It is intended for request/response protocols where one write and one read
carry one message, such as the unary HTTP/2 DoH branch used by the internal
`resolver`: the resolver talks to its `branch` through a datagram endpoint
(`send`/`recv`), and `dgram-bridge` lets that endpoint ride on an HTTP/2
stream. It does not preserve message boundaries on its own; for a framed
datagram-over-stream protocol use a dedicated framing layer instead.

## Example: DoH branch for the resolver

Outbound layers are written top-down — the bridge sits first so it receives
the stream produced below it and turns it into the datagram endpoint the
resolver consumes:

```toml
[[chains]]
name = "doh"
tag = "doh"

[[chains.outbound.layers]]
type = "dgram-bridge"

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
addr = "8.8.8.8:443"
```
