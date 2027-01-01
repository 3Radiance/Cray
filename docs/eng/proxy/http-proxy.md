# `http-proxy`

HTTP proxy layer, both directions of the proxy handshake:

- **Inbound:** accepts HTTP requests from a browser/client, extracts the destination address, and puts it into `Cx` as `ConnectRequest` for the protocol below.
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

## Inbound parsing

Two request forms are accepted; anything else is rejected.

- **CONNECT** (`CONNECT host:port HTTP/1.1`): the target is the authority-form request-target (RFC 9110 §9.3.6) and the port is mandatory. The `Host` header is only a fallback, used when the request-target carries no authority (empty or `*`). The client is answered `HTTP/1.1 200 Connection Established`.
- **Plain HTTP** (any other method): both proxy request forms are accepted and the request line is rewritten to origin-form for the origin server; the head is rebuilt from the parsed request line and headers and replayed as the head of the returned stream.
  - Absolute-form (`GET http://host:port/path?q=1 HTTP/1.1`, as sent by curl/hey to a proxy): the target is the URI authority (userinfo, if present, is stripped); the rewritten path is `/path?q=1` (`/` when there is no path, `/?q=1` when there is only a query).
  - Origin-form (`GET /path HTTP/1.1`): the target is taken from the `Host` header.
  - In both forms the port defaults to 80 when the authority carries none.
  - `https://` absolute-form and other request-target forms are rejected — plain HTTP only, no TLS termination here.

Authority parsing is strict in all forms: IPv6 literals must be bracketed (`[::1]:8443`; a bare `::1:8443` is an error), a present-but-invalid port is an error rather than silently defaulted, and a malformed CONNECT target is rejected outright — the `Host` fallback does not rescue it.

Bytes already read past the request head in the same read are not dropped: after CONNECT they are the first tunneled bytes, after a plain request the body start; either way they are replayed ahead of the live stream. The request head is capped at 16 KiB (`MAX_HEADER_BYTES`); a larger head is rejected.

## Outbound handshake

Sends `CONNECT <addr> HTTP/1.1` with a matching `Host` header through the previous stream and requires a `200` response; any other status code is an error. Tunneled bytes that arrive in the same read as the response head are replayed ahead of the live stream, not discarded.

## Notes

- Inbound, the parsed target is what downstream protocol layers (e.g. `uuid` outbound) read from `Cx` to address their framing — `http-proxy` itself does not dial.
- Registering the target domain early (`register_domain`) warms the internal DNS cache before the dial happens; see [dns.md](../core/dns.md).
- Behavior is covered by `layers/tests/http_proxy.rs`.
