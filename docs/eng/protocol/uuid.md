# `uuid`

Terminal protocol: wraps a stream in Cray's own framing — a header authenticated by UUID (TCP command), the target address, then the payload. Inbound it unwraps the framing, verifies the UUID, puts the parsed target into `Cx` as `ConnectRequest`, dials it through the outbound `Dialer`, and pipes both ends together.

- **Ports:** `TERMINAL` (`Stream → Done`)
- **Side:** both. Outbound requires `ConnectRequest` in `Cx`; inbound provides it.

## Config

| Field | Required | Meaning |
|---|---|---|
| `uuid` | yes | Shared secret, format `xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx`. Generate with `cargo run -p cray --bin gen_uuid`. Must match on both ends. |

## Example

```toml
[[chains.outbound.layers]]
type = "uuid"
uuid = "11111111-1111-4111-8111-111111111111"   # placeholder — generate your own
```

## Framing

One header at the very start of the stream, written in a single write; payload then flows raw — no per-frame lengths and no response header from the server:

| Bytes | Field |
|---|---|
| 16 | UUID (raw bytes of the configured UUID) |
| 1 | Command: `0x01` = TCP (the only supported value) |
| 2 | Target port, `u16` big-endian |
| 1 | Address type (`atyp`), see below |
| varies | Address, per `atyp` |

Address encodings by `atyp`:

| `atyp` | Encoding |
|---|---|
| `1` | IPv4: 4 octets |
| `4` | IPv6: 16 octets |
| `3` | Domain: 1 length byte, then that many bytes |

Example — a domain target on port 443 starts with:

```text
<uuid:16> 01 01bb 03 0b "example.com" <payload...>
```

The server reads exactly this header, compares the UUID in constant time (`bad uuid` on mismatch, `unsupported cmd` for a command other than TCP), puts the parsed `addr:port` into `Cx` as `ConnectRequest`, dials it, and copies both ways. Anything after the header is payload, untouched.

## Notes

- Cray's `uuid` is a Cray-to-Cray protocol only: it is **not interoperable** with Xray, sing-box, or other implementations (see the architecture note in [README](../../../README.md)). A Cray client works with a Cray server.
- Only the TCP command is supported; there is no datagram/UDP command yet.
- For inbound legs, the parsed target is provided to the outbound chain via `Cx` (`cx.put(req)` before dialing) — the dialer itself never injects a target.
- The UUID is the only credential; there is no replay protection yet.
