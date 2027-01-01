# Core API

One page per file in `core/src`; `api.rs` is split into topics under [api/](api/).
The code is the source of truth: if a page and the code disagree, the code is right.

| File | Page | Responsibility |
|---|---|---|
| `api.rs` | [api.md](api.md) | layer contract and shared types; split into [api/](api/) |
| `chain.rs` | [chain.md](chain.md) | link, order, world and `requires` checks |
| `engine.rs` | [engine.md](engine.md) | chain names, engine kinds, building and running |
| `config.rs` | [config.md](config.md) | TOML config and timeout resolution |
| `cx.rs` | [cx.md](cx.md) | typed context shared between layers |
| `dial.rs` | [dial.md](dial.md) | `Dialer`, outbound chain/stage/once dialing |
| `lazyconn.rs` | [lazyconn.md](lazyconn.md) | lazy outbound wrappers |
| `dgram.rs` | [dgram.md](dgram.md) | in-memory datagram duplex, UDP socket and listener |
| `bounded.rs` | [bounded.md](bounded.md) | size-limited maps |
| `registry.rs` | [registry.md](registry.md) | layer name to factory registry |
| `log.rs` | [log.md](log.md) | logging setup and `log_tag!` |

New here? Start with [Writing a layer](writing-a-layer.md), then
[api/layer.md](api/layer.md) and [api/ports.md](api/ports.md).

Guides and subsystem docs:

| Page | Responsibility |
|---|---|
| [writing-a-layer.md](writing-a-layer.md) | how to add a layer |
| [stream-wrappers.md](stream-wrappers.md) | how to write an `AsyncRead`/`AsyncWrite` wrapper |
| [dns.md](dns.md) | how the internal DNS resolver/forwarder works |
