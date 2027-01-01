# `chain.rs`: which layers can be linked

All checks run at startup while `Engine::build`, `build_leg` or `build_branch`
builds the chain. Outbound layers are written top-down in the config
(`uuid → tls → tcp`). The engine reverses them for these checks and for dialing
order, so both sides are validated from the source (socket) side.

## Links

`feeds(gives, takes)` allows:

| A layer gives | The next layer can take |
|---|---|
| `Stream` or `Datagram` | `Stream`, `Datagram` (world check below narrows it) |
| `Streams` | `Stream` |
| `Datagrams` | `Datagram` |
| `Any` | anything |
| anything | `Any` |

For a full chain the first non-`INIT` layer must be a source (`takes = Nothing`),
and the last layer before the terminal must give a stream, datagram or `Any`.
For a leg/branch the first layer may be a source or a passthrough; a branch
must be a passthrough chain (no `Streams`/`Datagrams` acceptors).

## World flow

After links, `resolve_worlds` tracks the current **world** (`Stream` or
`Datagram`) along the chain:

* `INIT` is skipped.
* A layer that takes a concrete world must match the current world.
* A layer with `takes = Any` that gives a concrete world must also match the
  current world (it cannot switch worlds silently).
* `gives = Any` keeps the known world unknown/unchanged; a source that takes
  `Nothing` and gives `Any` defines an `Any` world.
* A bridge (`STREAM_DGRAM`, `DGRAM_STREAM`, etc.) is the only way to change the
  world; its `gives` world becomes the new current world.
* The terminal must take the resulting world (or `Any`).

## Protocol placement and requirements

* Protocol layers are those with `gives = Done`. They must be contiguous: at
  the end of inbound and/or at the start of outbound as written (first in
  outbound config order). In a full chain the terminal is the last inbound
  protocol, or if inbound has none, the first outbound protocol. All other
  protocol layers become stages (see [engine.md](engine.md)).
* Every `requires()` key must be satisfied by an earlier layer (or by the
  terminal's `provides()` / inbound handoff rules). Check order is inbound
  layers, inbound protocol stages, terminal, outbound protocol stages, then
  outbound layers as written.
* Layers used for dialing must each give a single `Stream`, `Datagram` or
  `Any`; acceptors (`Streams`/`Datagrams`) cannot be dial layers.
* A branch must contain no protocol layers and must produce one `Stream`,
  `Datagram` or `Any` at its end.

## `Chain` and `Entry`

A `Chain` is a `Vec<Entry>` built from config. `Entry` holds:

```rust
pub struct Entry {
    pub name: String,
    pub layer: Box<dyn Layer>,
    pub timeout: Option<Duration>,
}
```

`build_entries` looks up each `type` in the registry, calls its factory with the
node params and resolves its timeout from the config. `Chain` is wrapped in
`Arc` because engines, dialers and lazy chains share it across tasks.
