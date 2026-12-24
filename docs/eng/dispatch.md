# `dispatch`

Starts tagged chains in the background by tag and passes its own input through untouched. Position matters: as the first inbound layer it runs **once at startup**; anywhere after a source it runs **per accepted connection**.

- **Ports:** `INIT` (`Nothing → Nothing`), returns `Output::Skip(input)`
- **Side:** inbound only; building it outbound fails.

## Config

| Field | Required | Meaning |
|---|---|---|
| `tags` | yes | Tag names to build on demand (`BuildCx::built()`) and spawn via `eng.run(Input::None, …)`. Unknown tag = startup error. Targets must be full chains or legs — `run()` does not drive branch engines. |

## Example

```toml
[[chains.inbound.layers]]
type = "dispatch"     # first = once at startup
tags = ["worker"]

[[chains.inbound.layers]]
type = "tcp"
addr = "127.0.0.1:10810"
```

The chain it spawns — a tagged **full** chain with its own listener, started once with `Input::None` and then driving itself:

```toml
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
type = "tcp"          # no addr: dials the target parsed by uuid
```

A leg works too (one side with a protocol suffix, e.g. the DNS trio in `conf/examples/client/03-dns-forwarder-leg.toml`); a branch does not — `run()` has no driver for it.

## Notes

- Each tagged engine is built once at layer build time; firing spawns a fresh `run()` per trigger, so a mid-chain `dispatch` duplicates the target side effects per connection.
- The typical use is exactly the startup case: spawn a leg (e.g. the internal DNS trio) once while the main chain keeps running.
