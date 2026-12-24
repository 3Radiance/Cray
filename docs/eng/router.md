# `router`

Tagged-engine handoff by explicit tag (no rules/matching yet): a plain `WRAP` that transfers the live connection to another engine instead of continuing down the chain.

- **Ports:** `WRAP` (`Stream → Stream`)
- **Side:** both. `requires()`/`provides()` are forwarded from the target engine.

## Config

| Field | Required | Meaning |
|---|---|---|
| `tag` | yes | Tagged chain to build on demand (`bcx.built()`, any kind) and hand the connection to. |

## How it behaves

- **Inbound:** hands the accepted stream to the spawned target engine together with the parent `Dialer` (cloned into the target's `Cx`), then returns `Output::Consumed`.
- **Outbound:** spawns the target on one end of a fresh duplex pair and returns the other end as the stream; the target dials through its own dialer.
- The target is driven with `run()`, so branch targets are not supported yet.

## Example

```toml
[[chains.inbound.layers]]
type = "router"
tag = "worker"
```
