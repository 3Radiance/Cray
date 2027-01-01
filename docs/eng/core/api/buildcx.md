# `BuildCx` and build-time types

Factories receive `BuildCx` and return a built layer:

```rust
fn build(params: &toml::Table, bcx: &BuildCx) -> Result<Box<dyn Layer>>
```

## `BuildCx`

| Field | Meaning |
|---|---|
| `side` | `Inbound` or `Outbound` |
| `chains` | tagged chains from the config |
| `reg` | layer registry |
| `input` | what the layer below gives (`Port`: `Stream`, `Datagram`, `Any`, `Nothing`) |

| Method | Builds |
|---|---|
| `built(tag)` | a tagged chain of any kind |
| `built_leg(tag)` | only a leg |
| `built_branch(tag)` | only a branch |
| `built_layer(name, params)` | one layer by name |

Tags are stored lowercase and these methods do not convert them, so pass
`tag.to_lowercase()`. If your layer holds a sub-engine, forward its `requires()`
and `provided()` from your own `requires()` and `provides()`.

## Small shared types

* `Side`: `Inbound` or `Outbound`; also used by factories to reject wrong sides.
* `World`: `Stream` or `Datagram`; a runtime value stored in `Cx` when the
  world is not known from ports, see [../lazyconn.md](../lazyconn.md).
* `ConnectRequest { addr: String, port: u16 }`: the target of a connection.
