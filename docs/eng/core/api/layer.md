# `Layer`, `Input`, `Output`

## `Layer`

| Method | What it does | Default |
|---|---|---|
| `ports()` | what the layer takes and gives | required |
| `call()` | the work: gets `Input`, returns `Output` | required |
| `requires()` | `Cx` keys the layer needs | none |
| `provides()` | `Cx` keys the layer adds | none |
| `default_timeout()` | timeout when the config sets none | none |

A layer is built once and shared by every connection; `call` takes `&self`.
Keep per-connection state in what you return, or in `Cx`.

## `Input`

| Variant | Meaning |
|---|---|
| `None` | no input (a source or `INIT` layer) |
| `Stream(BoxedStream)` | one stream |
| `Datagram(BoxedDatagram)` | one datagram endpoint |

`input.stream()?` and `input.datagram()?` unwrap the matching variant and return
a clear error otherwise. A `BoxedDatagram` is an endpoint: many packets can be
sent and received through it.

## `Output`

| Variant | Meaning |
|---|---|
| `Stream`, `Datagram` | one item for the next layer |
| `Streams`, `Datagrams` | an acceptor: every accepted item runs the rest of the chain |
| `Done` | a terminal layer finished |
| `Consumed` | the layer took the input; the chain stops here |
| `Skip(input)` | pass the input on unchanged |

An `INIT` layer must return `Output::Skip(input)`.

## Types around the contract

```rust
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
pub type Factory = fn(&toml::Table, &BuildCx) -> Result<Box<dyn Layer>>;
```

`BoxFuture` is what `call()` returns. A `Factory` is what a layer registers in
the registry, see [../registry.md](../registry.md).
