# `api.rs`: the layer contract

`api.rs` is the vocabulary shared by layers and the engine.

| Page | Contents |
|---|---|
| [api/layer.md](api/layer.md) | `Layer` trait, `Input` and `Output`, `Factory`, `BoxFuture` |
| [api/ports.md](api/ports.md) | `Port`, `Ports` constants, stream and datagram roles |
| [api/buildcx.md](api/buildcx.md) | `BuildCx`, `Side`, `World`, `ConnectRequest` |
| [api/stream.md](api/stream.md) | `BoxedStream`, `AsyncReadWrite`, `IncomingStream` |
| [api/datagram.md](api/datagram.md) | `AsyncDatagram*` traits and packet semantics |

Every layer implements `Layer`: it declares its ports and `Cx` requirements,
receives one `Input`, and returns one `Output`. The engine checks the chain at
build time and then just calls the layers in order.
