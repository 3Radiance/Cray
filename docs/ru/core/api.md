# `api.rs`: контракт слоя

`api.rs` — общий словарь слоёв и движка.

| Страница | Что внутри |
|---|---|
| [api/layer.md](api/layer.md) | трейт `Layer`, `Input` и `Output`, `Factory`, `BoxFuture` |
| [api/ports.md](api/ports.md) | `Port`, константы `Ports`, роли потоков и датаграмм |
| [api/buildcx.md](api/buildcx.md) | `BuildCx`, `Side`, `World`, `ConnectRequest` |
| [api/stream.md](api/stream.md) | `BoxedStream`, `AsyncReadWrite`, `IncomingStream` |
| [api/datagram.md](api/datagram.md) | трейты `AsyncDatagram*` и семантика пакетов |

Каждый слой реализует `Layer`: объявляет порты и требования к `Cx`, получает
один `Input` и возвращает один `Output`. Движок проверяет цепочку при сборке,
а потом просто вызывает слои по порядку.
