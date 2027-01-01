# `Port` and `Ports`

A port describes the shape of data a layer consumes and produces. The engine
links layers by these descriptions; see [../chain.md](../chain.md).

`Port` values: `Nothing`, `Stream`, `Streams`, `Datagram`, `Datagrams`, `Done`,
`Any`.

## Stream roles

| Constant | Takes | Gives |
|---|---|---|
| `SOURCE` | `Nothing` | `Stream` |
| `LISTENER` | `Nothing` | `Streams` |
| `WRAP` | `Stream` | `Stream` |
| `ACCEPT` | `Stream` | `Streams` |
| `TERMINAL` | `Stream` | `Done` |
| `INIT` | `Nothing` | `Nothing` |

## Datagram roles

| Constant | Takes | Gives |
|---|---|---|
| `SOURCE_DGRAM` | `Nothing` | `Datagram` |
| `LISTENER_DGRAM` | `Nothing` | `Datagrams` |
| `WRAP_DGRAM` | `Datagram` | `Datagram` |
| `ACCEPT_DGRAM` | `Datagram` | `Datagrams` |
| `TERMINAL_DGRAM` | `Datagram` | `Done` |

## Bridges between worlds

Named `FROM_TO`:

| Constant | Takes | Gives |
|---|---|---|
| `DGRAM_STREAM` | `Datagram` | `Stream` |
| `DGRAM_STREAMS` | `Datagram` | `Streams` |
| `STREAM_DGRAM` | `Stream` | `Datagram` |
| `STREAM_DGRAMS` | `Stream` | `Datagrams` |
| `ANY_STREAM` | `Any` | `Stream` |
| `ANY_DGRAM` | `Any` | `Datagram` |
| `STREAM_ANY` | `Stream` | `Any` |
| `DGRAM_ANY` | `Datagram` | `Any` |

## Any world

| Constant | Takes | Gives |
|---|---|---|
| `SOURCE_ANY` | `Nothing` | `Any` |
| `WRAP_ANY` | `Any` | `Any` |
| `TERMINAL_ANY` | `Any` | `Done` |

`Port::Any` is decided at runtime. A bridge is the only way to change the world
(stream or datagram) along a chain.
