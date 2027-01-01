# `Port` и `Ports`

Порт описывает форму данных, которые слой потребляет и производит. По этим
описаниям движок соединяет слои; см. [../chain.md](../chain.md).

Значения `Port`: `Nothing`, `Stream`, `Streams`, `Datagram`, `Datagrams`, `Done`,
`Any`.

## Роли потоков

| Константа | Принимает | Отдаёт |
|---|---|---|
| `SOURCE` | `Nothing` | `Stream` |
| `LISTENER` | `Nothing` | `Streams` |
| `WRAP` | `Stream` | `Stream` |
| `ACCEPT` | `Stream` | `Streams` |
| `TERMINAL` | `Stream` | `Done` |
| `INIT` | `Nothing` | `Nothing` |

## Роли датаграмм

| Константа | Принимает | Отдаёт |
|---|---|---|
| `SOURCE_DGRAM` | `Nothing` | `Datagram` |
| `LISTENER_DGRAM` | `Nothing` | `Datagrams` |
| `WRAP_DGRAM` | `Datagram` | `Datagram` |
| `ACCEPT_DGRAM` | `Datagram` | `Datagrams` |
| `TERMINAL_DGRAM` | `Datagram` | `Done` |

## Мосты между мирами

Именуются `FROM_TO`:

| Константа | Принимает | Отдаёт |
|---|---|---|
| `DGRAM_STREAM` | `Datagram` | `Stream` |
| `DGRAM_STREAMS` | `Datagram` | `Streams` |
| `STREAM_DGRAM` | `Stream` | `Datagram` |
| `STREAM_DGRAMS` | `Stream` | `Datagrams` |
| `ANY_STREAM` | `Any` | `Stream` |
| `ANY_DGRAM` | `Any` | `Datagram` |
| `STREAM_ANY` | `Stream` | `Any` |
| `DGRAM_ANY` | `Datagram` | `Any` |

## Любой мир

| Константа | Принимает | Отдаёт |
|---|---|---|
| `SOURCE_ANY` | `Nothing` | `Any` |
| `WRAP_ANY` | `Any` | `Any` |
| `TERMINAL_ANY` | `Any` | `Done` |

`Port::Any` определяется во время работы. Единственный способ сменить мир
(поток или датаграммы) по цепочке — слой-мост.
