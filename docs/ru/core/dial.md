# `dial.rs`: outbound-соединения

Терминал или стадия получает `Dialer` из `Cx`:

```rust
let dialer = cx.get::<Dialer>().ok_or_else(|| anyhow!("no Dialer"))?;
let remote = dialer.dial_to(cx).await?.stream()?;
```

`dial_to` возвращает `Input`: поток или датаграммный эндпоинт — то, что отдаёт
outbound-цепочка.

| Вариант | `dial_to` |
|---|---|
| `Chain` | лениво прогоняет outbound-слои, см. [lazyconn.md](lazyconn.md) |
| `Stage` | запускает потоковую стадию в отдельной задаче с `cx.fork()` и возвращает другой конец duplex на 32 KiB |
| `DgramStage` | запускает датаграммную стадию с `DatagramDuplex` на 64 пакета |
| `Once` | один раз возвращает готовый поток; второй вызов падает |
| `DgramOnce` | один раз возвращает готовый датаграммный эндпоинт; второй вызов падает |
