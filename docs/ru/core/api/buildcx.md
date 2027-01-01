# `BuildCx` и типы времени сборки

Фабрики получают `BuildCx` и возвращают собранный слой:

```rust
fn build(params: &toml::Table, bcx: &BuildCx) -> Result<Box<dyn Layer>>
```

## `BuildCx`

| Поле | Значение |
|---|---|
| `side` | `Inbound` или `Outbound` |
| `chains` | цепочки с тегами из конфига |
| `reg` | реестр слоёв |
| `input` | что даёт слой снизу (`Port`: `Stream`, `Datagram`, `Any`, `Nothing`) |

| Метод | Что собирает |
|---|---|
| `built(tag)` | цепочку с тегом любого вида |
| `built_leg(tag)` | только leg |
| `built_branch(tag)` | только branch |
| `built_layer(name, params)` | один слой по имени |

Теги хранятся в нижнем регистре, и эти методы их не приводят — передавай
`tag.to_lowercase()`. Если слой держит под-движок, пробрасывай его `requires()`
и `provided()` из своих `requires()` и `provides()`.

## Мелкие общие типы

* `Side`: `Inbound` или `Outbound`; фабрики по нему отклоняют неподходящую сторону.
* `World`: `Stream` или `Datagram`; кладётся в `Cx`, когда мир не определяется
  по портам, см. [../lazyconn.md](../lazyconn.md).
* `ConnectRequest { addr: String, port: u16 }`: цель соединения.
