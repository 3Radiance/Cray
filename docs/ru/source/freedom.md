# `freedom`

Outbound-источник для обоих миров: делегирует обычному `tcp`, если мир — поток, и
`udp`, если мир — датаграммы. Это «freedom/direct»-источник для цепочек, которым
нужно работать с любым транспортом без двух отдельных source-слоёв.

- **Порты:** `SOURCE_ANY` (`Nothing → Any`)
- **Сторона:** только outbound; сборка в inbound падает с `freedom: layer is outbound-only (inbound is not supported)`.

## Конфиг

`freedom` собирает встроенные слои `tcp` и `udp` из одной таблицы параметров,
поэтому принимает outbound-поля обоих (см. документацию `tcp` и `udp`):

| Поле | Обязательность | Что значит |
|---|---|---|
| `addr` | нет | Фиксированная цель `host:port`. Без него слой берёт цель из `ConnectRequest` в `Cx`; с ним дозванивается напрямую (домены резолвятся через внутренний DNS, если есть resolver-слой). |
| `protect` | нет | Только outbound: вывести сырой сокет из-под туннеля через `SO_MARK` до connect. |
| `mode` | с `protect` | `Create` (протектор создаётся и регистрируется здесь; нужен `mark`) или `Fd` (протектор приходит снаружи, например с Android). |
| `mark` | с `mode = "Create"` | Значение fwmark для `SO_MARK`. |

## Пример

```toml
[[chains.outbound.layers]]
type = "freedom"
# addr = "example.com:443"   # фиксированная TCP/UDP-цель; убери, чтобы брать ConnectRequest
# protect = true
# mode = "Create"
# mark = 1234
```

## Заметки

- Мир читается из `World` в `Cx` при каждом `call()`: `World::Stream` запускает
  встроенный `tcp`, `World::Datagram` — встроенный `udp`. Без `World` вызов падает
  с `freedom: World is missing from Cx (put World::Stream or World::Datagram)`.
- Стримовые терминалы (например, `pipe`/`uuid`) кладут `World::Stream` перед
  дозвоном; для датаграмм `World::Datagram` должен положить вызывающий.
- `requires()` пробрасывает требования встроенных слоёв и всегда добавляет
  `key::<World>()`: с фиксированным `addr` нужен только `World`; без `addr` ещё и
  `ConnectRequest`.
- Оба встроенных слоя собираются в `build()`, поэтому ошибки конфига любого из
  транспортов видны на старте. Сами сокеты `freedom` не создаёт до `call()`.
