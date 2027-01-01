# `tcp`

TCP-источник/слушатель: обычный сокет внизу (outbound) или входная дверь (inbound) цепочки.

- **Порты:** outbound `SOURCE` (`Nothing → Stream`), inbound `LISTENER` (`Nothing → Streams`)
- **Сторона:** обе. Inbound `addr` обязателен и должен быть IP-литералом; outbound `addr` необязателен.

## Конфиг

| Поле | Обязательность | Что значит |
|---|---|---|
| `addr` | inbound: да; outbound: нет | `host:port`. Outbound без `addr` дозванивается до цели из `ConnectRequest` в `Cx` (прямое соединение в духе freedom/direct). Фиксированный outbound-адрес при наличии слоя `resolver` резолвится через внутренний DNS (`register_domain`/`lookup_host`), с фолбэками на IP-литерал и системный резолвер. |
| `protect` | нет | Только outbound: вывести сырой сокет из-под туннеля через `SO_MARK` до connect. |
| `mode` | с `protect` | `Create` (протектор создаётся и регистрируется здесь, нужен `mark`) или `Fd` (протектор приходит снаружи, например с Android). |
| `mark` | с `mode = "Create"` | Значение fwmark для `SO_MARK`. |

## Пример

```toml
[[chains.inbound.layers]]
type = "tcp"
addr = "127.0.0.1:10810"

[[chains.outbound.layers]]
type = "tcp"          # без addr: дозвон до цели из ConnectRequest
# addr = "example.com:443"   # вместо этого фиксированная цель (через внутренний DNS)
```

## Заметки

- `protect` во входящем конфиге — ошибка сборки.
- DoH-бранч внутреннего DNS обязан использовать IP-литерал (например `8.8.8.8:443`): резолв его собственного хоста через резолвер зациклится. См. [dns.md](../core/dns.md).
