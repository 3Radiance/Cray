# `unix`

Unix-сокет источник/слушатель — локальный собрат `tcp` для общения с процессом на той же машине вместо сетевого порта.

- **Порты:** outbound `SOURCE` (`Nothing → Stream`), inbound `LISTENER` (`Nothing → Streams`)
- **Сторона:** обе. `addr` всегда обязателен: режима прямого дозвона нет, путь сокета и есть назначение.

## Конфиг

| Поле | Обязательность | Что значит |
|---|---|---|
| `addr` | да | Путь Unix-сокета: inbound слушает его, outbound подключается к нему. |

## Пример

```toml
[[chains.inbound.layers]]
type = "unix"
addr = "/tmp/cray.sock"

[[chains.outbound.layers]]
type = "unix"
addr = "/run/app.sock"
```
