# `udp`

UDP-источник/слушатель: один виртуальный **датаграммный** сокет вместо стрима. Outbound дозванивается до фиксированного пира (или до цели из `ConnectRequest`); inbound биндит адрес и принимает виртуальные датаграммные сессии по адресу пира.

- **Порты:** outbound `SOURCE_DGRAM` (`Nothing → Datagram`), inbound `LISTENER_DGRAM` (`Nothing → Datagrams`)
- **Сторона:** обе.

## Конфиг

| Поле | Обязательность | Что значит |
|---|---|---|
| `addr` | inbound: да; outbound: нет | `host:port`. Inbound — только IP-литерал. Outbound без `addr` берёт цель из `ConnectRequest` в `Cx`; фиксированный outbound-адрес резолвится через внутренний DNS, как у `tcp`. |
| `gc_inerval_secs` | inbound: да | Период GC-прохода простаивающих сессий; секунды (целое или float) либо `{ secs = N, nanos = N }`. (Пишется ровно так — `inerval`, без второй `t`.) |
| `idle_timeout_secs` | inbound: да | Сессии с простоем дольше этого сносятся GC; секунды (целое или float) либо `{ secs = N, nanos = N }`. |
| `max_sessions` | inbound: да | Потолок одновременных виртуальных сессий; новички сверх лимита сразу отбрасываются (drop-newcomer). Для локального DNS за `forwarder` браузер открывает много параллельных запросов/сессий — маленький лимит вроде 16 дропает новичков, и клиенты ждут/ретраят; ставьте с запасом, например 256–1024. |
| `protect` | нет | Только outbound, та же механика `SO_MARK`, что у `tcp`. |
| `mode` / `mark` | с `protect` | `Create` (нужен `mark`) или `Fd` (внешний протектор, например с Android). |

## Пример

```toml
[[chains.inbound.layers]]
type = "udp"
addr = "127.0.0.1:10053"
gc_inerval_secs = 1
idle_timeout_secs = 30
max_sessions = 1024

[[chains.outbound.layers]]
type = "udp"
addr = "8.8.8.8:53"
```

## Заметки

- Inbound без любого из `addr` / `gc_inerval_secs` / `idle_timeout_secs` / `max_sessions` не соберётся.
- Каждая пара `(peer_addr, peer_port)` — отдельная виртуальная сессия, поэтому браузер с параллельными DNS-запросами легко упирается в маленький `max_sessions`; отброшенные новички не ставятся в очередь, и клиенты уходят в ретраи/таймауты.
- `protect` inbound — ошибка сборки.
- Поверх этого слоя как датаграммного источника/слушателя стоит `forwarder` внутреннего DNS — см. [dns.md](../core/dns.md).
