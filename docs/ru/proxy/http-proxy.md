# `http-proxy`

Прокси-слой HTTP CONNECT, обе стороны прокси-рукопожатия:

- **Inbound:** принимает HTTP CONNECT от браузера/клиента, достаёт адрес назначения и кладёт его в `Cx` как `ConnectRequest` для протокола ниже.
- **Outbound:** шлёт CONNECT на фиксированный прокси-`addr` сквозь предыдущий стрим, чейнинг через этот прокси.

- **Порты:** `WRAP` (`Stream → Stream`)
- **Сторона:** обе. Outbound `addr` обязателен; inbound не нужен.

## Конфиг

| Поле | Обязательность | Что значит |
|---|---|---|
| `addr` | outbound: да; inbound: нет | Фиксированный адрес прокси (`host:port`) для outbound-чейнинга. |

## Пример

```toml
[[chains.inbound.layers]]
type = "tcp"
addr = "127.0.0.1:10810"

[[chains.inbound.layers]]
type = "http-proxy"

[[chains.outbound.layers]]
type = "tcp"
addr = "127.0.0.1:10811"
```

## Заметки

- Inbound распарсенная цель — то, что читают из `Cx` нижестоящие протокольные слои (например outbound `uuid`), чтобы адресовать свой фрейминг; сам `http-proxy` не дозванивается.
- Ранняя регистрация домена цели (`register_domain`) прогревает кэш внутреннего DNS до дозвона; см. [dns.md](../dns.md).
