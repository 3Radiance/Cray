# `resolver` layer

INIT-слой, инициализирующий глобальную DNS-карту/моды и спавнящий цикл резолвера — **единственного DoH-клиента** в процессе. Держит один outbound-бранч (tcp → tls → http2 unary) и наполняет общую `DashMap<DNSReq, DNSRes>`, которую читают `forwarder` и остальные слои. Полная механика (моды, карта, ретраи, TTL): см. [dns.md](../dns.md).

- **Порты:** `INIT` (`Nothing → Nothing`)
- **Сторона:** только inbound; сборка в outbound падает.

## Конфиг

| Поле | Обязательность | Что значит |
|---|---|---|
| `domain_mode` | да | Какие семейства адресов отдаются: `OnlyIpv4` (A-записи), `OnlyIpv6` (AAAA-записи), `DualStack` (обычные лукапы спрашивают A+AAAA и предпочитают A, затем AAAA; с запросом ECH перехватывают HTTPS-записи). |
| `resolver_mode` | да | Политика при сбоях: `Strict` (без фолбэка — неудачный резолв это ошибка) или `Chilled` (фолбэк в системный резолвер). См. [dns.md](../dns.md) «Моды». |
| `interval` | да | Период тика в секундах; обязан быть `> 0`. |
| `request_timeout` | нет (по умолчанию `5`) | Таймаут одного DoH-запроса, секунд. |
| `branch` | да | Тег outbound-**бранч**-цепочки для DoH. Обязан быть outbound-бранчем; дозваниваться по IP-литералу (резолв dns.google через сам резолвер зациклится). |
| `domains` | нет | Необязательные статичные записи `{ domain = "local.example.", ip = "192.0.2.55" }` — отдаются вечно и никогда не переспрашиваются. |

## Пример

```toml
[[chains.inbound.layers]]
type = "resolver"
domain_mode = "DualStack"
resolver_mode = "Strict"
interval = 1
request_timeout = 2
branch = "doh"
domains = [
  { domain = "local.example.", ip = "192.0.2.55" },
]
```

## Заметки

- Моды и карта — общепроцессные синглтоны, инициализируются один раз в `build()` этого слоя; сами слои их не инициализируют.
- Outbound-бранч обязан быть бранчем (без протоколов внутри): tcp → tls → http2 `unary`. См. цепочку `doh` в `conf/examples/client/02-resolver-branch.toml`.
