# Внутренний DNS: резолвер, форвардер, лукап

Имена в Cray резолвятся своим-слоем DNS, а не системным резолвером. Один компонент ходит во внешний DNS (в примерах ниже — через HTTP/2 DoH в режиме unary, который сам отдаёт `Datagram`-эндпоинт), остальные только читают общую карту, которую он наполняет.

## Кто что делает

| Часть | Роль |
|---|---|
| Слой `resolver` (`Ports::INIT`) | **Единственный клиент апстримного DNS**. При сборке инициализирует глобальную карту/моды и спавнит цикл резолвера, который держит один датаграммный эндпоинт через outbound-бранч, указанный в `branch` (send/recv; для DoH бранч начинается с unary HTTP/2, который отдаёт датаграммный эндпоинт), и наполняет карту. |
| Слой `forwarder` (`Ports::TERMINAL_DGRAM`) | Отдаёт DNS-клиентам ответы из карты. Сам в апстрим не ходит: на миссе регистрирует имя как pending и ждёт, пока резолвер заполнит и разбудит. |
| `lookup_host()` / `register_domain()` (`layers/src/dns/mod.rs`) | Публичный API для остальных слоёв (`tcp`, `udp`, …), которым нужен IP назначения (и опционально ECH), без разговора на языке wire-формата DNS. |
| Глобальная карта + моды (`layers/src/dns/maps.rs`) | `BoundedDashMap<DNSReq, DNSRes>` плюс два синглтона мод. Инициализируются один раз в `build()` слоя `resolver`; ёмкость задаёт `max_record`. |

Что происходит при первом запросе имени:

```
запрос клиента ──▶ forwarder ──мисс──▶ map[req] = NonResolved { wakers }
                    ▲                      │ цикл резолвера подбирает
                    │                      ▼
                    └── будит ◀── map[req] = Resolved ── DoH-бранч (http2 unary→tls→tcp)
```

Одинаковые одновременные вопросы схлопываются: все регистрируют вакеры на одной записи `NonResolved`, и один апстримный запрос заполняет слот для всех (single-flight).

## Типы карты

`DNSReq` — ключ карты: тип вопроса плюс домен (форма FQDN):

```rust
enum DNSReq {
    A     { domain: String },
    AAAA  { domain: String },
    HTTPS { domain: String },
}

enum DNSRes {
    NonResolved { waker: Vec<Waker>, since: Instant }, // pending; резолвер заполнит и разбудит
    Resolved { ip, expires_at },           // ответ A/AAAA
    ResolvedHTTPS { ip4, ip6, ech, expires_at },
    ConstResolved { ip },                  // статичная конфиг-запись, не протухает, не перезапрашивается
    Incorrect { since: Instant },          // NXDOMAIN / непригодный ответ; GC удаляет по unresolved_ttl
}
```

## Моды

Обе моды — общепроцессные синглтоны, ставятся один раз конфигом слоя `resolver` (повторная инициализация — ошибка сборки):

- **`domain_mode`** — какие семейства адресов отдаёт движок: `OnlyIpv4` (A-записи, IPv4-хинты), `OnlyIpv6` (AAAA, IPv6-хинты), `DualStack` (обычные лукапы спрашивают **A и AAAA** и предпочитают A, затем AAAA; с запросом ECH — HTTPS-записи, предпочтение IPv4-хинта, IPv6 как фолбэк). Она решает, какой `DNSReq` строит обычный лукап по домену (`choice_record` для одно-записных мод и **ech=true**, пара A+AAAA — иначе), и фильтрует ответы (`check_domain_ip`).
- **`resolver_mode`** — политика при неудаче: `Strict` (без фолбэка: неудавшийся резолв — ошибка) или `Chilled` (при неудаче — фолбэк в системный резолвер через tokio-`lookup_host`, берётся первый же ответ).

## Слой `resolver`

INIT-слой, только inbound. Типовое место — первым слоем inbound-стороны `main`, рядом с `dispatch`: срабатывает один раз на старте, спавнит цикл резолвера в фоне и пробрасывает вход дальше.

```toml
[[chains.inbound.layers]]
type = "resolver"
domain_mode = "DualStack"      # OnlyIpv4 | OnlyIpv6 | DualStack
resolver_mode = "Strict"       # Strict | Chilled
interval = 1                   # секунды или { secs, nanos }, > 0 (обязательно)
request_timeout = 2            # секунды или { secs, nanos }, дефолт 5
gc_interval = 1                # период GC, дефолт 30с
unresolved_ttl = 2             # TTL для NonResolved/Incorrect, дефолт 2с
max_record = 1000              # ёмкость bounded-карты, дефолт 1000
branch = "doh"                 # тег outbound-бранча ниже
# все поля длительности также принимают float или { secs = N, nanos = N }

# Опциональные статичные записи — отдаются вечно и никогда не перезапрашиваются:
# domains = [
#   { domain = "local.example.", ip = "192.0.2.55" },
# ]
```

Сам резолвер транспортно-независим: он общается с `branch` через датаграммный
эндпоинт (`send`/`recv`), а не через стрим. Для DoH бранч — это обычный
outbound-конвейер, записанный сверху вниз: `http2 unary → tls → tcp`. Unary
HTTP/2 сам отдаёт `Datagram`-эндпоинт (`STREAM_DGRAM`): одно сообщение = один
POST на запрос, один ответ = одно сообщение, читаются по порядку:

```toml
[[chains]]
name = "doh"
tag = "doh"

[[chains.outbound.layers]]
type = "http2"
host = "dns.google"
path = "/dns-query"
method = "POST"
mode = "unary"
config = "./conf/fingerprint/chrome/v153/http2.toml"
headers = "./conf/dns-headers.toml"   # application/dns-message

[[chains.outbound.layers]]
type = "tls"
sni = "dns.google"
config = "./conf/fingerprint/chrome/v153/tls.toml"
http2 = "./conf/fingerprint/chrome/v153/http2.toml"

[[chains.outbound.layers]]
type = "tcp"
addr = "8.8.8.8:443"           # IP-литерал намеренно (см. ниже)
```

> DoH-бранч обязан использовать **IP-литерал**, а не домен: резолв `dns.google` пойдёт через этот же резолвер — самодедлок. SNI/Host при этом несут настоящее имя, сертификат валидируется.

или можно запинить собственный хост резолвера как const-домен: `register_domain` при `DualStack` без ECH регистрирует обе записи A и AAAA и возвращает A — ровно тот запрос, который хранит tcp, так что const-запись A (IPv4-пин) удовлетворяет его без апстрима (const-запись перезаписывает pending-слот, зарегистрированный tcp при сборке). IPv6-пин ляжет под AAAA — и он тоже покрыт: `lookup_host` применяет DualStack-обработку ко всем формам входа (строка или `DNSReq`), предпочитая A и фолбэчась на AAAA, так что сохранённый у tcp `Req(A)` всё равно дойдёт до const-записи AAAA, когда A нет.

```toml
[[chains.inbound.layers]]
type = "resolver"
domain_mode = "DualStack"
resolver_mode = "Strict"
interval = 1
request_timeout = 2
gc_interval = 1
unresolved_ttl = 2
max_record = 1000
branch = "doh"
domains = [
  { domain = "dns.google", ip = "8.8.8.8" },
]
```
```toml
[[chains]]
name = "doh"
tag = "doh"

[[chains.outbound.layers]]
type = "http2"
host = "dns.google"
path = "/dns-query"
method = "POST"
mode = "unary"
config = "./conf/fingerprint/chrome/v153/http2.toml"
headers = "./conf/dns-headers.toml"   # application/dns-message

[[chains.outbound.layers]]
type = "tls"
sni = "dns.google"
config = "./conf/fingerprint/chrome/v153/tls.toml"
http2 = "./conf/fingerprint/chrome/v153/http2.toml"

[[chains.outbound.layers]]
type = "tcp"
addr = "dns.google:443"           
```


Поведение цикла резолвера (`start_resolver`):

- раз в `interval` опрашиваются только записи `NonResolved`; `Resolved`, `ResolvedHTTPS`, `ConstResolved` и `Incorrect` цикл резолвера в апстрим не шлёт;
- отдельная GC-таска раз в `gc_interval` удаляет `Incorrect` и `NonResolved` старше `unresolved_ttl` (будя ожидающие waker'ы), а также `Resolved`/`ResolvedHTTPS` с истёкшим `expires_at`; `ConstResolved` не трогает. После удаления следующий лукап регистрирует свежий `NonResolved`, и резолвер снова идёт в апстрим; записи живут в `BoundedDashMap` с лимитом `max_record`;
- подключение к апстриму ленивое, держит один датаграммный эндпоинт
  (`send`/`recv`) и реконнектится на следующем тике после любой
  транспортной/парсинг-ошибки (ничто в цикле не паникует — мёртвый цикл
  молча перестал бы наполнять карту);
- таймаут на обмен — `request_timeout`; битый домен паркуется в `Incorrect` и не повторяется вечно;
- ответы: `NXDomain` → `Incorrect` (терминально), остальные коды ошибок (SERVFAIL и т.п.) → остаётся `NonResolved`, повторит следующим тиком, `NoError` без пригодной записи → `Incorrect`; id ответа сверяется с запросом.

## Слой `forwarder`

Терминальный датаграммный слой, отвечает одной DNS-датаграммой из карты. Своего апстримного сокета не держит. Ставится в конец датаграммной ноги, например за `udp`-листенером (`127.0.0.1:10000` → forwarder), запущенной через `dispatch`, или за датаграммным входом TUN.

пример тюн:
```toml
[[chains]]
name = "main"

[[chains.inbound.layers]]
type = "resolver"
domain_mode = "DualStack"     
resolver_mode = "Strict"      
interval = 1                   
request_timeout = 2            
branch = "doh"                 
domains = [
  { domain = "dns.google", ip = "8.8.8.8" },
]

[[chains.inbound.layers]]
type = "dispatch"
tags = ["dns-worker"]

# ... остальная main-цепочка (inbound: listener + terminal, outbound: dial)


[[chains]]
name = "doh"
tag = "doh"

[[chains.outbound.layers]]
type = "http2"
host = "dns.google"
path = "/dns-query"
method = "POST"
mode = "unary"
config = "./conf/fingerprint/chrome/v153/http2.toml"
headers = "./conf/dns-headers.toml"

[[chains.outbound.layers]]
type = "tls"
sni = "dns.google"
config = "./conf/fingerprint/chrome/v153/tls.toml"
http2 = "./conf/fingerprint/chrome/v153/http2.toml"

[[chains.outbound.layers]]
type = "tcp"
addr = "dns.google:443"
protect = true
mode = "Create"
mark = 15

[[chains]]
name = "dns"
tag = "dns-worker"

[[chains.inbound.layers]]
type = "udp"
addr = "127.0.0.1:53"   # или адрес DNS в подсети TUN, например "10.0.0.1:53"
gc_inerval_secs = 1
idle_timeout_secs = 30
max_sessions = 1024

[[chains.inbound.layers]]
type = "forwarder"
```

На каждый запрос:

1. парсит вопрос из wire-формата (hickory-proto `Message`);
2. сводит вопрос к `DNSReq` с учётом `domain_mode` — AAAA при `OnlyIpv4`, A при `OnlyIpv6` и любой тип кроме A/AAAA/HTTPS получают сразу NXDOMAIN;
3. слот есть и пригоден → строит ответ из него (A/AAAA записи или HTTPS, собранная из хинтов + ECH, хинты отфильтрованы модой; TTL — оставшееся время жизни, протухшие записи отдаются stale, пока резолвер обновляет их в фоне);
4. слота нет / `NonResolved` → регистрирует pending, ждёт футуру, которую будит резолвер (таймаут 5 с); таймаут или `Incorrect` → NXDOMAIN.

## Использование из других слоёв

```rust
use cray_layers::dns::{lookup_host, register_domain};

// Резолв (при первом использовании сам регистрирует pending-запись
// и ждёт цикл резолвера, если запись ещё не готова):
let (ip, ech) = lookup_host("example.com:443", false).await?;
// `addr` может быть String, &str или готовым DNSReq (LookupTarget).
// С ech = true результат обязан нести ECH-конфиг, иначе ошибка.

// Предварительно зарегистрировать интерес к имени без синхронного резолва:
let req = register_domain("example.com.", false)?;
```

- `lookup_host` принимает `String`, `&str` и `DNSReq` (через `LookupTarget`). Строковый вход может нести суффикс `:port` (срезается через `strip_host_port`, который заодно и порт возвращает), IP-литералы шорт-катятся без касания карты.
- `register_domain` отвергает IP-литералы (резолвить там нечего), идемпотентна (повторная регистрация существующего ключа возвращает его и запись не затирает) и при `DualStack` без ECH регистрирует **обе** записи A и AAAA, возвращая A-запрос.
- С `ech = true` лукап удовлетворяет только HTTPS-запись с ECH-конфигом; без него вызов ошибается.
- При `DualStack` без ECH лукап регистрирует обе записи A и AAAA, ждёт, пока оба слота станут терминальными (resolved или `Incorrect`), и предпочитает A перед AAAA; уже готовый HTTPS-слот тоже учитывается как быстрый путь. Обработка мод едина для всех форм входа: `DNSReq`-вход при DualStack без ECH идёт тем же путём A+AAAA с приоритетом A — берётся только домен, запрошенный тип записи на этом пути не чтится. (С `ech = true` используется HTTPS-запись как дана.)
- При неудаче резолва решает мода: `Strict` ошибается, `Chilled` уходит в системный резолвер и берёт его первый ответ. Тот же системный фолбэк срабатывает, если мода — `Chilled`, а domain_mode/карты нет, и если мода не выставлена вообще (в цепочке нет слоя `resolver`): лукап деградирует в системный. Только инициализированная `Strict` с недостающими частями — ошибка.

Слои, которые дозваниваются (`tcp`, `udp`), резолвят через `lookup_host` и свой фиксированный `addr`, и цель из `ConnectRequest`, — одна конфигурация резолвера обслуживает весь движок.
