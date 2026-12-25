# Написание слоёв

Слои — строительные блоки Cray. Каждый слой делает одно дело: принимает
соединение, трансформирует поток или реализует протокол. Слои компонуемы —
движок собирает их в цепочку по вашей конфигурации и валидирует её при старте
программы.

На этой странице: контракт слоя, полный разбор маленького слоя, Ports, `Cx`,
таймауты, логирование и тестирование. Низкоуровневые детали обёрток на
`AsyncRead`/`AsyncWrite` — в [stream-wrappers.md](stream-wrappers.md).

[Read in English ->](../../eng/api/writing-layers.md)

> **Стабильность:** API движка ещё не заморожен. Эта страница
> описывает нынешний контракт — истина в коде и тестах, и они могут
> уходить вперёд этой страницы; пока API устаканивается, ждите
> изменений сигнатур и правил валидации.

## Контракт слоя

Каждый слой реализует трейт `Layer` из `core/src/api.rs`:

| Метод | Назначение | По умолчанию |
|-------|-----------|--------------|
| `ports()` | Что слой принимает и отдаёт; по нему движок проверяет порядок цепочки | обязательный |
| `requires()` | Ключи `Cx`, которые слою нужны от предыдущих слоёв | пусто |
| `provides()` | Ключи `Cx`, которые слой кладёт для других слоёв | пусто |
| `default_timeout()` | Таймаут для `call()`, если конфиг молчит | `None` |
| `call()` | Основная логика: принять `Input`, вернуть `Output` | обязательный |

`Input` — один из вариантов: `Input::None` (пока ничего — так получает
слой-источник), `Input::Stream(BoxedStream)` или
`Input::Datagram(BoxedDatagram)` (один датаграммный пакет; `input.stream()?` /
`input.datagram()?` распаковывают подходящий вариант и внятно падают при
несоответствии). `Output` зеркалит это: `Stream` / `Datagram` (один элемент
следующему слою), `Streams` / `Datagrams` (акцептор соединений — каждое
принятое соединение/датаграммная сессия запускает новый проход оставшейся
цепочки), `Done` (терминальный слой закончил), `Consumed` или `Skip(Input)`
(передать полученный вход следующему слою без изменений — используется
`INIT`-слоями, см. ниже; движок, dialer и бранч `apply()` пробрасывают его
как есть).

С точки зрения движка сессии без состояния: слой, которому нужно общее
состояние (таблицы сессий, счётчики), владеет им внутри себя.

## Анатомия слоя

Каждый слой состоит из **трёх частей**:

| Часть | Назначение |
|-------|------------|
| **Структура конфигурации** | Десериализует параметры TOML из файла конфигурации |
| **Структура слоя** | Хранит состояние выполнения; реализует трейт `Layer` |
| **Функция `build()`** | Фабрика, которая парсит конфигурацию и создаёт слой |

Настоящие слои живут в `layers/src`, сгруппированы по типу:
`transport/`, `proxy/`, `protocol/`, `wrappers/`, плюс `tcp.rs`, `unix.rs`,
`udp.rs`, `tun.rs`, `dispatch.rs`, `router.rs` в корне крейта.

## Пошаговый разбор: слой `fragment`

Разберём настоящий небольшой слой, `fragment` из
[`layers/src/wrappers/fragment.rs`](../../../layers/src/wrappers/fragment.rs).
Он принимает поток и режет каждую запись на более мелкие части.

### 1. Определите структуру конфигурации

```rust
use serde::Deserialize;

use crate::deserialize_from_str;

#[derive(Debug, Deserialize, Clone)]
pub struct FragStage {
    pub bytes: Option<u64>,          // верхняя граница стадии в суммарно записанных байтах
    #[serde(deserialize_with = "deserialize_from_str")]
    pub size: FragSize,              // парсится из TOML-строки вида "600-1000"
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FragmentCfg {
    stages: Option<Vec<FragStage>>,
}
```

Структура конфигурации напрямую соответствует TOML-таблице слоя:

```toml
[[chains]]
name = "main"

[[chains.outbound.layers]]
type = "fragment"
stages = [
    { bytes = 2000, size = "1-1" },
    { size = "600-1000" },
]
```

Замечания:

- `#[serde(deny_unknown_fields)]` отвергает неизвестные поля — опечатка
  падает с внятной ошибкой, а не игнорируется тихо.
- `deserialize_from_str` — хелпер в `layers/src/lib.rs`: прогоняет строковое
  значение (здесь `"1-1"`) через `FromStr` типа и отдавает ошибку как ошибку
  конфигурации.
- `params.clone().try_into()?` в `build()` — так фабрика превращает
  TOML-таблицу в структуру: благодаря `deny_unknown_fields` таблица обязана
  совпасть строго.

### 2. Определите структуру слоя

```rust
pub struct Fragment {
    stages: Vec<FragStage>,
}
```

Поля `Side` здесь нет — `fragment` работает одинаково inbound и outbound.
Когда оно нужно, смотрите [Поведение по сторонам](#поведение-по-сторонам)
ниже.

### 3. Реализуйте трейт `Layer`

```rust
use anyhow::Result;
use cray_core::{BoxFuture, BoxedStream, Cx, Input, Layer, Output, Ports};

impl Layer for Fragment {
    fn ports(&self) -> Ports {
        Ports::WRAP // принимает один поток, отдаёт один
    }

    fn call<'a>(&'a self, input: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let stream: BoxedStream = input.stream()?;
            Ok(Output::Stream(Box::pin(FragmentStream::new(
                stream,
                self.stages.clone(),
            ))))
        })
    }
}
```

`input.stream()?` распаковывает `Input::Stream` и падает с ясной ошибкой,
если цепочка дала слою не поток. У `requires()`, `provides()` и
`default_timeout()` есть реализации по умолчанию, поэтому слой, которому
ничего не нужно, может их не писать.

### 4. Напишите функцию `build()`

```rust
use anyhow::{Result, bail};
use cray_core::{BuildCx, Layer};

pub fn build(params: &toml::Table, _bcx: &BuildCx) -> Result<Box<dyn Layer>> {
    let cfg: FragmentCfg = params.clone().try_into()?;
    let stages = cfg
        .stages
        .ok_or_else(|| anyhow::anyhow!("stages is required"))?;
    if stages.is_empty() {
        bail!("stages must not be empty");
    }
    Ok(Box::new(Fragment { stages }))
}
```

Всё, что можно отвергнуть без запуска — неизвестные поля, отсутствие
обязательных, невалидные размеры, — должно жить здесь, а не в `call()`.
Движок собирает цепочки на старте и падает сразу, поэтому плохая конфигурация
до `call()` не доходит.

### 5. Зарегистрируйте слой

Имена слоёв — ключи в `Registry`. Каждый модуль слоя регистрирует себя сам
через макрос `submit_layer!` (на базе `inventory`), а
[`layers/src/lib.rs`](../../../layers/src/lib.rs) их собирает:

```rust
use crate::submit_layer;

submit_layer!("fragment", build);
```

```rust
inventory::collect!(LayerEntry);

pub fn register_all(r: &mut Registry) {
    for entry in inventory::iter::<LayerEntry> {
        r.add(entry.name, entry.factory);
    }
}
```

Создайте файл модуля (например, `layers/src/wrappers/fragment.rs`),
добавьте `pub mod fragment;` в родительский `mod.rs` и положите одну строку
`submit_layer!(...)` в начало модуля. Бинарник в `cray/src/main.rs` вызывает
`cray_layers::register()`, так что больше ничего не нужно. Повторная
регистрация имени паникует на старте, поэтому держите имена
уникальными.

Имя в `submit_layer!("...")` — это значение `type = "..."` в TOML. Имена
слоёв — строчные, через дефис.

## Понимание `Ports`

`ports()` сообщает движку, что делает ваш слой. Значение `Ports` — пара
`(takes, gives)` из
`Port::{Nothing, Stream, Streams, Datagram, Datagrams, Done, Any}`. Есть два
мира элементов — стримы и датаграммы — с одинаковыми ролями, зеркально
(`суффикс _DGRAM`), плюс кросс-мировые одиночные мосты (`DGRAM_STREAM`,
`STREAM_DGRAM`, ...). Выберите правильную константу:

| Константа | Принимает | Отдаёт | Случай использования |
|-----------|-----------|--------|----------------------|
| `Ports::SOURCE` | `Nothing` | `Stream` | Создаёт одно соединение: исходящий дозвон по сокету или входящий источник, отдающий один стрим вместо приёма множества |
| `Ports::LISTENER` | `Nothing` | `Streams` | Постоянно принимает входящие соединения (inbound-прослушивание) |
| `Ports::WRAP` | `Stream` | `Stream` | Превращает один поток в другой |
| `Ports::ACCEPT` | `Stream` | `Streams` | Мультиплексирование: принимает запросы на потоке и отдаёт каждый отдельным стримом |
| `Ports::TERMINAL` | `Stream` | `Done` | Обработчик протокола — потребляет поток |
| `Ports::INIT` | `Nothing` | `Nothing` | Только настройка: не принимает и не отдаёт стрим — выполняется раз на соединение (например, чтобы положить значения в `Cx`), затем пробрасывает вход дальше через `Output::Skip` |
| `Ports::SOURCE_DGRAM` / `LISTENER_DGRAM` | `Nothing` | `Datagram` / `Datagrams` | Датаграммный источник / слушатель (`udp`) |
| `Ports::WRAP_DGRAM` / `ACCEPT_DGRAM` / `TERMINAL_DGRAM` | `Datagram` | `Datagram` / `Datagrams` / `Done` | Датаграммное преобразование / мультиплексирование / протокол (встроенные слои пока не используют) |
| мосты (`DGRAM_STREAM`, `STREAM_DGRAM`, `DGRAM_STREAMS`, `STREAM_DGRAMS`) | один одиночный элемент другого мира | один одиночный элемент (или акцептор) | Кросс-мировые одиночные стыки — валидатор связей принимает `Stream -> Datagram` и `Datagram -> Stream` |
| `*_ANY` (`SOURCE_ANY`, `WRAP_ANY`, `TERMINAL_ANY`, `ANY_STREAM`, `ANY_DGRAM`, ...) | `Any` | `Any` / `Done` | Любой из двух миров, выбор в рантайме: берущий `Any` принимает стрим или датаграмму (сам определяет тип входа), отдающий `Any` может отдать любой из двух, а `Any → Any` пропускает мир без изменений. Проверки при сборке идут распространением мира, а не попарно: `feeds` разрешает `Any` в обе стороны, `check_world_flow` отслеживает единственный конкретный мир, зафиксированный типизированными портами (`Any` мир не меняет, противоречия отклоняются), `check_terminal_world` применяет это на терминалах, а ноги и бранчи сохраняют итог как `world` своего engine. Dial-сегменты и бранчи по-прежнему обязаны отдавать одиночный типизированный порт, если только следующий слой не принимает `Any` (`check_gives_single`), поэтому мосты `ANY_STREAM` / `ANY_DGRAM` остаются способом сузить `Any` в dial-цепочке. `TERMINAL_ANY` — валидный терминал; канал к нему строится под тот мир, который реально течёт в предшествующий стейдж |

Настоящие слои:

- `tcp` / `unix`: `SOURCE` outbound, `LISTENER` inbound; `udp` — их датаграммный близнец (`SOURCE_DGRAM` / `LISTENER_DGRAM`); `tun` — стримовый `SOURCE` (только inbound);
- `tls`: `WRAP` — принимает поток, отдаёт (рас)шифрованный, в обе стороны;
- `http-proxy`: `WRAP` — CONNECT сквозь предыдущий стрим, в обе стороны;
- `http2` / `xhttp2`: `WRAP` outbound (один запрос → один виртуальный стрим)
  и `ACCEPT` inbound (принимает запросы, каждый подходящий отдаёт отдельным
  виртуальным стримом);
- `uuid` и `pipe`: `TERMINAL`.

Классификация цепочек и правила, проверяемые движком на старте
(`core/src/engine.rs`, `core/src/chain.rs`):

- **Full** (обе стороны): без учёта `INIT`-слоёв, первый слой на каждой
  стороне обязан принимать `Nothing`; соседи обязаны состыковываться
  (`feeds`: `Stream`/`Datagram` кормят берущий одиночный стрим/датаграмму —
  кросс-мировые одиночные стыки включительно — `Streams` → `Stream`,
  `Datagrams` → `Datagram`, любой даёт берущему `Any`, `Any` даёт любому); слои протоколов (`gives = Done`) обязаны стоять
  непрерывно в конце, ровно один становится терминалом, остальные работают
  стейджами поверх него; каждый транспортный слой outbound обязан отдавать
  одиночный `Stream`/`Datagram`, чтобы стороной можно было дозваниваться.
- **Leg** (одна сторона с протокол-суффиксом): как сторона полной цепочки, но
  может также начинаться со слоя, принимающего `Stream`/`Datagram`/`Any`,
  потому что его водит кто-то другой (inbound-нога может владеть
  listener/accept-циклом — драйвер принимает по соединениям и гоняет
  терминал).
- **Branch** (одна сторона, без протоколов): любой `gives = Done` роняет
  сборку, и каждый слой обязан отдавать одиночный `Stream`/`Datagram`
  (или `Any` сразу перед мостом, берущим `Any`) — без дающих
  `Streams`/`Datagrams`, следовательно без собственного listener/accept-цикла.
  Связи проверяются `feeds_passthrough` (только одиночные стыки, кросс-мировые
  и Any-мосты разрешены), а первый слой может принимать `Nothing`, `Stream`,
  `Datagram` или `Any`.
- `INIT`-слои прозрачны для проверки связей: они пропускаются при проверке
  первого слоя, соседних связей и последнего отдающего стрим, поэтому могут
  стоять где угодно в списке (включая начало). Их
  `requires()`/`provides()` по-прежнему участвуют в проверке `Cx`, а в
  рантайме они обязаны вернуть `Output::Skip` с полученным входом.

## Использование `requires()`, `provides()` и `Cx`

Слои общаются через общий объект `Cx` (контекст). Это отображение ключей
типов на значения: `key::<T>()` возвращает `Key` для типа `T`, `cx.put(v)`
сохраняет значение по его типу, `cx.get::<T>()` читает его обратно. Значения
обязаны быть `Send + Sync`; фиксированной схемы нет — подойдёт любой тип, а
движок на старте проверяет, что каждый `requires()` удовлетворяется каким-то
более ранним `provides()` в цепочке.

Есть и **именованное** пространство ключей — на случай, когда одному типу
нужно несколько независимых значений (например, два разных хендла в духе
`Dialer` или один тип конфига под разными именами слоёв):
`Key::named::<T>("my-name")` ключует по `(TypeId, name)`, кладётся/читается
через `cx.put_named("my-name", v)` / `cx.get_named::<T>("my-name")`.
Именованные и типизированные ключи никогда не сталкиваются, и `requires()`
проверяет их одинаково. Для штатных синглтонов (`ConnectRequest`, `Dialer`)
предпочитайте типизированные ключи; именованные — для собственных
мульти-инстансных значений.

**Пример**: слой рукопожатия создаёт ключи сессии, слой шифрования их
потребляет:

```rust
// Определите вашу общую структуру
pub struct SessionKeys {
    pub send_key: [u8; 32],
    pub recv_key: [u8; 32],
}

use anyhow::{anyhow, Result};
use cray_core::{BoxFuture, Cx, Input, Output};

// Слой-производитель — сохраняет ключи в Cx
impl Layer for Handshake {
    fn provides(&self) -> Vec<cray_core::Key> {
        vec![cray_core::key::<SessionKeys>()]
    }

    fn call<'a>(&'a self, input: Input, cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let mut stream = input.stream()?;
            let mut keys = SessionKeys { send_key: [0; 32], recv_key: [0; 32] };
            do_handshake(&mut stream, &mut keys).await?;
            cx.put(keys);  // теперь доступно последующим слоям
            Ok(Output::Stream(stream))
        })
    }
}

// Слой-потребитель — читает ключи из Cx
impl Layer for Crypto {
    fn requires(&self) -> Vec<cray_core::Key> {
        vec![cray_core::key::<SessionKeys>()]
    }

    fn call<'a>(&'a self, input: Input, cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let keys = cx
                .get::<SessionKeys>()
                .ok_or_else(|| anyhow!("нет SessionKeys в Cx"))?;
            let stream = input.stream()?;
            Ok(Output::Stream(stream)) // ... здесь обёртка использует ключи ...
        })
    }
}
```

(`do_handshake` здесь — сокращение для вашего собственного кода рукопожатия.)

### Встроенные ключи контекста

Два встроенных типа уже живут в контексте, оба описаны в `core/src/api.rs` и
`core/src/dial.rs`:

- **`ConnectRequest`** — адрес назначения для этого соединения
  (`addr: String`, `port: u16`). Реальное значение в контекст кладут слои,
  стоящие раньше по цепочке: входящий `http-proxy` разбирает HTTP CONNECT и
  кладёт туда разобранную цель, а серверный `uuid` кладёт цель,
  распарсенную из фрейминга (`cx.put(req)`), перед дозвоном. Dialer цель
  больше **не инжектит**: если outbound-слоям ниже она нужна, вызывающий
  сам кладёт её в `Cx` перед дозвоном, поэтому outbound-слои и стадии
  дозвона могут объявлять `ConnectRequest` в `requires()` только когда
  что-то раньше это предоставляет. `tcp` outbound без `addr`
  дозванивается до него. Терминальный слой может требовать его только если
  что-то раньше по его цепочке это предоставляет.
- **`Dialer`** — как создать исходящее соединение. `Dialer` в контекст
  кладёт сам движок: в начале полного прогона (включая head-слои) и
  отдельный stage-dialer промежуточным стадиям; объявлять его в
  `provides()` не нужно. `Dialer::dial_to(cx)` — обобщённый дозвон: гоняет
  вложенную outbound-цепочку и возвращает `Input` — тот мир (`Stream`
  или `Datagram`), который цепочка фактически отдала. Типизированные
  сокращения `dial_to_stream(cx)` / `dial_to_datagram(cx)` достают нужный
  мир (опираются на `Stage`/`DgramStage`/`Once`/`DgramOnce`); вызов
  dialer'а не того мира — ошибка в рантайме, а не тихое переключение.

## DNS-слои: кто что делает

У резолва имён ровно один владелец апстрима — полное описание в
[dns.md](../dns.md). Контракт для авторов слоёв:

- **Слой `resolver`** (INIT, только inbound) инициализирует глобальную карту и моды и спавнит цикл резолвера — единственного DoH-клиента. Он держит один outbound-бранч (`branch = "..."`, tcp → tls → http2 unary) и наполняет `DashMap<DNSReq, DNSRes>` в `layers/src/dns/maps.rs`.
- **Слой `forwarder`** (терминальная датаграмма) только *отдаёт* из карты: парсит запрос клиента, отвечает из слота, если он есть, а на миссе регистрирует `NonResolved` и ждёт, пока резолвер заполнит и разбудит (NXDOMAIN по таймауту/`Incorrect`). Сам он никуда не дозванивается.
- **Ваш слой дозванивается** — зовите `cray_layers::dns::lookup_host(target, ech)` (принимает `String`, `&str` или готовый `DNSReq`), а не резолвьте через tokio/системный DNS: получите `(IpAddr, Option<ECH>)` и моды/политику фолбэка резолвера бесплатно. `register_domain` зовите рано (например, когда ваш inbound-протокол достал цель из стрима клиента, как http-proxy/uuid), чтобы кэш прогревался до дозвона.
- **Моды — глобальные синглтоны** (`DomainMode`, `ResolverMode` в `maps.rs`), ставятся один раз `build()`-ом слоя `resolver`. Слои сами их не инициализируют. Фолбэк при невыставленной машинерии зависит от моды: в `Chilled` `lookup_host` деградирует в системный резолвер, а в инициализированной `Strict` с недостающими частями — ошибается; совсем без моды (нет слоя `resolver` в цепочке) — деградирует в системный резолвер (IP-литералы шорт-катятся до всего этого). При `DualStack` без ECH `lookup_host` спрашивает A+AAAA и предпочитает A перед AAAA; эта модовая логика не зависит от формы входа (строка и `DNSReq` идут одинаково).
- **Пробрасывайте требования под-движка**: слой, который собирает тегированный движок (`router`, `dispatch`), обязан возвращать его `requires()`/`provides()` из своих, чтобы чекер родительской цепочки проверил, что всё нужное под-движку предоставлено до него.

## Поведение по сторонам

`build()` получает `BuildCx { side: Side, chains, reg }` — `Side::Inbound` или
`Side::Outbound`, плюс `chains`: карту тег → `ChainConf` для каждой
тегированной цепочки; все конфиги собираются до сборки `main`. Резолв —
по требованию на сборке: `bcx.built(tag)` строит любой вид,
проверяющие вид `bcx.built_leg(tag)` / `bcx.built_branch(tag)` строят
только ноги/бранчи, а `bcx.built_layer(name, params)` строит другой слой
по имени из реестра (наследует сторону/chains/реестр вызывающего;
прокидывать его `requires()`/`provides()` наружу — ваша работа).
`bcx.input` несёт нормализованный `gives` предыдущего слоя
(`build_entries` протаскивает его по цепочке, INIT-слои пропускаются),
а ноги и бранчи отдают итоговый мир как `world` engine — слой,
держащий под-движок, сверяет эти два значения и отклоняет несовпадения
при сборке. Хранить `side` в
структуре слоя вообще говоря не нужно (`pipe`, например, его не хранит);
храните, если слой ведёт себя по-разному на inbound и outbound.

Слои, хранящие его, ветвятся в `ports()`, `requires()` и `call()`:

```rust
fn ports(&self) -> Ports {
    match self.side {
        Side::Inbound => Ports::LISTENER,
        Side::Outbound => Ports::SOURCE,
    }
}

fn requires(&self) -> Vec<Key> {
    match self.side {
        Side::Outbound if self.addr.is_none() => vec![key::<ConnectRequest>()],
        _ => Vec::new(),
    }
}
```

(из `layers/src/tcp.rs` — настоящий код)

Проверяйте конфигурацию с учётом стороны в `build()`:

```rust
pub fn build(params: &toml::Table, bcx: &BuildCx) -> Result<Box<dyn Layer>> {
    let cfg: HTTPConnectCfg = params.clone().try_into()?;
    if cfg.addr.is_none() && bcx.side == Side::Outbound {
        return Err(anyhow!("Client HTTPConnect Need addr"));
    }
    // ...
}
```

(из `layers/src/proxy/http.rs` — настоящий код)

## Таймаут по умолчанию и таймауты в конфиге

Движок оборачивает вызовы `call()` слоёв в таймаут в inbound- и
outbound-цепочках и в дозвоне (`core/src/engine.rs`, `core/src/dial.rs`):

- слой объявляет дефолт через `default_timeout()`:

  ```rust
  fn default_timeout(&self) -> Option<Duration> {
      Some(Duration::from_secs(5))
  }
  ```
- `timeout = <секунды>` в TOML на конкретном слое переопределяет его;
- именованный пресет из таблицы `[timeouts]` на верхнем уровне переопределяет
  тоже (`timeout = "handshake"` → `timeouts.handshake` в секундах);
- `timeout = 0` выключает таймаут для этого слоя.

Дефолт работает только там, где конфиг молчит. По таймауту `call()`
отменяется, а соединение рвётся с ошибкой `timed out after …`.

## Логирование

Пользуйтесь тегированным логированием для согласованного вывода:

```rust
use cray_core::log_tag;

log_tag!(debug, "HTTP-PROXY", "CONNECT {}:{}", cr.addr, cr.port);
log_tag!(trace, "JITTER", "write {n}");
log_tag!(warn, "TCP", "accept failed: {}", e);
```

Тег попадает и в `tracing`-таргет, и в префикс `[TAG]` к тексту сообщения.
Используйте имя вашего слоя в верхнем регистре без разделителей (`FRAG` для
`fragment`). Тег можно матчить в `RUST_LOG`:

```bash
RUST_LOG=info,TLS=debug,FRAG=trace ./cray --config client.toml
```

Теги, реально используемые в коде:

| Тег | Кто пишет под ним |
|-----|-------------------|
| `MAIN` | бинарник `cray` (старт) |
| `CHAIN` / `BRANCH` / `DIALER` | `core`: движок и сборка цепочек / бранч `apply()` / dialer |
| `TCP` / `UNIX` / `UDP` / `UOL` / `TUN` | `tcp`, `unix`, слой `udp`; `UOL` — внутренности ядерного UDP-слушателя; `tun` |
| `HTTP-PROXY` | `http-proxy` |
| `TLS` / `CERT` | `tls`, сборка TLS и сертификаты |
| `H2` / `XH2` | `http2` / `xhttp2` |
| `UUID` / `PIPE` | `uuid` / `pipe` |
| `ROUTER` / `DISPATCH` | `router` / `dispatch` |
| `JITTER` / `FRAG` / `PAD` / `AUTH` | `jitter`, `fragment`, `pad`, `auth` |

## Как протестировать слой

Интеграционные тесты живут в `layers/tests/` (`pad.rs`, `auth.rs`,
`http2.rs`, `tls.rs`, `xhttp2.rs`, `reorder.rs`, `gc.rs`, `profiles.rs`).
Канонический паттерн для обёрток — [`layers/tests/pad.rs`](../../../layers/tests/pad.rs):

1. **Соберите слой так же, как это делает движок** — через настоящий
   реестр, заодно проверяя регистрацию:

   ```rust
   use cray_core::*;
   use tokio::io::{AsyncReadExt, AsyncWriteExt, duplex};

   fn try_pad(stages: &str, side: Side) -> anyhow::Result<Box<dyn Layer>> {
       let mut reg = Registry::new();
       cray_layers::register(&mut reg);
       let f = reg.get("pad").expect("pad registered");
       let params: toml::Table = format!("stages = [{stages}]").parse().unwrap();
       f(&params, &BuildCx { side, chains: Default::default() })
   }
   ```

2. **Прогоните слой через пару duplex** — вызовите слой напрямую, заверните
   оба конца и проверьте roundtrip:

   ```rust
   async fn roundtrip(stages: &str, msg: &[u8]) -> Vec<u8> {
       let (a, b) = duplex(65536);
       let mut up = wrap(&*pad_layer(stages, Side::Outbound), Box::pin(a) as BoxedStream).await;
       let mut dn = wrap(&*pad_layer(stages, Side::Inbound), Box::pin(b) as BoxedStream).await;

       up.write_all(msg).await.unwrap();
       up.shutdown().await.unwrap();

       let mut out = Vec::new();
       dn.read_to_end(&mut out).await.unwrap();
       out
   }
   ```

3. **Проверьте формат на проводе напрямую** — где слой добавляет фрейминг,
   заберите сырую сторону duplex и разберите её байты, как в `pad.rs`
   (`frames(&wire)`, `wire_of(...)`).
4. **Проверьте валидацию при сборке** — вызовите фабрику с плохими
   параметрами и сверьте текст ошибки, как `build_err(...)` в `pad.rs`.
5. **Проверьте частичные записи** — маленький буфер duplex (100 байт)
   делает каждую запись кадра частичной; именно так `pad.rs` гоняет свой
   цикл выгрузки (`survives_a_tiny_pipe`).

Прогон всего набора: `cargo test --workspace`, одного крейта:
`cargo test -p cray-layers`.

## Чек-лист нового слоя

- код: один модуль в `layers/src/`, саморегистрация через `submit_layer!`
- тесты в `layers/tests/`
- страница в `docs/eng/` **и** `docs/ru/`
- обновлённые `README.md` / `README.ru.md`, если слой меняет список
  возможностей

Процессные требования (ветки, формат коммитов) — в
[CONTRIBUTING.md](../../../CONTRIBUTING.md).
