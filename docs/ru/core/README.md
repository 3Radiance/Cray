# Core API

По странице на каждый файл `core/src`; `api.rs` разбит на подтемы в [api/](api/).
Истина — код: если страница и код расходятся, прав код.

| Файл | Страница | За что отвечает |
|---|---|---|
| `api.rs` | [api.md](api.md) | контракт слоя и общие типы; разбит на [api/](api/) |
| `chain.rs` | [chain.md](chain.md) | проверки стыков, порядка, мира и `requires` |
| `engine.rs` | [engine.md](engine.md) | имена цепочек, виды движка, сборка и запуск |
| `config.rs` | [config.md](config.md) | TOML-конфиг и разрешение таймаутов |
| `cx.rs` | [cx.md](cx.md) | типизированный контекст, общий для слоёв |
| `dial.rs` | [dial.md](dial.md) | `Dialer`: outbound-цепочка, стадии, одноразовые диадеры |
| `lazyconn.rs` | [lazyconn.md](lazyconn.md) | ленивые outbound-обёртки |
| `dgram.rs` | [dgram.md](dgram.md) | датаграммная пара в памяти, UDP-сокет и слушатель |
| `bounded.rs` | [bounded.md](bounded.md) | мапы с ограничением размера |
| `registry.rs` | [registry.md](registry.md) | реестр имён слоёв и фабрик |
| `log.rs` | [log.md](log.md) | настройка логов и `log_tag!` |

Впервые здесь? Начни с [Написания слоя](writing-a-layer.md), потом
[api/layer.md](api/layer.md) и [api/ports.md](api/ports.md).

Гайды и описание подсистем:

| Страница | За что отвечает |
|---|---|
| [writing-a-layer.md](writing-a-layer.md) | как добавить слой |
| [stream-wrappers.md](stream-wrappers.md) | как писать обёртку `AsyncRead`/`AsyncWrite` |
| [dns.md](dns.md) | как работают внутренние DNS-резолвер и форвардер |
