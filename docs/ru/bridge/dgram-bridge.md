# `dgram-bridge`

Нестационарный мост из мира стримов в мир датаграмм.

- **Порты:** `STREAM_DGRAM` (`Stream → Datagram`)
- **Сторона:** обе (поведение одинаковое); `build()` игнорирует параметры.

## Конфиг

Отсутствует. `build()` игнорирует параметры.

## Поведение

Оборачивает входной стрим в адаптер `AsyncDatagramRead`/`AsyncDatagramWrite`,
не добавляя собственного фрейминга:

- `poll_send(buf)` соответствует одному `poll_write(buf)` в стрим;
- `poll_recv(buf)` соответствует одному `poll_read(buf)` из стрима.

Слой рассчитан на протоколы «запрос-ответ», где одна запись и одно чтение
несут одно сообщение, например unary HTTP/2 DoH-ветку внутреннего
`resolver`: резолвер общается с `branch` через датаграммный эндпоинт
(`send`/`recv`), а `dgram-bridge` позволяет этому эндпоинту ехать поверх
HTTP/2-стрима. Границы сообщений сам он не сохраняет; для
фреймированного datagram-over-stream протокола нужен отдельный слой с
фреймингом.

## Пример: DoH-ветка для резолвера

Outbound-слои пишутся сверху вниз — мост стоит первым, чтобы получить стрим
снизу и превратить его в датаграммный эндпоинт для резолвера:

```toml
[[chains]]
name = "doh"
tag = "doh"

[[chains.outbound.layers]]
type = "dgram-bridge"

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
addr = "8.8.8.8:443"
```
