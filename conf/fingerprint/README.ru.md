# wreq-util emulation profiles → cray fingerprint TOML

[Read in english](README.md)

Набор готовых TLS/HTTP2-профилей для слоёв `tls` и `http2`.

Это **не копия wreq**. Значения (шифры, кривые, порядок расширений, SETTINGS,
заголовки) перенесены из [wreq-util](https://github.com/0x676e67/wreq-util)
(`src/emulate/profile`) — там они свёрстаны по живым браузерам — но дальше
это самостоятельные TOML-профили в собственном формате cray
(`layers/src/profiles/{tls.rs,http2.rs,headers.rs}` → TlsConfig /
Http2Config / headers-профили).
Формат настроек cray сознательно кастомный и гибкий: любое поле профиля
можно менять руками, не оглядываясь на wreq. Сами профили нужны для
удобства — это пресеты-стартовые точки, а не жёсткая зависимость: если нужен
свой отпечаток, возьмите ближайший файл и правьте значения как хотите.

> **⚠ Файлы сгенерированы.** Каждый `.toml` здесь создан скриптом
> `tools/gen.py` из исходников wreq-util: их не писали руками и не снимали с
> реальных браузеров. Конвертер неидеален, поэтому в отдельных значениях
> могут быть ошибки и опечатки. Тест ниже лишь доказывает, что профиль
> принимается `Engine::build`, а не то, что отпечаток совпадает с настоящим
> браузером. Перед использованием сверяйте профиль с реальным дампом, а
> системные проблемы исправляйте в `tools/gen.py`.

## Структура

    conf/fingerprint/<browser>/<profile>/
        tls.toml     → TLS-часть (TlsConfig)
        http2.toml   → только фингерпринт соединения HTTP/2 (Http2Config:
                        SETTINGS, приоритеты, порядок псевдозаголовков)
        headers.toml → HTTP-заголовки (headers_order/[http_headers])

Слои берут два файла отдельно: `config` указывает на фингерпринт
(`http2.toml`), `headers` — на файл заголовков. Обычный слой `http2`
парсит заголовки как плоский набор (`HttpHeadersConfig`); `xhttp2`
дополнительно понимает посекционные `[uplink]`/`[downlink]`
(`Xh2HeadersConfig`).

Имена папок = идентификаторы модов в wreq-util
(`chrome.rs`, `firefox.rs`, `safari.rs`, `opera.rs`, `okhttp.rs`).
Алиас-моды (напр. `v133 → v132::build_emulation`) наследуют TLS и SETTINGS
от профиля-рута, но имеют свои UA/заголовки. Edge лежит в `chrome/`
(рядом с root-версиями), Opera — отдельная папка.

## Кого сколько

| папка    | профилей | содержание                                          |
|----------|----------|-----------------------------------------------------|
| chrome/  | 65       | v100..v154 + edge101..edge148                        |
| firefox/ | 21       | ff109..ff152, ff_android_135, ff_private_*           |
| safari/  | 29       | safari15_3..safari26_4, safari_ios_*, safari_ipad_*  |
| opera/   | 16       | opera116..opera131                                   |
| okhttp/  | 8        | okhttp3_9..okhttp5                                   |

## Как валидировать

    cargo test -p cray-layers --test profiles
    # тест generated_wreq_emulation_profiles_are_accepted гоняет все папки через полный Engine::build

    # и вживую по tls.peet.ws (вручную, не CI — нужна сеть):
    cargo run -p cray --bin fingerprint_peet
    # сверяет JA4/Akamai с tools/wreq_expected.json; профили, отсутствующие
    # в JSON, с --all просто собираются (COLLECT)

### Живой чекер: `fingerprint_peet`

`cargo run -p cray --bin fingerprint_peet` (исходник:
`cray/src/bin/fingerprint_peet.rs`) проверяет больше, чем «профиль
собирается»: для каждого профиля он генерирует обычную бранч-цепочку из TOML
(`tcp -> tls -> http2`, unary GET), собирает её через движок, шлёт один запрос
на `https://tls.peet.ws/api/all`, читает ответ целиком (unary-слой склеивает
многофреймовое тело в один ответ) и сверяет снятые `tls.ja4` и
`http2.akamai_fingerprint_hash` с ожидаемыми хешами.

Ожидаемые хеши лежат в [`tools/wreq_expected.json`](../../tools/wreq_expected.json):
95 записей (`family`, `test`, `emulation`, список `ja4`, `akamai_hash`),
взятых из собственных тестов эмуляции wreq. 44 профиля на диске в этом файле
пока нет (новые Chrome/Edge, Safari 26.x, часть Firefox/OkHttp) — с `--all`
они печатаются как `COLLECT` вместо проверки, можно снять их хеши и дописать
записи в JSON вручную.

Флаги:

- `--only chrome/v100` — фильтр по подстроке пути профиля;
- `--all` — все папки профилей на диске, не только покрытые JSON;
- `--delay-ms 1500` — пауза между профилями (по умолчанию 1000; tls.peet.ws
  режет пачки запросов в TLS-таймауты);
- `--timeout-secs 30` — таймаут на профиль (по умолчанию 20);
- `--http-connect 127.0.0.1:10811` — ходить через HTTP CONNECT-прокси
  (слой `http-proxy` вставляется перед `tls` в генерируемой цепочке);
- `--dump-extensions` — дополнительно печатать список расширений ClientHello,
  снятый peet; полезно при разборе расхождений JA4_c;
- `--fingerprint-root` / `--expected` — альтернативное дерево профилей /
  файл хешей.

Код выхода ненулевой, если хоть один проверяемый профиль упал или дал ошибку.
Про приоритеты учтите: peet и tls.browserleaks.com (откуда сняты ожидаемые
хеши) форматируют приоритетный сегмент Akamai по-разному —
`stream:exclusive:depends:weight` против `stream:weight`. Чекер принимает
оба рендеринга одной и той же строки с провода, поэтому профили с явными
PRIORITY-фреймами (Firefox H2_2) всё равно проходят.

Текущий статус: все 95 покрытых JSON профилей проходят, а остальные 44 чисто
снимаются с `--all` (проверено через локальный CONNECT-прокси).

## Примечания к конверсии

Поля, которые нельзя выразить схемой cray, помечены `# NOTE:` прямо в
файлах. Их немного:

- `TLS_AES_128_CCM_SHA256` / `TLS_AES_256_CCM_8_SHA256` (okhttp3_13) удалены:
  btls BoringSSL их не поддерживает.
- `pre_shared_key` (PSK) не выразим: нужен client session cache — его пока
  нет ни в btls, ни в cray (генератор по этому поводу только печатает
  консольную заметку; в профиль ничего не пишется).
- `random_aes_hw_override` (firefox) — API форка btls без эквивалента здесь.
  (Сам `aes_hw_override` парсится, но ничего не делает: новый BoringSSL
  удалил `SSL_CTX_set_aes_hw_override`; см. [tls.md](../../docs/ru/transport/tls.md).)
- `connection_window_update` = `initial_connection_window_size - 65535`
  (поле у cray — размер WINDOW_UPDATE, а не полное окно).
- `enable_push` в `[settings]` необязателен; если wreq его не задаёт
  (не шлёт в SETTINGS), генератор пишет формальный `true`, но не включает его
  в `settings_order`, поэтому билдер его не отправляет.
- `enable_connect_protocol` / `no_rfc7540_priorities` у всех семейств стоят в
  `settings_order` без значений (как у wreq — id без значения не
  отправляется); реальное значение ставит только Safari 18+ (оба `true`).

Всё остальное из старого списка «не хватает» уже поддерживается схемой:
`key_shares`, `min_tls_version`/`max_tls_version`, `alps_use_new_codepoint`,
`trust_anchors` (sorted/shuffled), ML-DSA sigalgs (`mldsa44/65/87` на
Chrome 150+; btls для этого берётся из git `0x676e67/btls`),
`grease_sigalgs_enabled` (Chrome 152+), ECH GREASE (`enable_ech_grease`),
`enable_ech` (настоящий ECH с фолбэком на GREASE), `psk_dhe_ke`, начальный
`initial_stream_id`, `priority_frames`, ALPS.
Учтите: Safari на самом деле шлёт дубль sigalg `rsa_pss_rsae_sha384` —
генератор его сохраняет сознательно; JA4 считает его дважды.

Профили Chrome/Edge, Firefox и Opera получают и `enable_ech = true`, и
`enable_ech_grease = true`: как настоящие браузеры, они используют реальный
ECH-конфиг, если DNS его вернул, а иначе откатываются на GREASE. Сам wreq
экспортирует только `enable_ech_grease`; `enable_ech` добавляет `tools/gen.py`.
В профилях Safari и OkHttp ECH не включается (wreq его для них не настраивает).

## Генерация

Профили генерируются из исходников wreq-util:

    tools/fetch_wreq_profiles.sh   # копирует src/emulate/profile в tools/profile/
    python3 tools/gen.py           # парсит Rust-исходники, пишет conf/fingerprint/**

`fetch_wreq_profiles.sh` берёт wreq-util на зафиксированной ревизии
(`917d2581d6761a94db66466caa6c2eb4d4cdbd43`, из неё сгенерированы лежащие в
репозитории файлы); чтобы попробовать другую, передайте коммит или тег первым
аргументом. Папка `tools/profile/` в git-ignore и в репозиторий не входит.
Править файлы руками можно и нужно — но при регенерации ручные правки
сотрутся, так что постоянные отличия лучше вносить в `tools/gen.py`.

## Лицензия и авторство

Значения профилей взяты из [wreq-util](https://github.com/0x676e67/wreq-util),
© 0x676e67. На зафиксированной ревизии он выпущен под Apache License 2.0;
более старые релизы (например 3.0.0-rc.x) были под LGPL-3.0, поэтому
проверяйте лицензию той ревизии, из которой генерируете. Сам Cray под
GPL-3.0, с которой код под Apache-2.0 совместим. Если распространяете эти
файлы, сохраняйте это указание авторства.
