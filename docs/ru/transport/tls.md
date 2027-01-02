# Настройка TLS-отпечатка 

Outbound-слой `tls` полностью формирует `ClientHello` на основе файла TLS-профиля, на который указывает слой: порядок наборов шифров, расширения и их порядок, кривые, алгоритмы подписи, ALPN, GREASE и сжатие сертификатов. Каждый байт `ClientHello`, учитываемый при определении отпечатка, находится под вашим контролем. Используется BoringSSL через `btls` / `tokio-btls` (`layers/src/fingerprint/tls/`).

Inbound-слой `tls` терминирует TLS и выбирает сертификат по SNI соединения: список пар «домен → сертификат» задаётся в `certs`, а `default` — сертификат для клиентов с другим или вовсе отсутствующим SNI.

## Где находятся настройки

TLS-отпечаток хранится в **отдельном файле профиля**, на который слой `tls` указывает через `config`. В профиле только ключи верхнего уровня (заголовка `[tls]` нет). Сам слой содержит параметры соединения:

```toml
# client.toml
[[chains]]
name = "main"

[[chains.outbound.layers]]
type = "tls"
sni = "example.com"
config = "./tls.toml"        # профиль, описанный в этом документе
http2 = "./http2.toml"         # читается только при alps = true
```

```toml
# tls.toml (профиль)
cipher_suites = [ ... ]
# ...
```

```toml
# server.toml
[[chains]]
name = "main"

[[chains.inbound.layers]]
type = "tls"
certs = [
    { sni = "up.example.com",   cert = "/path/to/up.pem",   key = "/path/to/up.key" },
    { sni = "down.example.com", cert = "/path/to/down.pem", key = "/path/to/down.key" },
]
default = "up.example.com"     # для SNI без совпадения или без SNI вовсе
alpn = ["h2"]                  # на inbound ALPN берётся из слоя, config игнорируется
```

Поля слоя:

| Поле | outbound | inbound |
|---|---|---|
| `sni` | обязательно: имя в `ClientHello`, по нему же проверяется сертификат | не используется |
| `config` | обязательно: профиль отпечатка | игнорируется (пишется warning) |
| `alpn` | не используется | принимаемые протоколы ALPN, например `["h2"]` |
| `http2` | обязательно только когда в профиле задан `alps = true`; иначе не используется | не используется |
| `certs`, `default` | не используются | обязательно: список `{ sni, cert, key }` и `sni` из этого списка, отдаваемый при отсутствии или несовпадении SNI |
| `timeout` | секунды (`timeout = 6`) или имя пресета (`timeout = "tls"`); по умолчанию 6 | то же; по умолчанию 6 |

Как обрабатываются файлы:

- Относительные пути отсчитываются от рабочей директории процесса, а не от файла конфигурации.
- Профили грузятся и проверяются при старте (слой `tls` читает свой `config`, а при `alps` и `http2`) и кэшируются по пути, после правок нужен перезапуск.
- Ключи, которых нет в профиле, — это ошибка: загрузка падает на старте, а сообщение называет проблемный ключ, поэтому сверяйте написание с этим документом.
- Отсутствие обязательного поля слоя обнаруживается при старте, до начала приёма соединений.

В TOML нет значения `null`. Чтобы оставить необязательное поле незаданным, **просто не указывайте соответствующий ключ**.

## Выбор сертификата по SNI (inbound)

Сертификат определяется по SNI из `ClientHello`:

- совпадение с `sni` в `certs` точное; wildcard (`*.example.com`) пока не поддерживается;
- если SNI отсутствует или не совпал ни с одной записью, отправляется сертификат из `default`;
- все пары грузятся и проверяются при старте: пути существуют, PEM разбирается, ключ соответствует сертификату, `sni` не дублируется, `default` ссылается на существующую запись. Любая из этих ошибок не даёт прокси стартовать;
- один и тот же `cert`/`key` в разных записях не грузится дважды: контексты кэшируются по тройке `cert`, `key`, список `alpn`;
- выбор подставляется в середину рукопожатия (`set_ssl_context` из servername-колбэка). Соединение терминирует один обычный SSL — вся логика выбора не видна снаружи.

## Таймауты

Поле `timeout` есть у слоёв `tcp`, `unix`, `tls` и `http2`. Значение — секунды числом
или имя пресета из таблицы `[timeouts]` в начале конфига:

```toml
[timeouts]
tcp = 5
tls = 10
h2 = 4

[[chains]]
name = "main"

[[chains.outbound.layers]]
type = "tls"
sni = "example.com"
config = "./tls.toml"
http2 = "./http2.toml"
timeout = "tls"
```

Таймаут покрывает только фазу установки: у `tcp`/`unix` — подключение, у `tls`/`http2` —
рукопожатие. Время жизни соединения он не ограничивает. Если поле не указано, действуют
встроенные значения: `tcp`/`unix` — 5 с, `tls` — 6 с, `http2` — 5 с.
Неизвестное имя пресета или ноль — ошибка при загрузке конфига, прокси не стартует.

## Процесс установления соединения

Outbound (`chains.outbound.layers` пишется сверху вниз, protocol → ... → tls → tcp; стек транспорта строится снизу):

```text
tcp socket ──▶ tls layer ──▶ next layer (http2, protocol, ...)
                 1. Берётся SslConnector для `config` (создаётся один раз на файл профиля и кэшируется)
                 2. Установка SNI из слоя и добавление данных ALPS, если alps = true
                 3. Рукопожатие с выбранным профилем, тайм-аут (6 секунд по умолчанию, см. «Таймауты»)
                 4. Проверка сертификата сервера и возврат зашифрованного потока
```

Inbound (`chains.inbound.layers`):

```text
tcp socket ──▶ tls layer ──▶ next layer (http2, protocol, ...)
                 1. SslAcceptor (mozilla_intermediate): пара из default + таблица SNI → SslContext
                    (контексты всех пар из certs, кэш по cert/key/alpn)
                 2. Callback выбора ALPN с учётом порядка предпочтений клиента
                 3. Во время рукопожатия: SNI из ClientHello → нужный контекст,
                    miss или нет SNI → остаётся контекст default
                 4. Рукопожатие, тайм-аут (6 секунд по умолчанию, см. «Таймауты»)
```

Callback ALPN перебирает список клиента по порядку и выбирает первый протокол, который также присутствует в списке `alpn` на inbound. Если совпадений нет, ALPN не согласовывается.

Outbound-коннектор собирается в `tls_builder` (`layers/src/fingerprint/tls/builder.rs`) в следующем порядке: хранилище корневых сертификатов Chromium → наборы шифров → границы версий TLS → ALPN → кривые → алгоритмы подписи → ограничение размера записи → сжатие сертификатов → GREASE → аппаратное ускорение AES → перестановка расширений → OCSP → SCT → билет сессии → делегированные учётные данные → порядок расширений → доверенные корневые ID. ALPS и key_shares добавляются отдельно для каждого соединения.

### Проверка сертификата сервера (outbound)

Outbound проверяет сертификат сервера по хранилищу корневых сертификатов Chromium и сверяет имя хоста со значением `sni`. Используйте сертификат, которому доверяет публичный центр сертификации (например, Let's Encrypt) и имя которого совпадает с `sni`. Самоподписанные сертификаты и частные центры сертификации пока не поддерживаются.

## Пример конфигурации

```toml
# tls.toml
cipher_suites = [
    "TLS_AES_128_GCM_SHA256",
    "TLS_AES_256_GCM_SHA384",
    "TLS_CHACHA20_POLY1305_SHA256",
    "ECDHE-ECDSA-AES128-GCM-SHA256",
    "ECDHE-RSA-AES128-GCM-SHA256",
    "ECDHE-ECDSA-AES256-GCM-SHA384",
    "ECDHE-RSA-AES256-GCM-SHA384",
]
alpn = ["h2", "http/1.1"]
curves = ["X25519", "P-256", "P-384"]
signature_algorithms = [
    "ecdsa_secp256r1_sha256",
    "rsa_pss_rsae_sha256",
    "rsa_pkcs1_sha256",
    "ecdsa_secp384r1_sha384",
    "rsa_pss_rsae_sha384",
    "rsa_pkcs1_sha384",
]
cert_compression = ["brotli"]
permute_extensions = false
grease_enabled = false
status_request = false
signed_certificate_timestamp = false
session_ticket = false
alps = false
alps_use_new_codepoint = false
aes_hw_override = false
min_tls_version = "tls1.2"
max_tls_version = "tls1.3"
# key_shares = ["X25519MLKEM768", "X25519", "P-256"]   группы в key_share расширении
# trust_anchors = "sorted"                             "sorted" | "shuffled" (chrome 152+)
# extensions_order = [ ... ]    не указывайте, если не нужен фиксированный порядок
# delegated_credentials = [ ... ]
# record_size_limit = 16385
```

На практике параметры `cipher_suites`, `curves` и `signature_algorithms` обязательны: если какой-либо из них не указан, в BoringSSL передаётся пустой список, который библиотека отклоняет, из-за чего соединение завершается ошибкой.

### `cipher_suites`: строгий порядок, два блока

Наборы TLS 1.2 объединяются через `:` и передаются в `set_cipher_list`; наборы TLS 1.3 идут через `set_tls13_ciphers` явным упорядоченным списком, поэтому оба порядка сохраняются как задано. Профиль только с наборами TLS 1.3 допустим.

BoringSSL хранит наборы шифров TLS 1.3 и TLS 1.2 в двух отдельных внутренних списках. Объединить их в произвольном порядке невозможно: BoringSSL всегда выводит их двумя последовательными блоками — сначала TLS 1.3, затем TLS 1.2, независимо от того, как они перемешаны в конфигурации. Настоящие браузеры ведут себя так же, поэтому это ограничение не требует обходных решений.

Для TLS 1.3 используются имена наборов шифров в формате IANA `TLS_<AEAD>_<HASH>` — всего три, по одному на каждый допустимый AEAD:

```text
TLS_AES_128_GCM_SHA256
TLS_AES_256_GCM_SHA384
TLS_CHACHA20_POLY1305_SHA256
```

Для TLS 1.2 принимаются и короткие имена в стиле OpenSSL, и полные имена IANA (`TLS_<...>`) — BoringSSL распознаёт оба формата. Полный список TLS 1.2, сгруппированный по обмену ключами:

```text
# ECDHE + ECDSA
ECDHE-ECDSA-AES128-GCM-SHA256      (TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256)
ECDHE-ECDSA-AES256-GCM-SHA384      (TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384)
ECDHE-ECDSA-CHACHA20-POLY1305      (TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256)
ECDHE-ECDSA-AES128-SHA             (TLS_ECDHE_ECDSA_WITH_AES_128_CBC_SHA)
ECDHE-ECDSA-AES128-SHA256          (TLS_ECDHE_ECDSA_WITH_AES_128_CBC_SHA256)
ECDHE-ECDSA-AES256-SHA             (TLS_ECDHE_ECDSA_WITH_AES_256_CBC_SHA)
ECDHE-ECDSA-AES256-SHA384          (TLS_ECDHE_ECDSA_WITH_AES_256_CBC_SHA384)
ECDHE-ECDSA-DES-CBC3-SHA           (TLS_ECDHE_ECDSA_WITH_3DES_EDE_CBC_SHA)
# ECDHE + RSA
ECDHE-RSA-AES128-GCM-SHA256        (TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256)
ECDHE-RSA-AES256-GCM-SHA384        (TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384)
ECDHE-RSA-CHACHA20-POLY1305        (TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256)
ECDHE-RSA-AES128-SHA               (TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA)
ECDHE-RSA-AES128-SHA256            (TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA256)
ECDHE-RSA-AES256-SHA               (TLS_ECDHE_RSA_WITH_AES_256_CBC_SHA)
ECDHE-RSA-AES256-SHA384            (TLS_ECDHE_RSA_WITH_AES_256_CBC_SHA384)
ECDHE-RSA-DES-CBC3-SHA             (TLS_ECDHE_RSA_WITH_3DES_EDE_CBC_SHA)
# DHE + RSA
DHE-RSA-AES128-GCM-SHA256          (TLS_DHE_RSA_WITH_AES_128_GCM_SHA256)
DHE-RSA-AES256-GCM-SHA384          (TLS_DHE_RSA_WITH_AES_256_GCM_SHA384)
DHE-RSA-AES128-SHA                 (TLS_DHE_RSA_WITH_AES_128_CBC_SHA)
DHE-RSA-AES128-SHA256              (TLS_DHE_RSA_WITH_AES_128_CBC_SHA256)
DHE-RSA-AES256-SHA                 (TLS_DHE_RSA_WITH_AES_256_CBC_SHA)
DHE-RSA-AES256-SHA256              (TLS_DHE_RSA_WITH_AES_256_CBC_SHA256)
# статический RSA
AES128-GCM-SHA256                  (TLS_RSA_WITH_AES_128_GCM_SHA256)
AES256-GCM-SHA384                  (TLS_RSA_WITH_AES_256_GCM_SHA384)
AES128-SHA                         (TLS_RSA_WITH_AES_128_CBC_SHA)
AES128-SHA256                      (TLS_RSA_WITH_AES_128_CBC_SHA256)
AES256-SHA                         (TLS_RSA_WITH_AES_256_CBC_SHA)
AES256-SHA256                      (TLS_RSA_WITH_AES_256_CBC_SHA256)
DES-CBC3-SHA                       (TLS_RSA_WITH_3DES_EDE_CBC_SHA)
# PSK (требует настроенный PSK, иначе соединение не состоится)
ECDHE-PSK-AES128-CBC-SHA           (TLS_ECDHE_PSK_WITH_AES_128_CBC_SHA)
ECDHE-PSK-AES256-CBC-SHA           (TLS_ECDHE_PSK_WITH_AES_256_CBC_SHA)
ECDHE-PSK-CHACHA20-POLY1305        (TLS_ECDHE_PSK_WITH_CHACHA20_POLY1305_SHA256)
PSK-AES128-CBC-SHA                 (TLS_PSK_WITH_AES_128_CBC_SHA)
PSK-AES256-CBC-SHA                 (TLS_PSK_WITH_AES_256_CBC_SHA)
```

В скобках — IANA-имя того же набора. Имена не из этого списка отклоняются BoringSSL, и соединение падает с ошибкой — опечатку видно сразу.

### `alpn`: список протоколов

Список кодируется в сетевом формате с префиксами длины и отправляется серверу исходящим слоем либо используется как список принимаемых протоколов на inbound. Пустые записи и записи длиной более 255 байт молча пропускаются.

Если `alpn` не указан, ALPN не отправляется и не принимается. В таком случае слой `http2` не сможет работать поверх этого TLS-соединения. **На inbound укажите `alpn = ["h2"]` в самом слое `tls`, если цепочка содержит слой `http2`.**

### `curves`: поддерживаемые группы в заданном порядке

Параметр передаётся в `set_curves_list`. Полный список поддерживаемых BoringSSL значений:

```text
P-256
P-384
P-521
X25519
X25519Kyber768Draft00
X25519MLKEM768
P256Kyber768Draft00
MLKEM1024
ffdhe2048   (псевдоним: dhe2048)
ffdhe3072   (псевдоним: dhe3072)
```

Порядок в списке — порядок `supported_groups` в `ClientHello`. Именно первая группа (точнее, группы с настроенными key shares, см. ниже) отправляется с готовой шарой ключа, остальные — только как поддерживаемые.

### `key_shares`: группы с готовой шарой ключа

Список групп, для которых в `key_share` расширении отправляется готовый обмен ключами. Позиция расширения управляется через `extensions_order`. Имена совпадают с частью списка `curves`, но список может быть короче:

```text
X25519
X25519MLKEM768
X25519Kyber768Draft00
P256Kyber768Draft00
P-256
P-384
P-521
MLKEM1024
ffdhe2048
ffdhe3072
```

Если поле не указано, шары выбирает сам BoringSSL (типично X25519 плюс первая PQ-группа из `curves`). Chrome/Opera/Safari/OkHttp работают именно так — явный список задаёт только Firefox (`["X25519", "P-256"]` у старых версий, `["X25519MLKEM768", "X25519", "P-256"]` у новых). Неверное имя это ошибка при старте. Техническое ограничение: API принимает ключевые шары только на соединении, поэтому значение проверяется при загрузке профиля, а ставится в момент рукопожатия.

### `min_tls_version` / `max_tls_version`: границы версий

Ограничивают диапазон версий, предлагаемых в `supported_versions`. Значения нечувствительны к регистру:

```text
"tls1.0"  (или "tls1")
"tls1.1"
"tls1.2"
"tls1.3"
```

Оба поля опциональны и по отдельности: не указана нижняя граница — действует минимум BoringSSL, не указана верхняя — максимум. Типовые значения браузеров: `min_tls_version = "tls1.2"`, `max_tls_version = "tls1.3"`; у Safari 15.x минимум `"tls1.0"`.

### `trust_anchors`: доверенные корневые ID

Отправка списка доверенных корневых центров в расширении `trust_anchor_ids` (draft-ietf-tls-trust-anchor-ids): outbound объявляет, какими корневыми сертификатами Chromium он готов доверять серверу. Возможны два значения:

- `"sorted"` — ID корневых сертификатов Chromium в отсортированном виде;
- `"shuffled"` — те же ID в случайном порядке (устанавливается заново на каждом соединении).

Чтобы не отправлять расширение, не указывайте ключ. Значение используют только профили Chrome 152+ (`shuffled` у 152, `sorted` у 154).

### `signature_algorithms`: алгоритмы подписи в заданном порядке

Параметр передаётся в `set_sigalgs_list`. Полный список поддерживаемых значений:

```text
rsa_pkcs1_md5_sha1
rsa_pkcs1_sha1
rsa_pkcs1_sha256
rsa_pkcs1_sha256_legacy
rsa_pkcs1_sha384
rsa_pkcs1_sha512
ecdsa_secp256r1_sha256
ecdsa_secp384r1_sha384
ecdsa_secp521r1_sha512
rsa_pss_rsae_sha256
rsa_pss_rsae_sha384
rsa_pss_rsae_sha512
ed25519
```

### `extensions_order`: точные позиции расширений

Управляет расположением каждого расширения TLS в исходящем `ClientHello` (внутри используется `set_extension_permutation`).

Здесь следует перечислить каждое расширение, активное во время рукопожатия. Активность расширений зависит от параметров `cipher_suites`, `curves`, `signature_algorithms`, `alpn`, `cert_compression`, `record_size_limit` и других.

**Если активное расширение не указано в списке, его позиция не определена**: оно может быть удалено, добавлено в конец или размещено где угодно. Документация используемой библиотеки не даёт гарантий на этот счёт. Всегда перечисляйте все включённые вами расширения.

Поддерживаемые имена (некоторые имеют псевдонимы):

```text
server_name
status_request
ec_point_formats
signature_algorithms
alpn
padding
signed_certificate_timestamp
extended_master_secret
quic_transport_parameters_legacy
quic_transport_parameters_standard (или quic_transport_parameters)
cert_compression
session_ticket
supported_groups
pre_shared_key
early_data
supported_versions
cookie
psk_key_exchange_modes
certificate_authorities
signature_algorithms_cert
key_share
renegotiation_info
delegated_credentials
application_settings
application_settings_old
encrypted_client_hello (или ech)
next_proto_neg (или npn)
channel_id
record_size_limit
```

Неизвестное имя приведёт к ошибке соединения `unknown extension: <name>`.

`renegotiation_info` (RFC 5746) нельзя включить или отключить отдельно: BoringSSL всегда отправляет это расширение, как и любой современный браузер. В списке нужно указать только его позицию.

### `cert_compression`: настоящие декомпрессоры

Каждое имя регистрирует работающий декомпрессор, поэтому рукопожатие завершается успешно даже в том случае, если сервер отправляет сжатый сертификат:

```text
brotli
zlib
zstd
```

Неизвестные имена вызывают ошибку, а не пропускаются молча.

### Логические переключатели

- **`permute_extensions`** — случайным образом меняет порядок расширений при каждом рукопожатии (поведение Chrome). **Не используйте этот параметр одновременно с заполненным `extensions_order`**: фиксированный и случайный порядок противоречат друг другу, поэтому для каждого профиля нужно выбрать один вариант. Стиль Chrome: `true`, GREASE включён, фиксированный порядок не задан. Стиль Firefox: фиксированный порядок и `false`.
- **`grease_enabled`** — добавляет значения GREASE (случайные неизвестные идентификаторы наборов шифров и расширений). Алгоритмы JA3/JA4 обычно удаляют GREASE перед вычислением хеша, поэтому этот параметр меняет передаваемые по сети байты, но не хеш.
- **`grease_sigalgs_enabled`** — добавляет одно случайное GREASE-значение в список `signature_algorithms`. В отличие от расширений, этот GREASE попадает в сегмент sigalg внутри JA4_c; профили Chrome 152+ его включают.
- **`status_request`** — запрос OCSP stapling. Браузеры отправляют его по умолчанию.
- **`signed_certificate_timestamp`** — расширение SCT для Certificate Transparency. В браузерах оно также включено по умолчанию.
- **`session_ticket`** — определяет, отправляется ли расширение `session_ticket`. Коннектор создаётся отдельно для каждого соединения, поэтому возобновление сессии не происходит; параметр управляет только наличием расширения в отпечатке.
- **`psk_dhe_ke`** — режим возобновления PSK-DHE-KE. Значение `false` ставит `SSL_OP_NO_PSK_DHE_KE`, что также полностью убирает расширение `psk_key_exchange_modes` (и `pre_shared_key`). Это не связано с `session_ticket`: профили Firefox без билета сессии заодно отключают PSK-режимы, а, например, Safari при `session_ticket = false` сохраняет `psk_key_exchange_modes`.
- **`aes_hw_override`** — парсится для совместимости с генерируемыми браузерными профилями, но сейчас **ничего не делает**: новый BoringSSL (git-версия btls, на которой мы сидим) удалил `SSL_CTX_set_aes_hw_override`. Ключ принимается и игнорируется.
- **`alps`** — Application-Layer Protocol Settings (настройки протокола прикладного уровня). Отправляет данные ALPS для `h2`, сформированные на основе тех же `settings` и `settings_order`, которые управляют настоящим кадром HTTP/2 SETTINGS (см. [http2.md](http2.md)). Браузеры используют именно такое кодирование, поэтому отдельная конфигурация ALPS не нужна. HTTP/2-профиль читается из файла, указанного в `http2` слоя TLS. Если `settings` или `settings_order` отсутствует, полезная нагрузка будет пустой.
- **`alps_use_new_codepoint`** — номер кодовой точки ALPS-расширения: `true` — новая (`17513`, стандартная у современных браузеров), `false` — старая экспериментальная. Работает только вместе с `alps = true`. По умолчанию `false`, как в wreq; `true` нужен только для подражания Chrome 132+.

### `delegated_credentials`: расширение, включаемое по желанию

Включает расширение TLS `delegated_credentials`. Значение — список имён алгоритмов подписи, которые могут использоваться делегированными учётными данными. Чтобы не включать расширение, не указывайте этот ключ.

```text
ecdsa_secp256r1_sha256
ecdsa_secp384r1_sha384
ecdsa_secp521r1_sha512
ed25519
ecdsa_sha1
```

### `record_size_limit`: целое число

Объявляет максимальный размер записи TLS, который outbound готов принимать (расширение `record_size_limit`, 16-битное значение). Чтобы не включать расширение, не указывайте этот ключ.

## ECH

* `enable_ech = true` — перед рукопожатием коннектор резолвит SNI через
  `lookup_host(sni, true)` и запрашивает HTTPS-запись с ECH-конфигом. Если конфиг
  есть, он передаётся в `set_ech_config_list`, и ClientHello использует
  настоящий ECH (внутренний hello шифруется, внешний SNI — `public_name` из
  конфига).
* Если резолв упал или в HTTPS-записи нет ECH-конфига:
  * `enable_ech_grease = true` — фолбэк на ECH GREASE;
  * `enable_ech_grease` равен `false`/не задан — возвращается ошибка (режим
    «только настоящий ECH» падает, а не молча шлёт ClientHello без ECH).
* `enable_ech_grease = true` сам по себе (при `enable_ech` false/не задан)
  отправляет только ECH GREASE (`extensionEncryptedClientHello`, кодпоинт 65037)
  с GREASE-нагрузкой, поверх любой позиции `encrypted_client_hello` из
  `extensions_order`.

Для настоящего ECH нужен слой резолвера (или фолбэк на системный DNS), который
умеет отдавать HTTPS-записи с ECH-конфигами. Учти, что настоящий ECH меняет
отпечаток на проводе: внешний SNI становится `public_name`, а JA4/JA4_r
считаются по внешнему ClientHello.

## Примечания по JA3 / JA4

- JA3 вычисляет хеш упорядоченного списка наборов шифров, списка расширений, кривых и форматов точек. Все четыре компонента контролируются здесь; форматы точек соответствуют настройкам BoringSSL по умолчанию для выбранных кривых.
- JA4 дополнительно учитывает ALPN, наличие SNI (позицию `server_name` в `extensions_order`) и количество элементов.
- Перед вычислением хеша алгоритмы удаляют идентификаторы GREASE, поэтому `grease_enabled` влияет на поведение промежуточных сетевых устройств, но не на сам хеш.

## Важные нюансы

- Параметры `cipher_suites`, `curves` и `signature_algorithms` должны быть заданы. Если список не указан, он становится пустым, и BoringSSL отклоняет его.
- Поле `http2` обязательно только когда в профиле задан `alps = true`; иначе его можно опустить.
- В `extensions_order` должны быть перечислены **все активные расширения**, иначе их позиции не определены. Если сомневаетесь, перехватите настоящий `ClientHello` браузера, например с помощью `tls.peet.ws` или Wireshark, и воспроизведите его порядок.
- Одновременное использование `permute_extensions = true` и `extensions_order` создаёт противоречивую конфигурацию. Выберите один вариант.
- Если на inbound используется слой `http2`, в его слое `tls` необходимо указать `alpn = ["h2"]`, иначе рукопожатие HTTP/2 завершится ошибкой.
- Акцепторные контексты inbound кэшируются по `cert`, `key` и списку `alpn`; на соединение подставляется контекст по SNI из ClientHello.
- Неизвестные ключи в профиле отклоняются при старте с ошибкой, называющей ключ. Если загрузка падает, сначала проверьте написание ключа.
- Сертификат сервера должен быть доверенным для хранилища корневых сертификатов Chromium, а его имя должно совпадать с `sni`.
- На один файл конфигурации приходится один профиль. Чтобы использовать другой отпечаток, запустите ещё один экземпляр с другим конфигурационным файлом.
