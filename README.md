# Rouse

Rouse — самостоятельный open-source прокси/батчер записи в ClickHouse на Rust (версия `1.2.0`).
Принимает батчи по HTTP, gRPC и UDP, читает потоки из Kafka, надёжно буферизует их в WAL на диске
и доставляет пачками в ClickHouse напрямую или через reverse-proxy `rouse-edge`.

Ключевые свойства:
- безопасность и предсказуемая конкурентность: `#![forbid(unsafe_code)]` во всех крейтах workspace,
  асинхронный рантайм Tokio и акторная модель хранилища без глобальных мьютексов;
- долговечность и дедупликация: write-ahead log `RWL1` с групповой синхронизацией (`GroupSync`),
  непрерывный чекпоинт, дедупликация `RDD1` и `insert_deduplication_token` в ClickHouse,
  durable DLQ для повреждённых и неразбираемых записей;
- строгая валидация входных данных и конфигурации (TOML/YAML, проверка `--lint` / `--check-config`).

## Возможности

- **Приём записей (`rouse-agent`):** HTTP (`POST /v1/batches`, `POST /write`), gRPC
  (`rouse.v1.Ingest/PushBatch`), UDP с бинарным конвертом `RU1` и опциональным ACK `RUA1`
  (раздельные слушатели или единый порт `ingress.listen_unified`), а также pull-источник
  Kafka (`rdkafka`) с ручным commit смещений только после записи в WAL.
- **Кодирование и схемы (`rouse-codec`):** декодирование Arrow IPC, JSON, Avro, Protobuf и JSON Schema
  (включая Confluent Schema Registry), VRL-трансформации, кодирование в ClickHouse Native и
  RowBinary (в том числе со сжатием Zstd/LZ4).
- **Маршрутизация и балансировка:** независимые пулы реплик, явные шарды `db.table@N`,
  взвешенный выбор реплик SWRR с адаптивной обратной связью EWMA и circuit breaker,
  а также per-table квоты на очередь в WAL (`max_outbox_bytes`, `max_pending_batches`).
- **Транспорт до ClickHouse (`rouse-edge`):** bidirectional gRPC `RouseStream` и компактный
  бинарный протокол `tcp-meow` (`RSM1`) с кредитным окном и подтверждением после ответа ClickHouse;
  отмена запросов через `KILL QUERY ... ASYNC` при разрыве соединения; generic HTTP reverse-proxy.
- **Control plane и P2P:** опциональный `rouse-control` с канареечной раскаткой бандлов конфигурации
  по HTTPS или NATS KV/JetStream, fail-closed PromQL-гейтами и опциональной раздачей бандлов
  между узлами по `libp2p` (`rouse-p2p`) с проверкой BLAKE3 и fallback на HTTPS.
- **Наблюдаемость:** lock-free метрики Prometheus (`/metrics`) в `rouse-telemetry` и опциональная
  сквозная OpenTelemetry-трассировка `ingress → WAL → delivery → Edge → ClickHouse` (W3C Trace
  Context, OTLP/gRPC) за фичей `otel` (см. [`docs/opentelemetry.md`](docs/opentelemetry.md)).

## Локальный тулчейн и сборка

Минимальная версия Rust (MSRV) для базовой сборки workspace — **1.89+** (требуется для
`apache-avro 0.23` и `uuid 1.29`); полная сборка со всеми фичами (`--all-features`,
включая `vrl 0.40`) требует **Rust 1.95+**.

Все инструменты, зависимости и артефакты сборки находятся внутри `/www/rouse/.cache`
(ничего не устанавливается глобально). Перед командами `cargo` подключите окружение:

```sh
cd /www/rouse
. /www/rouse/.cache/env.sh
```

Сборка и проверки качества (из корня `/www/rouse`):

```sh
. /www/rouse/.cache/env.sh

cargo build --release -p rouse-agent --all-features
cargo build --release -p rouse-edge --features otel
cargo build --release -p rouse-control

# Полный гейт качества (fmt, clippy, тесты, cargo-deny, cargo-audit)
./scripts/verify.sh
# Быстрый прогон без живых Docker/P2P-тестов:
./scripts/verify.sh --quick
```

Из-за `CARGO_TARGET_DIR=/www/rouse/.cache/target` скомпилированные бинарники лежат по пути
`/www/rouse/.cache/target/release/` (`rouse-agent`, `rouse-edge`, `rouse-control`),
а не в `./target/release/`.

## Запуск и проверка конфигов

Конфигурация задаётся в формате TOML или YAML. Проверка конфига без запуска сервиса:

```sh
# Агент
cargo run -p rouse-agent --all-features -- \
  -c crates/rouse-agent/examples/agent.toml --lint

# Edge
cargo run -p rouse-edge -- -c crates/rouse-edge/examples/edge.toml --check-config

# Control plane
cargo run -p rouse-control -- -c crates/rouse-control/examples/control.toml --check-config
```

Печать примера конфигурации по умолчанию:
- `rouse-agent --print-default-config toml` (или `yaml`);
- `rouse-edge --print-default-config`;
- `rouse-control --print-default-config`.

При успешной проверке `rouse-agent --lint`, `rouse-edge --check-config` и
`rouse-control --check-config` выводят `IS OK!` и завершаются с кодом `0`; при ошибке
сообщение пишется в `stderr`, код возврата — `1`. Обратите внимание: `rouse-agent --lint`
также открывает `outbox_dir` (или `control.state_dir`), поэтому при запуске от непривилегированного
пользователя задайте доступный для записи каталог вместо `/var/lib/rouse/outbox` из примера.

> **Важно:** при запуске `rouse-agent` восстанавливает конфигурацию и WAL из `outbox_dir`
> и только после этого открывает входящие HTTP (`127.0.0.1:13380` по умолчанию), gRPC и UDP-порты
> (раздельные или единый `ingress.listen_unified`).
> Готовые примеры конфигураций с комментариями лежат в `crates/rouse-agent/examples/`,
> `crates/rouse-edge/examples/` и `crates/rouse-control/examples/`.

Секреты (пароль ClickHouse, токены Control plane, пароли SASL) передаются через переменные
окружения (`ROUSE_CLICKHOUSE_USER`, `ROUSE_CLICKHOUSE_PASSWORD`, `ROUSE_KAFKA_USER`,
`ROUSE_KAFKA_PASSWORD`) или файлы с правами `0600` и не попадают в логи.

## Архитектура

Проект организован как виртуальный Cargo workspace (`resolver = "3"`) из девяти крейтов:

- `crates/rouse-core` — нейтральные доменные типы: `BatchId`, `RouteSnapshot` / `RuntimeSnapshot`
  на `arc-swap`, маршруты default pool / explicit `@N`, `NodeFeedback` (EWMA);
- `crates/rouse-proto` — protobuf/tonic API `rouse.v1` (`Ingest`, `RouseEdge` с bidirectional
  `RouseStream`, кредиты и `DeliveryAck` после ответа ClickHouse) и бинарный `tcp-meow` (`RSM1`);
- `crates/rouse-codec` — контракты `Decoder`/`Transform`/`SchemaCompiler`, кодирование ClickHouse
  Native/RowBinary из Arrow, схемы Avro/JSON Schema/Protobuf (фичи `arrow`, `schemas`, `vrl`);
- `crates/rouse-store` — контракт `Outbox`, WAL `RWL1` с непрерывным чекпоинтом, дедупликация
  `RDD1`, DLQ и ограниченный `BufferPool`;
- `crates/rouse-agent` (бинарь `rouse-agent`) — composition root: HTTP/gRPC/UDP ingress
  (`RU1`/`RUA1`), `Router` (SWRR + EWMA) и `DeliveryLoop` (WAL → ClickHouse/Edge),
  опциональный `KafkaPullEngine` за фичей `kafka`, `ConfigManager` с локальным TOML/YAML
  и remote Control plane (HTTPS/NATS);
- `crates/rouse-edge` (бинарь `rouse-edge`) — reverse-proxy перед ClickHouse, семантический
  `EdgeStream` поверх gRPC и `tcp-meow`, отмена запросов через `KILL QUERY ... ASYNC`, TLS/mTLS,
  CLI (`--check-config`, `--print-default-config`);
- `crates/rouse-control` (бинарь `rouse-control`) — Control plane: манифесты бандлов с монотонным
  generation, волновой/canary-rollout с fail-closed PromQL-гейтами и ожиданием `Activated` ACK,
  HTTP API (`/v1/reports`, `/v1/reports/batch`) и опциональный NATS KV/JetStream;
- `crates/rouse-p2p` — опциональный P2P offload бандлов на `libp2p` (gossipsub + request-response
  с проверкой BLAKE3 чанков и итогового архива);
- `crates/rouse-telemetry` — lock-free примитивы и Prometheus encoder (текстовый формат 0.0.4),
  общий `OtelConfig` и опциональный OTLP/gRPC-экспортёр за фичей `otel`.

Во всех крейтах workspace действует `#![forbid(unsafe_code)]`; `anyhow` используется только в
бинарных composition roots, ошибки библиотек — на `thiserror`. Политика лицензий и источников —
`deny.toml`. Матрица сборок и релизный чек-лист описаны в [`docs/release.md`](docs/release.md),
модель угроз и лимиты — в [`docs/security.md`](docs/security.md).

### Эксплуатация `rouse-agent`

- **Порядок запуска:** валидация конфига и фич → восстановление `ConfigManager` (до bind портов) →
  открытие и `recover()` WAL → запуск `Router` и `DeliveryLoop` → поднятие `KafkaPullEngine`
  (при наличии `[[kafka_pull]]`) → bind HTTP/gRPC/UDP приёма трафика. Уже сохранённые в WAL батчи
  начинают выгружаться до открытия входящих портов.
- **Порядок graceful shutdown по `SIGINT`/`SIGTERM`:** прекращение приёма трафика → ожидание
  завершения `DeliveryLoop` (in-flight задачи дожидаются) → `router.shutdown()` → `wal.shutdown()`.
  Неожиданное завершение фонового цикла доставки или `KafkaPullEngine` завершает процесс с
  ненулевым кодом возврата (без молчаливой потери выгрузки).
- **Учётные данные ClickHouse:** адреса реплик задаются в `[[routes."<table>".pools.<pool>.replicas]]`,
  а логин/пароль по умолчанию для прямого HTTP (`RouterConfig::DirectHttp`) можно переопределить
  переменными окружения `ROUSE_CLICKHOUSE_USER` и `ROUSE_CLICKHOUSE_PASSWORD`.
- **Защита от ACK storm в Control plane:** отчёты `ApplyReport` складываются в bounded-очередь
  (64 элемента) с coalescing по `(agent_id, cohort, generation)`. Перед первой попыткой `Activated`
  выполняется случайная пауза `0..=500 мс`, а любой временный сбой отправки (всех состояний)
  повторяется с full-jitter backoff `Uniform(0, min(5 с, 50 мс * 2^attempt))`. Непрерывные
  промежуточные отчёты объединяются до 32 штук и отправляются через `POST /v1/reports/batch`
  (при ответе `404`/`405` старого Control — автоматический fallback на `POST /v1/reports`).

#### Сетевые слушатели и единый вход `ingress.listen_unified`

По умолчанию агент открывает HTTP-слушатель `listen_http` (корневой ключ, `127.0.0.1:13380`,
также обслуживает `GET /metrics`). В секции `[ingress]` (TOML) / `ingress` (YAML) можно задать
раздельные слушатели:
- `listen_grpc = "127.0.0.1:13381"` — gRPC `rouse.v1.Ingest/PushBatch`;
- `[ingress.udp]` (`listen`, `max_datagram_bytes = 1400`, `default_stream = "db.events"`,
  `udp_ack = false`) — UDP-ingress; по умолчанию работает в режиме best-effort без ACK.

Опциональное поле `ingress.listen_unified` (по умолчанию не задано) открывает **один номер порта**
сразу для TCP и UDP на одном адресе:

- **TCP-диспетчер** распознаёт протокол по первым байтам соединения: только 24-байтный preface
  HTTP/2 prior knowledge передаётся во вложенный gRPC-сервер, остальные соединения обслуживаются
  как HTTP/1.1 (`Upgrade: h2c` не согласовывается). Таймаут ожидания первых байт — 10 с; число
  одновременных TCP-соединений ограничено `max(256, 8 * ingress.max_in_flight_requests)`, соединения
  сверх лимита немедленно закрываются.
- **UDP на unified-порту** всегда работает в надёжном режиме (`udp_ack = true`): подтверждение
  `RUA1` отправляется строго после durable-записи в WAL. Максимальный размер датаграммы фиксирован
  на уровне `1400` байт, стрим по умолчанию для датаграмм без конверта `RU1` — `db.events`.
- **Ограничения совместимости:** `listen_unified` нельзя сочетать с `ingress.listen_grpc` и
  `[ingress.udp]`, а также нельзя использовать тот же порт, что и `listen_http`, при совпадающих IP
  или wildcard-адресе `0.0.0.0` / `::` у любой из сторон. Нарушение отклоняется при старте и `--lint`.
- **Hot-reload:** `listen_unified` (как и `listen_grpc`, `[ingress.udp]`) относится к startup-only
  параметрам — изменение отклоняется до перезапуска процесса. Раздельные `listen_http`,
  `listen_grpc` и `[ingress.udp]` продолжают работать без изменений.

**TOML (`[ingress]`):**

```toml
[ingress]
# Заменяет отдельные listen_grpc и [ingress.udp]; порт не должен совпадать с listen_http.
listen_unified = "127.0.0.1:13383"
max_ingress_bytes = 16777216
max_in_flight_requests = 256
durability = "GroupSync"
retry_after_secs = 1
```

**YAML (`ingress`):**

```yaml
ingress:
  listen_unified: "127.0.0.1:13383"
  max_ingress_bytes: 16777216
  max_in_flight_requests: 256
  durability: GroupSync
  retry_after_secs: 1
```

#### Нормализация адресов реплик (`ReplicaConfig.endpoint`)

В списке реплик пула (`[[routes."<table>".pools.<pool>.replicas]]` в TOML или
`routes.<table>.pools.<pool>.replicas` в YAML) поле `endpoint` допускает короткую запись
без схемы и порта. При компиляции конфигурации в `RuntimeSnapshot` адрес нормализуется:

| Запись в конфиге | Нормализованный URL |
|---|---|
| `"127.0.0.1"` / `"ch-01.internal"` | `http://127.0.0.1:8123` / `http://ch-01.internal:8123` |
| `"ch-01:9000"` | `http://ch-01:9000` |
| `"ch-01:8123/clickhouse"` / `"ch-01.internal/edge"` | `http://ch-01:8123/clickhouse` / `http://ch-01.internal:8123/edge` |
| `"::1"` или `"[::1]"` | `http://[::1]:8123` |
| `"[::1]:9000"` | `http://[::1]:9000` |
| `"http://ch:80/path"`, `"https://ch:8443/"` | без изменений (включая явные порты 80/443/8443 и пути) |

- Запись без схемы дополняется `http://` и портом `8123`, если порт явно не задан; путь сохраняется.
  Явные схемы `http://` и `https://` проверяются и используются как есть. Другие схемы (`ftp://` и т. п.),
  пустые адреса, пробелы внутри хоста, невалидные IP/DNS-имена и порты вне `1..=65535` отклоняются.
- Нормализованный URL применяется при подключении к ClickHouse/Edge, при вычислении `bundle_hash`
  (`RuntimeSnapshot::compute_bundle_hash`) и при горячей перезагрузке маршрутов, поэтому короткая
  и полная формы одного адреса дают одинаковый хеш бандла. В отличие от сетевых слушателей, адреса
  реплик входят в маршруты и обновляются через hot-reload без рестарта агента.
- Дубли внутри одного пула отклоняются (`RouteError::DuplicateEndpoint`): сравнение идёт без учёта
  схемы, хвостовых `/` и регистра хоста, поэтому `"ch"`, `"http://ch:8123"` и `"http://CH:8123/"`
  считаются одной и той же репликой.

```toml
[[routes."db.events".pools.default.replicas]]
endpoint = "127.0.0.1"   # эквивалентно "http://127.0.0.1:8123"
weight = 100
```

```yaml
routes:
  db.events:
    pools:
      default:
        replicas:
          - endpoint: "127.0.0.1" # эквивалентно "http://127.0.0.1:8123"
            weight: 100
```

#### Per-table квоты на очередь в WAL

В секции маршрута `[routes."db.table"]` (TOML) или `routes.db.table` (YAML) задаются два
необязательных поля: `max_outbox_bytes` (байты) и `max_pending_batches` (число батчей):

- **Не задано или равно `0`:** per-table ограничение отключено. Таблица делит только общий
  лимит инстанса — `max_outbox_bytes` агента (по умолчанию `8589934592`, 8 ГиБ) и глобальный
  лимит `max_pending_batches` WAL.
- **Положительное значение:** индивидуальный потолок на суммарный объём или число
  *недоставленных* записей этой таблицы в WAL.
- **Отрицательные значения:** отклоняются при парсинге конфигурации (в том числе при `--lint`).

При превышении квоты (новый кадр не помещается в `max_outbox_bytes` или `max_pending_batches`)
backpressure получает только эта таблица: HTTP-ingress возвращает `429` с заголовком
`Retry-After: 1` (интервал задаётся `ingress.retry_after_secs`), gRPC — `RESOURCE_EXHAUSTED`.
Остальные таблицы продолжают писаться, пока не исчерпан глобальный лимит WAL. Гистерезиса у
per-table квоты нет: как только объём или число недоставленных записей таблицы падает ниже
лимита, приём возобновляется сразу. Отклонённые по квоте запросы учитываются общим счётчиком
`rouse_ingress_backpressure_total`.

Учёт ведётся по фактическому размеру кадра WAL на диске (`PreparedFrame.total_len`, включая
заголовок и метаданные). Ёмкость освобождается сразу после подтверждения доставки записи или её
перевода в DLQ. Записи напрямую в DLQ (`Outbox::append_dlq`) квотой таблицы не блокируются.
Счётчики восстанавливаются после рестарта по недоставленным записям WAL. Изменение квот
применяется через hot-reload без переоткрытия WAL (учёт уже принятых записей ведётся для всех
таблиц, а формат кадров WAL v1/v2 и `BatchMetadata` не меняются).

Короткий пример TOML с двумя таблицами: `db.events` ограничена 2 ГиБ, а `db.audit` явно
использует общий лимит инстанса (`0`):

```toml
[routes."db.events"]
default_pool = "default"
policy = { type = "explicit" }
max_outbox_bytes = 2147483648  # 2 ГиБ недоставленных записей в WAL
max_pending_batches = 1024     # не более 1024 недоставленных батчей

[routes."db.events".pools.default]
compression = { Zstd = { level = 3 } }
max_in_flight = 8

[[routes."db.events".pools.default.replicas]]
endpoint = "http://127.0.0.1:8123"
weight = 100

[routes."db.audit"]
default_pool = "default"
policy = { type = "explicit" }
max_outbox_bytes = 0           # per-table лимит по байтам отключён
max_pending_batches = 0        # per-table лимит по числу батчей отключён

[routes."db.audit".pools.default]
compression = { Zstd = { level = 3 } }
max_in_flight = 8

[[routes."db.audit".pools.default.replicas]]
endpoint = "http://127.0.0.1:8123"
weight = 100
```

### Control plane и P2P offload

- **Control plane:** опциональная публикация canonical JSON-бандлов с единым BLAKE3-хешем,
  волновой rollout с fail-closed Prometheus gates и локальная атомарная активация через один
  `ConfigManager` actor (по умолчанию используется локальный TOML/YAML; архитектурное решение ADR-0004).
- **P2P offload:** опциональная раздача immutable-бандлов между узлами через `libp2p`
  (фича `p2p`, крейт `rouse-p2p`) с обязательной проверкой BLAKE3 из доверенного манифеста и
  fallback на HTTPS/NATS. Протокол и лимиты описаны в [`docs/p2p.md`](docs/p2p.md), выбор
  транспорта и бюджеты — в ADR-0005.

### OpenTelemetry-трассировка

В `rouse-agent` и `rouse-edge` реализована опциональная сквозная трассировка
`ingress → WAL → delivery → Edge → ClickHouse` (W3C Trace Context, только traces) за фичей `otel`:

```sh
cargo build --release -p rouse-agent --features otel
cargo build --release -p rouse-edge --features otel
```

Трассировка по умолчанию выключена и включается секцией `[otel]` (OTLP/gRPC на
`http://127.0.0.1:4317`). Контекст переживает перезапуск агента благодаря WAL frame v2; для sampled
INSERT-запросов в ClickHouse передаётся `log_comment` с `trace_id`/`span_id`. Метрики Prometheus не
заменяются, недоступность коллектора и переполнение очереди экспорта не блокируют доставку.

Конфигурация, таблица спанов, поиск в `system.query_log` и ограничения (drain WAL перед откатом на
сборку без `otel`, отсутствие контекста в UDP и `tcp-meow`, а также DLQ redrive) описаны в
[`docs/opentelemetry.md`](docs/opentelemetry.md); архитектурное решение — ADR-0006.

## Kafka pull-источник

В `crates/rouse-agent` реализован Kafka pull engine на `rdkafka 0.40.0` (`librdkafka 2.16.0`)
за feature-флагом `kafka`. Модуль `kafka_rdkafka` приватный: наружу экспортируются только
доменные типы `RdkafkaKafkaSource`, `KafkaRdkafkaConfig`, `KafkaPullEngine`, `KafkaPullConfig`,
`KafkaPullStats` и настройки безопасности — типы `rdkafka`/librdkafka в публичный API не выходят.

### Включение и сборка

Зависимость `rdkafka` опциональна и собирается с фичами `tokio`, `sasl`, `ssl`, `libz-static`
и OpenSSL (`openssl-sys`). Без фичи `kafka` ни `rdkafka`, ни `openssl-sys` в граф сборки не входят.

```sh
. /www/rouse/.cache/env.sh

cargo build -p rouse-agent --features kafka
cargo test -p rouse-agent --features kafka
# Полный гейт workspace:
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --all-targets --all-features
```

`env.sh` подключает локальный sysroot с Cyrus SASL (`libsasl2-dev`) через `PKG_CONFIG_PATH`,
не устанавливая пакеты в систему. Живые E2E-тесты (`tests/kafka_rdkafka_e2e.rs`) автоматически
поднимают Redpanda `v25.3.1` в Docker при наличии локального образа; без Docker/образа они
штатно пропускаются, а для внешнего PLAIN-брокера можно задать `ROUSE_KAFKA_BROKERS`.

### Как работает конвейер

- **Чтение и rebalance:** `BaseConsumer` опрашивается на выделенном потоке `rouse-kafka-poll`
  (`poll(50ms)`), стратегия назначения — `cooperative-sticky` (или `range`). При отзыве партиций
  движок ожидает `RevocationWaiter`; записи старых поколений и отозванных партиций отбрасываются
  по per-partition fencing, неподтверждённый буфер отозванных партиций сбрасывается без commit.
- **Ручной commit только после WAL:** `enable.auto.commit` и `enable.auto.offset.store` всегда
  выключены. Синхронный commit (`CommitMode::Sync` в `tokio::task::spawn_blocking` с таймаутом
  `commit_timeout`) продвигает offset партиции на `next_offset = last_durable_offset + 1` только
  после durable-записи микробатча (Arrow IPC) в `WalOutbox`. Единовременно выполняется один
  in-flight native commit.
- **Схемы и poison → DLQ:** запись декодируется по схеме из заголовка `x-rouse-schema-id`
  (JSON Schema или Avro из `RuntimeSnapshot`), а при его отсутствии — по `KafkaPullConfig::schema_id`.
  При ошибке декодирования или валидации poison-запись сохраняется в durable ingest-DLQ
  (`Outbox::append` + `mark_dlq`) до сдвига offset.
  - **Горячее обновление схем:** `KafkaPullEngine::from_snapshot` отслеживает хеш содержимого
    схем активного `RuntimeSnapshot` (локальный reload или Control plane). При его смене перед
    декодированием следующей порции записей схемы пересобираются в `tokio::task::spawn_blocking`,
    а новый реестр атомарно публикуется через `ArcSwap`; изменение только маршрутов или
    трансформаций реестр не пересобирает. Маршрутизация и метаданные WAL заполняются из того же
    снимка, по которому декодировалась порция. `BaseConsumer`, подписки/назначения партиций и
    `kafka_dedup.log` при этом не пересоздаются: in-flight записи текущей порции дорабатывают на
    своём снимке, а новые сообщения декодируются по обновлённой схеме без рестарта агента.
    Конструктор `KafkaPullEngine::new` с явно переданным реестром декодеров остаётся статическим.
- **Backpressure:** при достижении `high_watermark_pct` по in-flight записям или байтам партиции
  ставятся на `pause`, при снижении до `low_watermark_pct` возобновляются (`resume`). При переполнении
  WAL (`StorageFull`) запись повторяется с паузой `KafkaPullConfig::retry_backoff`, а commit
  откладывается до успешной записи. Режим долговечности `KafkaPullConfig::durability` принудительно
  применяется и к обычным батчам, и к DLQ.
- **Дедупликация диапазонов оффсетов (`kafka_dedup.log`):** `BatchId` зависит от границ микробатча,
  поэтому replay после рестарта со сдвинутыми границами давал бы дубли строк. `KafkaPullEngine`
  хранит для ключа `(group_id, topic, partition)` отсортированные непересекающиеся диапазоны
  `[start, end)` в append-only журнале `kafka_dedup.log` (магия `RKD1`, кадр
  `[len: u32 LE][body][BLAKE3-tag: 16B]`) в каталоге `WalOutbox`:
  - пересекающиеся и смежные диапазоны сливаются с сохранением out-of-order дыр; уже сохранённые
    записи исключаются до сборки Arrow-батча (счётчик `KafkaPullStats::deduplicated_records_total`);
  - после `ingress.submit` при `Durability::GroupSync` диапазоны пакетно фиксируются одним
    `sync_data` журнала до commit. Если все записи уже durably в WAL, повторный append пропускается
    и сразу выполняется идемпотентный commit; при `ack.deduplicated` (сбой до записи журнала)
    перед commit вызывается `WalOutbox::flush()` с ретраями;
  - оборванный хвост журнала отсекается при открытии; при превышении 256 КиБ выполняется атомарная
    компакция через `kafka_dedup.log.tmp` + `rename` + `fsync` каталога.
  - **Ограничение (at-least-once):** при жёстком падении процесса/ОС между записью в WAL и записью
    в `kafka_dedup.log` при рестарте со сдвигом границ батча возможен повтор тех же строк. В штатном
    рестарте, rebalance и сбросе группы дубли устранены.

### Schema Registry для Kafka pull

Опциональная секция `[kafka_pull.schema_registry]` включает чтение Avro, JSON Schema и Protobuf
из Confluent-совместимого реестра (Confluent Schema Registry / Redpanda) по HTTP(S). Без этой
секции поведение движка полностью прежнее (режим `Off`). Секция относится к startup-only и
изменяется только рестартом агента.

- **Формат wire:** magic-байт `0x00` + 32-bit schema ID (big-endian), для Protobuf далее следует
  zig-zag varint-путь индексов сообщения (оптимизация `0x00` = `[0]`). Режим `wire_format`:
  - `auto` (по умолчанию) — при первом байте `0x00` разбирает Confluent-заголовок строго, иначе
    использует текстовый Kafka-заголовок (`schema_id_header`, по умолчанию `x-rouse-schema-id`)
    или `schema_id` из конфигурации. Это сохраняет совместимость с raw JSON/Avro/Protobuf.
  - `required` — каждая запись обязана иметь валидный Confluent-заголовок; повреждённый framing
    отправляется в DLQ.
  - `off` — префикс не разбирается, действуют правила без Confluent wire framing.
- **Приоритет ID схемы:** валидный Confluent wire ID → Kafka-заголовок `schema_id_header`
  (одинаковые дубликаты допустимы, конфликтующие — poison) → `schema_id` по умолчанию.
  Явно указанный неизвестный ID (HTTP 404) уходит в DLQ без отката на схему по умолчанию; в DLQ
  сохраняется исходный payload вместе с Confluent-префиксом и фактически распознанный `schema_id`.
- **Subject Name Strategy (`subject_name_strategy`):** `topic_name` (`<topic>-value`, по умолчанию),
  `record_name` (полное имя Avro-записи / Protobuf-сообщения или `title` JSON Schema) и
  `topic_record_name` (`<topic>-<record-name>`). Реестр поставляет определение схемы и версию,
  а доверенный `ColumnMapping` берётся из активного `RuntimeSnapshot`: сначала ищется локальный
  шаблон с `subject == derived_subject` и максимальной числовой `version`, затем выполняется
  компиляция декодера. Скомпилированные remote-декодеры кэшируются с лимитом
  `decoder_cache_max_entries` и группируются по `(schema_id, message_name)`, поэтому несколько
  Protobuf-сообщений одного `.proto` попадают в разные WAL-батчи. Кэш инвалидируется при смене
  `schemas_content_hash` снапшота, а raw HTTP LRU реестра (`cache_max_entries`, `cache_max_bytes`)
  сохраняется между reload. Совместимая эволюция (новый schema ID) подхватывается без рестарта
  consumer group.
- **Ошибки и ретраи:** клиент делает до `max_attempts` попыток (full-jitter backoff, учёт
  `Retry-After`) с ограничением параллелизма `max_concurrent_requests`. Временные ошибки
  (connect/DNS/TLS/timeout, HTTP 408/429/5xx) ставят партиции на `pause` и повторяют всю порцию
  без DLQ и без commit. Ошибки 401/403 и прочие неожиданные 4xx останавливают движок с ошибкой,
  не отправляя порцию массово в DLQ. Битая схема, невалидный mapping или references переводят
  только записи этого schema ID в DLQ. Пароль `basic_auth` скрыт в `Debug`, URL реестра не
  попадает в labels Prometheus.

### Матрица поддерживаемых брокеров, SASL/TLS и платформ

| Режим / платформа | Конфигурация (`KafkaRdkafkaConfig`) | Статус проверки |
|---|---|---|
| PLAINTEXT | `KafkaSecurityConfig::Plaintext` (по умолчанию) | Проверен E2E на **Redpanda `v25.3.1`** в Docker (`e2e_produce_wal_dlq_commit_restart_and_rebalance`: produce → WAL/DLQ → commit → рестарт без дублей → кооперативный rebalance; `e2e_hot_schema_reload_without_consumer_restart`: горячее обновление JSON-схемы и добавление новой схемы без рестарта consumer group) |
| SASL/SCRAM-SHA-256 | `SaslPlaintext { mechanism: ScramSha256, .. }` (`SASL_PLAINTEXT`) | Проверен E2E на **Redpanda `v25.3.1`** с включённой авторизацией и ACL (`e2e_sasl_scram256_authentication`) |
| SASL/PLAIN | `KafkaSaslMechanism::Plain` (`sasl.mechanism=PLAIN`, `sasl.username`, `sasl.password`) | Поддерживается кодом через librdkafka (`SaslPlaintext` / `SaslSsl`); живой прогон не проводился. Рекомендуется только поверх TLS |
| SASL/SCRAM-SHA-512 | `KafkaSaslMechanism::ScramSha512` (`sasl.mechanism=SCRAM-SHA-512`) | Поддерживается кодом через librdkafka; живой прогон не проводился |
| TLS / mTLS | `KafkaSecurityConfig::Ssl` / `SaslSsl` → `security.protocol=SSL` / `SASL_SSL`, опциональный `ssl.ca.pem` (без него — системное хранилище CA) | Проверен unit-тестами (невалидный PEM и недоступный брокер без зависания); живой TLS-брокер в E2E не поднимался. **mTLS не поддерживается:** клиентские `ssl.certificate.pem` / `ssl.key.pem` в librdkafka-конфигурации не передаются |
| **Linux x86_64** | Rust 1.100.1 (stable), `rdkafka 0.40.0` / `librdkafka 2.16.0` | Текущий CI/стенд: unit-тесты (30), fault-тесты (7), Docker E2E (3 passed), гейт `fmt`/`clippy`/`test` зелёный. Другие платформы не проверялись |

### Пример конфигурации

Pull-источники Kafka задаются прямо в файле `rouse-agent` (`rouse-agent.toml` или
`agent.yaml`) массивом таблиц `[[kafka_pull]]` (допустим алиас `[[kafka]]`). Бинарь должен быть
собран с фичами `kafka`, `arrow` и `schemas` (входят в full-сборку); при запуске без фичи `kafka`
наличие `kafka_pull` в конфиге приводит к явной ошибке старта (`ConfigError::KafkaFeatureDisabled`).
Секции и поля `[control]`, `listen_http`, `outbox_dir`, `max_outbox_bytes`, `ingress` и
`kafka_pull` относятся к startup-only: их изменение (в том числе одновременно с изменением
маршрутов) при hot reload отклоняется до рестарта.

Ниже приведён пример со значениями по умолчанию из `crates/rouse-agent/src/config.rs` и `pipeline.rs`.

**TOML (`rouse-agent.toml`):**

```toml
[[kafka_pull]]
stream = "db.events"            # целевой поток: db.table или db.table@N
# explicit_shard = 0            # опционально: явный номер шарда
schema_id = 1                   # схема по умолчанию без заголовка x-rouse-schema-id
bootstrap_servers = "kafka-1:9093,kafka-2:9093"
group_id = "rouse-events-cg"    # участвует в BatchId и ключе kafka_dedup.log
topics = ["events"]
client_id = "rouse-agent"
auto_offset_reset = "Earliest"  # Earliest | Latest | None
durability = "GroupSync"        # GroupSync | Relaxed
retry_backoff_ms = 200          # пауза перед повтором при StorageFull / сбое commit
session_timeout_ms = 30_000     # session.timeout.ms
max_poll_interval_ms = 300_000  # max.poll.interval.ms
revocation_timeout_ms = 10_000  # ожидание RevocationWaiter (< max_poll_interval)
commit_timeout_ms = 15_000      # таймаут ручного CommitMode::Sync

[kafka_pull.lag_limits]
max_in_flight_records = 10_000
max_in_flight_bytes = 134_217_728 # 128 МиБ
high_watermark_pct = 80
low_watermark_pct = 50
channel_capacity = 128

[kafka_pull.batch_limits]
max_records = 512
max_bytes = 4_194_304           # 4 МиБ
max_wait_ms = 20

# Пример SASL/SCRAM-SHA-256 поверх TLS (KafkaSecurityConfig::SaslSsl)
[kafka_pull.security.SaslSsl]
mechanism = "ScramSha256"       # Plain | ScramSha256 | ScramSha512
username = "rouse-agent"
password = "<подставить-из-защищенного-хранилища>"
# ca_pem = """-----BEGIN CERTIFICATE-----
# ...
# -----END CERTIFICATE-----"""  # опционально; без ca_pem используется системный CA

# Опционально: Confluent Schema Registry / Redpanda (Avro, JSON Schema, Protobuf)
[kafka_pull.schema_registry]
url = "http://127.0.0.1:8081"   # допускается path prefix; query/fragment запрещены
wire_format = "auto"            # auto | required | off
subject_name_strategy = "topic_name" # topic_name | record_name | topic_record_name
schema_id_header = "x-rouse-schema-id"
connect_timeout_ms = 3000
request_timeout_ms = 10000
max_attempts = 3
max_concurrent_requests = 4
cache_max_entries = 1024
cache_max_bytes = 67108864      # 64 МиБ raw LRU
decoder_cache_max_entries = 1024
negative_cache_ttl_ms = 5000    # TTL negative-кэша 404
# ca_pem = "<PEM корневого CA>" # опционально для HTTPS
# [kafka_pull.schema_registry.basic_auth]
# username = "sr-reader"
# password = "<подставить-из-защищенного-хранилища>"
```

**YAML (`agent.yaml`):**

```yaml
kafka_pull:
  - stream: "db.events"
    # explicit_shard: 0
    schema_id: 1
    bootstrap_servers: "kafka-1:9093,kafka-2:9093"
    group_id: "rouse-events-cg"
    topics: ["events"]
    client_id: "rouse-agent"
    auto_offset_reset: Earliest
    durability: GroupSync
    retry_backoff_ms: 200
    session_timeout_ms: 30000
    max_poll_interval_ms: 300000
    revocation_timeout_ms: 10000
    commit_timeout_ms: 15000
    lag_limits:
      max_in_flight_records: 10000
      max_in_flight_bytes: 134217728
      high_watermark_pct: 80
      low_watermark_pct: 50
      channel_capacity: 128
    batch_limits:
      max_records: 512
      max_bytes: 4194304
      max_wait_ms: 20
    security: !SaslSsl
      mechanism: ScramSha256
      username: "rouse-agent"
      password: "<подставить-из-защищенного-хранилища>"
      # ca_pem: |
      #   -----BEGIN CERTIFICATE-----
      #   ...
      #   -----END CERTIFICATE-----
    schema_registry:
      url: "http://127.0.0.1:8081"
      wire_format: auto             # auto | required | off
      subject_name_strategy: topic_name # topic_name | record_name | topic_record_name
      schema_id_header: "x-rouse-schema-id"
      connect_timeout_ms: 3000
      request_timeout_ms: 10000
      max_attempts: 3
      max_concurrent_requests: 4
      cache_max_entries: 1024
      cache_max_bytes: 67108864     # 64 МиБ raw LRU
      decoder_cache_max_entries: 1024
      negative_cache_ttl_ms: 5000   # TTL negative-кэша 404
      # ca_pem: "<PEM корневого CA>"
      # basic_auth:
      #   username: "sr-reader"
      #   password: "<подставить-из-защищенного-хранилища>"
```

**Инициализация в коде (для кастомных декодеров, например Protobuf):**

```rust
use rouse_agent::{
    IngressConfig, KafkaPullConfig, KafkaPullEngine, KafkaRdkafkaConfig, KafkaSaslMechanism,
    KafkaSecurityConfig, RdkafkaKafkaSource,
};
use rouse_core::SchemaId;
use std::env;

let mut kafka_cfg = KafkaRdkafkaConfig::new(
    "kafka-1:9093,kafka-2:9093",
    "rouse-events-cg",
    vec!["events".to_owned()],
);
kafka_cfg.security = KafkaSecurityConfig::SaslSsl {
    mechanism: KafkaSaslMechanism::ScramSha256,
    username: env::var("ROUSE_KAFKA_USER")?,
    password: env::var("ROUSE_KAFKA_PASSWORD")?,
    ca_pem: None, // None — системное хранилище CA
};
let source = RdkafkaKafkaSource::new(kafka_cfg)?;
let pull_cfg = KafkaPullConfig::new("db.events", "rouse-events-cg", SchemaId(1));
let engine = KafkaPullEngine::from_snapshot(
    source.into(),
    outbox,          // WalOutbox
    snapshot_store,  // Arc<SnapshotStore> со схемами
    IngressConfig::default(),
    pull_cfg,
    cancel.clone(),
)?;
// engine.run().await — чтение, запись в WAL/DLQ и ручной commit offsets.
```

## Статус проекта

Текущая версия — **1.2.0**. Все девять крейтов workspace реализованы, обязательный гейт
(`./scripts/verify.sh`) проходит `cargo fmt`, `cargo clippy`, `cargo test`, `cargo deny` и `cargo audit`.

Реализованные возможности Rouse 2.0:
- приём батчей по HTTP, gRPC и UDP (`RU1`/`RUA1`) и чтение из Kafka с ручным commit после WAL,
  дедупликацией диапазонов смещений и Confluent Schema Registry;
- долговечный WAL `RWL1` с `GroupSync`, восстановлением после перезапуска и дедупликацией `RDD1`;
- кодирование ClickHouse Native/RowBinary из Arrow, декодирование Avro/JSON Schema/Protobuf,
  VRL-трансформации и durable DLQ;
- доставка через `rouse-edge` по gRPC `RouseStream` и `tcp-meow` (`RSM1`) с кредитным окном,
  отменой запросов через `KILL QUERY ... ASYNC` и TLS/mTLS;
- опциональный Control plane (`rouse-control`) с canary-rollout, PromQL-гейтами, HTTPS/NATS
  и P2P-раздачей бандлов через `rouse-p2p`;
- метрики Prometheus (`/metrics`) и сквозная OpenTelemetry-трассировка за фичей `otel`.

### Нагрузочный soak-тест

В [`docs/soak-test.md`](docs/soak-test.md) приведены результаты 4,48-часового прогона Rouse v1.2.0
под нагрузкой по HTTP, gRPC и Kafka (ClickHouse 25.8 и Redpanda v25.3.1 в Docker) с перезапуском
`rouse-edge` и 45-секундной остановкой ClickHouse: без отказов ingress backpressure, без записей
в DLQ и без потерь или дублей (`count() == uniqExact(id)`).

### Известные ограничения

- **Kafka pull:** гарантия at-least-once — при жёстком падении процесса или ОС между записью в WAL
  и фиксацией `kafka_dedup.log` после рестарта со сдвигом границ батча возможен повтор строк.
- **Kafka TLS:** mTLS (клиентские сертификат и ключ) в текущей версии не поддерживается.
- **OpenTelemetry:** перед откатом на бинарь без фичи `otel` требуется drain traced WAL frame v2;
  UDP и `tcp-meow` не переносят trace-контекст, redrive из DLQ начинает новый трейс.
- **Платформа:** релизные сборки и E2E-тесты проверялись на Linux x86_64.
