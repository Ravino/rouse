# OpenTelemetry-трассировка Rouse 2.0

Rouse 2.0 поддерживает опциональную сквозную OpenTelemetry-трассировку пути батча
`ingress → WAL → delivery → Edge → ClickHouse`. Используются **только traces**: экспорт идёт по
OTLP/gRPC на `http://127.0.0.1:4317` по умолчанию. Существующие lock-free метрики
Prometheus/VictoriaMetrics в `rouse-telemetry` не заменяются и не переносятся в OpenTelemetry SDK.

Архитектурное решение зафиксировано в ADR-0006; спецификация изложена в этом документе.

## Сборка

Трассировка включается Cargo-фичей `otel`, которая не входит в сборку по умолчанию. При сборке без
`otel` OTel-зависимости и код экспорта отсутствуют, а WAL остаётся строго в формате v1.

Команды выполняются из корня `/www/rouse` с локальным тулчейном:

```sh
. /www/rouse/.cache/env.sh

# Агент и Edge с OpenTelemetry (стандартный набор фич + otel)
cargo build --release -p rouse-agent --features otel
cargo build --release -p rouse-edge --features otel

# Минимальный агент без Kafka/VRL/NATS, но с трассировкой
cargo build --release -p rouse-agent --no-default-features --features clickhouse,otel

# Профильные проверки
cargo clippy -p rouse-agent --all-targets --features otel -- -D warnings
cargo test -p rouse-store --all-targets --features otel
cargo test -p rouse-agent --all-targets --features otel
cargo test -p rouse-edge --all-targets --features otel
```

Транспорт экспорта — OTLP/gRPC поверх `tonic` 0.14 (`opentelemetry-otlp` 0.33.1, `tracing-opentelemetry`
0.34.0). Поддерживаются endpoint'ы `http://` и `https://` (для `https://` включается TLS с
webpki-корнями без downgrade на HTTP). Подходит любой OTLP/gRPC-совместимый коллектор,
например OpenTelemetry Collector или Jaeger v2.

## Конфигурация

Секция `[otel]` опциональна, доступна в TOML и YAML конфигах `rouse-agent` и `rouse-edge`.
Её отсутствие или `enabled = false` полностью отключает трассировку: SDK не инициализируется,
сетевой канал не создаётся, в WAL записываются только кадры v1. Секция относится к
**startup-only**: изменение, добавление или удаление `[otel]` при горячей перезагрузке конфигурации
отклоняется — требуется перезапуск процесса.

Пример для агента (`service_name = "rouse-agent"` по умолчанию):

```toml
[otel]
enabled = true
endpoint = "http://127.0.0.1:4317"
protocol = "grpc"
service_name = "rouse-agent"
sample_ratio = 1.0
max_queue_size = 2048
max_export_batch_size = 512
scheduled_delay_ms = 1000
export_timeout_ms = 2000
shutdown_timeout_ms = 2000
```

Для Edge секция идентична, отличается только имя сервиса по умолчанию:

```toml
[otel]
enabled = true
endpoint = "http://127.0.0.1:4317"
protocol = "grpc"
service_name = "rouse-edge"
sample_ratio = 1.0
max_queue_size = 2048
max_export_batch_size = 512
scheduled_delay_ms = 1000
export_timeout_ms = 2000
shutdown_timeout_ms = 2000
```

Закомментированные примеры секции есть в `crates/rouse-agent/examples/agent.toml`,
`crates/rouse-agent/examples/agent.yaml` и `crates/rouse-edge/examples/edge.toml`.
Флаги `rouse-agent --lint` и `rouse-edge --check_config` проверяют секцию без запуска SDK и
подключения к коллектору.

### Параметры `[otel]`

| Параметр | По умолчанию | Описание и ограничения |
|---|---|---|
| `enabled` | `true` | Включает трассировку при наличии секции. В сборке **без** фичи `otel` значение `true` вызывает явную ошибку старта `OtelConfigError::FeatureDisabled`; `false` и отсутствие секции работают в обеих сборках |
| `endpoint` | `http://127.0.0.1:4317` | Адрес OTLP/gRPC-коллектора. Абсолютный URL со схемой `http` или `https` и хостом, без userinfo, query и fragment |
| `protocol` | `"grpc"` | Единственный поддерживаемый протокол — OTLP/gRPC. Неизвестное значение отклоняется при разборе конфигурации |
| `service_name` | `"rouse-agent"` / `"rouse-edge"` | Значение resource-атрибута `service.name` (задаётся бинарём). Непустая строка до 128 байт без управляющих символов. В resource также экспортируются `service.version` и `service.namespace = "rouse"` |
| `sample_ratio` | `1.0` | Доля локально сэмплируемых корневых трейсов: конечное число в диапазоне `0.0..=1.0`. Применяется `ParentBased(TraceIdRatioBased(...))`: флаг сэмплирования валидного удалённого родителя имеет приоритет |
| `max_queue_size` | `2048` | Ёмкость очереди `BatchSpanProcessor` в спанах (`> 0`). При заполнении новые спаны отбрасываются без блокировки доставки |
| `max_export_batch_size` | `512` | Максимальный размер пакета за одну отправку (`0 < max_export_batch_size <= max_queue_size`) |
| `scheduled_delay_ms` | `1000` | Максимальный интервал фоновой выгрузки пакета в миллисекундах (`> 0`) |
| `export_timeout_ms` | `2000` | Таймаут одной выгрузки OTLP-экспортёра в миллисекундах (`0 < export_timeout_ms <= 60000`) |
| `shutdown_timeout_ms` | `2000` | Ожидание финального flush при штатном завершении в миллисекундах (`0 < shutdown_timeout_ms <= 30000`) |

### Graceful shutdown

После остановки data plane (ingress, Kafka, delivery, WAL) агент и Edge завершают оставшиеся спаны и
вызывают `shutdown_with_timeout` на выделенном потоке. Общее ожидание ограничено сверху величиной
`shutdown_timeout_ms + 250 мс`. При превышении лимита пишется предупреждение в журнал, процесс
завершается штатно; ошибка или таймаут экспорта не меняют код возврата.

## Модель спанов

Все спаны создаются в instrumentation scope `rouse` с версией пакета на уровне `INFO` (без
enter/close-событий в текстовом журнале). В атрибуты не попадают сырые SQL-запросы и query string,
тела батчей, ключи и значения Kafka, произвольные заголовки, `traceparent`/`tracestate`, пароли и
текст ошибок ClickHouse. Ошибки обозначаются `status = Error` и стабильным классом `error.type`.

| Спан | Kind | Родитель / связи | Назначение и ключевые атрибуты |
|---|---|---|---|
| `rouse.ingress.receive` | `Server` (HTTP, gRPC), `Internal` (UDP) | Удалённый W3C-контекст из headers/metadata; для каждой UDP-датаграммы — новый root | Приём батча агентом (`POST /v1/batches`, `POST /write`, `Ingest/PushBatch`, UDP). Завершается после durable ACK или ошибки. Атрибуты: `rouse.transport`, `rouse.stream`, `rouse.batch_id`, `rouse.payload_bytes`, `rouse.row_count` |
| `rouse.ingress.decode` | `Internal` | `rouse.ingress.receive` | Разбор wire-формата входного батча. Атрибуты: `rouse.format`, `rouse.schema_id` |
| `rouse.wal.append` | `Internal` | `rouse.ingress.receive` или `rouse.kafka.process` | Единственный канонический спан записи в Outbox внутри `WalOutbox::append`. Его контекст сохраняется в WAL frame v2. Атрибуты: `rouse.batch_id`, `rouse.durability`, `rouse.frame_bytes`, `rouse.deduplicated` |
| `rouse.wal.group_sync` | `Internal` | Новый root; ссылки на `rouse.wal.append` группы (до 128, избыток — `rouse.trace_links_dropped`) | Групповая синхронизация WAL (`GroupSync`) в потоке WAL actor. Атрибуты: `rouse.wal.group_commands`, `rouse.wal.group_bytes`, `rouse.wal.sync_result`; события `segment_fdatasync`, `dedup_fdatasync` |
| `rouse.kafka.process` | `Consumer` | Один уникальный parent из headers записей; при нескольких — root + links (до 128); без headers — root | Обработка непустой порции Kafka pull. Пустой poll спанов не создаёт. Атрибуты: `messaging.system.name="kafka"`, `messaging.operation.name/type="process"`, `messaging.batch.message_count`, `messaging.destination.name`, `messaging.kafka.partition` (при общих топике/партиции) |
| `rouse.kafka.decode` | `Internal` | Контекст записи Kafka или `rouse.kafka.process` | Декодирование записи по схеме/wire-формату. Атрибуты: `messaging.destination.name`, `messaging.kafka.partition`, `messaging.kafka.offset` |
| `rouse.kafka.commit` | `Client` (`settle`) | Отдельный root; ссылки на `process` и `decode`-спаны порции (до 128, избыток — `rouse.trace_links_dropped`) | Создаётся только после успешного `commit_offsets`. Связь с обработанной порцией выполнена через links, поэтому его `trace_id` отличается от `trace_id` записей |
| `rouse.delivery` | `Internal` | Контекст `rouse.wal.append` из WAL (сохраняется после restart); иначе root | Доставка записи из WAL: подготовка, повторные попытки, backoff, запись в DLQ. Событие `retry_scheduled` (`rouse.attempt`, `retry_delay_ms`, `error.type`). Атрибуты: `rouse.batch_id`, `rouse.stream`, `rouse.sequence`, `rouse.pool` |
| `rouse.delivery.encode` | `Internal` | `rouse.delivery` | Перекодирование батча в выходной формат перед отправкой. Атрибуты: формат, число строк, размер в несжатом виде |
| `rouse.ch_insert_attempt` | `Client` | `rouse.delivery` (прямой INSERT Agent) или `rouse.edge.batch` (Edge) | Одна попытка HTTP INSERT в ClickHouse. На retry создаётся новый спан и новый `query_id`, но сохраняются `trace_id` и `insert_deduplication_token`. Атрибуты: `db.system="clickhouse"`, `db.operation.name="INSERT"`, `rouse.pool`, `rouse.attempt`, `ch.query_id`, `rouse.target` |
| `rouse.edge.stream` | `Client` на Agent / `Server` на Edge | Отдельный trace через начальные gRPC metadata | Жизненный цикл bidi-потока `RouseStream`. Не является родителем спанов батчей. Атрибуты: транспорт, согласованные лимиты |
| `rouse.edge.batch` | `Server` | Поля `BatchFrame.traceparent` / `BatchFrame.tracestate`; для `tcp-meow` — новый root | Приём одного мультиплексированного батча на Edge. Некорректный или пустой контекст создаёт root без отклонения кадра. Атрибуты: транспорт, `rouse.batch_id`, sequence, размер |
| `rouse.edge.http_proxy` | `Server` | Удалённый HTTP-родитель из заголовков запроса | Входящий запрос HTTP reverse-proxy Edge. Атрибуты: метод, статический маршрут (без query string) |
| `rouse.edge.clickhouse` | `Client` | `rouse.edge.http_proxy` | Исходящий HTTP-запрос к ClickHouse от reverse-proxy. Входящие `traceparent`/`tracestate` заменяются контекстом этого спана. Атрибуты: `db.system="clickhouse"`, `ch.query_id` (если есть), HTTP-статус |

### Распространение контекста

- **HTTP и unary gRPC агента:** W3C `traceparent`/`tracestate` извлекаются до чтения тела.
  Некорректный `traceparent` игнорируется вместе с `tracestate` (создаётся новый root), некорректный
  или слишком длинный `tracestate` отбрасывается без потери валидного `traceparent`. В ответные
  заголовки HTTP/gRPC контекст не добавляется. Запросы к `/metrics`, ответы 404 и не-POST методы
  бизнес-спанов не создают.
- **gRPC `RouseStream` (Agent ↔ Edge):** начальные metadata потока несут контекст
  `rouse.edge.stream`. Для каждого батча Agent записывает контекст текущего `ch_insert_attempt` в
  additive-поля `BatchFrame.traceparent` (4) и `BatchFrame.tracestate` (5). Старые версии Edge
  игнорируют эти поля; отсутствие поддержки не препятствует доставке. Сборка Edge с фичей `otel`
  объявляет диагностическую возможность `CapabilitiesResponse.features["trace_context"] = "w3c-v1"`.
- **UDP и `tcp-meow`:** бинарные форматы не изменены и не несут trace-контекста — для каждой
  UDP-датаграммы и каждого Meow-батча создаётся независимый root.
- **Kafka pull:** контекст извлекается из существующих Kafka record headers (`traceparent`,
  `tracestate`). Порция без заголовков получает новый root.
- **Дубликаты `batch_id`:** повторный ingress создаёт собственные `receive` и `wal_append` с
  `rouse.deduplicated = true`, но не запускает вторую ветку `rouse.delivery`.

## Связь с ClickHouse `system.query_log`

Для **sampled**-спанов `ch_insert_attempt` Rouse добавляет в запрос INSERT HTTP-настройку ClickHouse:

```text
log_comment = rouse_trace=<32 lowercase hex trace_id>;rouse_span=<16 lowercase hex span_id>
```

Пример запроса для поиска запросов, относящихся к трейсу:

```sql
SELECT query_id, query_duration_ms, exception_code, log_comment
FROM system.query_log
WHERE position(log_comment, 'rouse_trace=<32hex>') > 0;
```

Где `<32hex>` — идентификатор трейса в нижнем регистре (например, `rouse_trace=4bf92f3577b34da6a3ce929d0e0e4736`).

Особенности:

- Для каждой повторной попытки `ch_insert_attempt` создаётся новый `span_id` и новый уникальный
  `query_id`, тогда как `trace_id` остаётся прежним. Встраивать trace ID в сам `query_id` не нужно.
- Для **unsampled**-контекста `log_comment` не добавляется: экспортируемых спанов у такой ветки нет.
- В generic HTTP reverse-proxy Edge существующий клиентский `log_comment` сохраняется и дополняется
  токенами через `;`, если итоговая длина не превышает 1024 байт. При превышении значение клиента не
  обрезается и передаётся как есть, а на спане проставляется `rouse.trace_correlation = "query_id_only"`.
- Записи в `system.query_log` доступны **только при включённом логировании запросов в ClickHouse**
  (`log_queries = 1` / настройка `query_log`). Если логирование запросов отключено, связь доступна
  только в коллекторе трейсов по W3C-заголовкам, которые Rouse также передаёт в запросе к ClickHouse.

## Эксплуатационные ограничения

1. **WAL frame v2 и откат на сборку без `otel`.** Запись с trace-контекстом сохраняется в WAL frame v2
   (блок `trace_id` + `span_id` + `trace_flags` + `tracestate` после `BatchMetadata`). Сборка с фичей
   `otel` читает оба формата (v1 и v2); кадры без контекста остаются побайтово идентичными v1.
   **Сборка без фичи `otel` принимает только WAL v1.** Перед отключением фичи или откатом на бинарь
   без `otel` необходимо доставить (drain) все traced-записи WAL: кадр v2 будет отклонён старой
   сборкой как неподдерживаемый/повреждённый. Ограничение касается только внутреннего WAL Rouse 2.0.
2. **UDP и `tcp-meow` не переносят контекст.** Их форматы не изменены: каждый батч или датаграмма
   начинает новый root-трейс. Приёмный `receive` в агенте связывает такой батч с последующей
   доставкой внутри Rouse, но родительского внешнего трейса у него нет.
3. **DLQ не сохраняет trace-контекст.** Переход записи в DLQ фиксируется спаном `rouse.delivery` до
   записи в файл, однако повторная отправка (redrive) из DLQ после перезапуска процесса начинает
   новый трейс.
4. **Потеря спанов при перегрузке или сбое коллектора.** `BatchSpanProcessor` использует ограниченную
   очередь и неблокирующую отправку: при переполнении спаны удаляются (SDK сообщает о первом drop и
   суммарном числе потерь при shutdown), не задерживая data plane. Недоступность или зависание
   коллектора не влияет на старт процесса, durable ACK, запись в WAL, повторные попытки INSERT и
   commit смещений Kafka.
5. **Best-effort наблюдаемость, а не надёжный транспорт.** OpenTelemetry-трассировка предназначена
   для диагностики задержек и ошибок, а не для аудита или гарантированной доставки событий.
   Полный сэмплинг (`sample_ratio = 1.0`) на высокой нагрузке увеличивает расход CPU и памяти;
   для продукционных профилей нагрузки выбирайте `sample_ratio` с учётом нагрузочного тестирования.

## Статус проверок

Реализация и живой E2E завершены 2026-12-17. Проверки `cargo fmt`, `cargo clippy` и `cargo test`
в режимах по умолчанию и с `--features otel` пройдены, граф зависимостей с `otel` собирается на
MSRV Rust 1.89 (базовый workspace; полная сборка `--all-features` с `vrl` требует Rust 1.95+),
`cargo-deny` успешен.

Живой E2E (`crates/rouse-agent/tests/otel_live_e2e.rs` и `otel_live_stream_e2e.rs`, in-process
OTLP/gRPC коллектор и mock ClickHouse) подтвердил:

- сквозную иерархию `receive → wal.append → delivery → Agent ch_insert_attempt → Edge edge.batch →
  Edge ch_insert_attempt` и отдельный stream-трейс `RouseStream`;
- перезапуск Agent с недоставленной записью: трейс продолжается из WAL v2 с тем же `trace_id`,
  корректным `log_comment` и ссылкой `group_sync`;
- доставку при недоступном OTLP-коллекторе (HTTP 202, запись в ClickHouse, штатное завершение
  по SIGTERM с кодом 0) и отсутствие спанов/`log_comment` при `enabled = false`.

В ходе приёмки обнаруженный дефект аварийного завершения (SIGABRT в `ContextGuard::drop` из-за
удержания ручного `Entered`-guard через `.await`) устранён переводом асинхронных участков на
`OtelSpan::instrument(...).await`. Финальный прогон `./scripts/verify.sh`:
**775 passed / 0 failed / 2 ignored**.
