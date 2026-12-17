# Модель угроз и безопасность Rouse 2.0

## Область действия и принципы

Rouse принимает недоверенные данные по сети (HTTP, gRPC, UDP, Kafka) и взаимодействует с
Control plane и ClickHouse. Все крейты Rouse 2.0 собираются с `#![forbid(unsafe_code)]`.
Внешние данные разбираются через `Result` без паник; `unwrap`/`expect` допускаются только в
тестах и в инвариантах, доказанных типами. Добавление `unsafe` требует отдельного архитектурного
решения (ADR) и согласования с пользователем.

## Модель угроз

| Компонент / граница | Угроза | Меры защиты |
|---|---|---|
| **HTTP / gRPC / UDP ingress** | Переполнение памяти телом запроса, медленный клиент (slowloris), флуд UDP-датаграмм, некорректный Arrow IPC / Meow / JSON | Лимиты `max_ingress_bytes`, `max_in_flight_requests`, `max_in_flight_body_bytes`; семафоры слотов захватываются до чтения тела; UDP MTU-лимит `max_datagram_bytes` и bounded-очередь воркеров; единый `listen_unified` ограничивает TCP-соединения значением `max(256, 8 * max_in_flight_requests)` и таймаутом preface 10 с (UDP ACK на unified-порту — только после записи в WAL); preflight-проверка длин Arrow IPC до обращения к FlatBuffers |
| **WAL / диск** | Повреждение сегмента при сбое питания, подмена `checkpoint.bin`/`dlq.log`, исчерпание диска, replay дублей, исчерпание очереди одной таблицей | CRC32C кадров, карантин повреждённых сегментов, непрерывный чекпоинт `contiguous_sequence`, лимиты `max_wal_bytes`/`max_frame_bytes`, гистерезис глобального backpressure, изолированные per-table квоты `max_outbox_bytes`/`max_pending_batches` (без гистерезиса, см. README); `insert_deduplication_token` в ClickHouse и журнал `kafka_dedup.log` |
| **Control plane → Agent** | Подмена бандла конфигурации, откат на старое/чужое поколение, ACK storm при массовом восстановлении агентов | Content-addressed бандлы с проверкой BLAKE3 и лимитом размера; монотонный `generation` и fencing через `expected_active_hash`; доверенная доставка манифестов только по HTTPS или NATS; случайный джиттер `Activated` (0..500 мс) и full-jitter ретраи всех отчётов |
| **Agent → Control plane** | Утечка bearer-токена, зависание актора при недоступности Control, переполнение очереди отчётов | Токен только в заголовке `Authorization`; отправка отчётов вынесена в фоновый воркер с bounded-очередью (64) и coalescing по поколению; plain HTTP разрешён только для loopback-адресов |
| **Kafka pull** | Отравленная запись (poison record), потеря offset при ребалансировке, компрометация брокера | Durable ingest-DLQ для poison-записей; ручной `CommitMode::Sync` только после записи в WAL; fencing по поколению назначения; SASL (PLAIN/SCRAM-SHA-256/512) и TLS через librdkafka |
| **Цепочка поставок** | Вредоносная зависимость или git-репозиторий, уязвимости в crates.io | `deny.toml` разрешает только `crates.io`, запрещает `unknown-registry`/`unknown-git`, проверяет лицензии и RustSec; `cargo-deny` и `cargo-audit` запускаются в `./scripts/verify.sh` |

## Криптография и секреты

- **BLAKE3** используется для адресации бандлов конфигурации. Важно: сам по себе хеш обеспечивает
  целостность только при доверенной доставке ожидаемого хеша (по HTTPS или через защищённый NATS).
  Бандл — это данные, а не исполняемый код; тем не менее скомпрометированный Control plane может
  изменить маршруты или схемы, поэтому канал Control → Agent обязан быть доверенным.
- **TLS:** HTTP-клиенты и серверы используют `rustls` (без OpenSSL на пути HTTP ingress/Control/Edge).
  Plain HTTP в `ControlConfig` принимается только для loopback (`127.0.0.1`, `::1`).
- **Секреты:** пароли ClickHouse передаются через `ROUSE_CLICKHOUSE_USER` / `ROUSE_CLICKHOUSE_PASSWORD`
  или конфигурационный файл с правами `0600`; токены Control и пароли SASL не попадают в логи.
  В конфигурационных файлах и примерах не должно быть боевых секретов.

## Native-зависимости в full-сборке

Минимальная сборка `rouse-agent --no-default-features --features clickhouse` не содержит
`rdkafka`, `librdkafka`, `openssl-sys` и `cmake`. В full-сборке (`kafka`) подключается
`rdkafka 0.40` / `librdkafka 2.16` с фичами `tokio`, `sasl`, `ssl`, `libz-static`:
- это нативный C/C++ код вне границы `#![forbid(unsafe_code)]` (исключение ADR-0003);
- типы `rdkafka` не выходят за пределы приватного модуля `kafka_rdkafka`;
- сборка `librdkafka` и OpenSSL выполняется статически внутри `target/`, без установки пакетов
  в систему.

## Проверка устойчивости декодеров

Файлы `crates/rouse-store/tests/m14_fuzz_smoke.rs` и `crates/rouse-agent/tests/m14_fuzz_smoke.rs`
проверяют на случайных и структурно повреждённых входах:
- восстановление WAL (`wal-*.seg`, `checkpoint.bin`, `dlq.log`) — отсутствие паник, зависаний и
  выделения памяти сверх `max_frame_bytes`;
- `MeowFrame::decode`, `decode_arrow_ipc`, JSON `DesiredManifest`/`ApplyReport` и живой UDP-конверт
  `RU1` — корректную обработку усечений, подмены длин и глубокой вложенности.
