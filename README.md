# Rouse

Rouse — самостоятельный open-source прокси/батчер записи в ClickHouse на Rust (версия `1.4.1`).
Принимает записи по HTTP, gRPC и UDP, читает потоки из Kafka, буферизует их в дисковом WAL или в
оперативной памяти (настраивается для каждой таблицы), склеивает мелкие кадры в крупные пачки и
доставляет их в ClickHouse напрямую или через reverse-proxy `rouse-edge`.

Ключевые свойства:
- безопасность и предсказуемая конкурентность: `#![forbid(unsafe_code)]` во всех крейтах workspace,
  асинхронный рантайм Tokio и акторная модель хранилища без глобальных мьютексов;
- настоящий батчинг вместо режима «1 кадр = 1 INSERT»: включённый по умолчанию post-WAL coalescer
  объединяет клиентские пуши и порции Kafka pull одного маршрута в общий `INSERT` с порогами по
  строкам, байтам и времени ожидания;
- долговечность и дедупликация: для таблиц со `storage: "disk"` (по умолчанию) write-ahead log
  `RWL1` с групповой синхронизацией (`GroupSync`), непрерывный чекпоинт, дедупликация `RDD1` и
  `insert_deduplication_token` в ClickHouse, durable DLQ для неразбираемых записей; для эфемерных
  таблиц доступно хранение `storage: "memory"` в RAM с режимом ACK `Durability::Relaxed` и
  принудительным сбросом DLQ на диск;
- каноническая нормализация push до записи в очередь (JSON, `raw_lines`, `row_binary`, Arrow IPC,
  Avro/Protobuf/JSON Schema из Schema Registry) к единому Arrow IPC, явные списки колонок и цели
  `db.table@N(cols)`;
- строгая валидация входных данных и конфигурации (TOML/YAML, проверка `--lint` / `--check-config`).

## Возможности

- **Приём записей (`rouse-agent`):** HTTP (`POST /v1/batches`, `POST /write`), gRPC
  (`rouse.v1.Ingest/PushBatch`), UDP с бинарным конвертом `RU1` и опциональным ACK `RUA1`
  (раздельные слушатели или единый порт `ingress.listen_unified`), а также pull-источник
  Kafka (`rdkafka`) с ручным commit смещений только после записи в WAL.
- **Кодирование и схемы (`rouse-codec`):** декодирование Arrow IPC, JSON, Avro, Protobuf и JSON Schema
  (включая Confluent Schema Registry), VRL-трансформации, кодирование в ClickHouse Native и
  RowBinary (в том числе со сжатием Zstd/LZ4).
- **Батчинг и буферизация:** post-WAL coalescer (`[batching]`, включён по умолчанию) склеивает
  кадры одного потока/маршрута и набора колонок перед `INSERT` в ClickHouse; бэкенд очереди
  выбирается per-table — дисковый WAL (`storage: "disk"`) или RAM (`storage: "memory"`,
  лимиты `[memory_store]`, backpressure `429`/`RESOURCE_EXHAUSTED`, durable DLQ на диске).
- **Маршрутизация и балансировка:** независимые пулы реплик, явные шарды `db.table@N` и цели
  со списком колонок `db.table@N(c1,c2)`, взвешенный выбор реплик SWRR с адаптивной обратной
  связью EWMA и circuit breaker, а также per-table квоты на очередь (`max_outbox_bytes`,
  `max_pending_batches`).
- **Возобновление доставки после простоя ClickHouse:** кадры, ушедшие в отложенный повтор по
  временной ошибке или backpressure, дожидаются штатного экспоненциального `due` с джиттером.
  Без серверного `Retry-After` этот `due` в `PendingReread` и так ограничен капом базового backoff
  `MAX_PENDING_REREAD_BACKOFF = 5 с` (до джиттера); длинные ожидания до 30 с (потолок учёта
  `Retry-After` сервера) возникают прежде всего при серверном `Retry-After` и во внешних циклах
  повтора пачки. Пробник ускоряет именно такие длинные ожидания — с ~25–30 с после восстановления
  CH до ~2–4 с (для более коротких пауз дополнительно срезает хвост текущего `due`).
  Пока в `PendingReread` есть такие кадры и хотя бы одному из них разрешено досрочное пробуждение,
  цикл доставки раз в 2 с выполняет одиночный (single-flight) лёгкий `GET /ping` с таймаутом 0,8 с
  (без занятия семафора `INSERT` и без метрик доставки, в том числе пока все слоты `max_concurrency`
  заняты зависшими `INSERT`). Успешный `/ping` переносит ожидающие `due` на ближайшее время с
  разбросом 0–250 мс, не сбрасывая счётчик раундов backoff. Чтобы здоровый `/ping` при по-прежнему
  падающем `INSERT` не создавал шторм запросов, каждому кадру разрешено не более одного раннего
  пробуждения за эпизод зависания; право сбрасывается только снятием кадра из отложенного ретрая
  (например, после успешной доставки), в том числе частичный успех группы его у оставшихся не
  сбрасывает. На здоровом потоке без отложенных ретраев пробники `/ping` не выполняются вовсе и
  дополнительные ключи конфига не требуются. Пробник `Router` использует системные корневые
  сертификаты rustls и путь `/ping` в корне: при кастомном TLS CA (`AutoEdge` TLS) или закрытом
  корневом пути за reverse-proxy он может не сработать — безопасно остаётся штатный `due`.
- **Транспорт до ClickHouse (`rouse-edge`):** bidirectional gRPC `RouseStream` и компактный
  бинарный протокол `tcp-meow` (`RSM1`) с кредитным окном и подтверждением после ответа ClickHouse;
  отмена запросов через `KILL QUERY ... ASYNC` при разрыве соединения; generic HTTP reverse-proxy.
- **Control plane и P2P:** опциональный `rouse-control` с канареечной раскаткой бандлов конфигурации
  по HTTPS или NATS KV/JetStream, fail-closed PromQL-гейтами и опциональной раздачей бандлов
  между узлами по `libp2p` (`rouse-p2p`) с проверкой BLAKE3 и fallback на HTTPS.
- **Наблюдаемость:** lock-free метрики Prometheus (`/metrics`) в `rouse-telemetry` и опциональная
  сквозная OpenTelemetry-трассировка `ingress → WAL → delivery → Edge → ClickHouse` (W3C Trace
  Context, OTLP/gRPC) за фичей `otel` (см. [`docs/opentelemetry.md`](docs/opentelemetry.md)).

## Сборка и проверки

Минимальная версия Rust (MSRV) для базовой сборки workspace — **1.89+** (требуется для
`apache-avro 0.23` и `uuid 1.29`); полная сборка со всеми фичами (`--all-features`,
включая `vrl 0.40`) требует **Rust 1.95+**.

Сборка и проверки качества выполняются из корня репозитория:

```sh
cargo build --release -p rouse-agent --all-features
cargo build --release -p rouse-edge --features otel
cargo build --release -p rouse-control

# Полный гейт качества (fmt, clippy, тесты, cargo-deny, cargo-audit)
./scripts/verify.sh
# Быстрый прогон без живых Docker/P2P-тестов:
./scripts/verify.sh --quick
```

Скомпилированные бинарники лежат в `target/release/` (`rouse-agent`, `rouse-edge`,
`rouse-control`).

## Запуск и проверка конфигов

Конфигурация задаётся в формате TOML или YAML. Проверка конфига без запуска сервиса:

```sh
# Агент (`--check-config` и старый алиас `--lint` — один и тот же чистый офлайн-линтер)
cargo run -p rouse-agent --all-features -- \
  -c crates/rouse-agent/examples/agent.toml --check-config

# Edge
cargo run -p rouse-edge -- -c crates/rouse-edge/examples/edge.toml --check-config

# Control plane
cargo run -p rouse-control -- -c crates/rouse-control/examples/control.toml --check-config
```

Печать примера конфигурации по умолчанию:
- `rouse-agent --print-default-config toml` (или `yaml`);
- `rouse-edge --print-default-config`;
- `rouse-control --print-default-config`.

#### Линтер `rouse-agent --check-config` (алиас `--lint`) и горячая перезагрузка

`rouse-agent -c <файл> --check-config` и `rouse-agent -c <файл> --lint` — один и тот же ключ
и один путь кода (`--lint` — старый синоним). Линтер выполняется **строго до** открытия дискового
кэша бандлов (`DiskBundleCache`), `state.json`/`blobs`, WAL, bind TCP/UDP-сокетов и инициализации
OpenTelemetry exporter: **0 созданных каталогов, 0 изменённых файлов состояния, 0 сетевых
подключений (NATS/OTLP/ClickHouse/Schema Registry/Kafka)**. Существующий кэш `control-cache`
не читается и не влияет на результат — проверяется именно переданный TOML/YAML-файл.

Что проверяется офлайн:
- синтаксис TOML/YAML, уникальность ключей `routes`, запрет `@` в ключе маршрута;
- **неизвестные ключи во всех вложенных структурах** (`batching.drop_missing_tabel`,
  `clickhouse.transprot`, опечатки в полях `routes`/`ingress`/`control`/`kafka_pull` и т.д.) —
  ошибки линтера (боевой парсер при этом продолжает игнорировать лишние ключи старых конфигов,
  чтобы не ломать их старт при обновлении бинаря; учитываются законные `serde(alias)`, например `[[kafka]]`);
- общие с боевым стартом проверки `validate_startup_sections` (`AgentConfig::validate`,
  `generation >= 1`, лимиты и конфликты портов `ingress` с учётом `0.0.0.0`/`::`, `p2p` и multiaddr,
  `control` и фичи сборки, `otel`, `kafka_pull`), разбор PEM `ca_pem` профилей Schema Registry и
  `kafka_pull` (SR и `security.ca_pem`), ссылки `push_schema.registry` и `push_schema.mapping_schema_id`;
- `compile()` (граф `pools`/`shards`/`endpoints`/`schemas`/`transforms`, BLAKE3-хеш файла) и
  `AgentPreparer::prepare` (компиляция `ch_type`/`definition` схем и VRL в памяти).

Вывод и коды возврата:
- при ошибках — по строке на ошибку в **stderr** вида
  `rouse-agent --check-config: <путь.к.полю>: <описание>` и итоговая `Найдено ошибок: N`, **exit code 1**;
- при успехе — в **stdout** `file: <путь>`, `routes: <N>`, `hash: <bundle_hash>` и строка **`IS OK!`**, **exit code 0**.

Боевой старт выполняет ту же `validate_startup_sections` **до** открытия дискового кэша бандлов,
bind портов и открытия WAL и прерывается на первой ошибке. Проверка неизвестных ключей — только
в линтере, боевой старт лишние ключи по-прежнему игнорирует.

#### Ключ `config_source = "auto" | "static"` и флаг `--config-source`

Источник маршрутов задаётся верхнеуровневым ключом `config_source` (`"auto"` по умолчанию или `"static"`,
**startup-only** — изменение в файле при watch отклоняется с `StartupOnlyChanged`) или одноимённым
CLI-флагом `rouse-agent --config-source <auto|static>` (CLI перекрывает файл в боевом запуске).
Локальный file-watch самого TOML/YAML продолжает работать в любом режиме.

| Режим | Подключение к Control Plane | Влияние кэша (`state.json`/`blobs`) на старт | Секция `[control]` в `validate_startup_sections` |
| --- | --- | --- | --- |
| `auto` с заданной секцией `[control]` | Как раньше (`attach_remote_control` + `spawn_remote_control`) | Прежний `recover()` (`FullCachePreferred`): валидный кэш восстанавливается для continuity CP-агента | Проверяется как раньше |
| `auto` без секции `[control]` | Не подключается (как прежде) | Кэш **не перекрывает TOML**: активируется снимок из файла; битый `state.json` игнорируется с `warn`/`error` и инкрементом счётчика ошибок активации | — |
| `static` (в файле или через `--config-source static`) | Не подключается, даже если `[control]` задан | Кэш **не перекрывает TOML** (`LocalTomlPreferred`); битый кэш не роняет старт при валидном файле | Ошибки валидации и feature-gate секции `[control]` пропускаются |

В боевом запуске нечитаемый `state.json` в режиме `LocalTomlPreferred` сбрасывается в пустое состояние,
после чего снимок TOML штатно записывается в `blobs/` и `state.json` и дальнейший кэш работает как обычно.
`--check-config` / `--lint` проверяет файл как есть (поле `config_source` берётся из самого файла, а флаг
`--config-source` на результат и вывод линтера не влияет).

#### Карантин битого конфига на старте и в file-watch, fallback и метрика

При боевом запуске (без `--check-config`/`--lint`) агент **не падает** из-за битого или отсутствующего файла `-c`,
а проверяет его общим офлайн-конвейером `lint_config_text` (синтаксис/типы, `validate_startup_sections`,
`compile()` и `prepare` схем/VRL в памяти). Неизвестные ключи (`warnings`) карантином **не являются**: конфиг
запускается с параметрами файла, а предупреждения пишутся в лог после инициализации tracing.

- **Валидный файл на старте:** старт с параметрами файла (`config_source` из файла, перекрытый флагом
  `--config-source` если задан); gauge `rouse_config_quarantine_active = 0`. Рядом атомарно записывается
  sidecar `<config>.bootstrap.json` из трёх не-секретных полей: `outbox_dir`, `state_dir`, `listen_http`
  (по значениям, реально выбранным для этого старта; ошибка записи sidecar — только `warn`).
- **Битый файл на старте:** файл атомарно переименовывается в `<путь>.rejected-<unix_ms>` (при совпадении
  имени добавляется `-1`, `-2` — существующие файлы не перезаписываются). Gauge `= 1`, существующий счётчик
  `rouse_config_activation_errors_total` инкрементируется 1 раз на переход на стартовый fallback. Пути выбираются
  в строгом порядке: 1) из `<config>.bootstrap.json` (если существует и читается); 2) иначе lenient-извлечением
  `outbox_dir` / `[control].state_dir` / `listen_http` из текста (если синтаксис парсится); 3) иначе встроенные
  дефолты (`/var/lib/rouse/outbox`, `<outbox>/control-cache`, `127.0.0.1:13380`). Далее лесенка маршрутов:
  1) валидный known-good снимок из локального кэша `state.json`/`blobs` (если читается и проходит проверки —
     admission продолжает работать по его маршрутам, но gauge остаётся `1`, пока `-c` не станет валидным);
  2) иначе программный `fallback_default()` (`generation = 1`, пустые `routes`/`schemas`/`transforms`).
  На пустых живых `routes` уже встроенный LiveRoute admission отклоняет любой пуш до записи в WAL с
  **HTTP `400`** (`IngestError::Invalid`, неизвестный поток) — отдельного флага блокировки ingress не требуется.
- **Отсутствующий файл на старте или пропажа файла уже после старта:** файл не ищется по маске `*.rejected-*`,
  ничего не переименовывается. Старт без файла идёт по лесенке known-good → `fallback_default` с gauge `= 1`;
  пропажа файла при уже работающем валидном конфиге сохраняет активный снапшот и текущее значение gauge
  (погаснет только при успешном применении нового валидного файла).
- **File-watch (каждые 500 мс) работает всегда** по исходному пути `-c`, в том числе когда файла нет (не падает
  и ждёт появления). Опора идёт на `BLAKE3` сырых байт файла (`raw_hash`), а не на `(generation, bundle_hash)`:
  - битое содержимое подтверждается **двумя подряд тиками** с одинаковым `raw_hash` (защита от чтения наполовину
    записанного редактора файла) → rename в `.rejected-<unix_ms>`, gauge `= 1`, +1 к `rouse_config_activation_errors_total`;
    последние 64 битых хеша запоминаются, поэтому тот же битый файл (или неудачный rename из-за прав каталога)
    не переименовывается и не инкрементирует счётчик по кругу на каждом тике;
  - валидный файл с отличием **только в startup-only** полях (`StartupOnlyChanged`) **не уходит в карантин**:
    активный конфиг сохраняется, одно предупреждение `warn` на этот `raw_hash`, gauge не меняется (файл валидный);
  - валидный файл применяется через `ConfigManager` (`handle.apply_local` — единственный writer в `SnapshotStore`).
    Gauge становится `0` **только после реального `Ok` от `apply_local`**, когда вместе с `running_startup`
    обновляются параметры последнего принятого файла и перезаписывается sidecar `.bootstrap.json`. При другой
    ошибке активации прежний снапшот и прежний gauge сохраняются, повторная попытка того же содержимого не крутится каждые 500 мс, а повторяется с экспоненциальным backoff `5, 10, 20, 30` с (потолок `30` с, для того же `raw_hash`; новый `raw_hash` применяется сразу).
- **Краевой случай поколения при восстановлении:** после fallback `generation = 1` или кэша `generation = 5`
  оператор обычно пишет файл с `generation = 1`. Пока агент в карантине, для валидного кандидата пересчитывается
  эффективное поколение `max(file_generation, active_generation + 1)` через `RuntimeSnapshot::rebased`
  (обновляются `generation`, `routes.generation`, `schemas`, `bundle_hash` и вызывается `verify_integrity()`),
  поэтому такой файл гарантированно проходит монотонность и активируется. После выхода из карантина действуют
  обычные правила монотонного поколения локального reload. При восстановлении первый принятый валидный файл
  сам становится новой точкой `StartupConfig` (не сравнивается с дефолтами `fallback_default`, если `running_startup` ещё не было; если процесс уже имел принятый `StartupConfig` до карантина, `check_unchanged` проверяется и в карантине — изменение startup-only поля не применяется и gauge остаётся `1`).
  Обратите внимание: сетевой слушатель `listen_http` физически остаётся привязанным к адресу старта до рестарта,
  поэтому исправный файл при восстановлении должен указывать тот же `listen_http`. Если агент стартовал на карантине в режиме `auto` с секцией `[control]`, CP до перезапуска процесса не переподключается: локальное восстановление применяет маршруты из файла, а подключение к CP вернётся после рестарта. При старте в карантине/fallback sidecar `.bootstrap.json` не создаётся и существующий sidecar не перезаписывается; он записывается только на валидном старте и после успешного `apply_local`.

Ручной линтер `--check-config` / `--lint` от всего этого не меняется: он остаётся строгим офлайн-режимом без
создания файлов, считает неизвестные ключи ошибками и возвращает exit code `1` на любом битом конфиге.
Рекомендуемый алерт: `rouse_config_quarantine_active == 1` (длительность по усмотрению эксплуатации — gauge
показывает, что живой агент работает не на валидном локальном файле `-c`, даже если маршруты подняты из кэша).

Режим горячей перезагрузки локального файла (watch каждые 500 мс):
- **Hot (доезжают по локальному reload и через Control Plane):** `routes` (пулы, шарды, политики,
  реплики, лимиты/батчинг/durability маршрута, `push_schema` при уже существующем в стартовом TOML
  `registry`), `schemas`, `transforms`. При смене через CP учитывайте, что `registry` в
  `push_schema.registry` должен быть профилем из локального `schema_registries` стартового TOML.
- **Паритет валидации Local ↔ CP:** уникальность ключей `routes` и запрет `@` в ключе маршрута
  едины для локального TOML/YAML и CP-бандлов (`RouteSnapshot.streams`) — на сервере `PUT /v1/bundles`
  такой бандл отклоняется сразу. На агенте перед CAS-применением нового манифеста дополнительно
  проверяются `push_schema.registry` (наличие локального профиля), `push_schema.mapping_schema_id`
  (наличие в `schemas` снапшота) и `batching.max_bytes <= batching.max_buffered_bytes` локального
  TOML: при нарушении агент отправляет NACK (`ApplyState::Error`) и продолжает работать на прежнем
  активном конфиге. URL, логины и пароли SR в бандлы не передаются и остаются локальными.
- **Startup-only (требуют рестарта процесса; изменение отклоняется с `StartupOnlyChanged`,
  активный снапшот сохраняется):** `listen_http`, `outbox_dir`, `max_outbox_bytes`, вся секция
  `ingress.*` (включая `max_in_flight_requests`, `max_in_flight_body_bytes`, `durability`,
  `retry_after_secs`, `relaxed_sync_interval_ms`), `clickhouse.transport` (а также env
  `ROUSE_TRANSPORT`), `config_source` (смена режима `auto`/`static` на лету запрещена), `control.*`, `kafka_pull.*`, `p2p.*`, `otel.*`, глобальный `batching.*`,
  `memory_store.*`, `schema_registries.*`, а также `routes.*.storage` существующего потока.
  Секции `ingress`, `clickhouse`, `batching` и `schema_registries` через CP-бандл не передаются.

При успешной проверке `rouse-agent --lint`, `rouse-edge --check-config` и
`rouse-control --check-config` выводят `IS OK!` и завершаются с кодом `0`; при ошибке
сообщение пишется в `stderr`, код возврата — `1`. Обратите внимание: `rouse-agent --lint`
также открывает `outbox_dir` (или `control.state_dir`), поэтому при запуске от непривилегированного
пользователя задайте доступный для записи каталог вместо `/var/lib/rouse/outbox` из примера.

`rouse-edge` по умолчанию слушает `listen = "0.0.0.0:8123"` (можно задать любой `IP:порт` интерфейса в
`listen` или через `--listen`). На этом одном порту обслуживаются обычный HTTP ClickHouse для любых
клиентов, gRPC `RouseStream` (HTTP/2) и бинарный `Meow` (`tcp-meow`): сервер различает их без чтения
байт из сокета по магическому префиксу `RSM1`. Отдельный порт `listen_meow` по умолчанию не открывается
(его можно задать явно; при включённом TLS Meow работает только через `listen_meow`).
Адрес настоящего ClickHouse задаётся параметром `upstream` (или `--upstream`) и по умолчанию равен
`http://127.0.0.1:8124` — ClickHouse может находиться на любом интерфейсе и любом порту. Порт `8124`
выбран, чтобы не пересекаться со стандартным портом `8123`: если ClickHouse слушает `127.0.0.1:8123`,
укажите `upstream = "http://127.0.0.1:8123"` и задайте `rouse-edge` в `listen` конкретный IP внешнего
интерфейса (например, `listen = "10.0.0.5:8123"`). Петля-чек запрещает `upstream`, указывающий на сам
сокет `listen` (например, `0.0.0.0:8123` + `http://127.0.0.1:8123`), но разрешает один порт на разных
интерфейсах.

При отмене запроса в стриме, обрыве сессии или обрыве клиентского HTTP-запроса Edge по умолчанию шлёт
на upstream ClickHouse `KILL QUERY WHERE query_id = ... ASYNC`. Параметр конфига
`kill_query_on_cancel` (по умолчанию `true`, пример в `crates/rouse-edge/examples/edge.toml`)
управляет именно отправкой `KILL QUERY`: при `false` локальная отмена задачи на Edge продолжает
работать (освобождаются слоты и память), но ни отмена стрима, ни обрыв HTTP-запроса клиентом, ни
завершение сессии не отправляют `KILL QUERY` — зависший запрос догорает на самом ClickHouse.
При `true` сохраняется прежнее поведение.

**Учётные данные ClickHouse на Edge и очереди admission.** Edge не строит SQL `INSERT` сам: для
стрим-кадров он прозрачно отправляет в ClickHouse `POST` с готовым `sql_query` из кадра и для отмены
шлёт только `KILL QUERY ... ASYNC`. Учётные данные задаются отдельно для стрима и для `KILL`:
- `upstream_username` (дефолт `"default"`, пустая строка — без auth) и `upstream_password` (дефолт `""`) —
  fallback для авторизации HTTP reverse-proxy, если внешний клиент не прислал свои
  `Authorization` / `x-clickhouse-user` / `x-clickhouse-key` или `?user=`/`password=` в URL.
- `insert_username` (`Option<String>`, дефолт не задан; пустая/пробельная строка = не задан) и
  `insert_password` (дефолт `""`) — учётка для запросов из стрим-кадров агентов. Не задана —
  берётся `upstream_username`/`upstream_password`.
- `kill_username` (`Option<String>`, дефолт не задан; пустая/пробельная строка = не задан) и
  `kill_password` (дефолт `""`) — учётка для `KILL QUERY`. Не задана — берётся эффективная
  учётка вставки (`insert_auth`, включая её fallback на `upstream_username`). Поэтому при дефолтах
  KILL идёт от того же пользователя, что и запрос, и может убить собственный запрос без доп. прав.
  Если `kill_username` задан отдельно и отличается от пользователя запроса, ему в ClickHouse нужна
  глобальная привилегия `KILL QUERY` (уровень `GLOBAL` в `system.privileges`):
  `GRANT KILL QUERY ON *.* TO <kill_user>;` (иначе ClickHouse вернёт `NOT_ENOUGH_PRIVILEGES`).
  Все пароли передаются только заголовком `Authorization: Basic ...` (не в URL query) и маскируются
  в `Debug` конфига.

Очередь HTTP reverse-proxy перед ClickHouse (`max_concurrent_requests`, дефолт `256`) ограничена:
- `max_queued_requests` (дефолт `1024`) — максимум HTTP-запросов, одновременно ожидающих свободный
  активный слот. При `max_queued_requests = 0` очередь выключена: при занятых слотах сразу `429` +
  `Retry-After`. При переполнении очереди — также мгновенный `429` + `Retry-After`, без чтения тела.
- `admission_timeout_ms` (дефолт `50`) — единый предел ожидания слота и байтового бюджета
  (`max_buffer_bytes`, дефолт `512 MiB`) в очереди. Таймаут — честный `429` + `Retry-After`
  (`retry_after_secs`, дефолт `1`). При `admission_timeout_ms = 0` ожидание отключено. На Edge
  чужие HTTP-запросы никогда не склеиваются в общие батчи. Все лимиты активных запросов общие для
  HTTP reverse-proxy и стримов (`max_concurrent_requests`).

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
- **Транспорт выхода ClickHouse/Edge (один параметр `clickhouse.transport`, `startup-only`):**
  в TOML задаётся секцией `[clickhouse]` (`transport = "http"` в `examples/agent.toml`), в YAML —
  `clickhouse.transport`. Единая переменная окружения `ROUSE_TRANSPORT` переопределяет значение
  конфига поверх него (прежние `ROUSE_CLICKHOUSE_TRANSPORT`/`ROUSE_EDGE_TRANSPORT` не используются).
  Допустимы четыре значения:
  - `http` (**по умолчанию**) — только классический прямой HTTP `DirectHttp` без discovery и стрима
    (сохраняет URL `log_comment`/`traceparent` и контракт HTTP reverse-proxy через Edge);
  - `auto` — авто-детект Edge и лестница `Meow` → `gRPC` → при недоступности обоих `HTTP`;
  - `grpc` — авто-детект Edge и только `gRPC` → при недоступности `HTTP` (никогда не `Meow`);
  - `meow` — авто-детект Edge и только `Meow` → при недоступности `HTTP` (никогда не `gRPC`).
  Для `auto`/`grpc`/`meow` на каждом `replica.endpoint` выполняется `GET /.well-known/rouse-edge`:
  если endpoint не является `rouse-edge` (не-200, не JSON или другой `product`), результат кэшируется
  на negative TTL (15 с), повторных discovery GET и стрим-попыток внутри окна нет — батчи сразу
  уходят классическим HTTP POST. Транспорт стрима, не открывший соединение/handshake, ставится в
  cooldown (`transport_cooldown`, 15 с): внутри cooldown батчи идут по HTTP, после cooldown лестница
  снова проверяется с верхней доступной ступени. Повторные попытки после разрыва сохраняют `columns`,
  `insert_format`, пин блока и `insert_deduplication_token` (стабильный от `batch_id`).
- **Универсальный стрим-кадр (`sql_query` + `query_params`):** агент строит SQL `INSERT`
  (`(<columns>)`, `insert_deduplication_token`, пин одного блока в `SETTINGS`, `FORMAT ...`) и
  дополнительные URL-параметры тем же общим билдером, что и прямой HTTP POST. Все подготовленные
  форматы — включая сырые `Values` и `RowBinary` с подмножеством колонок — передаются в кадре и в
  `MeowFrame::Batch` (`sql_query`, `query_params`), и в gRPC `BatchFrame` (поля 6 и 7). Edge не
  разбирает `metadata.format` и не строит свой SQL: на каждый кадр он делает один HTTP/1.1 POST на
  upstream с `query = sql_query` кадра, `query_params` кадра (системные `query`/`wait_end_of_query`/
  `async_insert`/`query_id`/`log_comment` из кадра отфильтровываются) и системными параметрами
  `wait_end_of_query=1`, `async_insert=0`, `query_id` с префиксом `rouse-edge-`, а `log_comment`
  выставляет attempt-спан Edge. Тело POST — `payload` кадра как есть с `Content-Encoding` из
  `metadata.compression`. Ответ ClickHouse (`wait_end_of_query=1`) превращается в один `Ack`
  (или `failed_ack` прежним классификатором ошибок CH). Пустой `sql_query` отклоняется `Permanent`/
  `400`/`empty_sql_query` без обращения к ClickHouse.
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
relaxed_sync_interval_ms = 200
retry_after_secs = 1
```

**YAML (`ingress`):**

```yaml
ingress:
  listen_unified: "127.0.0.1:13383"
  max_ingress_bytes: 16777216
  max_in_flight_requests: 256
  durability: GroupSync
  relaxed_sync_interval_ms: 200
  retry_after_secs: 1
```

`ingress.durability` задаёт глобальный режим долговечности WAL по умолчанию (`GroupSync` или
`Relaxed`). В режиме `GroupSync` (по умолчанию) актор WAL выполняет групповой `fdatasync` сегмента
до отправки ACK пачки клиенту. В режиме `Relaxed` кадр записывается через `write(2)` в page cache
ОС и клиент получает ACK сразу, без ожидания `fdatasync`.

Накопленные несинхронизированные `Relaxed` записи фоново сбрасываются одним групповым `fdatasync`
на сегмент раз в `ingress.relaxed_sync_interval_ms` миллисекунд (по умолчанию `200`). Если сегмент
чист (нет записей после последнего успешного `fdatasync`, включая общий сброс `GroupSync`-группы,
`flush`, ротацию или shutdown), фоновый таймер не будит поток и не вызывает холостых `fdatasync`.
Значение `0` полностью отключает фоновый таймер — тогда сброс происходит только ядром ОС, записью
`GroupSync`, явным `flush`, ротацией сегмента или при штатном shutdown. Интервал является
startup-only параметром потока WAL: изменение через hot-reload отклоняется (`StartupOnlyChanged`).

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

Ключи `routes` (`[routes."db.table"]` в TOML или `routes:` → `db.table` в YAML) обязаны быть
уникальными во всех форматах (TOML, YAML, JSON) и задаются **без суффикса шарда `@N`**: суффикс
`@N` указывается только в запросе, а в ключе `routes` его указание отклоняется при валидации.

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

#### Переопределение долговечности WAL на таблицу (`durability`)

Опциональное поле `durability` в `StreamRoute` (`routes.<name>.durability` в YAML или
`routes."<name>".durability` в TOML) принимает строковое значение `GroupSync` или `Relaxed`
(без переименования в нижний регистр, так же как `ingress.durability`):

```toml
[routes."db.events"]
default_pool = "default"
policy = { type = "explicit" }
durability = "Relaxed"   # GroupSync | Relaxed; если не задано — наследуется ingress.durability

[routes."db.events".pools.default]
compression = { Zstd = { level = 3 } }
max_in_flight = 8

[[routes."db.events".pools.default.replicas]]
endpoint = "http://127.0.0.1:8123"
weight = 100
```

```yaml
routes:
  db.events:
    default_pool: default
    policy: { type: explicit }
    durability: Relaxed    # GroupSync | Relaxed; по умолчанию не задано
    pools:
      default:
        compression: !Zstd { level: 3 }
        max_in_flight: 8
        replicas:
          - endpoint: "http://127.0.0.1:8123"
            weight: 100
```

- **Наследование и override:** если `route.durability` не задан (`null`/отсутствует), запись в этот
  поток использует `ingress.durability`; заданное значение перекрывает глобальное в обе стороны
  (`Relaxed` таблица внутри `GroupSync` агента и наоборот). Неизвестный маршрут до записи отклоняется
  штатным admission, поэтому его запись в WAL не попадает.
- **Hot-reload и хеш бандла:** параметр reloadable — применяется к следующим батчам из актуального
  `RouteSnapshot` без рестарта процесса и без переоткрытия WAL (push и Kafka pull читают его из того
  же снимка маршрутов, по которому маршрутизируется кадр). При незаданном значении поле опускается
  при сериализации, поэтому canonical JSON и `bundle_hash` старых бандлов побайтово не меняются.
- **Для `storage: "memory"`** запись идёт в `InMemoryOutbox` в RAM — там всегда действует
  `Relaxed` независимо от выбранного `Durability` (override для RAM долговечность не повышает).
- **Точные гарантии `Relaxed` на дисковом WAL:**
  - *падение процесса (`kill -9`, паника, OOM-killer)* — данные **не теряются**: после ответа `202`
    кадр уже записан через `write(2)` в page cache ОС и будет дописан диску самой ОС;
  - *штатный `SIGTERM` / graceful shutdown* — `process_shutdown` выполняет полный `fdatasync`
    сегментов, DLQ и `dedup.log` перед выходом, потери нет;
  - *сбой питания или паника ядра* — возможна потеря **только** несинхронизированных `Relaxed`
    записей за последнее окно `relaxed_sync_interval_ms` (или с момента последнего `fdatasync`
    при `relaxed_sync_interval_ms = 0`). Ранее подтверждённые `GroupSync` записи не затрагиваются,
    а сам файл WAL не портится: на Linux с `data=ordered` данные страниц фиксируются до расширения
    размера файла, потерянные кадры могут остаться только на хвосте и отсекаются по CRC32C при
    recovery (`TruncatedTail`), как у PostgreSQL `synchronous_commit=off`.
- **Kafka pull:** обычные батчи Kafka берут эффективную `route.durability` из своего снимка. Коммит
  смещений при выбранной `Relaxed`-политике (глобальной или на маршруте) следует той же модели явно
  ослабленной долговечности: при сбое питания возможна потеря окна несинхронизированных записей WAL,
  как и при глобальном `kafka_pull.durability = Relaxed` (при перезапуске возможен replay с брокера).

#### Склейка батчей, хранение в RAM и нормализация push

Rouse склеивает кадры **после** записи в очередь (post-WAL coalescer в `DeliveryLoop`). У пушей
две ортогональные настройки: `routes.<stream>.schema_validation: bool` (reloadable, по умолчанию
`false`) и способ склейки. Поле `push_schema` задаёт лишь источник/параметры схемы и само проверку
**не** включает: при заданном `push_schema` и `schema_validation: false` Rouse пишет `WARN` в лог
(без URL и кредов) и игнорирует `push_schema` до включения `schema_validation: true`.

- **`schema_validation: true`.** Прежняя строгая нормализация push по схеме (`push_schema` или
  локальный шаблон) в канонический `ArrowIpc` **до** записи в очередь: ошибки формата/колонок
  возвращаются синхронно (`400`/`422`/`503` + `Retry-After`), а не через «200 OK → DLQ». Дальше
  работает общий Arrow-батчер (включая склейку с порциями Kafka pull формата `ArrowIpc` по ключу
  схемы колонок и шарда). Для позиционных форматов порядок значений задаётся клиентским списком
  колонок, для именных набор сверяется по имени; перестановка колонок при склейке приводится
  автоматически.
- **`schema_validation: false` (по умолчанию).** Данные принимаются сырыми, без валидации типов
  на входе (их проверяет сам ClickHouse; проблемные кадры после per-entry fallback попадают в DLQ):
  - `values` (`X-Rouse-Format: values` в HTTP, `x-rouse-format: values` в gRPC metadata): тело —
    кортежи `(1,'a'),(2,'b')` без `INSERT ... VALUES`. При приёме срезаются внешние ASCII-пробелы
    и максимум один хвостовой `;`, проверяется обрамление `(`…`)` (иначе синхронный `400`).
    В очереди кадр хранится как `RawBytes` + `BodyKind::ValuesTuples` + `columns`. Склейка —
    простая вставка `,` между чанками **без разбора** содержимого (запятые, `;` и скобки внутри
    строковых литералов не трогаются). В ClickHouse уходит `INSERT INTO t (cols) SETTINGS
    insert_deduplication_token=... FORMAT Values` с явным списком колонок в бэктиках.
  - `row_binary` (raw passthrough): чистая байтовая конкатенация без разделителей →
    `FORMAT RowBinary` с явным `(cols)` (порядок значений = переданному клиентом списку
    `X-Rouse-Columns`/`(cols)`).
  - `json` / `json_each_row` (raw passthrough): склейка через один `\n` (внешние `\r\n` у каждого
    чанка срезаются) → `FORMAT JSONEachRow`. JSON-массив `[...]` отклоняется `400`, принимаются
    NDJSON/объекты по строкам. Колонки клиента/маршрута попадают в явный `(cols)` SQL.
  - Колонки в сырой склейке **не переупорядочиваются**: в группу попадают только чанки с точно тем
    же списком колонок в точно том же порядке (`(b,a)` не склеится с `(a,b)` — это разные группы,
    каждая уходит своим правильным `INSERT`). Ключ группы также включает шард (`@N`/`Shard(N)`
    строго отдельно от `DefaultPool`), пул/маршрут и эффективные пороги. Порог `max_rows`
    срабатывает только если число строк известно по `row_count` всех кадров группы (иначе флаш по
    `max_bytes` или `max_wait_ms`). `arrow_ipc` — на Arrow-склейке, а сырой `native` при включённой
    склейке группируется и собирается по колонкам со сканером границ (см. ниже).
  - При `schema_validation: false` форматы `avro`/`protobuf` отклоняются синхронно `422`
    (`schema_validation_required`), а `raw`/`raw_lines` без явного `values` — `422`
    (`unsupported_raw_body`). Поэтому сырые UDP-пакеты `RU1` (приходят как `RawLines`) получают
    NACK — для них нужен `schema_validation: true` (со схемой) или передача `values` через
    цель/HTTP.
  - При ошибке ClickHouse исходные сырые кадры проверяются по одному со своими исходными
    `batch_id`/`dedup_token`; повторно отклонённый кадр попадает в durable WAL DLQ с сохранёнными
    `columns`/`body_kind`. Частичный коммит большого raw `INSERT` до ошибки ClickHouse и окно
    дедуп-токенов при пересборке групп — ограничение at-least-once raw-режима (смягчается
    `schema_validation: true` или `batching.enabled: false` на маршруте).

Условие флаша группы — срабатывание **любого** из порогов `max_rows`, `max_bytes`,
`max_wait_ms`; накопление идёт между проходами доставки с одним общим таймером. Защита от взрыва
числа групп и памяти — глобальные `max_open_groups` и `max_buffered_bytes` (общий потолок цикла
доставки). Секция `[batching]` — **startup-only**.

Пороги и drop-флаги можно переопределить для отдельного маршрута блоком `routes.<stream>.batching`
(`[routes."db.t".batching]` в TOML) с необязательными `enabled`, `max_rows`, `max_bytes`, `max_wait_ms`,
`drop_missing_table`, `drop_missing_column` (`null`/отсутствие = наследовать глобальный `[batching]`). Это **reloadable** настройка: старые открытые группы флашатся по своим
прежним порогам и дедлайну, новые кадры формируют группы с новыми порогами. Значения порогов должны
быть `> 0`, а `max_bytes` маршрута — не больше глобального `max_buffered_bytes`. `enabled: true` на
маршруте включает склейку для него даже при глобальном `[batching].enabled = false` (работает и
после hot-reload). Поля `schema_validation` и `batching` сериализуются с `skip_serializing_if`
(`false`/`None` опускаются), поэтому `bundle_hash` прежних бандлов не меняется.

Ключ склейки включает базовую таблицу, `RouteTarget` (`Shard(N)` или `DefaultPool`), пул/маршрут,
`route_generation`, формат и отпечаток схемы колонок:

- Явный шард `@N` склеивается только с тем же шардом `N` и отправляется строго в него; в SQL
  подставляется базовое имя таблицы без `@N`.
- В Arrow-режиме (`schema_validation: true`) перестановка одних и тех же колонок склейке не
  мешает (порядок приводится без копирования данных), а разные подмножества колонок (например,
  1, 5 и 20 колонок из 20) не смешиваются и не добиваются
  `NULL`. Каждое подмножество уходит отдельным `INSERT` с явным экранированным списком колонок:
  ``INSERT INTO `db`.`t` (`a`,`c`) SETTINGS insert_deduplication_token = '...' FORMAT Native``
  (имена колонок заключаются в бэктики, внутренний `` ` `` удваивается). Опущенные колонки заполняет
  сам ClickHouse по своим `DEFAULT`.
- Склеенная группа получает детерминированный `dedup_token` из исходных `batch_id` и колонок (на
  retry он тот же; для группы из одного кадра сохраняется исходный токен). При постоянной ошибке
  ClickHouse (`Permanent`/`Config`) группа не отправляется в DLQ целиком: каждый исходный кадр
  повторяется отдельно со своим исходным `batch_id`/`dedup_token` и при повторной постоянной ошибке
  попадает в дисковый durable DLQ индивидуально. При сбое самой операции `mark_dlq` повторяется
  только `mark_dlq` (per-entry), без повторного `INSERT`.
- Адаптивное дробление по лимиту партиций: для склеенных `INSERT` в SQL `SETTINGS` фиксируется
  склейка в один блок на стороне sink (`min_insert_block_size_rows`/`bytes`, `use_strict_insert_block_limits = 0`),
  поэтому `Code 252 Too many partitions for single INSERT block` отклоняется до коммита любых part'ов.
  Только на эту ошибку склеенная группа (из ≥2 кадров) рекурсивно делится пополам по границам исходных
  кадров без записи подкусков в WAL и без вложенных задач: каждый вставленный срез сразу подтверждается
  `mark_delivered_many` по исходным `batch_id` и не пересылается повторно. Подкуски из ≥2 кадров получают
  детерминированный токен от множества исходных `batch_id` (1 кадр — исходный токен). Дробление ограничено
  бюджетом `B_max = 128` неудачных узлов: остаток (`Permanent`/`Config`, 1-кадровый 252 или исчерпание
  бюджета) передаётся в штатный одиночный `fallback` с исходными токенами. Ошибки `Too many parts`,
  таймауты и `Backpressure`/`Transient` не запускают дробление и работают прежним backoff. Для
  склеенного `native` подкуски не режутся байтовыми смещениями, а пересобираются из дескрипторов
  колонок половин участников (у каждого подблока ровно одна шапка и своё число строк).

##### Сырой `native`: склейка блоков и фильтр битых пакетов post-WAL

- **Вход быстрый (`202` + WAL).** При `schema_validation: false` и `X-Rouse-Format: native` ingress не
  декодирует пакет и пишет в WAL как есть, сразу отвечая `202 Accepted` (клиенту не возвращается `400`
  по сканеру). `X-Rouse-Columns` для `native` по-прежнему даёт `400 columns_unsupported_for_native`.
- **Фильтр при сборке доставки.** Перед постановкой в coalescer или `Direct` (и при `batching.enabled: false`)
  каждый кадр `Native` прогоняется через структурный сканер layout (`rouse_codec::native_scan`): проверяются
  границы блоков/шапок, varint длин и оффсетов `Array`, вложенность ≤ 32 и совпадение конца последней
  колонки с EOF пакета. `Malformed` (`truncated`/`bad_varint`/`trailing_bytes`) и неподдерживаемый тип
  (`unsupported_type`) **не уходят в ClickHouse ни склейкой, ни `Direct` и не пишутся в DLQ**: кадры
  сразу терминально снимаются из Outbox пакетным `mark_delivered_many` (тем же вызовом, что у доставленных:
  продвигает WAL `contiguous_sequence`, физически удаляет из `InMemoryOutbox`, вызывает `completion_listener`
  `Delivered`, который снимает и Kafka offsets — коммит offsets не застревает на дыре битого кадра). Они не
  ретраятся, не попадают в `unresolved_ids` задач и после перезапуска процесса не воскресают. Здоровые соседи
  той же выборки продолжают склейку/доставку штатно.
- **Группа и сборщик.** Ключ группы включает таблицу/шард (`RouteTarget::Shard(N)` отдельно от `DefaultPool` и
  других `N`), пул/бакет, `route_generation`, лимиты и отсортированный список пар `(name_bytes, type_verbatim)`:
  `(b,a)` и `(a,b)` попадают в одну группу, разные подмножества — нет. Собранный блок содержит одну шапку в
  каноническом порядке имён с исходными байтами `name`+`type` verbatim и данные колонок от всех участников
  по порядку: у `Nullable` null-map'ы объединяются отдельно от вложенных значений (NULL-слоты тоже занимают
  байты `T`), у `Array` оффсеты — `u64 LE`, сдвигаемые на суммарное число элементов предыдущих сегментов.
  Пакет может содержать несколько подряд идущих Native-блоков одного набора (их строки суммируются); пакеты с
  разными наборами колонок между блоками или `nc = 0` проходят фильтр, но идут одиночным `Direct` без склейки.
  В ClickHouse уходит `INSERT INTO <table> SETTINGS ... FORMAT Native` **без `(cols)`** и без перекодирования
  в Arrow; группа из одного кадра сохраняет исходные байты и `batch_id`/`dedup_token`.
- **Поддерживаемые сканером типы** (ширины и layout подтверждены побайтовыми golden-блоками ClickHouse 26.12):
  `Int8/16/32/64/128/256`, `UInt8/16/32/64/128/256`, `Bool`, `Float32/64`, `BFloat16`, `Decimal(P,S)` (P ≤ 76) и
  `Decimal32/64/128/256`, `Date`, `Date32` (4 байта), `DateTime` (4 байта, также `DateTime('TZ')`), `DateTime64`
  (8 байт), `Time` (4 байта), `Time64` (8 байт), `UUID`, `IPv4`, `IPv6` (16 байт), `Enum8`, `Enum16`, `FixedString(N)`,
  `String`, `Nothing`, `Nullable(T)`, `Array(T)` — где `T` из этого
  же набора. Всё остальное (`LowCardinality`, `Tuple`, `Map`, `Nested`, `Variant`, `Float16`, неизвестные типы)
  — `unsupported_type` и отбрасывается post-WAL до ClickHouse.
- **Метрики и логи.** `rouse_delivery_native_dropped_total{reason="truncated"|"bad_varint"|"trailing_bytes"|"unsupported_type"}`
  (только этот один лейбл, все 4 значения всегда экспортируются; инкремент после успешного снятия из Outbox, на
  каждый отброшенный пакет) и `rouse_delivery_native_accepted_total` без лейблов (кадры, прошедшие фильтр в
  склейку или `Direct`). `dropped_total` инкрементируется строго после подтверждённого снятия кадра из очереди
  (`mark_delivered_many` Ok), поэтому повторные перечитывания/ретраи сканирования его не задваивают; а
  `accepted_total` при перечитывании из Outbox после рестарта или отката курсора может учесть один и тот же кадр
  повторно (счётчик попыток фильтрации, а не уникальных батчей). Структурный `warn!` с `batch_id`, `stream`, `reason`, `offset`, `payload_bytes` (без
  сырых байтов) ограничен 1 строкой в секунду на `reason` на процесс. Примеры PromQL-алертов:
  всплеск `sum by (reason) (rate(rouse_delivery_native_dropped_total[5m])) > 0.5` и доля потерь
  `sum(rate(rouse_delivery_native_dropped_total[5m])) / (sum(rate(rouse_delivery_native_dropped_total[5m])) + sum(rate(rouse_delivery_native_accepted_total[5m]))) > 0.01`.
  При расследовании учитывайте: клиент уже получил `202` и ACK из WAL, но отброшенные строки в ClickHouse
  отсутствуют и в DLQ их нет — источник отбрасывания виден по `reason` метрике, `stream`/`batch_id` в логах и
  сравнению `rate(dropped)` с `rate(accepted)`; исправлять нужно продюсера/формат типа либо переотправлять данные из источника.

Пример YAML новых секций (ключи и значения по умолчанию совпадают с `config.rs` и `route.rs`):

```yaml
batching:                        # startup-only, секция включена по умолчанию
  enabled: true
  max_rows: 100000
  max_bytes: 33554432            # 32 MiB
  max_wait_ms: 50
  max_buffered_bytes: 268435456  # 256 MiB, должно быть >= max_bytes
  max_open_groups: 128

memory_store:                    # startup-only, лимиты RAM для storage: memory
  max_bytes: 536870912           # 512 MiB, > 0
  max_entries: 262144            # > 0

schema_registries:               # startup-only профили SR (для push и переиспользования)
  main_sr:
    url: "http://127.0.0.1:8081"
    wire_format: auto            # off | auto | required — Confluent wire framing
    # basic_auth: { username: "sr-reader", password: "<из-секрет-хранилища>" }
    # ca_pem: "<PEM корневого CA>"

routes:
  "db.events":
    storage: "disk"              # disk (по умолчанию, WalOutbox) | memory (startup-only)
    # Для storage: "memory" дополнительно действуют per-table max_outbox_bytes / max_pending_batches.
  "db.metrics_mem":
    storage: "memory"            # InMemoryOutbox, ACK с Durability::Relaxed
    schema_validation: true      # reloadable, default false; включает нормализацию по push_schema
    batching:                    # reloadable override порогов (None = наследовать [batching])
      enabled: true              # может включить склейку при глобальном [batching].enabled = false
      max_rows: 50000
      max_bytes: 16777216        # <= глобального batching.max_buffered_bytes
      # max_wait_ms: 100
    push_schema:                 # hot-reloadable (защищено route_generation в ключе склейки)
      registry: "main_sr"        # имя профиля из schema_registries
      mapping_schema_id: 42      # ID локального шаблона ColumnMapping из schemas
      # default_schema_id: 43    # ID схемы при отсутствии X-Rouse-Schema-Id / Confluent-заголовка
      wire_format: "auto"        # off | auto | required (режим Confluent-префикса 0x00+u32 BE)
      # subject: "events-value"  # явный subject для поиска шаблона маппинга
      # raw_source_path: "msg"   # ch_column/source_path для одноколоночного raw-формата

kafka_pull:
  - stream: "db.metrics_mem"
    # ... bootstrap_servers, topics, group_id и остальные обязательные поля ...
    record_format: "raw_lines"   # опционально: arrow_ipc | raw_lines (по умолчанию null — прежний режим)
    record_columns: ["ts", "host", "value"]  # колонки для позиционного raw_lines
```

`[schema_registries]` использует тип `KafkaSchemaRegistryConfigDto` (обязательное поле только
`url`; `basic_auth`, `ca_pem`, `connect_timeout_ms`, `request_timeout_ms`, `max_attempts`,
`cache_max_entries`, `cache_ttl_secs`, `negative_cache_ttl_ms` и остальные поля — как у
`kafka_pull.schema_registry`).
Клиент SR для push работает при сборке с фичами `arrow` и `schemas` (фича `kafka` не требуется) и
кэширует схемы (LRU с TTL положительных записей `cache_ttl_secs`, negative cache, single-flight).
Изменение `[batching]`, `[memory_store]`, `[schema_registries]` и `routes.*.storage` на hot reload
отклоняется с ошибкой `StartupOnlyChanged`.

##### Цель `db.table@N(cols)` и передача колонок

Единый парсер `parse_target_and_columns` поддерживает формы `db.t`, `db.t@3`, `db.t(A,B)`,
`db.t@3(A,B)` и `db.t(A,B)@3`. Если список задан и в скобках, и в заголовке/metadata, они обязаны
совпадать поэлементно. Номер шарда в цели не может противоречить явному шарду из заголовка или
metadata, дубликаты и пустые имена колонок отклоняются — всё это ошибка `400` (`INVALID_ARGUMENT`
в gRPC).

Способ передачи колонок по протоколам:
- суффикс цели `(col1,col2)` (в том числе в строке `stream` UDP-конверта `RU1` — сам формат
  конверта `RU1` не изменился);
- HTTP-заголовок `X-Rouse-Columns: a,c`;
- gRPC metadata `x-rouse-columns` (формат тела также задаётся metadata `x-rouse-format`).

Для позиционных форматов (`row_binary`, `raw_lines`, позиционный JSON-массив) порядок значений
соответствует клиентскому списку колонок. Для именных форматов (`json`, Arrow IPC) набор колонок
сверяется по имени с клиентским списком — несовпадение даёт синхронный `4xx`.

##### Форматы пуша, заголовки и MIME

| `X-Rouse-Format` (HTTP) / `x-rouse-format` (gRPC) | Псевдонимы / MIME при отсутствии заголовка | Нормализация и ограничения |
|---|---|---|
| `json`, `json_each_row`, `json_schema` | `Content-Type: application/json` | Декодируется в канонический Arrow IPC до записи в очередь |
| `raw_lines`, `raw`, `raw_bytes` | пустой `Content-Type` или `application/octet-stream` | Простое разделение по `,` **без** CSV-кавычек RFC 4180; схема из локального шаблона или `push_schema` |
| `row_binary`, `rowbinary` | — | Декодируется декодером `rouse-codec` по схеме маршрута |
| `arrow_ipc`, `arrow` | — | Проверяется и приводится к каноническому Arrow IPC с метаданными `ch_type` маршрута |
| `avro`, `protobuf` (`proto`), `json_schema` через SR | `application/avro`, `application/protobuf`, `application/json` | Схема из Schema Registry (`push_schema.registry`) + локальный маппинг колонок |
| `native` | — | Passthrough в WAL (`202`); при `schema_validation: false` на доставке проходит сканер layout и склейку (см. ниже); с `X-Rouse-Columns` — `400` |
| `values` | — | Кортежи `(…),(…)` без `INSERT ... VALUES`; при `schema_validation: false` сырая склейка через `,` → `FORMAT Values` |

Для итоговых вставок `FORMAT Values` агент всегда передаёт ClickHouse HTTP URL query-параметр
`input_format_values_interpret_expressions=0` (именно параметр URL рядом с `query`, а не SQL `SETTINGS` —
в `SETTINGS` ClickHouse эту настройку игнорирует). Для прочих итоговых форматов (`Native`, `RowBinary`,
`JSONEachRow`) параметр не добавляется.
Клиент может переопределить режим на `POST /v1/batches` и `POST /write` своим URL-параметром
`?input_format_values_interpret_expressions=0` или `=1` (применяется только к пушам `values`).
Допустимы строго значения `0` или `1`; пустое или иное значение, а также повтор ключа с разными
значениями дают синхронный HTTP `400` до записи в WAL/outbox (повтор с тем же значением допустим).
Явное `=1` сохраняется через WAL, retry/fallback и переподключение стрима Edge (передаётся в
`query_params` кадра и уходит в URL POST ClickHouse от Edge), а кадры `values` с эффективными `0` и `1`
не склеиваются в одну coalesce-группу.

Строки таблицы про декодирование в Arrow IPC относятся к режиму `schema_validation: true`; при
`schema_validation: false` форматы `json`/`json_each_row` и `row_binary` идут сырым passthrough
(см. выше), а `avro`/`protobuf` и `raw`/`raw_lines` отклоняются `422`.

Схема маппинга колонок берётся из локального шаблона (`{stream}-value` в `schemas`,
`push_schema.mapping_schema_id` или `subject` из `push_schema`) либо из Schema Registry при
`push_schema.registry`. Для Confluent wire framing (`0x00 + u32 BE` schema ID) режим задаётся
полем `push_schema.wire_format` (`off` | `auto` | `required`); приоритет выбора режима: явное
`push_schema.wire_format` → режим `wire_format` профиля SR (при указанном `registry`) → `off`.
ID схемы передаётся заголовком `X-Rouse-Schema-Id` (HTTP) либо Confluent-префиксом.

Совместимость схемы проверяется локально — компиляцией `ColumnMapping`/`ch_type` и валидацией
значений; вызовов SR `/compatibility` не выполняется. Коды ошибок push (до записи в outbox):
- HTTP `400` — битый формат/синтаксис, некорректный Confluent-заголовок, список колонок или шард;
  gRPC `INVALID_ARGUMENT` (в т.ч. `unprocessable_schema` для `Unprocessable`: в gRPC обе группы
  ошибок схемы/данных имеют код `INVALID_ARGUMENT` с различением по префиксу сообщения);
- HTTP `422` — `unknown_schema_id` (404 от SR), `no_mapping` / `invalid_mapping` (нет маппинга или
  он невалиден), ошибка валидации схемы;
- HTTP `503` с заголовком `Retry-After` — временный сбой Schema Registry (пуш можно безопасно
  повторить); в gRPC — `UNAVAILABLE` с metadata `retry-after`.

##### Гарантии и практические ограничения

- **Скорость приёма на дисковых таблицах.** Благодаря coalescer число `INSERT` в ClickHouse мало,
  но скорость приёма миллионов мелких пушей в `storage: "disk"` ограничена не числом запросов в
  ClickHouse, а групповой синхронизацией WAL на диске (`GroupSync` / `fdatasync`) при приёме каждого
  запроса. Это ожидаемая цена долговечного ACK; для эфемерных потоков и подов Kubernetes без
  требования пережить рестарт пода предусмотрен `storage: "memory"`.
- **Режим `storage: "memory"`.** Очередь `InMemoryOutbox` живёт в RAM, но post-WAL склейка и
  доставка такие же, как у дисковых таблиц. ACK выполняется с `Durability::Relaxed`: при падении
  процесса или перезапуске пода недоставленные данные из RAM теряются. При переполнении лимитов
  RAM или per-table квот push получает backpressure: HTTP `429` с `Retry-After`, gRPC
  `RESOURCE_EXHAUSTED` (для Kafka pull срабатывает встроенная пауза партиций) — процесс не падает
  от OOM. Поведение остальных таблиц не меняется.
- **DLQ для memory.** При постоянной ошибке ClickHouse или ошибке декодирования/poison в Kafka
  батчи помещаются в RAM-DLQ, откуда фоновый перенос (опрос каждые 50 мс) сбрасывает их в
  долговечный дисковый DLQ `WalOutbox`: запись удаляется из RAM и помечается разрешённой для
  коммита Kafka offsets только после успешной синхронизации на диске.
- **Kafka offsets и дедупликация на memory-маршрутах.** Дисковый `kafka_dedup.log` для таких
  маршрутов не пишется и фильтр по нему не применяется. Offsets не коммитятся при записи в RAM:
  внутренний тик раз в 500 мс коммитит только непрерывный префикс сообщений, уже доставленных в
  ClickHouse (или durable записанных в дисковый DLQ); при rebalance `Revoked` коммит отозванных
  партиций не выполняется. При жёстком перезапуске и при штатном shutdown (отдельного финального
  коммита в конце цикла нет) недокоммиченный хвост перечитывается — возможны редкие дубли в окне
  до последнего коммита (at-least-once), зато потерь из-за дедуп-журнала нет. Дубли можно закрыть
  на стороне ClickHouse (`ReplicatedMergeTree` / дедупликация по ключу).
- **Окно дедупликации coalescer при падении.** Остаётся классическое at-least-once окно между
  коммитом `INSERT` в ClickHouse и подтверждением в outbox: после падения в этом узком окне новая
  сборка группы может получить новый общий токен (для группы из одного кадра исходный токен
  сохраняется). Сама пакетная отметка подтверждений (`mark_delivered_many`) пишет чанки до 4096
  sequence одним кадром `FrameKind::DeliveredMany` (CRC32C общего формата заголовка), делает один
  `fdatasync`, затем применяет в памяти и продвигает чекпоинт один раз (вместо `N` отдельных
  `fdatasync` и перезаписей чекпоинта). При обрыве до `fdatasync` неподтверждённый хвост усекается
  при recovery и кадры перечитываются, а непрерывный чекпоинт не перепрыгивает ни одного `Pending`.
- **Дедупликация ClickHouse.** `insert_deduplication_token` работает в `ReplicatedMergeTree` и в
  обычных `MergeTree` только при явно включённом `non_replicated_deduplication_window > 0`: по
  умолчанию у нереплицируемых `MergeTree` окно равно `0` и сервер игнорирует токены (свойство
  ClickHouse, не Rouse). Rouse сознательно **не** сортирует строки внутри батча по `ORDER BY`
  таблицы (ClickHouse MergeTree сам сортирует каждый вставляемый part по полному `ORDER BY`) и
  строго держит явный список `(cols)` при склейке: отсутствующие в поднаборе колонки ClickHouse
  заполняет своими `DEFAULT`, Rouse их не добивает `NULL` (включая колонки ключа сортировки).
- **Метрики батчера и RAM-очереди (Prometheus, без label `stream`):**
  `rouse_batching_open_groups{storage="disk"|"memory"}` и
  `rouse_batching_buffered_bytes{storage="disk"|"memory"}` — число открытых групп и байты в них;
  `rouse_batching_flushes_total{reason="rows"|"bytes"|"deadline"|"pressure"|"shutdown"}` — флаши по
  причинам (набор строк, размер, таймер, давление памяти, выключение);
  `rouse_memory_outbox_pending_batches`, `rouse_memory_outbox_pending_bytes`,
  `rouse_memory_outbox_dlq_batches` — размер RAM-очереди и RAM-DLQ.

##### Миграция при обновлении / изменение дефолта `schema_validation=false`

- В предыдущей сборке ветки пуши декодировались в Arrow всегда; теперь дефолт —
  `schema_validation: false`. Существующим маршрутам, которые используют `push_schema` (Schema
  Registry на пуше) или рассчитывают на нормализацию `JSONEachRow`/`RowBinary`/сырых строк в Arrow,
  нужно **явно выставить `schema_validation: true`** на маршруте. Иначе `push_schema` игнорируется
  (`WARN`), `avro`/`protobuf` получают `422` (`schema_validation_required`), а `raw`/`raw_lines`
  и UDP `RawLines` — `422` (`unsupported_raw_body`) / NACK.
- Клиентам, которые уже шлют готовые SQL-кортежи через запятую, прежний путь «склеить текст как
  есть» теперь включается явно заголовком `X-Rouse-Format: values` (gRPC — `x-rouse-format:
  values`). Схема для него не нужна, а работает он быстрее — без декодирования в Arrow.
- Откат на старый бинарь: кадры с непустыми `columns`/`body_kind` пишутся в версиях кадра WAL v3/v4
  (прежние кадры v1/v2 неизменны и читаются как раньше), а `dlq.log` расширен этими полями. Перед
  downgrade сначала доставьте очередь новым бинарём до отсутствия необработанных v3/v4-записей в
  WAL и `dlq.log` — старый бинарь их не прочитает.

#### Политика ошибок доставки в ClickHouse

- **Неизвестный поток на admission vs отсутствующая таблица/колонка в CH:** если потока/шарда нет в
  `routes.streams` маршрутизации конфига, клиент получает отказ (`HTTP 400`, `IngestError::Invalid`,
  `rouse_ingress_rejected_total`) сразу на admission **до записи в WAL**. Если маршрут в конфиге есть,
  но при вставке уже **после** маршрутизации ClickHouse отвечает `UNKNOWN_TABLE` (`code 60`) или
  `No such column` (`code 16`, распознаётся по числовому коду при любом HTTP-статусе, включая 500), работают
  два булевых флага секции `[batching]` (одинаково действуют для прямого HTTP и стрим-ACK от Edge):
  - **`batching.drop_missing_table` (дефолт `true`)**: `true` — код `60` выбрасывается в «/dev/null»
    **без ретрая и без DLQ**; `false` — отложенный экспоненциальный ретрай (`Pending`/reread по закреплённому
    `pinned_route`, тем же пулом/репликам, без перескакивания на другой endpoint) до создания таблицы.
  - **`batching.drop_missing_column` (дефолт `true`)**: `true` — код `16` выбрасывается в «/dev/null»
    **без ретрая и без DLQ**; `false` — прежний путь `Permanent` → `complete_dlq` для одиночного кадра и
    `Fallback` → одиночный DLQ для merged-группы.
  - **Маршрутные override `drop_missing_*` (hot/reloadable, без рестарта):** глобальные флаги секции
    `[batching]` — базовый дефолт и относятся к **startup-only** (меняются только рестартом агента).
    Внутри блока `[routes."db.t".batching]` можно задать `drop_missing_table = false/true` и/или
    `drop_missing_column = false/true`: `None`/отсутствие поля наследует глобальный флаг, `Some(v)`
    переопределяет его только для этого потока (см. `RouteBatchingOverride::effective_drop_missing`;
    поле `enabled` этого блока на drop-флаги не влияет — оно управляет лишь склейкой групп). Причём
    override читается из **активного** `RouteSnapshot` на каждом решении по кодам `60`/`16` в прямом
    (`run_direct`) и склеивающем (`run_coalescing`) режимах и в окне дробления: изменение маршрутного
    `batching` через локальный reload TOML или CP-бандл меняет `bundle_hash` и вступает в силу на лету,
    без рестарта процесса и без рестарта `DeliveryLoop`. Если таблица в CH не создана или удалена,
    `drop_missing_table = false` на маршруте оставляет кадры на диске (WAL) в отложенном ретрае.
  - При `true` оба кода **не дробятся окном и не повторяются INSERT**: весь кадр или вся merged-группа
    терминально снимаются одним `mark_delivered_many` (ретраится только запись в WAL при сбое ack — без
    двойного счёта метрики и без повторного INSERT уже ack-нутых). WAL checkpoint проходит, кадры помечены
    `Delivered` в WAL и не воскресают после reopen/restart, а через `completion_listener`
    (`OutboxCompletion::Delivered`) разрешаются Kafka offsets — такие же свойства у выброса ошибок парсинга.
- **Ошибки разбора данных → адаптивное дробление окна и выброс мусора:** предикат
  `is_value_parse_failure(code, message)` срабатывает для кодов `6`, `26`, `27`, `32`
  (`ATTEMPT_TO_READ_AFTER_EOF`, приходит с `HTTP 500`), `33` (`CANNOT_READ_ALL_DATA`, `HTTP 500`)
  и `62` (`SYNTAX_ERROR`, кроме сообщения `Max query size exceeded`); от флагов `drop_missing_*` не зависит.
  На проверенном CH с `async_insert=0` и пином одного блока (`min_insert_block_size_rows = 1e9`,
  `min_insert_block_size_bytes = 1 TiB`, `use_strict_insert_block_limits = 0`) такие отказы не
  оставляют частично вставленных строк.
  - Одиночный кадр с таким кодом доказанно мусорен: сразу снимается через `mark_delivered_many` без DLQ.
  - Склеенная/групповая посылка (≥2 кадров любого `SplitLayout`: `Values`, `RowBinary`, `JSONEachRow`,
    `Native`, `Arrow`) разбирается циклом окна `(pos, chunk)`: успех → ack Outbox и удвоение окна (до размера
    группы); ошибка парсинга на окне ≥2 → деление окна пополам на той же `pos`; на окне из 1 кадра → выброс
    этого кадра. `dedup_token` подкуска детерминирован по отсортированным исходным `batch_id`.
- **Метрика выбросов и rate-limit логов:** единый счётчик
  `rouse_delivery_dropped_total{reason="..."}` с шестью фиксированными значениями `reason` (без `batch_id`
  и кодов в labels): `parse_value` (6/62), `parse_json` (26/27), `truncated_binary` (32/33),
  `unknown_table` (60 при `drop_missing_table=true`), `unknown_column` (16 при `drop_missing_column=true`),
  `route_missing` (маршрут отсутствует в живом конфиге агента).
  Маршрут считается существующим только при наличии потока в текущем активном снапшоте маршрутов агента:
  если маршрута нет в живом конфиге, новый пакет отклоняется на admission до записи в WAL (`HTTP 400` /
  `InvalidArgument` без `202`), а уже принятый ранее кадр из WAL при доставке снимается с Outbox через
  `mark_delivered_many` в «чёрную дыру» — без отправки в ClickHouse, без ретрая и без записи в DLQ (счётчик
  `route_missing` растёт строго после ack Outbox). Если же маршрут в живом конфиге есть, доставка по
  закреплённому `pinned_route` и политика ретраев/`drop_missing_table`/`drop_missing_column` не меняются.
  Счётчик инкрементируется на **число выброшенных кадров (пакетов)** (например, снятие группы из 20 кадров
  целиком даёт +20, а не +1 за группу) и строго **после успешного ack Outbox**. Лог выброса с `batch_id`,
  `reason`, `dropped_count` и `clickhouse_code` ограничен не чаще 1 строки/с на каждый `reason` (CAS-окна
  по всем значениям, кроме событийного `route_missing` без rate-limit окна).
- **Остальные временные/настроечные ошибки → экспоненциальный отложенный ретрай без занятия слота:**
  `Backpressure` (`Too many parts`, 429), `Transient` (таймауты 159, сетевые/5xx, `HTTP 503`), а также
  `code 242` (`TABLE_IS_READ_ONLY`, флагами не управляется — всегда ретрай) и `Max query size exceeded`
  (код 62, тоже всегда ретрай, никогда не выбрасывается) с первой ошибки корня завершают задачу статусом
  `Pending { retry_after }` — **без сна внутри задачи и с немедленным освобождением слота параллелизма**.
  У каждого зависшего кадра свой срок `due = now + max(backoff_r, min(retry_after, 30s))` (рост базы
  `initial_backoff * 2^r`, база ограничена `min(max_backoff, 5s)`): главный цикл **не спит на глобальную
  паузу reread**, продолжает реапить чужие задачи, флашить буфер и читать новые записи Outbox. Уже
  доставленные в окне кадры `< pos` не пересылаются, `dedup_token` кадров стабилен, `query_id` уникален.
  Дерево дробления `Code 252 Too many partitions` (проверка 252 выполняется первой) сохраняет штатный retry подузлов.
- **Что остаётся на прежнем пути DLQ:** `code 16` при `drop_missing_column=false` и прочие постоянные коды
  вне флагов/парсинга (`20`, `21`, `36`, `50`, `53`, `55` и т.д.) — `Permanent` → DLQ для одиночного кадра
  и `Fallback` → одиночный DLQ для merged-группы.

### Control plane и P2P offload

- **Control plane:** опциональная публикация canonical JSON-бандлов с единым BLAKE3-хешем,
  волновой rollout с fail-closed Prometheus gates и локальная атомарная активация через один
  `ConfigManager` actor (по умолчанию используется локальный TOML/YAML).
- **P2P offload:** опциональная раздача immutable-бандлов между узлами через `libp2p`
  (фича `p2p`, крейт `rouse-p2p`) с обязательной проверкой BLAKE3 из доверенного манифеста и
  fallback на HTTPS/NATS. Протокол, выбор транспорта и бюджеты описаны в
  [`docs/p2p.md`](docs/p2p.md).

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
[`docs/opentelemetry.md`](docs/opentelemetry.md).

## Kafka pull-источник

В `crates/rouse-agent` реализован Kafka pull engine на `rdkafka 0.40.0` (`librdkafka 2.16.0`)
за feature-флагом `kafka`. Модуль `kafka_rdkafka` приватный: наружу экспортируются только
доменные типы `RdkafkaKafkaSource`, `KafkaRdkafkaConfig`, `KafkaPullEngine`, `KafkaPullConfig`,
`KafkaPullStats` и настройки безопасности — типы `rdkafka`/librdkafka в публичный API не выходят.

### Включение и сборка

Зависимость `rdkafka` опциональна и собирается с фичами `tokio`, `sasl`, `ssl`, `libz-static`
и OpenSSL (`openssl-sys`). Без фичи `kafka` ни `rdkafka`, ни `openssl-sys` в граф сборки не входят.

```sh
cargo build -p rouse-agent --features kafka
cargo test -p rouse-agent --features kafka
# Полный гейт workspace:
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --all-targets --all-features
```

Для сборки с фичей `kafka` нужны системные `libsasl2-dev` (Cyrus SASL через `pkg-config`), а также
`cmake` и `perl` для сборки OpenSSL. Живые E2E-тесты (`tests/kafka_rdkafka_e2e.rs`) автоматически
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
  откладывается до успешной записи. По умолчанию режим долговечности `KafkaPullConfig::durability`
  применяется к обычным батчам и DLQ, если он не переопределён `route.durability` целевого потока
  (для индекса offsets `sync_writes` остаётся привязанным к `KafkaPullConfig::durability`).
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
cache_ttl_secs = 3600           # TTL положительного кэша схем (сек; 0 — без TTL)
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
      cache_ttl_secs: 3600          # TTL положительного кэша схем (сек; 0 — без TTL)
      negative_cache_ttl_ms: 5000   # TTL negative-кэша 404
      # ca_pem: "<PEM корневого CA>"
      # basic_auth:
      #   username: "sr-reader"
      #   password: "<подставить-из-защищенного-хранилища>"
```

##### TTL положительного кэша схем SR (`cache_ttl_secs`) и семантика лага на неактивных партициях

Параметр `cache_ttl_secs` (единицы — **секунды**, тип `u64`, **startup-only**) задаёт время жизни
положительных записей сырого LRU-кэша схем в `HttpSchemaRegistry` (`GET /schemas/ids/{id}` и
`GET /subjects/{subject}/versions/{version}`), отсчитываемое по монотонным часам с момента
загрузки схемы в кэш (попадание в кэш срок жизни не продлевает):

- дефолт — `3600` (1 час); любое положительное значение — число секунд жизни записи;
- `0` — **без истечения по TTL**: запись живёт до вытеснения из LRU по `cache_max_entries` /
  `cache_max_bytes` (прежнее поведение кэша без TTL);
- по истечении TTL запись удаляется из LRU и следующее обращение к тому же ключу выполняет
  повторный GET к SR, обновляя запись и её срок жизни. Параллельные обращения к одному ключу
  объединяются существующим **single-flight**: при одновременном протухании горячего `schema_id`
  у любого числа потоков выполняется **не более одного** HTTP GET на окно протухания, остальные
  ждут результат общей задачи. Это защищает SR от штурма при большом числе агентов/потоков;
- TTL регулирует обращения к SR на **обоих** горячих путях: и push-нормализация
  (`prepare_sr_decoder`), и Kafka pull (`resolve_remote_decoder`) **перед** проверкой кэша
  скомпилированных декодеров запрашивают схему через `schema_by_id` → слой `HttpSchemaRegistry`.
  Поэтому истёкшая запись схемы действительно приводит к одному повторному GET. Сам кэш
  скомпилированных декодеров ключуется по `schema_id` (схема с данным `schema_id` в SR иммутабельна)
  и поэтому после успешной повторной загрузки обслуживается из кэша без повторной компиляции;
- новые версии схем в SR подхватываются **сразу**, без ожидания TTL: каждая версия получает новый
  `schema_id`, которого ещё нет в кэше (промах LRU → немедленный GET нового `schema_id`). TTL
  влияет только на повторную проверку уже загруженных `schema_id` / `subject:version`. Отрицательный
  кэш 404 регулируется отдельно через `negative_cache_ttl_ms` (дефолт `5000` мс, `0` отключает
  negative-кэш — смысл нуля у него противоположный `cache_ttl_secs`).

Метрики consumer lag (`rouse_kafka_consumer_lag_records`, `rouse_kafka_consumer_lag_max_records`,
`rouse_kafka_consumer_lag_unknown_partitions`) учитывают все назначенные партиции с `desired=true`
и `unknown=false`. Неактивные назначенные партиции с `fetch_state != "active"` (например `paused`,
включая паузу от rebalance-callback или `agent_paused`) больше не отбрасываются как «лаг = 0»:
при неотрицательном `consumer_lag` они учитываются в `consumer_lag_records` своим реальным лагом
(и в `consumer_lag_max_records`), поэтому отставание видно, а не маскируется нулём. При этом
`rouse_kafka_consumer_lag_unknown_partitions` сохраняет прежний смысл — это строго число партиций
с **неизвестным** лагом (`consumer_lag < 0`): неактивная партиция с известным лагом в неё НЕ входит
и штатный алерт на неё не срабатывает.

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

Текущая версия — **1.4.1**. Все девять крейтов workspace реализованы, обязательный гейт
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
- **Таблицы `storage: "memory"`:** данные в RAM подтверждаются с `Durability::Relaxed` и теряются
  при падении/рестарте до доставки; для Kafka pull на таких маршрутах commit offsets идёт тиком
  (500 мс) по доставленному префиксу без `kafka_dedup.log`, поэтому возможны повторные чтения хвоста.
- **Склейка и форматы push:** склеенный `native` при аварии между `INSERT` в ClickHouse и
  подтверждением в WAL новая сборка merged-группы может
  повторить строки с новым общим токеном. В сыром режиме (`schema_validation: false`, дефолт)
  возможен частичный коммит большого raw `INSERT` до ошибки ClickHouse, а `raw_lines` при
  включённой валидации разделяется по запятой без CSV-кавычек. Перед откатом на старый бинарь
  необходимо доставить очередь, чтобы не осталось WAL-кадров v3/v4 и расширенных записей `dlq.log`
  с `columns`/`body_kind`.
- **Kafka TLS:** mTLS (клиентские сертификат и ключ) в текущей версии не поддерживается.
- **OpenTelemetry:** перед откатом на бинарь без фичи `otel` требуется drain traced WAL frame v2;
  UDP и `tcp-meow` не переносят trace-контекст, redrive из DLQ начинает новый трейс.
- **Платформа:** релизные сборки и E2E-тесты проверялись на Linux x86_64.

## Лицензия

Проект распространяется под лицензией **Apache License 2.0** (см. [`Cargo.toml`](Cargo.toml));
полный текст — в [`LICENSE`](LICENSE).
