# Сборка и релиз Rouse 2.0

Документ описывает поддерживаемые конфигурации сборки бинарей Rouse 2.0 (`rouse-agent`,
`rouse-edge`, `rouse-control`), обязательный гейт качества и порядок выпуска артефактов.

## Матрица сборок

Минимальная версия Rust (MSRV) для базовой сборки workspace — **1.89+**; профили с фичей `vrl`
(`--all-features`) требуют **Rust 1.95+**.

Все команды выполняются из корня `/www/rouse` с локальным окружением:

```sh
. /www/rouse/.cache/env.sh
export CARGO_INCREMENTAL=0
```

| Профиль | Назначение | Команда сборки | Особенности |
|---|---|---|---|
| **Agent minimal** | Push-ingress (HTTP/gRPC/UDP, включая единый порт `listen_unified`) → WAL → ClickHouse HTTP/Edge, локальный TOML/YAML | `cargo build --release -p rouse-agent --no-default-features --features clickhouse` | Без `rdkafka`/OpenSSL, NATS и VRL. Секции `kafka_pull` в конфиге отклоняются с явной ошибкой старта |
| **Agent full** | Полный агент: push + Kafka pull, VRL-трансформации, HTTP/NATS Control plane | `cargo build --release -p rouse-agent --no-default-features --features clickhouse,kafka,vrl,control-nats` | Тянет native-зависимости `librdkafka` (со статическим `libz`), OpenSSL и `cmake` на этапе сборки |
| **Edge** | Семантический reverse-proxy перед ClickHouse (`RouseStream` / HTTP) | `cargo build --release -p rouse-edge` | Native-зависимостей нет; использует Hyper/tonic + rustls |
| **Control minimal** | Control plane по HTTP: публикация бандлов, rollout, отчёты `/v1/reports` и `/v1/reports/batch` | `cargo build --release -p rouse-control` | Только HTTP и локальный bundle store |
| **Control full** | Control plane с доставкой манифестов через NATS KV/JetStream и проверкой схем/VRL | `cargo build --release -p rouse-control --features control-nats,schemas,vrl` | Требует доступного NATS-сервера с JetStream |
| **P2P offload (Agent / Control)** | Региональная раздача canonical-бандлов между узлами через `libp2p` с HTTPS fallback | `cargo build --release -p rouse-agent --features control-http,p2p` и `cargo build --release -p rouse-control --features p2p` | +105 нормальных зависимостей, +4.22 MiB к stripped-бинарю агента; протокол описан в [docs/p2p.md](p2p.md) |
| **OpenTelemetry (Agent / Edge)** | Сквозная трассировка W3C с экспортом OTLP/gRPC и сохранением контекста в WAL frame v2 | `cargo build --release -p rouse-agent --features otel` и `cargo build --release -p rouse-edge --features otel` | Без фичи `otel` собирается только WAL v1; перед downgrade требуется drain traced WAL. См. [docs/opentelemetry.md](opentelemetry.md) |

> Внимание: в `rouse-agent` фича `default = ["clickhouse"]`, а `kafka` сама по себе не включает
> `arrow`/`schemas`. Для Kafka pull в `AgentConfig` требуется набор `clickhouse,kafka,vrl,control-nats`
> (либо `default` + `kafka,vrl,control-nats`), так как декодеры схем собираются из `RuntimeSnapshot`.

Профили **Control** и **P2P offload** соответствуют ADR-0004
и ADR-0005; детали протокола P2P — в
[`docs/p2p.md`](p2p.md).

Проверка линтера для обеих целевых конфигураций агента:

```sh
cargo clippy -p rouse-agent --all-targets --no-default-features --features clickhouse -- -D warnings
cargo clippy --workspace --all-targets --all-features -- -D warnings
```

## Обязательный гейт качества

Перед передачей изменений на ревью и перед сборкой релиза запускается единый скрипт:

```sh
./scripts/verify.sh                        # полный прогон (включая живые Docker/P2P-тесты)
./scripts/verify.sh --quick                # без живых Docker/P2P/NATS-тестов
./scripts/verify.sh --offline-security     # cargo-deny/cargo-audit по локальному кэшу advisory-db
./scripts/verify.sh --quick --offline-security  # сочетание флагов в любом порядке
```

По умолчанию шаги `cargo deny` и `cargo audit` работают в **fail-closed** режиме: при сбое
скачивания свежей advisory-базы (например, из-за отсутствия сети) скрипт завершается с ненулевым
кодом. Для офлайн-разработки предусмотрен явный флаг `--offline-security`: перед запуском
`cargo deny --offline` и `cargo audit --no-fetch` проверяется локальный кэш `$CARGO_HOME/advisory-db`
(должен быть git-репозиторием с последним коммитом не старше `ROUSE_MAX_ADVISORY_AGE_HOURS` часов,
по умолчанию 24; значение должно быть целым числом > 0). При отсутствии кэша или его устаревании
скрипт также завершается с ошибкой. Для релизной сборки рекомендуется онлайн-прогон без
`--offline-security`.

Скрипт подключает `/www/rouse/.cache/env.sh`, выставляет `CARGO_INCREMENTAL=0` и `TMPDIR` и выполняет
шесть шагов:

```sh
1. cargo fmt --all -- --check
2. cargo clippy --workspace --all-targets --all-features -- -D warnings
3. cargo clippy -p rouse-agent --all-targets --no-default-features --features clickhouse -- -D warnings
4. cargo test --workspace --all-targets --all-features -j 2
5. cargo deny --all-features check
6. cargo audit --color never
```

Интеграционные тесты `crates/rouse-agent/tests/m14_binary_delivery.rs` поднимают живой бинарь
`rouse-agent`: сценарий с mock ClickHouse выполняется всегда, а сценарий с реальным
`clickhouse/clickhouse-server:25.8` в Docker автоматически пропускается, если образ недоступен.
Тесты Kafka (`kafka_rdkafka_*`) аналогично используют локальный Docker (Redpanda): помимо
produce/WAL/DLQ/commit/restart/rebalance и SASL/SCRAM проверяют горячее обновление схем
декодирования (`KafkaPullEngine::from_snapshot`) без рестарта consumer group.
Тесты `crates/rouse-p2p/tests/m14_p2p.rs` и `crates/rouse-agent/tests/m14_p2p_offload.rs` поднимают
реальные Swarm-узлы на `127.0.0.1:0` и проверяют передачу чанков, изоляцию регионов
и обязательный fallback на HTTPS origin при ошибках или таймаутах P2P.

## Supply-chain проверки

- Политика зависимостей хранится в `deny.toml`: разрешён только `crates.io` index,
  неизвестные registry/git-источники запрещены, нежелательные лицензии и `yanked`-версии блокируются.
- `cargo-deny` и `cargo-audit` установлены локально в `/www/rouse/.cache/cargo/bin` и входят в
  `./scripts/verify.sh`. По умолчанию проверки выполняются в режиме fail-closed: при недоступности
  сети для обновления advisory-базы скрипт падает с ошибкой. Для явного офлайн-запуска по свежему
  локальному кэшу используйте флаг `--offline-security` (лимит возраста кэша — `ROUSE_MAX_ADVISORY_AGE_HOURS`,
  по умолчанию 24 ч). При необходимости переустановки в локальный префикс:

```sh
cargo install --root /www/rouse/.cache/cargo --locked cargo-deny cargo-audit
cargo deny --all-features check
cargo audit --color never
```

Ничего не устанавливается глобально (`~/.cargo`, системные пакеты).

## Релизный чек-лист

1. Прогнать `./scripts/verify.sh`, включая fuzz-smoke тесты (`crates/rouse-store/tests/m14_fuzz_smoke.rs`,
   `crates/rouse-agent/tests/m14_fuzz_smoke.rs`).
2. Проверить `--lint` и `--print-default-config <toml|yaml>` для `rouse-agent`, а также
   `--check-config` и `--print-default-config` для `rouse-control`.
3. Собрать релизные бинарники под целевую платформу (Linux x86_64, `strip` по политике релиза).
4. Убедиться, что для full-сборки в окружении сборки доступны C/C++ toolchain, `cmake`, `perl`
   (для OpenSSL) и `pkg-config`, а в рантайме — CA-сертификаты.
5. Зафиксировать в релизных заметках изменения внешних контрактов: TOML/YAML `[[kafka_pull]]`,
   переменные `ROUSE_CLICKHOUSE_USER`/`ROUSE_CLICKHOUSE_PASSWORD`, эндпоинт `POST /v1/reports/batch`.
