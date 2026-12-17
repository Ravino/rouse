# Rouse 2.0: Supply-chain аудит и базовые SLO / латентности

Дата прогона: **2026-12-16**.
Добавлен интеграционный тестовый стенд
[`crates/rouse-agent/tests/slo_baseline.rs`](../crates/rouse-agent/tests/slo_baseline.rs).

---

## 1. Характеристики стенда и условия прогона

| Параметр | Значение |
|---|---|
| **CPU** | Intel(R) Core(TM) Ultra 9 285H (Arrow Lake-H, family 6 model 197), 16 ядер / 16 потоков, до 5.4 ГГц |
| **Кэши CPU** | L1d 480 KiB, L1i 768 KiB, L2 28 MiB, L3 24 MiB |
| **RAM** | 30 GiB (доступно ~22 GiB на момент старта), Swap 23 GiB |
| **ОС / ядро** | Debian 13 (trixie), Linux 7.3.4+deb13-amd64, x86_64 |
| **Диск / ФС** | `/dev/mapper/root` 100 ГБ, **btrfs** (`rw,noatime,compress=zstd:1,ssd,discard=async,space_cache=v2`, subvol `/@`) |
| **Каталог WAL в тестах** | `TMPDIR=/www/rouse/.cache/tmp` — реальный btrfs на системном диске (не tmpfs) |
| **Rust toolchain** | `rustc 1.100.1 (20ddd0171 2026-11-25)`, LLVM 23.1.5, `CARGO_INCREMENTAL=0` |
| **ClickHouse** | Docker-образ `clickhouse/clickhouse-server:25.8` (25.8.33.6), loopback HTTP `127.0.0.1` |

### Важные оговорки по условиям

1. **Debug vs Release.** Основные цифры сняты в `--release`. Для сравнения `slo_baseline`
   также прогнан в debug: p50 дисковых операций (WAL `GroupSync`, HTTP ACK) почти не меняется,
   потому что определяется `fdatasync` и `group_sync_delay = 1 мс`, но debug-режим даёт более
   длинный хвост p95–p99 из-за неоптимизированных сериализации/парсинга и поведения аллокатора.
2. **Состояние диска и фоновая нагрузка.** Во время части прогонов параллельно выполнялись
   сборка `--workspace --all-targets --all-features` и Kafka-тесты, а свободное место на `/`
   временами падало до 0–1.9 ГБ (99–100%). На btrfs это вызывало единичные всплески `fdatasync`
   до 0.6–3.5 с. Чистые контрольные замеры ниже повторены после завершения фоновых сборок
   (load average ~2.2, ~12 ГБ свободно); влияние заполненности диска отражено в рекомендациях.
3. **Loopback-транспорт.** Сетевые замеры выполнены на `127.0.0.1` без TLS и без внешнего RTT.
   Для продакшен-сети к латентности добавится сетевой RTT и TLS-handshake.

---

## 2. Supply-chain аудит (`cargo-deny` + `cargo-audit`)

### Статус установки

Оба инструмента установлены локально в `/www/rouse/.cache/cargo/bin` командой:

```sh
. /www/rouse/.cache/env.sh && export CARGO_INCREMENTAL=0
cargo install --root /www/rouse/.cache/cargo \
  --target-dir /www/rouse/.cache/tmp/audit-build --locked -j 2 cargo-deny cargo-audit
```

- `cargo-deny 0.22.3`
- `cargo-audit 0.23.0`

Временная директория сборки `/www/rouse/.cache/tmp/audit-build` после установки удалена.
Глобальная установка не выполнялась. Предупреждения `rustls_platform_verifier` о недоступных
на чтение корпоративных CA на работу аудита не повлияли: база RustSec (1651 advisory) и индекс
crates.io успешно загружены.

### `cargo deny check advisories bans licenses sources` (`deny.toml`)

Итог: **FAILED** (`advisories FAILED, bans ok, licenses FAILED, sources ok`).

| Категория | Объект | Проблема | Рекомендация |
|---|---|---|---|
| **Vulnerability** | `time 0.3.45` (зависимость удалённого корневого пакета) | `RUSTSEC-2026-0009`: DoS через переполнение стека при парсинге RFC 2822 (CVSS 6.8). Патч в `0.3.47` | Обновить до **`time >= 0.3.47`** (`cargo update -p time`) |
| **License** | `webpki-roots v1.0.12` (`reqwest` → `hyper-rustls`) | Лицензия `CDLA-Permissive-2.0` не входит в `[licenses].allow` | Разрешить `CDLA-Permissive-2.0` в `deny.toml` (лицензия данных корневых сертификатов Mozilla) |
| **License** | `xxhash-rust v0.8.21` | Лицензия `BSL-1.0` (Boost Software License 1.0, OSI/FSF approved) не входит в `[licenses].allow` | Разрешить `BSL-1.0` в `deny.toml` |
| **Config hygiene** | `deny.toml` | 9 `unmatched-skip` (`prost`, `tonic`, `hashbrown`, `indexmap`, `itertools`, `winnow`, `constant_time_eq`, `foldhash`, `rand_chacha`), 5 `unnecessary-skip`, 4 неиспользуемых `allow` лицензии | Актуализировать списки `skip` и `allow` в `deny.toml` |

> **Статус на релиз 1.0.0:** перечисленные замечания устранены — `time` обновлён до `0.3.55`,
> лицензии `CDLA-Permissive-2.0` и `BSL-1.0` разрешены в `deny.toml`, списки `skip` актуализированы,
> а удалённый корневой пакет больше не входит в workspace.

Дополнительно `bans` зафиксировал разрешённые дубли версий: `base64` (0.22.1 / 0.23.1),
`r-efi` (5.3.0 / 7.2.0), `sha1` (0.10.7 / 0.11.0).

### `cargo audit` (`Cargo.lock`, 627 зависимостей)

Итог: **8 уязвимостей** (exit code 1) и **5 предупреждений о неподдерживаемых крейтах**.

| Crate (текущая) | ID advisory | Описание | Путь в зависимостях | Версия для обновления |
|---|---|---|---|---|
| `rustls-webpki 0.102.8` | `RUSTSEC-2026-0049` | CRL не считаются авторитетными из-за ошибки сопоставления Distribution Point | `async-nats 0.44.2` → `rouse-agent`, `rouse-control` (фича `control-nats`) | `>= 0.103.16` (через обновление `async-nats`) |
| `rustls-webpki 0.102.8` | `RUSTSEC-2026-0098` | Некорректно принимались name constraints для URI | то же | `>= 0.103.12` |
| `rustls-webpki 0.102.8` | `RUSTSEC-2026-0099` | Name constraints принимались для wildcard-сертификатов | то же | `>= 0.103.12` |
| `rustls-webpki 0.102.8` | `RUSTSEC-2026-0104` | Достижимая паника при парсинге CRL | то же | `>= 0.103.13` |
| `rustls-webpki 0.102.8` | `RUSTSEC-2026-0382` | Верификация сертификата могла принять distrusted intermediate | то же | `>= 0.103.16` |
| `ctutils 0.4.2` | `RUSTSEC-2026-0385` | Неконстантное по времени генерация маски и сравнение `u128` | `digest 0.11.3` → `apache-avro 0.23` (`rouse-codec`) и `libp2p-identity` (`rouse-p2p`) | `>= 0.4.4` |
| `curve25519-dalek 4.1.3` | `RUSTSEC-2026-0620` | Арифметическая ошибка умножения скаляра в AVX-512 бэкенде | `ed25519-dalek 2.2.0` → `nkeys 0.4.5` → `async-nats 0.44.2` | `>= 5.1.0` (мажорное обновление в цепочке `async-nats`) |
| `time 0.3.45` | `RUSTSEC-2026-0009` | DoS через переполнение стека (RFC 2822) | удалённый корневой пакет | `>= 0.3.47` (в 1.0.0: `0.3.55`) |

**Предупреждения `unmaintained` (без исправленной версии на момент прогона):**

| Crate | Advisory | Путь в зависимостях |
|---|---|---|
| `chrono 0.4.46` | `RUSTSEC-2026-0543` | `arrow-array 59`, `vrl 0.40` |
| `chrono-tz 0.10.4` | `RUSTSEC-2026-0555` | `vrl 0.40` |
| `paste 1.0.15` | `RUSTSEC-2024-0436` | Транзитивная зависимость |
| `rustls-pemfile 2.2.0` | `RUSTSEC-2025-0134` | `rouse-agent`, `rouse-edge`, `async-nats` (миграция на `rustls-pki-types` `PemObject`) |
| `unsafe-libyaml 0.2.11` | `RUSTSEC-2024-0449` | `serde_yaml 0.9.34` (`rouse-agent`, `rouse-control`, `rouse-edge`), `serde_yaml_ng` (`vrl`) |

**Замечание по расхождению инструментов:** `cargo deny check advisories` (включая прогон с
`--all-features`) сообщил только о `time 0.3.45`, тогда как `cargo audit` выявил также
`rustls-webpki`, `ctutils` и `curve25519-dalek` из опциональных фич (`control-nats`, `schemas`,
`p2p`). Для полной проверки lockfile в CI необходимо запускать оба инструмента. Версии
зависимостей и `deny.toml` в рамках этой задачи не менялись.

---

## 3. Базовые замеры производительности

### 3.1. Микробенчмарки `rouse-core` и `rouse-store`, Criterion 0.8

Команды: `--sample-size 10 --warm-up-time 0.2 --measurement-time 1 --noplot`.

| Бенчмарк | Среднее время (95% CI) | Пропускная способность |
|---|---:|---:|
| `batch_metadata/binary_encode` | 11.08 нс | — |
| `batch_metadata/binary_decode` | 34.14 нс | — |
| `batch_metadata/dedup_batch_id` | 53.56 нс | — |
| `batch_metadata/snapshot_arc_swap_load` | 11.72 нс | — |
| `buffer_4k/fresh_bytesmut` | 56.4 нс | — |
| `buffer_4k/pooled_bytesmut` | 97.6 нс | — |
| `buffer_64k/fresh_bytesmut` | 797 нс | — |
| `buffer_64k/pooled_bytesmut` | 818 нс | — |
| `wal_append_4k/dynamic_vec_append` | 718 нс | — |
| `wal_append_4k/wal_frame_serialize_only` | 302.7 нс | — |
| `wal_append_4k/wal_relaxed` (btrfs) | 694 мкс (min 153 мкс) | — |
| `wal_append_4k/wal_group_sync` (btrfs) | 954 мс* | — |

\* В `benches/wal_append.rs` записи не подтверждаются через `mark_delivered`, поэтому длинный
прогон без ротации сегмента и чистки WAL на почти заполненной btrfs показывал экстремальные
хвосты. Для SLO использовался отдельный контролируемый замер `slo_baseline` (раздел 3.3).

### 3.2. Кодирование ClickHouse (`rouse-codec`, 10 000 строк, широкая схема с `Array`)

| Бенчмарк | Среднее время | Строк/с | МиБ/с |
|---|---:|---:|---:|
| `encode_arrow_ipc` | 17.18 мкс | 582.1 M | 42 805 |
| `decode_arrow_ipc` | 76.27 мкс | 131.1 M | 9 641 |
| `encode_native` | 678.0 мкс | 14.75 M | 1 084 |
| `encode_rowbinary` (с `Array`) | 1.013 мс | 9.87 M | 744 |
| `encode_rowbinary_no_array` | 699.1 мкс | 14.30 M | 1 052 |
| `native_zstd3` | 1.791 мс | 5.58 M | 420 |
| `native_lz4` | 1.950 мс | 5.13 M | 386 |
| `rowbinary_zstd3` | 2.177 мс | 4.59 M | 346 |

Ранее зафиксированная квадратичная деградация `encode_rowbinary` на колонках `Array`
(140.7 мс на 10k строк) устранена: текущее время 1.01 мс (~10 млн строк/с).

### 3.3. WAL append + fsync, HTTP `POST /v1/batches` → ACK и восстановление WAL

Стенд `crates/rouse-agent/tests/slo_baseline.rs`: реальный `WalOutbox` (`GroupSync`,
`group_sync_delay = 1 мс`) + `IngressServers` на loopback, каталог на btrfs. Батч — Arrow IPC
(16 строк, ~250 Б).

| Сценарий (release, тихая система) | p50 | p95 | p99 | p999 / max | Throughput |
|---|---:|---:|---:|---:|---:|
| `wal_append_group_sync_4k` (n=200) | 7.01 мс | 7.84 мс | 8.11 мс | 8.98 / 8.98 мс | 140 оп/с (последовательно) |
| `http_ack_warm` (n=500, keep-alive) | 7.15 мс | 8.17 мс | 9.58 мс | 12.54 / 12.54 мс | 134 RPS |
| `http_ack_cold_total` (n=100, TCP+HTTP+POST) | 7.86 мс | 8.15 мс | 8.26 мс | 8.34 / 8.34 мс | 127 RPS |
| `http_ack_concurrent_8` (n=1000, 8 клиентов) | 7.86 мс | 8.14 мс | 9.19 мс | 9.49 / 9.49 мс | **1 041 RPS** |
| `wal_reopen` + `recover` (1800 pending) | — | — | — | `open` 2.71 мс, `recover` 686 нс | — |

Сравнение с debug-сборкой (фоновая нагрузка присутствовала):

| Сценарий (debug) | p50 | p95 | p99 | max | Throughput |
|---|---:|---:|---:|---:|---:|
| `wal_append_group_sync_4k` | 7.05 мс | 13.17 мс | 115.1 мс | 221.0 мс | — |
| `http_ack_warm` | 7.95 мс | 8.98 мс | 11.93 мс | 221.1 мс | 102 RPS |
| `http_ack_concurrent_8` | 8.07 мс | 10.81 мс | 12.04 мс | 113.3 мс | 858 RPS |
| `wal_reopen` + `recover` (1800 pending) | — | — | — | `open` 11.45 мс, `recover` 9.03 мкс | — |

Выводы:
- Базовая стоимость одного `GroupSync` ACK на данной btrfs — **~7–8 мс**: окно
  `group_sync_delay = 1 мс` + `fdatasync` активного сегмента и `dedup.log`.
- Групповой коммит (`group_commit_max_commands = 128`) даёт масштабирование до **>1 000 RPS**
  на 8 параллельных клиентах без роста p99 выше 10 мс.
- Восстановление WAL в памяти (`recover`) занимает микросекунды; основное время — открытие
  файлов и сканирование сегментов (~2.7 мс на 1 800 записей в release).

### 3.4. Транспорт Agent ↔ Edge (`transport_compare`, loopback, credits=64, pipeline=64)

| Транспорт | Payload | Overhead на кадр | Allocs/кадр | Батчей/с | МиБ/с | ACK p50 | ACK p95 | ACK p99 | HOL 4K после 4M | Handshake+ACK |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `grpc-http2` | 4 KiB | 185 Б | 110.3 | 1 340 | 5.2 | 65 мкс | 587 мкс | 44.8 мс | 135.0 мс | 18.35 мс |
| `grpc-http2` | 64 KiB | 237 Б | 126.3 | 1 267 | 79.2 | 582 мкс | 46.6 мс | 48.0 мс | 89.9 мс | 18.35 мс |
| `grpc-http2` | 1 MiB | 827 Б | 310.7 | 85 | 84.7 | 44.0 мс | 49.0 мс | 50.9 мс | 49.9 мс | 18.35 мс |
| **`tcp-meow`** | 4 KiB | 196 Б | 96.2 | 1 450 | 5.7 | 54 мкс | 331 мкс | **526 мкс** | 4.14 мс | 0.49 мс |
| **`tcp-meow`** | 64 KiB | 196 Б | 98.1 | 1 447 | 90.4 | 164 мкс | 650 мкс | **962 мкс** | 7.38 мс | 0.49 мс |
| **`tcp-meow`** | 1 MiB | 196 Б | 103.5 | 725 | **725.0** | 614 мкс | 1.06 мс | **1.11 мс** | 3.09 мс | 0.49 мс |

`tcp-meow` превосходит gRPC по пропускной способности на 1 MiB кадрах в 8.6 раза, по p99 ACK —
на 1–2 порядка, а стоимость холодного подключения ниже в 37 раз (0.49 мс против 18.35 мс).

### 3.5. ClickHouse HTTP Native / RowBinary и восстановление процесса

**Живые тесты:** `clickhouse_golden` (`ok`, 4.2 с) и `m9_e2e_bench` (`ok`, 14.0 с):
`WalOutbox` → `DeliveryLoop` → `ClickHouseHttpEgress` → ClickHouse 25.8 (100 батчей по 1 000 строк).

| Сценарий `m9_e2e_bench` | Строк/с | p50 | p95 | p99 |
|---|---:|---:|---:|---:|
| `lat_native` (Native + Zstd3, conc=1) | 54 554 | 17.07 мс | 20.07 мс | 21.21 мс |
| `lat_rb` (RowBinary + Lz4, conc=1) | 31 925 | 17.47 мс | 21.63 мс | 341.9 мс* |
| `bulk_native` (Native + Zstd3, conc=8) | 40 307 | 17.15 мс | 20.55 мс | 32.63 мс |
| `bulk_rb` (RowBinary + Lz4, conc=8) | 48 339 | 19.00 мс | 23.85 мс | 55.61 мс |

\* Единичный выброс на фоновом merge ClickHouse при последовательной отправке RowBinary.

**Сквозной процессный стенд `slo_baseline` (живой бинарь `rouse-agent` → ClickHouse 25.8,
100 батчей по 1 000 строк, `GroupSync`):**

| Метрика (release) | p50 | p95 | p99 | max |
|---|---:|---:|---:|---:|
| `agent_first_start_ready` | — | — | — | 36.4 мс |
| `e2e_http_ack` (n=100) | 7.75 мс | 8.82 мс | 78.3 мс* | 115.8 мс |
| `e2e_batch_delivery_1000rows_native_zstd3` (n=100) | 62.8 мс | 69.7 мс | 133.8 мс | 248.2 мс |
| `agent_restart_after_sigkill` (500 батчей / 500k строк backlog) | — | — | — | ready 12.5 мс, drain 8.11 мс |

В debug-сборке: `e2e_http_ack` p50 = 7.94 мс, p99 = 11.6 мс; доставка батча p50 = 63.9 мс,
p99 = 283.7 мс; restart ready = 19.7 мс, drain = 8.50 мс. Суммарный end-to-end RPS на одном
агенте с последовательной отправкой составил ~14 500–14 900 строк/с.

---

## 4. Предлагаемые стартовые SLO

Цифры рассчитаны на основе измеренных базовых значений на текущем стенде с эксплуатационным
запасом (×2–×3 на типичный серверный NVMe, сетевой RTT внутри ЦОД и фоновые компакции
ClickHouse). Для debug-сборки SLO **не применяются** — только release.

| Метрика | Стартовый SLO | Измерено (release baseline) | Условия и обоснование |
|---|---|---|---|
| **Ingress ACK p50** (`POST /v1/batches`, GroupSync) | **≤ 15 мс** | 7.2–7.9 мс | Включает `group_sync_delay` (1 мс) + `fdatasync` WAL. На btrfs p50 стабилен |
| **Ingress ACK p99** | **≤ 50 мс** (warn) / **≤ 150 мс** (page/alert) | 9.6 мс (тихий диск), до 115–220 мс при переполнении диска / параллельной сборке | При 99% заполнении диска btrfs возможны задержки >1 с — см. требование к запасу диска |
| **Ingress throughput (1 агент)** | **≥ 800 RPS** на 8 соединениях (батч 4 KiB) | 1 041 RPS (p99 9.2 мс) | Group commit до 128 команд / 4 МиБ на синхронизацию |
| **Выгрузка батча в ClickHouse p50 / p99** (1 000 строк, Native+Zstd3, прямой HTTP) | **p50 ≤ 120 мс, p99 ≤ 500 мс** | p50 62.8 мс, p99 133.8 мс (при conc=1 через бинарь); p99 21–33 мс через `DeliveryLoop` | Запас ×2 на RTT и merges CH; для RowBinary Array учитывать размер колонок |
| **Минимальная пропускная способность выгрузки** | **≥ 10 000 строк/с** на один активный маршрут (conc=1) | 14 500–14 900 строк/с (e2e), 54 500 строк/с (Native, `m9_e2e_bench`) | Измеряется при работающем `DeliveryLoop` без ретраев |
| **Recovery после SIGKILL / рестарта** | **Готовность ingress ≤ 500 мс; drain 500 батчей (500k строк) ≤ 5 с** | Ready 12.5–36.4 мс, drain 8.1 мс | Открытие WAL занимает ~3 мс на 1.8k записей; основной бюджет — на сканирование больших сегментов |
| **Транспорт `tcp-meow` (Edge, loopback/ЦОД)** | **Handshake+ACK ≤ 5 мс; p99 ACK ≤ 5 мс (4–64 KiB), ≤ 25 мс (1 MiB)** | 0.49 мс; p99 0.53–0.96 мс (1.11 мс на 1 MiB) | Без TLS; для 1 MiB учитывать HOL и MTU |
| **Запас по диску (обязательное условие SLO)** | **Свободно ≥ 20% ёмкости диска и ≥ 2 × `max_wal_bytes`** | При 99% заполнении btrfs наблюдались `fdatasync` до 3.5 с | CoW-файловой системе нужно место под метаданные и транзакции |
| **Запас по RAM** | **≤ 50% RSS для стенда нагрузки; ≥ 64 KiB–100 KiB на активное Meow-соединение в debug и ≥ 32 KiB в release (оценка)** | 10k Meow в debug: +390 MiB (~39 KiB/соед.), арены glibc удерживают пиковый RSS | Для 10k соединений в release закладывать ≥ 1 ГиБ на процесс Edge + буферы in-flight (256 МиБ на пул) |
| **Запас по CPU** | **Средняя загрузка процесса ≤ 50% одного ядра на 1 000 RPS ingress (4 KiB)** | 1 041 RPS на 8 клиентах при общей загрузке машины < 1.5 ядер | При приближении к 80% одного ядра p99 ACK начинает расти из-за планирования actor-потока WAL |

### Приоритетные следующие шаги

1. Замечания аудита из раздела 2 устранены до релиза 1.0.0 (`time 0.3.55`, `rustls-webpki 0.103.17`,
   `ctutils 0.4.4`, лицензии в `deny.toml`); перед публикацией прогоняется `./scripts/verify.sh`
   с `cargo deny` и `cargo audit`.
2. Добавить в релизный чек-лист (`docs/release.md`) команду `cargo audit` вместе с `cargo deny`.
3. Настроить алерт на заполнение диска агента (>80%) — на btrfs это напрямую влияет на p99 ACK.

---

## 5. Команды воспроизведения

```sh
. /www/rouse/.cache/env.sh && export CARGO_INCREMENTAL=0

# Supply-chain аудит
cargo deny check advisories bans licenses sources
cargo audit

# Микробенчмарки
cargo bench -p rouse-core --bench core_baseline -- --sample-size 10 --warm-up-time 0.2 --measurement-time 1 --noplot
cargo bench -p rouse-store --bench buffer_pool --bench wal_append -- --sample-size 10 --warm-up-time 0.2 --measurement-time 1 --noplot
cargo bench -p rouse-codec --features clickhouse --bench clickhouse_encode -- --sample-size 10 --warm-up-time 0.2 --measurement-time 1 --noplot
cargo bench -p rouse-edge --bench transport_compare -- --sample-size 10 --warm-up-time 0.2 --measurement-time 1 --noplot

# Живые тесты ClickHouse 25.8 и SLO-стенд (создают и удаляют свой контейнер)
cargo test -p rouse-agent --release --test clickhouse_golden --features clickhouse
cargo test -p rouse-agent --release --test m9_e2e_bench --features clickhouse -- --ignored --nocapture
cargo test -p rouse-agent --release --test slo_baseline --features clickhouse -- --nocapture
cargo test -p rouse-agent --release --test slo_baseline --features clickhouse -- --ignored --nocapture
```

После прогонов контейнеры удалены (`docker ps -a` пуст), выполнен `docker volume prune -f`.
