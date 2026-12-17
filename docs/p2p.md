# P2P offload бандлов конфигурации (Rouse 2.0)

P2P offload снижает пиковый трафик Control plane при одновременной раскатке большого
бандла на регион. Функциональность опциональна и включается Cargo-фичей `p2p` в крейтах
`rouse-agent` и `rouse-control`. Транспорт реализован на `libp2p 0.57.1` (TCP + TLS + Yamux,
gossipsub, request-response, identify) и полностью скрыт за публичным API крейта `rouse-p2p`.

## Модель доверия и инварианты

1. **Доверенный manifest поступает только через Control plane** (HTTPS long-poll или NATS).
   P2P-объявление в gossipsub содержит лишь пару `(generation, bundle_hash)` и никогда не
   вызывает скачивание или активацию само по себе.
2. **Content-addressed целостность:** каждый чанк проверяется по вложенному `chunk_blake3`,
   а собранный canonical-бандл — по `BLAKE3(bundle) == manifest.bundle_hash`. Проверка
   выполняется дважды: в `rouse-p2p` и повторно через `verify_bundle_bytes` в агенте.
3. **Обязательный HTTPS fallback:** любой сбой P2P (нет пиров, таймаут, превышение лимита
   размера, повреждение чанка или итогового хеша, отключение регионального bootstrap-пира)
   переводит `P2pBundleFetcher` на доверенный `BundleFetcher` (`HttpBundleFetcher` /
   `NatsControlPlane`). Активный и known-good снапшоты при сбое P2P не изменяются.
4. **Startup-only конфигурация:** секция `[p2p]` задаётся только при старте процесса.
   Изменение `[p2p]` при reload отклоняется (`StartupOnlyChanged { field: "p2p" }`), а
   наличие секции в бинаре без фичи `p2p` приводит к явной ошибке `ConfigError::P2pFeatureDisabled`.

## Архитектура

```text
rouse-core (BundleHash, Generation)
    └── rouse-proto::p2p (BundleAnnouncement, ChunkRequest, ChunkResponse)
            └── rouse-p2p (P2pNode, P2pHandle, BundleSource)
                    ├── rouse-agent (feature p2p): P2pBundleFetcher, DiskBundleCache
                    └── rouse-control (feature p2p): spawn_rollout_announcer, BundleStore
```

- **Agent** раздаёт immutable-бандлы из локального `DiskBundleCache` и скачивает новые
  бандлы по запросу `ConfigManager` через `P2pBundleFetcher`.
- **Control** наблюдает за изменениями rollout (`RolloutHandle::subscribe_changes`) и
  периодически сверяет активные манифесты cohorts, публикуя объявления и отдавая байты
  из `BundleStore`.
- Дисковые чтения выполняются в `tokio::task::spawn_blocking`, чтобы не блокировать цикл Swarm.
- **Диапазонное чтение без амплификации:** `BundleSource::read_chunk(hash, offset, length)`
  читает только запрошенный диапазон. `DiskBundleCache` и `BundleStore` используют
  `VerifiedBlobCache` (бюджет 32 MiB в памяти, до 8 записей LRU): файл читается и проверяется
  по BLAKE3 один раз при первом открытии, а перед каждой выдачей сверяется `FileStamp`
  (размер, mtime, на Unix — `dev`/`ino`). При изменении файла на диске запись инвалидируется
  и файл верифицируется заново. Бандлы больше 32 MiB не удерживаются в памяти: кэш удерживает
  открытый дескриптор уже проверенного inode (не более 2 одновременно) и читает диапазоны
  через `pread`. Так раздача 64 MiB бандла по 4 KiB не приводит к 16 384 полным чтениям диска.

## Проводной протокол

### Gossipsub

- Топик: `rouse/bundle/v1/{distribution_group}/{region}` — изоляция по группе распространения и региону.
- `ValidationMode::Strict`, `MessageAuthenticity::Signed`.
- Полезная нагрузка: `BundleAnnouncement { generation: uint64, bundle_hash: bytes(32) }`.
  Сериализованное объявление ограничено **128 байтами** (`MAX_ANNOUNCEMENT_BYTES`), а кадр
  gossipsub RPC (включая подпись, PeerId и имя топика) — 1024 байтами.
- Message ID детерминирован и не зависит от отправителя:
  `BLAKE3("rouse-p2p-announcement-v1" || "/rouse/bundle/1" || len_le(topic) || topic || generation_le || bundle_hash)`.
  Повторная публикация уже известного сообщения (`PublishError::Duplicate`) считается успешной.

### Request-response `/rouse/bundle/1`

- `ChunkRequest { bundle_hash: bytes(32), offset: uint64, length: uint32 }` — кадр до 128 байт.
- `ChunkResponse { offset: uint64, data: bytes, chunk_blake3: bytes(32), total_bytes: uint64, eof: bool }` —
  кадр до `chunk_bytes + 256` байт.
- Кадрирование: 4-байтный little-endian префикс длины + protobuf.

## Защита от злоупотреблений и лимиты

- **Размеры:** `chunk_bytes` в диапазоне 4 KiB..=4 MiB (по умолчанию 256 KiB). Итоговый размер
  бандла ограничен `min(max_bytes, max_staging_bytes, 64 MiB)` и числом чанков ≤ 65 536.
  Превышение `total_bytes` или изменение размера посреди скачивания — фатальная ошибка сессии,
  приводящая к немедленному fallback без выделения буфера.
- **Проверка чанков:** checked-арифметика смещений, выравнивание `offset % chunk_bytes == 0`,
  запрет коротких нефинальных чанков, строгий `eof == (offset + len == total_bytes)`.
- **Параллелизм:** `max_inflight_chunks` (по умолчанию 8) на сессию, `max_inflight_per_peer`
  (по умолчанию 2) на пира и `max_inbound_concurrent` (32) на чтения с диска. Окно inflight
  освобождается и при успехе, и при ошибке/таймауте запроса.
- **Failure score:** после `peer_failure_threshold` (по умолчанию 3) ошибок пир временно
  исключается на `peer_cooldown` (по умолчанию 30 с). Если доступных пиров не осталось,
  fetch завершается ошибкой сразу, не дожидаясь общего `fetch_timeout`.
  Пиры, закрывшие подпоток без ответа (пустой источник / NotFound), считаются мягкими
  промахами: исключаются только из текущей сессии и не расходуют жёсткий бюджет ошибок,
  поэтому пустые соседи при холодном старте не мешают скачиванию с здорового Control.
- **Ограничение churn пиров:** не более 64 одновременных подключённых пиров и 512 записей
  в `PeerTracker`. При закрытии одного из нескольких соединений пир остаётся доступным,
  а счётчики активных запросов не сбрасываются до завершения самих запросов. Отключённые
  записи без in-flight запросов вытесняются по TTL (120 с) и по LRU при переполнении;
  подключённые пиры и пиры с активными запросами не вытесняются никогда.
- **Память:** до 16 последних объявлений на пира, до 256 записей дедупликации анонсов Control
  и строго ограниченный `VerifiedBlobCache` (32 MiB + до 2 открытых oversized-файлов).

## Конфигурация

### Rouse Agent (`agent.toml` / `agent.yaml`)

Требуется сборка с фичами `control-http` (или `control-nats`) и `p2p`.

```toml
[p2p]
listen = "127.0.0.1:13391"
bootstrap_peers = ["/ip4/10.0.0.12/tcp/13392/p2p/12D3KooW..."]
distribution_group = "fleet"
region = "eu-1"
chunk_bytes = 262144
max_inflight_chunks = 8
max_inflight_per_peer = 2
fetch_timeout_ms = 3000
request_timeout_ms = 1500
max_staging_bytes = 67108864
peer_failure_threshold = 3
peer_cooldown_ms = 30000
# identity_seed_hex = "<64 hex chars>"
```

### Rouse Control (`control.toml`)

Требуется сборка с фичей `p2p`.

```toml
[p2p]
listen = "0.0.0.0:13392"
bootstrap_peers = []
distribution_group = "fleet"
region = "eu-1"
chunk_bytes = 262144
announce_interval_ms = 5000
```

Полные закомментированные примеры находятся в `crates/rouse-agent/examples/agent.toml`,
`agent.yaml` и `crates/rouse-control/examples/control.toml`.

## Тестирование

- `crates/rouse-p2p/tests/m14_p2p.rs`: передача многочанкового бандла (> `max_inflight_chunks`)
  между реальными Swarm-узлами, отсутствие fetch по одному объявлению, отклонение повреждённого
  бандла по итоговому BLAKE3, таймаут медленного пира, отказ при `total_bytes > max_bytes`,
  отсутствие кратной амплификации чтений с диска сидера (`VerifiedBlobCache`).
- `crates/rouse-agent/tests/m14_p2p_offload.rs`: замер трафика origin (0 байт при здоровых пирах
  против `N × bundle_size` в режиме origin-only), раздача из `DiskBundleCache` с проверкой
  объёма дисковых чтений, изоляция топиков по региону, fallback на HTTPS при повреждении
  данных, медленном пире и потере bootstrap-пира.
- Юнит-тесты `peer.rs` (churn тысяч уникальных `PeerId`, TTL/LRU-вытеснение с защитой
  активных запросов, множественные соединения и реконнект) и `cache.rs` (однократное
  чтение бандла на 16 чанков, обнаружение подмены файла, oversized-бандл без удержания в памяти).
