//! Интеграционные и fault-тесты M8 для `WalOutbox`: конкурентная нагрузка, границы ротации
//! и retention, backpressure с гистерезисом и рестарт с уменьшенным лимитом.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use rouse_core::{
    BatchId, BatchMetadata, BundleHash, Compression, Generation, PayloadFormat, RouteTarget,
    SchemaId,
};
use rouse_store::{
    DlqReason, Durability, NewOutboxEntry, Outbox, OutboxCursor, OutboxError, ReadLimits,
    WalConfig, WalOutbox,
};
use tempfile::TempDir;

fn make_payload(seed: u64, size: usize) -> Bytes {
    let mut out = Vec::with_capacity(size);
    let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15).wrapping_add(1);
    for idx in 0..size {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        out.push((state as u8) ^ (idx as u8));
    }
    Bytes::from(out)
}

fn make_entry(
    batch_id: BatchId,
    seed: u64,
    size: usize,
    durability: Durability,
) -> (NewOutboxEntry, Bytes) {
    let payload = make_payload(seed, size);
    let entry = NewOutboxEntry {
        metadata: BatchMetadata {
            batch_id,
            bundle_hash: BundleHash::compute(b"m8-fault-bundle"),
            schema_id: SchemaId(42),
            schema_generation: Generation(2),
            route_generation: Generation(3),
            stream: "db.events".to_owned(),
            target: RouteTarget::Shard((seed % 4) as u32),
            format: PayloadFormat::RawBytes,
            compression: Compression::None,
            row_count: (size / 16) as u64,
            uncompressed_bytes: size as u64,
            created_at_unix_ms: 1_800_000_000_000 + seed,
            pinned_route: None,
        },
        payload: payload.clone(),
        durability,
        table_quota: rouse_store::TableQuota::default(),
        #[cfg(feature = "otel")]
        trace_context: None,
        columns: Vec::new(),
        body_kind: rouse_store::BodyKind::default(),
    };
    (entry, payload)
}

fn count_segments(dir: &std::path::Path) -> usize {
    std::fs::read_dir(dir)
        .unwrap()
        .filter_map(Result::ok)
        .filter(|e| {
            let name = e.file_name();
            let name = name.to_string_lossy();
            name.starts_with("wal-") && name.ends_with(".seg")
        })
        .count()
}

fn current_rss_bytes() -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            let kb: u64 = rest
                .split_whitespace()
                .next()
                .and_then(|v| v.parse().ok())
                .unwrap_or(0);
            return kb * 1024;
        }
    }
    0
}

/// Конкурентная запись (8 задач), out-of-order `mark_delivered`/`mark_dlq` (4 воркера),
/// параллельные `read` (3 задачи) и мониторинг непрерывности `contiguous_sequence`.
/// Маленький `max_segment_bytes` (64 KiB) и лимит WAL (256 KiB) заставляют одновременно
/// срабатывать backpressure, ротацию сегментов и retention.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_mixed_workload_preserves_contiguous_prefix_rotation_and_retention() {
    let dir = TempDir::new().unwrap();
    let total_batches: u64 = 480;
    let wal = WalOutbox::open(WalConfig {
        dir: dir.path().to_owned(),
        max_wal_bytes: 256 << 10,
        max_pending_batches: 512,
        max_segment_bytes: 64 << 10,
        max_frame_bytes: 64 << 10,
        high_watermark_pct: 85,
        low_watermark_pct: 50,
        group_sync_delay: Duration::from_micros(300),
        group_commit_max_commands: 32,
        ..WalConfig::default()
    })
    .await
    .unwrap();

    let expected: Arc<Mutex<BTreeMap<u64, (BatchId, Bytes)>>> =
        Arc::new(Mutex::new(BTreeMap::new()));
    let completed: Arc<Mutex<BTreeSet<u64>>> = Arc::new(Mutex::new(BTreeSet::new()));
    // Намерения завершить seq фиксируются ДО отправки команды в actor: actor не может
    // продвинуть contiguous_sequence за seq, пока команда не обработана.
    let issued_completions: Arc<Mutex<BTreeSet<u64>>> = Arc::new(Mutex::new(BTreeSet::new()));
    let dlq_expected: Arc<Mutex<BTreeMap<u64, (BatchId, Bytes)>>> =
        Arc::new(Mutex::new(BTreeMap::new()));
    let stop = Arc::new(AtomicBool::new(false));
    let appended = Arc::new(AtomicU64::new(0));

    // Монитор: contiguous_sequence никогда не перепрыгивает незавершённый батч.
    let monitor = {
        let wal = wal.clone();
        let issued = Arc::clone(&issued_completions);
        let stop = Arc::clone(&stop);
        tokio::spawn(async move {
            let mut checks = 0u64;
            while !stop.load(Ordering::Acquire) {
                let cp = wal.checkpoint().await.unwrap();
                assert!(cp.contiguous_sequence <= cp.last_sequence);
                {
                    let sent = issued.lock().unwrap();
                    for seq in 1..=cp.contiguous_sequence {
                        assert!(
                            sent.contains(&seq),
                            "contiguous_sequence={} перепрыгнул необработанный seq={}",
                            cp.contiguous_sequence,
                            seq
                        );
                    }
                }
                checks += 1;
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            assert!(
                checks > 10,
                "монитор должен был сделать проверки под нагрузкой"
            );
        })
    };

    // Писатели: при StorageFull повторяют тот же BatchId (retryable backpressure).
    let mut producers = Vec::new();
    for task_id in 0..8u64 {
        let wal = wal.clone();
        let expected = Arc::clone(&expected);
        let appended = Arc::clone(&appended);
        producers.push(tokio::spawn(async move {
            for i in 0..60u64 {
                let seed = task_id * 1000 + i;
                let size = (seed as usize * 997 % 6144) + 512;
                let batch_id = BatchId::new();
                let (entry, payload) = make_entry(batch_id, seed, size, Durability::GroupSync);
                let deadline = Instant::now() + Duration::from_secs(30);
                let ack = loop {
                    match wal.append(entry.clone()).await {
                        Ok(ack) => break ack,
                        Err(OutboxError::StorageFull { .. }) => {
                            assert!(Instant::now() < deadline, "backpressure не освободился");
                            tokio::time::sleep(Duration::from_millis(2)).await;
                        }
                        Err(err) => panic!("неожиданная ошибка append: {err}"),
                    }
                };
                assert_eq!(ack.batch_id, batch_id);
                let mut map = expected.lock().unwrap();
                map.insert(ack.sequence, (batch_id, payload));
                assert_eq!(
                    map.len() as u64,
                    appended.fetch_add(1, Ordering::AcqRel) + 1
                );
            }
        }));
    }
    // Читатели: `read` не возвращает записи, уже завершённые до начала чтения,
    // и возвращает строго возрастающие sequence с побайтово верным payload.
    let mut readers = Vec::new();
    for _ in 0..3 {
        let wal = wal.clone();
        let expected = Arc::clone(&expected);
        let completed = Arc::clone(&completed);
        let stop = Arc::clone(&stop);
        readers.push(tokio::spawn(async move {
            let mut reads = 0u64;
            while !stop.load(Ordering::Acquire) {
                let done_before: HashSet<u64> = completed.lock().unwrap().iter().copied().collect();
                let entries = wal
                    .read(
                        OutboxCursor::default(),
                        ReadLimits {
                            max_entries: 32,
                            max_bytes: 32 << 10,
                        },
                    )
                    .await
                    .unwrap();
                let mut prev = 0u64;
                for entry in entries {
                    assert!(
                        entry.sequence > prev,
                        "read вернул неупорядоченные sequence"
                    );
                    prev = entry.sequence;
                    assert!(
                        !done_before.contains(&entry.sequence),
                        "read вернул запись {}, завершённую до чтения",
                        entry.sequence
                    );
                    let map = expected.lock().unwrap();
                    // Батч может стать видимым в read() между ACK append() и вставкой в map.
                    if let Some((batch_id, payload)) = map.get(&entry.sequence) {
                        assert_eq!(&entry.metadata.batch_id, batch_id);
                        assert_eq!(&entry.payload, payload, "payload не совпал побайтово");
                    }
                }
                reads += 1;
                tokio::task::yield_now().await;
            }
            assert!(reads > 0);
        }));
    }

    // Подтверждения в случайном порядке (50% — самый новый, чтобы создавать длинные gap'ы).
    let mut completers = Vec::new();
    for worker_id in 0..4u64 {
        let wal = wal.clone();
        let expected = Arc::clone(&expected);
        let completed = Arc::clone(&completed);
        let issued = Arc::clone(&issued_completions);
        let dlq_expected = Arc::clone(&dlq_expected);
        completers.push(tokio::spawn(async move {
            let mut rng_state = 0x1234_5678_9abc_def0u64 ^ (worker_id + 1);
            let mut done_count = 0u64;
            loop {
                let candidate = {
                    let map = expected.lock().unwrap();
                    let done = completed.lock().unwrap();
                    let pending: Vec<u64> = map
                        .keys()
                        .filter(|seq| !done.contains(seq))
                        .copied()
                        .collect();
                    if pending.is_empty() {
                        if done.len() as u64 == total_batches {
                            break;
                        }
                        None
                    } else {
                        rng_state ^= rng_state << 13;
                        rng_state ^= rng_state >> 7;
                        rng_state ^= rng_state << 17;
                        let pick = if rng_state.is_multiple_of(2) {
                            *pending.last().unwrap()
                        } else {
                            pending[(rng_state as usize) % pending.len()]
                        };
                        Some(pick)
                    }
                };
                let Some(seq) = candidate else {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                    continue;
                };
                let (batch_id, payload) = {
                    let map = expected.lock().unwrap();
                    map.get(&seq).unwrap().clone()
                };
                issued.lock().unwrap().insert(seq);
                let is_dlq = seq % 4 == 0;
                if is_dlq {
                    wal.mark_dlq(
                        batch_id,
                        DlqReason::clickhouse_permanent(Some(400), Some(60), "bad row".into()),
                    )
                    .await
                    .unwrap();
                    dlq_expected
                        .lock()
                        .unwrap()
                        .insert(seq, (batch_id, payload));
                } else {
                    wal.mark_delivered(batch_id).await.unwrap();
                }
                let inserted = completed.lock().unwrap().insert(seq);
                if inserted {
                    done_count += 1;
                }
                if done_count.is_multiple_of(16) {
                    tokio::task::yield_now().await;
                }
            }
        }));
    }
    for handle in completers {
        handle.await.unwrap();
    }
    for handle in producers {
        handle.await.unwrap();
    }
    assert_eq!(appended.load(Ordering::Acquire), total_batches);
    stop.store(true, Ordering::Release);
    for handle in readers {
        handle.await.unwrap();
    }
    monitor.await.unwrap();

    let cp = wal.checkpoint().await.unwrap();
    {
        let done_final = completed.lock().unwrap();
        let issued_final = issued_completions.lock().unwrap();
        assert_eq!(&*done_final, &*issued_final);
        assert_eq!(done_final.len() as u64, total_batches);
    }
    assert_eq!(cp.last_sequence, total_batches);
    assert_eq!(cp.contiguous_sequence, total_batches);
    assert_eq!(cp.pending_count, 0);
    assert_eq!(cp.pending_bytes, 0);
    assert_eq!(wal.used_bytes(), 0);
    let dlq_entries = wal.dlq_entries().await.unwrap();
    {
        let dlq_map = dlq_expected.lock().unwrap();
        assert_eq!(cp.dlq_count, dlq_map.len() as u64);
        assert!(cp.dlq_count > 50);
        assert_eq!(dlq_entries.len(), dlq_map.len());
        for dlq in &dlq_entries {
            let (batch_id, payload) = dlq_map.get(&dlq.entry.sequence).unwrap();
            assert_eq!(&dlq.entry.metadata.batch_id, batch_id);
            assert_eq!(&dlq.entry.payload, payload);
        }
    }

    let after = wal
        .read(OutboxCursor::default(), ReadLimits::default())
        .await
        .unwrap();
    assert!(after.is_empty(), "после доставки всех записей read пуст");

    // Ротация действительно происходила, а retention удалил все старые сегменты.
    assert_eq!(
        count_segments(dir.path()),
        1,
        "после полного contiguous prefix должен остаться только активный сегмент"
    );

    // Рестарт на том же каталоге: состояние чекпоинта и DLQ сохраняется.
    wal.shutdown().await.unwrap();
    drop(wal);
    let reopened = WalOutbox::open(WalConfig {
        dir: dir.path().to_owned(),
        max_wal_bytes: 256 << 10,
        max_pending_batches: 512,
        max_segment_bytes: 64 << 10,
        max_frame_bytes: 64 << 10,
        ..WalConfig::default()
    })
    .await
    .unwrap();
    let recovered = reopened.recover().await.unwrap();
    assert_eq!(recovered.checkpoint.contiguous_sequence, total_batches);
    assert_eq!(recovered.checkpoint.pending_count, 0);
    assert_eq!(recovered.checkpoint.pending_bytes, 0);
    assert_eq!(recovered.checkpoint.dlq_count, dlq_entries.len() as u64);
    assert_eq!(reopened.used_bytes(), 0);
    assert_eq!(
        reopened.dlq_entries().await.unwrap().len(),
        dlq_entries.len()
    );
    reopened.shutdown().await.unwrap();
}

/// Компактификация `dedup.log` под конкурентной записью (>5120 записей) не блокирует WAL,
/// ограничивает размер журнала на диске и сохраняет дедупликацию внутри окна после рестарта.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dedup_compaction_under_concurrent_appends_and_restart() {
    let dir = TempDir::new().unwrap();
    let total = 5_400u64;
    let wal = WalOutbox::open(WalConfig {
        dir: dir.path().to_owned(),
        max_wal_bytes: 32 << 20,
        max_pending_batches: 10_000,
        max_segment_bytes: 256 << 10,
        max_frame_bytes: 64 << 10,
        dedup_window_entries: 4096,
        group_sync_delay: Duration::from_micros(200),
        ..WalConfig::default()
    })
    .await
    .unwrap();

    let first_id = BatchId::new();
    let recent_ids = Arc::new(Mutex::new(Vec::new()));
    let mut seed_base = 0u64;
    // Волны по <=2000 батчей (< окна 4096): compaction срабатывает на 5121-й записи,
    // а все недоставленные батчи гарантированно остаются внутри окна дедупликации.
    for wave_size in [2000u64, 2000, 1400] {
        let mut handles = Vec::new();
        for worker in 0..4u64 {
            let wal = wal.clone();
            let recent_ids = Arc::clone(&recent_ids);
            let base = seed_base + worker * (wave_size / 4);
            handles.push(tokio::spawn(async move {
                let mut ids = Vec::new();
                for i in 0..(wave_size / 4) {
                    let seed = base + i + 1;
                    let id = if seed == 1 { first_id } else { BatchId::new() };
                    let durability = if i % 16 == 0 {
                        Durability::GroupSync
                    } else {
                        Durability::Relaxed
                    };
                    let (entry, _) = make_entry(id, seed, 96, durability);
                    let ack = wal.append(entry).await.unwrap();
                    if ack.sequence >= total - 16 {
                        recent_ids.lock().unwrap().push((id, ack.sequence));
                    }
                    ids.push(id);
                }
                for id in ids {
                    wal.mark_delivered(id).await.unwrap();
                }
            }));
        }
        for handle in handles {
            handle.await.unwrap();
        }
        seed_base += wave_size;
    }
    wal.flush().await.unwrap();
    let cp = wal.checkpoint().await.unwrap();
    assert_eq!(cp.last_sequence, total);
    assert_eq!(cp.contiguous_sequence, total);
    assert_eq!(cp.pending_count, 0);
    assert_eq!(wal.used_bytes(), 0);
    // Компактификация сработала при >5120 записях и оставила файл ограниченным окном.
    let dedup_len = std::fs::metadata(dir.path().join("dedup.log"))
        .unwrap()
        .len();
    assert!(
        dedup_len <= 4 + (4096 + 1024 + 64) * 28 && dedup_len < 4 + total * 28,
        "dedup.log не был ограничен компактификацией: {dedup_len} байт"
    );
    wal.shutdown().await.unwrap();
    drop(wal);

    let reopened = WalOutbox::open(WalConfig {
        dir: dir.path().to_owned(),
        max_wal_bytes: 32 << 20,
        max_pending_batches: 10_000,
        max_segment_bytes: 256 << 10,
        max_frame_bytes: 64 << 10,
        dedup_window_entries: 4096,
        ..WalConfig::default()
    })
    .await
    .unwrap();
    let (dup_entry, _) = make_entry(
        recent_ids.lock().unwrap()[0].0,
        9999,
        96,
        Durability::GroupSync,
    );
    assert!(matches!(
        reopened.append(dup_entry).await,
        Err(OutboxError::DuplicateBatch(_))
    ));
    // Самый старый ID вытеснен из окна 4096 — после компактификации и рестарта он снова принимается.
    let (evicted_entry, _) = make_entry(first_id, 1, 96, Durability::GroupSync);
    let ack = reopened.append(evicted_entry).await.unwrap();
    assert_eq!(ack.sequence, total + 1);
    reopened.mark_delivered(first_id).await.unwrap();
    assert_eq!(reopened.used_bytes(), 0);
    reopened.shutdown().await.unwrap();
}

/// Заполнение WAL до лимита `max_wal_bytes` и `max_pending_batches` даёт retryable `StorageFull`
/// без роста RSS при массовых отказах; освобождение до low watermark снимает гистерезис.
#[tokio::test]
async fn backpressure_byte_batch_limits_memory_and_hysteresis() {
    let dir = TempDir::new().unwrap();
    let wal = WalOutbox::open(WalConfig {
        dir: dir.path().to_owned(),
        max_wal_bytes: 64 << 10,
        max_pending_batches: 16,
        max_segment_bytes: 1 << 20,
        max_frame_bytes: 16 << 10,
        high_watermark_pct: 75,
        low_watermark_pct: 40,
        ..WalConfig::default()
    })
    .await
    .unwrap();

    let mut ids = Vec::new();
    let mut frame_bytes = 0u64;
    let high = 64u64 * 1024 * 75 / 100;
    let low = 64u64 * 1024 * 40 / 100;
    // Заполняем WAL до срабатывания high watermark (75% от 64 KiB).
    for i in 0..20u64 {
        let id = BatchId::new();
        let (entry, _) = make_entry(id, i, 4096, Durability::GroupSync);
        match wal.append(entry).await {
            Ok(ack) => {
                frame_bytes = ack.frame_bytes;
                ids.push(id);
            }
            Err(OutboxError::StorageFull { .. }) => break,
            Err(err) => panic!("неожиданная ошибка заполнения WAL: {err}"),
        }
    }
    assert!(ids.len() >= 8, "не удалось заполнить WAL до watermark");
    let used_before = wal.used_bytes();
    assert!(used_before <= high && used_before + frame_bytes > high);
    let rss_before = current_rss_bytes();

    // Повторные отказы с крупными payload не приводят к росту удерживаемых байт и RSS.
    for i in 0..200u64 {
        let id = BatchId::new();
        let (entry, _) = make_entry(id, i + 10_000, 12 << 10, Durability::GroupSync);
        assert!(matches!(
            wal.append(entry).await,
            Err(OutboxError::StorageFull { .. })
        ));
    }
    let rss_after = current_rss_bytes();
    assert_eq!(wal.used_bytes(), used_before, "отказы не меняют used_bytes");
    assert!(
        rss_after.saturating_sub(rss_before) < 2 << 20,
        "RSS вырос более чем на 2 MiB при 200 отказах: {rss_before} -> {rss_after}"
    );

    // Дубликат уже записанного батча при полном WAL возвращает DuplicateBatch, а не StorageFull.
    let (dup_entry, _) = make_entry(ids[0], 0, 4096, Durability::GroupSync);
    assert!(matches!(
        wal.append(dup_entry).await,
        Err(OutboxError::DuplicateBatch(id)) if id == ids[0]
    ));

    // Пока used_bytes выше low watermark (40%), гистерезис отклоняет новые записи.
    let mut released = 0usize;
    while wal.used_bytes() > low {
        wal.mark_delivered(ids[released]).await.unwrap();
        released += 1;
        let (blocked_entry, _) = make_entry(
            BatchId::new(),
            20_000 + released as u64,
            4096,
            Durability::GroupSync,
        );
        if wal.used_bytes() > low {
            assert!(matches!(
                wal.append(blocked_entry).await,
                Err(OutboxError::StorageFull { .. })
            ));
        }
    }
    // Ниже low watermark приём восстанавливается (гистерезис снят).
    let (ok_entry, _) = make_entry(BatchId::new(), 21, 4096, Durability::GroupSync);
    let ok_ack = wal.append(ok_entry).await.unwrap();
    wal.mark_delivered(ok_ack.batch_id).await.unwrap();

    // Лимит по числу батчей (max_pending_batches = 2 на свежем каталоге).
    let batch_dir = TempDir::new().unwrap();
    let batch_wal = WalOutbox::open(WalConfig {
        dir: batch_dir.path().to_owned(),
        max_wal_bytes: 1 << 20,
        max_pending_batches: 2,
        max_frame_bytes: 64 << 10,
        high_watermark_pct: 100,
        low_watermark_pct: 50,
        ..WalConfig::default()
    })
    .await
    .unwrap();
    let b1 = BatchId::new();
    let b2 = BatchId::new();
    let (e1, _) = make_entry(b1, 1, 128, Durability::GroupSync);
    let (e2, _) = make_entry(b2, 2, 128, Durability::GroupSync);
    batch_wal.append(e1).await.unwrap();
    batch_wal.append(e2).await.unwrap();
    let (e3, _) = make_entry(BatchId::new(), 3, 128, Durability::GroupSync);
    assert!(matches!(
        batch_wal.append(e3.clone()).await,
        Err(OutboxError::StorageFull { .. })
    ));
    let bytes_before_release = batch_wal.used_bytes();
    batch_wal.mark_delivered(b1).await.unwrap();
    assert!(batch_wal.used_bytes() < bytes_before_release);
    batch_wal.append(e3).await.unwrap();

    for id in ids.iter().skip(released) {
        wal.mark_delivered(*id).await.unwrap();
    }
    assert_eq!(wal.used_bytes(), 0);
    let cp = wal.checkpoint().await.unwrap();
    assert_eq!(cp.pending_count, 0);
    assert_eq!(cp.pending_bytes, 0);

    batch_wal.shutdown().await.unwrap();
    wal.shutdown().await.unwrap();
}

/// Рестарт с лимитом меньше сохранённого объёма: весь объём учитывается как долг,
/// новые записи отклоняются, out-of-order доставка восстановленных гасит долг до нуля,
/// после чего приём новых батчей полностью восстанавливается.
#[tokio::test]
async fn restart_with_reduced_limit_blocks_until_debt_cleared() {
    let dir = TempDir::new().unwrap();
    let mut ids = Vec::new();
    let mut payloads = Vec::new();
    let wal = WalOutbox::open(WalConfig {
        dir: dir.path().to_owned(),
        max_wal_bytes: 32 << 10,
        max_pending_batches: 16,
        max_frame_bytes: 4 << 10,
        max_segment_bytes: 1 << 20,
        high_watermark_pct: 100,
        low_watermark_pct: 50,
        ..WalConfig::default()
    })
    .await
    .unwrap();
    for i in 0..8u64 {
        let id = BatchId::new();
        let (entry, payload) = make_entry(id, i, 2048, Durability::GroupSync);
        wal.append(entry).await.unwrap();
        ids.push(id);
        payloads.push(payload);
    }
    let original_bytes = wal.used_bytes();
    assert!(original_bytes > 8 << 10);
    wal.shutdown().await.unwrap();
    drop(wal);

    let reduced = WalOutbox::open(WalConfig {
        dir: dir.path().to_owned(),
        max_wal_bytes: 8 << 10,
        max_pending_batches: 4,
        max_frame_bytes: 4 << 10,
        max_segment_bytes: 1 << 20,
        high_watermark_pct: 100,
        low_watermark_pct: 50,
        ..WalConfig::default()
    })
    .await
    .unwrap();
    assert_eq!(
        reduced.used_bytes(),
        original_bytes,
        "долг восстановлен полностью"
    );
    let cp = reduced.checkpoint().await.unwrap();
    assert_eq!(cp.pending_count, 8);
    assert_eq!(cp.pending_bytes, original_bytes);

    let (new_entry, _) = make_entry(BatchId::new(), 100, 1024, Durability::GroupSync);
    assert!(matches!(
        reduced.append(new_entry).await,
        Err(OutboxError::StorageFull { .. })
    ));
    let (dup_entry, _) = make_entry(ids[2], 2, 2048, Durability::GroupSync);
    assert!(matches!(
        reduced.append(dup_entry).await,
        Err(OutboxError::DuplicateBatch(id)) if id == ids[2]
    ));

    let visible = reduced
        .read(OutboxCursor::default(), ReadLimits::default())
        .await
        .unwrap();
    assert_eq!(visible.len(), 8);
    for (idx, entry) in visible.iter().enumerate() {
        assert_eq!(entry.metadata.batch_id, ids[idx]);
        assert_eq!(entry.payload, payloads[idx]);
    }

    // Первые две доставки ещё не погашают долг ниже лимита 8 KiB — новые записи отклоняются.
    let mut prev_bytes = original_bytes;
    for idx in [0usize, 1] {
        reduced.mark_delivered(ids[idx]).await.unwrap();
        let now = reduced.used_bytes();
        assert!(now < prev_bytes);
        assert!(now > 8 << 10);
        assert!(matches!(
            reduced.append(new_entry_for_retry()).await,
            Err(OutboxError::StorageFull { .. })
        ));
        prev_bytes = now;
    }

    // Out-of-order: доставляем 3..=6, затем 8 (gap на 7 удерживает кадр 8 до закрытия gap).
    for idx in [2usize, 3, 4, 5, 7] {
        reduced.mark_delivered(ids[idx]).await.unwrap();
        let now = reduced.used_bytes();
        assert!(now <= prev_bytes);
        prev_bytes = now;
    }
    assert!(
        prev_bytes > 0,
        "gap на батче 7 удерживает его кадр и кадр 8"
    );
    let cp = reduced.checkpoint().await.unwrap();
    assert_eq!(
        cp.contiguous_sequence, 6,
        "батч 7 удерживает contiguous prefix"
    );
    assert_eq!(cp.pending_count, 1);
    assert!(reduced.used_bytes() > 0);

    reduced.mark_delivered(ids[6]).await.unwrap();
    assert_eq!(reduced.used_bytes(), 0);
    let cp = reduced.checkpoint().await.unwrap();
    assert_eq!(cp.contiguous_sequence, 8);
    assert_eq!(cp.pending_count, 0);
    assert_eq!(cp.pending_bytes, 0);

    // После погашения долга приём и доставка новых батчей снова работают.
    let recovered_id = BatchId::new();
    let (fresh, _) = make_entry(recovered_id, 200, 1024, Durability::GroupSync);
    reduced.append(fresh).await.unwrap();
    assert!(reduced.used_bytes() > 0);
    reduced.mark_delivered(recovered_id).await.unwrap();
    assert_eq!(reduced.used_bytes(), 0);
    reduced.shutdown().await.unwrap();
}

fn new_entry_for_retry() -> NewOutboxEntry {
    make_entry(BatchId::new(), 101, 1024, Durability::GroupSync).0
}

/// Ротация по возрасту сегмента и семантика at-least-once: неподтверждённые записи
/// доступны повторному чтению и переживают рестарт без изменения курсора.
#[tokio::test]
async fn segment_age_rotation_and_at_least_once_replay() {
    let dir = TempDir::new().unwrap();
    let wal = WalOutbox::open(WalConfig {
        dir: dir.path().to_owned(),
        max_wal_bytes: 1 << 20,
        max_pending_batches: 64,
        max_segment_bytes: 16 << 20,
        max_frame_bytes: 64 << 10,
        max_segment_age: Duration::from_millis(30),
        ..WalConfig::default()
    })
    .await
    .unwrap();
    let a = BatchId::new();
    let (ea, pa) = make_entry(a, 1, 256, Durability::GroupSync);
    wal.append(ea).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let b = BatchId::new();
    let (eb, pb) = make_entry(b, 2, 256, Durability::GroupSync);
    wal.append(eb).await.unwrap();
    assert_eq!(
        count_segments(dir.path()),
        2,
        "возраст сегмента вызвал ротацию"
    );

    let first_read = wal
        .read(OutboxCursor::default(), ReadLimits::default())
        .await
        .unwrap();
    assert_eq!(first_read.len(), 2);
    // Повторное чтение без mark_delivered (at-least-once) возвращает те же батчи.
    let replay = wal
        .read(OutboxCursor::default(), ReadLimits::default())
        .await
        .unwrap();
    assert_eq!(replay.len(), 2);
    assert_eq!(replay[0].payload, pa);
    assert_eq!(replay[1].payload, pb);

    wal.mark_delivered(a).await.unwrap();
    wal.shutdown().await.unwrap();
    drop(wal);

    let reopened = WalOutbox::open(WalConfig {
        dir: dir.path().to_owned(),
        max_wal_bytes: 1 << 20,
        max_pending_batches: 64,
        max_segment_bytes: 16 << 20,
        max_frame_bytes: 64 << 10,
        max_segment_age: Duration::from_millis(30),
        ..WalConfig::default()
    })
    .await
    .unwrap();
    let after_restart = reopened
        .read(OutboxCursor::default(), ReadLimits::default())
        .await
        .unwrap();
    assert_eq!(after_restart.len(), 1);
    assert_eq!(after_restart[0].metadata.batch_id, b);
    assert_eq!(after_restart[0].payload, pb);
    reopened.mark_delivered(b).await.unwrap();
    assert_eq!(reopened.used_bytes(), 0);
    assert_eq!(count_segments(dir.path()), 1);
    reopened.shutdown().await.unwrap();
}
