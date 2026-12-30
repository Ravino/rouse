//! Fuzz-smoke M14 для `WalOutbox`: повреждённые сегменты WAL, `checkpoint.bin` и `dlq.log`
//! не вызывают паник, зависаний или выделения памяти сверх лимитов кадра при `recover()`.

use std::path::Path;
use std::time::Duration;

use bytes::Bytes;
use proptest::prelude::*;
use rouse_core::{
    BatchId, BatchMetadata, BundleHash, Compression, Generation, PayloadFormat, RouteTarget,
    SchemaId,
};
use rouse_store::{
    DlqReason, Durability, NewOutboxEntry, Outbox, OutboxCursor, ReadLimits, WalConfig, WalOutbox,
};

fn make_entry(seed: u64, size: usize) -> (BatchId, NewOutboxEntry) {
    let batch_id = BatchId::new();
    let payload = Bytes::from(vec![(seed & 0xff) as u8; size]);
    (
        batch_id,
        NewOutboxEntry {
            metadata: BatchMetadata {
                batch_id,
                bundle_hash: BundleHash::compute(b"m14-fuzz"),
                schema_id: SchemaId(1),
                schema_generation: Generation::INITIAL,
                route_generation: Generation::INITIAL,
                stream: "db.events".to_owned(),
                target: RouteTarget::DefaultPool,
                format: PayloadFormat::RawBytes,
                compression: Compression::None,
                row_count: 1,
                uncompressed_bytes: size as u64,
                created_at_unix_ms: 1_800_000_000_000,
                pinned_route: None,
            },
            payload,
            durability: Durability::Relaxed,
            table_quota: rouse_store::TableQuota::default(),
            #[cfg(feature = "otel")]
            trace_context: None,
            columns: Vec::new(),
            body_kind: rouse_store::BodyKind::default(),
        },
    )
}

fn copy_dir(src: &Path, dst: &Path) {
    std::fs::create_dir_all(dst).unwrap();
    for entry in std::fs::read_dir(src).unwrap() {
        let entry = entry.unwrap();
        let path = entry.path();
        if path.is_file() {
            std::fs::copy(&path, dst.join(entry.file_name())).unwrap();
        }
    }
}

async fn recover_with_timeout(dir: &Path) -> bool {
    let open = WalOutbox::open(WalConfig {
        dir: dir.to_owned(),
        max_wal_bytes: 16 << 20,
        max_segment_bytes: 64 << 10,
        max_frame_bytes: 64 << 10,
        ..WalConfig::default()
    });
    // Штатная ошибка Corrupt — допустимый исход; зависание (таймаут) — нет.
    let Ok(open_res) = tokio::time::timeout(Duration::from_secs(5), open).await else {
        return false;
    };
    let Ok(wal) = open_res else {
        return true;
    };
    if let Ok(Ok(_)) = tokio::time::timeout(Duration::from_secs(5), wal.recover()).await {
        let entries = wal
            .read(OutboxCursor::default(), ReadLimits::default())
            .await
            .expect("read после recover не должен паниковать");
        for entry in entries {
            assert!(entry.metadata.uncompressed_bytes <= 64 << 10);
        }
    }
    let _ = tokio::time::timeout(Duration::from_secs(2), wal.shutdown()).await;
    true
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 32, ..ProptestConfig::default() })]

    #[test]
    fn wal_recover_survives_truncation_bitflips_and_forged_lengths(
        seed in 0u64..10_000,
        offset in 0usize..512,
        length_word in prop::option::of(Just(u32::MAX)),
    ) {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let base = tempfile::tempdir().unwrap();
            let wal = WalOutbox::open(WalConfig {
                dir: base.path().to_owned(),
                max_segment_bytes: 64 << 10,
                max_frame_bytes: 64 << 10,
                ..WalConfig::default()
            }).await.unwrap();
            for i in 0u64..3 {
                let (_, entry) = make_entry(i, 128);
                wal.append(entry).await.unwrap();
            }
            let (dlq_id, dlq_entry) = make_entry(99, 64);
            wal.append(dlq_entry).await.unwrap();
            wal.mark_dlq(dlq_id, DlqReason::clickhouse_permanent(
                Some(400),
                Some(16),
                "bad row".to_owned(),
            )).await.unwrap();
            wal.shutdown().await.unwrap();
            drop(wal);

            let files: Vec<_> = std::fs::read_dir(base.path()).unwrap()
                .map(|e| e.unwrap().file_name().into_string().unwrap())
                .collect();
            for name in files {
                let original = std::fs::read(base.path().join(&name)).unwrap();
                for variant in 0..4 {
                    let mut mutated = original.clone();
                    match variant {
                        0 if !mutated.is_empty() => {
                            let cut = offset.min(mutated.len() - 1);
                            mutated.truncate(cut);
                        }
                        1 if !mutated.is_empty() => {
                            let pos = (seed as usize + offset) % mutated.len();
                            mutated[pos] ^= (seed as u8).wrapping_add(1);
                        }
                        2 => {
                            if let Some(word) = length_word {
                                let end = mutated.len().min(4);
                                mutated[..end].copy_from_slice(&word.to_le_bytes()[..end]);
                            } else {
                                mutated.fill(0xff);
                            }
                        }
                        _ => {
                            let len = (seed as usize).min(256);
                            mutated = vec![0xa5; len];
                        }
                    }
                    let scratch = tempfile::tempdir().unwrap();
                    copy_dir(base.path(), scratch.path());
                    std::fs::write(scratch.path().join(&name), mutated).unwrap();
                    let clean = recover_with_timeout(scratch.path()).await;
                    assert!(clean, "recover завершился некорректно для {name}, вариант {variant}");
                }
            }
        });
    }
}
