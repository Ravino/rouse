//! Лёгкие тесты инфраструктуры коммита offsets memory-маршрута (без внешнего Kafka-брокера).

#![cfg(feature = "kafka")]

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use rouse_core::{
    BatchId, BatchMetadata, BundleHash, Compression, Generation, PayloadFormat, RouteTarget,
    SchemaId,
};
use rouse_store::{
    DlqReason, Durability, InMemoryOutbox, NewOutboxEntry, Outbox, OutboxCompletion, TableQuota,
};

#[test]
fn kafka_pull_config_defaults_keep_record_format_unset() {
    #[cfg(all(feature = "arrow", feature = "schemas"))]
    {
        use rouse_agent::KafkaPullConfig;
        let cfg = KafkaPullConfig::new("db.events", "cg-defaults", SchemaId(1));
        assert!(cfg.record_format.is_none(), "default record_format = None");
        assert!(cfg.record_columns.is_none());
        let mut override_cfg = cfg.clone();
        override_cfg.record_format = Some(rouse_agent::KafkaPullFormatConfig::RawLines);
        override_cfg.record_columns = Some(vec!["b".to_owned(), "a".to_owned()]);
        assert_eq!(override_cfg.record_columns.as_ref().map(Vec::len), Some(2));
    }
}

#[tokio::test]
async fn memory_completion_events_drive_watermark_and_drain_persists_dlq() {
    let outbox = Arc::new(InMemoryOutbox::with_limits(1 << 20, 100, 100));
    // Мини-модель поведения трекера коммитов: событие Delivered снимает offsets батча,
    // событие Dlq лишь фиксирует факт перевода в DLQ до drain+дисковой записи.
    type TrackerModel = (HashMap<BatchId, Vec<i64>>, Vec<i64>, Vec<BatchId>);
    let state: Arc<Mutex<TrackerModel>> =
        Arc::new(Mutex::new((HashMap::new(), Vec::new(), Vec::new())));
    let cb_state = Arc::clone(&state);
    outbox.set_completion_listener(Some(Arc::new(move |id, completion| {
        let mut guard = cb_state.lock().unwrap();
        if completion == OutboxCompletion::Delivered
            && let Some(offsets) = guard.0.remove(&id)
        {
            guard.1.extend(offsets);
        } else if completion == OutboxCompletion::Dlq {
            guard.2.push(id);
        }
    })));

    let entry = |size: usize| NewOutboxEntry {
        metadata: BatchMetadata {
            batch_id: BatchId::new(),
            bundle_hash: BundleHash::ZERO,
            schema_id: SchemaId(1),
            schema_generation: Generation::INITIAL,
            route_generation: Generation::INITIAL,
            stream: "db.mem".to_owned(),
            target: RouteTarget::DefaultPool,
            format: PayloadFormat::ArrowIpc,
            compression: Compression::None,
            row_count: 1,
            uncompressed_bytes: size as u64,
            created_at_unix_ms: 1,
            pinned_route: None,
        },
        payload: Bytes::from(vec![b'z'; size]),
        durability: Durability::GroupSync,
        table_quota: TableQuota::default(),
        #[cfg(feature = "otel")]
        trace_context: None,
        columns: Vec::new(),
        body_kind: rouse_store::BodyKind::default(),
    };

    let e1 = entry(64);
    let id1 = e1.metadata.batch_id;
    outbox.append(e1).await.unwrap();
    state.lock().unwrap().0.insert(id1, vec![10, 11]);
    outbox.mark_delivered(id1).await.unwrap();
    assert_eq!(state.lock().unwrap().1, vec![10, 11]);

    // Второй батч уходит в RAM-DLQ: offsets 12,13 ещё не разрешены до переноса на диск.
    let e2 = entry(64);
    let id2 = e2.metadata.batch_id;
    outbox.append(e2).await.unwrap();
    state.lock().unwrap().0.insert(id2, vec![12, 13]);
    outbox
        .mark_dlq(
            id2,
            DlqReason::clickhouse_permanent(Some(400), Some(16), "bad".into()),
        )
        .await
        .unwrap();
    assert_eq!(state.lock().unwrap().2, vec![id2]);
    assert_eq!(
        state.lock().unwrap().1,
        vec![10, 11],
        "DLQ offsets не разрешены до disk persist"
    );

    let drained = outbox.drain_dlq().unwrap();
    assert_eq!(drained.len(), 1);
    assert!(
        !drained[0].entry.payload.is_empty(),
        "payload сохранён для записи в дисковый DLQ"
    );
    let batch_ids: Vec<BatchId> = drained.iter().map(|d| d.entry.metadata.batch_id).collect();
    for bid in batch_ids {
        let removed = { state.lock().unwrap().0.remove(&bid) };
        if let Some(mut offsets) = removed {
            state.lock().unwrap().1.append(&mut offsets);
        }
    }
    state.lock().unwrap().1.sort_unstable();
    assert_eq!(state.lock().unwrap().1, vec![10, 11, 12, 13]);
}
