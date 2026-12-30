//! Интеграционные тесты публичного контракта `Outbox::mark_delivered_many` и чанкинга WAL.

use std::sync::Mutex;

use bytes::Bytes;
use tempfile::tempdir;

use rouse_core::{
    BatchId, BatchMetadata, BundleHash, Compression, Generation, PayloadFormat, RouteTarget,
    SchemaId,
};
use rouse_store::{
    BodyKind, Checkpoint, DlqReason, Durability, NewOutboxEntry, Outbox, OutboxAck, OutboxCursor,
    OutboxEntry, OutboxError, ReadLimits, RecoveryState, TableQuota, WalConfig, WalOutbox,
};

fn meta(id: BatchId, ts: u64) -> BatchMetadata {
    BatchMetadata {
        batch_id: id,
        bundle_hash: BundleHash::ZERO,
        schema_id: SchemaId(1),
        schema_generation: Generation::INITIAL,
        route_generation: Generation::INITIAL,
        stream: "db.t".to_owned(),
        target: RouteTarget::DefaultPool,
        format: PayloadFormat::RawBytes,
        compression: Compression::None,
        row_count: 1,
        uncompressed_bytes: 8,
        created_at_unix_ms: ts,
        pinned_route: None,
    }
}

fn new_entry(id: BatchId, ts: u64) -> NewOutboxEntry {
    NewOutboxEntry {
        metadata: meta(id, ts),
        payload: Bytes::from_static(b"(1),(2)"),
        columns: vec!["a".to_owned(), "b".to_owned()],
        body_kind: BodyKind::ValuesTuples,
        durability: Durability::Relaxed,
        table_quota: TableQuota::default(),
        #[cfg(feature = "otel")]
        trace_context: None,
    }
}

#[tokio::test]
async fn wal_mark_delivered_many_chunks_over_4096_into_separate_frames() {
    let dir = tempdir().unwrap();
    let mut cfg = WalConfig::new(dir.path(), 128 << 20);
    cfg.max_segment_bytes = 128 << 20;
    cfg.max_frame_bytes = 4 << 20;
    let wal = WalOutbox::open(cfg).await.unwrap();
    let mut ids = Vec::new();
    for i in 0..4105u64 {
        let id = BatchId::new();
        wal.append(new_entry(id, i + 1)).await.unwrap();
        ids.push(id);
    }
    wal.mark_delivered_many(&ids).await.unwrap();
    assert_eq!(wal.checkpoint().await.unwrap().contiguous_sequence, 4105);
    assert!(
        wal.read(OutboxCursor::default(), ReadLimits::default())
            .await
            .unwrap()
            .is_empty()
    );
    wal.shutdown().await.unwrap();
    drop(wal);

    // После рестарта оба чанка DeliveredMany воспроизводятся без пропусков и карантина.
    let wal = WalOutbox::open(WalConfig::new(dir.path(), 128 << 20))
        .await
        .unwrap();
    assert_eq!(wal.quarantined_count(), 0);
    assert_eq!(wal.checkpoint().await.unwrap().contiguous_sequence, 4105);
    assert!(
        wal.read(OutboxCursor::default(), ReadLimits::default())
            .await
            .unwrap()
            .is_empty()
    );
    wal.shutdown().await.unwrap();
}

struct DefaultMethodMock {
    delivered: Mutex<Vec<BatchId>>,
    fail_on: Option<BatchId>,
}

impl Outbox for DefaultMethodMock {
    async fn append(&self, entry: NewOutboxEntry) -> Result<OutboxAck, OutboxError> {
        Ok(OutboxAck {
            batch_id: entry.metadata.batch_id,
            sequence: 1,
            frame_bytes: 1,
            durability: entry.durability,
        })
    }

    async fn read(
        &self,
        _cursor: OutboxCursor,
        _limits: ReadLimits,
    ) -> Result<Vec<OutboxEntry>, OutboxError> {
        Ok(Vec::new())
    }

    async fn mark_delivered(&self, batch_id: BatchId) -> Result<(), OutboxError> {
        if self.fail_on == Some(batch_id) {
            return Err(OutboxError::UnknownBatch(batch_id));
        }
        self.delivered.lock().unwrap().push(batch_id);
        Ok(())
    }

    async fn mark_dlq(&self, _batch_id: BatchId, _reason: DlqReason) -> Result<(), OutboxError> {
        Ok(())
    }

    async fn checkpoint(&self) -> Result<Checkpoint, OutboxError> {
        Err(OutboxError::Stopped)
    }

    async fn recover(&self) -> Result<RecoveryState, OutboxError> {
        Err(OutboxError::Stopped)
    }
}

#[tokio::test]
async fn default_trait_method_delegates_one_by_one() {
    let a = BatchId::new();
    let b = BatchId::new();
    let c = BatchId::new();
    let mock = DefaultMethodMock {
        delivered: Mutex::new(Vec::new()),
        fail_on: None,
    };
    mock.mark_delivered_many(&[]).await.unwrap();
    mock.mark_delivered_many(&[b, a, c, b]).await.unwrap();
    assert_eq!(*mock.delivered.lock().unwrap(), vec![b, a, c, b]);

    let failing = DefaultMethodMock {
        delivered: Mutex::new(Vec::new()),
        fail_on: Some(b),
    };
    assert!(matches!(
        failing.mark_delivered_many(&[a, b, c]).await,
        Err(OutboxError::UnknownBatch(_))
    ));
    assert_eq!(*failing.delivered.lock().unwrap(), vec![a]);
}
