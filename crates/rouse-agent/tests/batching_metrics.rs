//! Интеграционные тесты метрик батчера `rouse_batching_*`:
//! раздельные gauges по `storage="disk"|"memory"` и счётчик `rouse_batching_flushes_total{reason}`.

#![cfg(feature = "clickhouse")]

use std::time::Duration;

use bytes::Bytes;
use rouse_agent::delivery::{DeliveryConfig, DeliveryLoop};
use rouse_agent::telemetry::Telemetry;
use rouse_agent::{BatchingConfig, Egress, EgressBatch, EgressError};
use rouse_core::{
    BatchId, BatchMetadata, BundleHash, Compression, DeliveryAck, Generation, PayloadFormat,
    RouteTarget, SchemaId, StorageBackend,
};
use rouse_store::{BodyKind, Durability, InMemoryOutbox, NewOutboxEntry, Outbox, TableQuota};
use tokio_util::sync::CancellationToken;

struct OkEgress;

impl Egress for OkEgress {
    async fn send(&self, batch: EgressBatch) -> Result<DeliveryAck, EgressError> {
        Ok(DeliveryAck::delivered(
            batch.metadata.batch_id,
            batch.metadata.row_count.max(1),
        ))
    }
}

async fn append_values(outbox: &InMemoryOutbox, stream: &str, body: &[u8], row_count: u64) {
    outbox
        .append(NewOutboxEntry {
            metadata: BatchMetadata {
                batch_id: BatchId::new(),
                bundle_hash: BundleHash::ZERO,
                schema_id: SchemaId(0),
                schema_generation: Generation::INITIAL,
                route_generation: Generation::INITIAL,
                stream: stream.to_owned(),
                target: RouteTarget::DefaultPool,
                format: PayloadFormat::RawBytes,
                compression: Compression::None,
                row_count,
                uncompressed_bytes: body.len() as u64,
                created_at_unix_ms: 1,
                pinned_route: None,
            },
            payload: Bytes::copy_from_slice(body),
            durability: Durability::Relaxed,
            table_quota: TableQuota::default(),
            #[cfg(feature = "otel")]
            trace_context: None,
            columns: vec!["id".to_owned()],
            body_kind: BodyKind::ValuesTuples,
        })
        .await
        .unwrap();
}

async fn wait_until<F: FnMut() -> bool>(what: &str, mut cond: F) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !cond() {
        if tokio::time::Instant::now() >= deadline {
            panic!("таймаут ожидания: {what}");
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

fn sample_for(rendered: &str, line: &str) -> u64 {
    rendered
        .lines()
        .find(|l| *l == line)
        .unwrap_or_else(|| panic!("нет строки `{line}` в метриках:\n{rendered}"))
        .rsplit_once(' ')
        .and_then(|(_, v)| v.parse().ok())
        .unwrap_or_else(|| panic!("не число в строке `{line}`"))
}

#[tokio::test]
async fn disk_and_memory_gauges_do_not_overwrite_each_other() {
    let telemetry = Telemetry::new();
    let disk_outbox = InMemoryOutbox::new(64 << 20);
    let mem_outbox = InMemoryOutbox::new(64 << 20);
    append_values(&disk_outbox, "db.d", b"(1)", 0).await; // 3 байта
    append_values(&mem_outbox, "db.m", b"(123456)", 0).await; // 8 байт

    let cfg = BatchingConfig {
        enabled: true,
        max_rows: 1000,
        max_bytes: 64 << 20,
        max_wait_ms: 30_000,
        ..BatchingConfig::default()
    };
    let cancel_disk = CancellationToken::new();
    let cancel_mem = CancellationToken::new();
    let loop_disk = DeliveryLoop::new(
        std::sync::Arc::new(disk_outbox),
        std::sync::Arc::new(OkEgress),
        DeliveryConfig {
            compression: Compression::None,
            idle_poll_interval: Duration::from_millis(5),
            ..Default::default()
        },
        cancel_disk.clone(),
    )
    .unwrap()
    .with_coalesce(cfg.clone())
    .with_telemetry(telemetry.clone())
    .with_storage_kind(StorageBackend::Disk);
    let loop_mem = DeliveryLoop::new(
        std::sync::Arc::new(mem_outbox),
        std::sync::Arc::new(OkEgress),
        DeliveryConfig {
            compression: Compression::None,
            idle_poll_interval: Duration::from_millis(5),
            ..Default::default()
        },
        cancel_mem.clone(),
    )
    .unwrap()
    .with_coalesce(cfg)
    .with_telemetry(telemetry.clone())
    .with_storage_kind(StorageBackend::Memory);

    let h_disk = tokio::spawn(loop_disk.run());
    let h_mem = tokio::spawn(loop_mem.run());

    wait_until(
        "gauges обоих сторов заполнены независимо",
        || {
            let r = telemetry.render_prometheus();
            r.contains("rouse_batching_open_groups{storage=\"disk\"} 1")
                && r.contains("rouse_batching_open_groups{storage=\"memory\"} 1")
                && r.contains("rouse_batching_buffered_bytes{storage=\"disk\"} 3")
                && r.contains("rouse_batching_buffered_bytes{storage=\"memory\"} 8")
        },
    )
    .await;

    cancel_disk.cancel();
    cancel_mem.cancel();
    h_disk.await.unwrap();
    h_mem.await.unwrap();

    let r = telemetry.render_prometheus();
    assert_eq!(
        r.matches("# TYPE rouse_batching_open_groups gauge").count(),
        1
    );
    assert_eq!(
        r.matches("# TYPE rouse_batching_buffered_bytes gauge")
            .count(),
        1
    );
    assert_eq!(
        r.matches("# TYPE rouse_batching_flushes_total counter")
            .count(),
        1
    );
    assert_eq!(
        sample_for(&r, "rouse_batching_open_groups{storage=\"disk\"} 0"),
        0
    );
    assert_eq!(
        sample_for(&r, "rouse_batching_open_groups{storage=\"memory\"} 0"),
        0
    );
    assert_eq!(
        sample_for(&r, "rouse_batching_buffered_bytes{storage=\"disk\"} 0"),
        0
    );
    assert_eq!(
        sample_for(&r, "rouse_batching_buffered_bytes{storage=\"memory\"} 0"),
        0
    );
    assert_eq!(
        sample_for(&r, "rouse_batching_flushes_total{reason=\"shutdown\"} 2"),
        2
    );
    for reason in ["rows", "bytes", "deadline", "pressure"] {
        assert!(
            r.contains(&format!(
                "rouse_batching_flushes_total{{reason=\"{reason}\"}} 0"
            )),
            "отсутствует серия reason={reason}: {r}"
        );
    }
}

async fn run_reason_case(
    cfg: BatchingConfig,
    items: &[(&str, &[u8], u64)],
    expected_delivered: u64,
    what: &str,
) -> String {
    let outbox = std::sync::Arc::new(InMemoryOutbox::new(64 << 20));
    for (stream, body, rows) in items {
        append_values(&outbox, stream, body, *rows).await;
    }
    let telemetry = Telemetry::new();
    let cancel = CancellationToken::new();
    let loop_ = DeliveryLoop::new(
        outbox,
        std::sync::Arc::new(OkEgress),
        DeliveryConfig {
            compression: Compression::None,
            idle_poll_interval: Duration::from_millis(5),
            shutdown_timeout: Duration::from_secs(5),
            ..Default::default()
        },
        cancel.clone(),
    )
    .unwrap()
    .with_coalesce(cfg)
    .with_telemetry(telemetry.clone());
    let stats = loop_.stats();
    let handle = tokio::spawn(loop_.run());
    wait_until(what, || stats.delivered() >= expected_delivered).await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    cancel.cancel();
    handle.await.unwrap();
    telemetry.render_prometheus()
}

#[tokio::test]
async fn flush_reason_counters_rows_bytes_pressure_deadline() {
    let base = BatchingConfig {
        enabled: true,
        max_rows: 1000,
        max_bytes: 1 << 20,
        max_wait_ms: 30_000,
        ..BatchingConfig::default()
    };

    // rows: 2 кадра с известным row_count=1.
    let mut c = base.clone();
    c.max_rows = 2;
    let r = run_reason_case(
        c,
        &[("db.t", b"(1)", 1), ("db.t", b"(2)", 1)],
        2,
        "rows flush delivered 2",
    )
    .await;
    assert_eq!(
        sample_for(&r, "rouse_batching_flushes_total{reason=\"rows\"} 1"),
        1
    );
    for reason in ["bytes", "deadline", "pressure", "shutdown"] {
        assert_eq!(
            sample_for(
                &r,
                &format!("rouse_batching_flushes_total{{reason=\"{reason}\"}} 0")
            ),
            0,
            "rows кейс: лишний флаш {reason}:\n{r}"
        );
    }

    // bytes: два чанка по 4 байта `< max_bytes` в отдельности, сумма 8 >= 8.
    let mut c = base.clone();
    c.max_bytes = 8;
    let r = run_reason_case(
        c,
        &[("db.t", b"(11)", 0), ("db.t", b"(12)", 0)],
        2,
        "bytes flush delivered 2",
    )
    .await;
    assert_eq!(
        sample_for(&r, "rouse_batching_flushes_total{reason=\"bytes\"} 1"),
        1
    );

    // deadline: единственный кадр ждёт max_wait_ms и вытесняется по таймеру.
    let mut c = base.clone();
    c.max_wait_ms = 80;
    let r = run_reason_case(c, &[("db.t", b"(1)", 0)], 1, "deadline flush delivered 1").await;
    assert_eq!(
        sample_for(&r, "rouse_batching_flushes_total{reason=\"deadline\"} 1"),
        1
    );

    // pressure: max_open_groups=1 -> вторая группа вытесняет первую по Pressure.
    let mut c = base.clone();
    c.max_open_groups = 1;
    let r = run_reason_case(
        c,
        &[("db.t1", b"(1)", 0), ("db.t2", b"(2)", 0)],
        1,
        "pressure evicted group delivered",
    )
    .await;
    assert_eq!(
        sample_for(&r, "rouse_batching_flushes_total{reason=\"pressure\"} 1"),
        1
    );
}
