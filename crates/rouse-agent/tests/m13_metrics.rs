//! Проверка экспорта Prometheus-метрик через `GET /metrics` на HTTP-порту ingress:
//! счётчики доставки/DLQ/повторов, классы ошибок CH, гистограммы и gauges WAL/конфигурации.

#![cfg(feature = "clickhouse")]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use arrow_array::{ArrayRef, RecordBatch, UInt64Array};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use rouse_agent::control::{AgentPreparer, ConfigManager, ConfigManagerOptions, DiskBundleCache};
use rouse_agent::delivery::{DeliveryConfig, DeliveryLoop};
use rouse_agent::ingress::{IngressMetrics, IngressServers};
use rouse_agent::telemetry::{PROMETHEUS_CONTENT_TYPE, Telemetry};
use rouse_agent::{ControlConfig, Egress, EgressBatch, EgressError};
use rouse_codec::arrow::encode_arrow_ipc;
use rouse_codec::ch_type::CH_TYPE_METADATA_KEY;
use rouse_core::{
    AckStatus, BatchId, BatchMetadata, BundleHash, BundleManifest, Compression, DeliveryAck,
    Generation, PayloadFormat, RouteTarget, RuntimeSnapshot, SchemaId,
};
use rouse_store::{Durability, NewOutboxEntry, Outbox, WalConfig, WalOutbox};
use tokio_util::sync::CancellationToken;

fn metadata(format: PayloadFormat, rows: u64) -> BatchMetadata {
    BatchMetadata {
        batch_id: BatchId::new(),
        bundle_hash: BundleHash::ZERO,
        schema_id: SchemaId(1),
        schema_generation: Generation::INITIAL,
        route_generation: Generation::INITIAL,
        stream: "db.t".to_owned(),
        target: RouteTarget::DefaultPool,
        format,
        compression: Compression::None,
        row_count: rows,
        uncompressed_bytes: 0,
        created_at_unix_ms: 1_800_000_000_000,
        pinned_route: None,
    }
}

fn sample_ipc() -> Bytes {
    let fields = vec![
        Field::new("id", DataType::UInt64, false).with_metadata(
            [(CH_TYPE_METADATA_KEY.into(), "UInt64".into())]
                .into_iter()
                .collect(),
        ),
    ];
    let cols: Vec<ArrayRef> = vec![Arc::new(UInt64Array::from(vec![1u64, 2]))];
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).unwrap();
    encode_arrow_ipc(&batch).unwrap()
}

struct ScriptedEgress {
    calls: AtomicUsize,
}

impl Egress for ScriptedEgress {
    async fn send(&self, batch: EgressBatch) -> Result<DeliveryAck, EgressError> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        match call {
            0 => Err(EgressError::Transient("timeout".into())),
            1 => Err(EgressError::Backpressure {
                retry_after: Duration::from_millis(1),
                reason: "429".into(),
            }),
            2 => Ok(DeliveryAck {
                batch_id: batch.metadata.batch_id,
                status: AckStatus::Delivered,
                rows_written: 2,
                http_status: Some(200),
                clickhouse_code: None,
                message: String::new(),
            }),
            _ => Err(EgressError::Permanent {
                http_status: Some(400),
                // Код 20 — generic Permanent/DLQ вне флагов drop_missing_*.
                code: Some(20),
                message: "no such column".into(),
            }),
        }
    }
}

#[tokio::test]
async fn metrics_endpoint_exports_all_required_series_and_classes() {
    let dir = tempfile::tempdir().unwrap();
    let wal = WalOutbox::open(WalConfig::new(dir.path().join("wal"), 64 << 20))
        .await
        .unwrap();
    wal.recover().await.unwrap();
    let telemetry = Telemetry::new();
    let store = Arc::new(rouse_core::SnapshotStore::default());

    // Активируем поколение 1 и фиксируем одну ошибку активации.
    // В живом routes добавлен минимальный маршрут db.t: admission принимает только потоки живого конфига.
    let minimal_route = rouse_core::StreamRoute {
        default_pool: "default".to_owned(),
        policy: rouse_core::ShardPolicy::Explicit,
        shards: Default::default(),
        pools: [(
            "default".to_owned(),
            rouse_core::PoolConfig {
                replicas: vec![rouse_core::ReplicaConfig {
                    endpoint: "http://127.0.0.1:8123".to_owned(),
                    weight: 1,
                }],
                compression: Compression::None,
                max_in_flight: 4,
            },
        )]
        .into_iter()
        .collect(),
        max_outbox_bytes: None,
        max_pending_batches: None,
        storage: rouse_core::StorageBackend::Disk,
        push_schema: None,
        schema_validation: false,
        batching: None,
        durability: None,
    };
    let mut bootstrap_streams = std::collections::BTreeMap::new();
    bootstrap_streams.insert("db.t".to_owned(), minimal_route);
    let snap = RuntimeSnapshot {
        generation: Generation(1),
        bundle_hash: BundleHash::ZERO,
        routes: rouse_core::RouteSnapshot {
            generation: Generation(1),
            streams: bootstrap_streams,
        },
        schemas: rouse_core::SchemaSnapshot {
            generation: Generation(1),
            schemas: Default::default(),
        },
        transforms: Vec::new(),
        created_at_unix_ms: 1_800_000_000_000,
    };
    let mut manager = ConfigManager::new(
        Arc::clone(&store),
        DiskBundleCache::open(dir.path().join("control")).unwrap(),
        AgentPreparer,
        telemetry.clone(),
        ConfigManagerOptions::default(),
    );
    manager.apply_bootstrap(snap).await.unwrap();
    let (handle, _task) = manager.spawn(CancellationToken::new());
    let bad = handle
        .apply(rouse_core::DesiredManifest {
            manifest: BundleManifest {
                generation: Generation(2),
                bundle_hash: BundleHash::compute(b"v2"),
                previous_known_good: None,
                target_cohorts: vec!["canary".into()],
                created_at_unix_ms: 1_800_000_001_000,
            },
            expected_active_hash: BundleHash::compute(b"wrong"),
        })
        .await
        .unwrap();
    assert_eq!(bad.state, rouse_core::ApplyState::Error);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let cancel = CancellationToken::new();
    let config = rouse_agent::AgentConfig {
        clickhouse: Default::default(),
        batching: rouse_agent::BatchingConfig::default(),
        memory_store: rouse_agent::MemoryStoreConfig::default(),
        schema_registries: ::std::collections::BTreeMap::new(),
        generation: 1,
        listen_http: addr,
        outbox_dir: dir.path().join("wal"),
        max_outbox_bytes: 64 << 20,
        ingress: rouse_agent::IngressConfig::default(),
        routes: Default::default(),
        schemas: Default::default(),
        transforms: Vec::new(),
        control: Some(ControlConfig {
            url: "http://127.0.0.1:13382".into(),
            agent_id: "agent-1".into(),
            cohort: "canary".into(),
            state_dir: dir.path().join("control"),
            max_bundle_bytes: 64 << 20,
            fetch_timeout_ms: 1000,
            poll_interval_ms: 100,
            token: None,
            kv_bucket: "rouse-control".into(),
            object_bucket: "rouse-bundles".into(),
        }),
        kafka_pull: Vec::new(),
        p2p: None,
        otel: None,
        config_source: Default::default(),
    };
    let servers = IngressServers::start_with_telemetry(
        listener,
        &config,
        Arc::clone(&store),
        wal.clone(),
        Arc::new(IngressMetrics::default()),
        Some(telemetry.clone()),
        cancel.child_token(),
    )
    .await
    .unwrap();

    // Один батч проходит через ingress HTTP -> WAL -> ACK.
    let client = reqwest::Client::new();
    let resp = client
        .post(format!("http://{addr}/v1/batches"))
        .header("x-rouse-stream", "db.t")
        .header("x-rouse-format", "arrow_ipc")
        .body(sample_ipc())
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::ACCEPTED);
    let accepted_bytes = resp.bytes().await.unwrap();
    let accepted: serde_json::Value = serde_json::from_slice(&accepted_bytes).unwrap();
    let _accepted_id = accepted["batch_id"].as_str().unwrap().to_owned();

    // Второй батч: повреждённый Arrow IPC -> decode error + DLQ.
    wal.append(NewOutboxEntry {
        metadata: metadata(PayloadFormat::ArrowIpc, 1),
        payload: Bytes::from_static(b"broken-arrow-ipc"),
        durability: Durability::GroupSync,
        table_quota: rouse_store::TableQuota::default(),
        #[cfg(feature = "otel")]
        trace_context: None,
        columns: Vec::new(),
        body_kind: rouse_store::BodyKind::default(),
    })
    .await
    .unwrap();
    // Третий батч: permanent -> DLQ (первый батч из ingress уходит в transient -> backpressure -> delivered).
    wal.append(NewOutboxEntry {
        metadata: metadata(PayloadFormat::ArrowIpc, 2),
        payload: sample_ipc(),
        durability: Durability::GroupSync,
        table_quota: rouse_store::TableQuota::default(),
        #[cfg(feature = "otel")]
        trace_context: None,
        columns: Vec::new(),
        body_kind: rouse_store::BodyKind::default(),
    })
    .await
    .unwrap();

    let loop_cancel = cancel.child_token();
    let loop_ = DeliveryLoop::new(
        Arc::new(wal.clone()),
        Arc::new(ScriptedEgress {
            calls: AtomicUsize::new(0),
        }),
        DeliveryConfig {
            max_attempts: 4,
            initial_backoff: Duration::from_millis(1),
            max_backoff: Duration::from_millis(5),
            idle_poll_interval: Duration::from_millis(5),
            ..Default::default()
        },
        loop_cancel.clone(),
    )
    .unwrap()
    .with_coalesce(rouse_agent::BatchingConfig {
        enabled: false,
        ..Default::default()
    })
    .with_telemetry(telemetry.clone());

    let delivery_task = tokio::spawn(loop_.run());
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if telemetry.delivery_dlq() >= 2 && telemetry.delivery_delivered() >= 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "два батча должны попасть в DLQ, один доставлен:\n{}",
            telemetry.render_prometheus()
        )
    });
    loop_cancel.cancel();
    delivery_task.await.unwrap();

    let checkpoint = wal.checkpoint().await.unwrap();
    telemetry.update_wal_checkpoint(&checkpoint, 1_800_000_004_000);

    // Скрейпим живой HTTP endpoint `GET /metrics` на порту ingress.
    let scrape = client
        .get(format!("http://{addr}/metrics"))
        .send()
        .await
        .unwrap();
    assert_eq!(scrape.status(), reqwest::StatusCode::OK);
    assert_eq!(
        scrape.headers().get("content-type").unwrap(),
        PROMETHEUS_CONTENT_TYPE
    );
    let body = scrape.text().await.unwrap();
    cancel.cancel();
    servers.shutdown().await;
    for expected in [
        "rouse_delivery_decode_errors_total 1",
        "rouse_delivery_dlq_total 2",
        "rouse_delivery_delivered_total 1",
        "rouse_delivery_retries_total 2",
        "rouse_delivery_ch_errors_total{class=\"permanent\"} 1",
        "rouse_delivery_ch_errors_total{class=\"transient\"} 1",
        "rouse_delivery_ch_errors_total{class=\"backpressure\"} 1",
        "rouse_delivery_attempt_duration_seconds_bucket{le=\"+Inf\"} 4",
        "rouse_delivery_attempt_duration_seconds_count 4",
        "rouse_ingress_ack_duration_seconds_count 1",
        "rouse_wal_pending_batches 0",
        "rouse_config_active_generation 1",
        "rouse_config_activation_errors_total 1",
    ] {
        assert!(body.contains(expected), "нет {expected:?} в:\n{body}");
    }
    assert!(body.contains("# TYPE rouse_delivery_attempt_duration_seconds histogram"));
    assert!(body.contains("# TYPE rouse_ingress_ack_duration_seconds histogram"));
    assert!(body.contains("rouse_wal_oldest_unacked_age_seconds "));
    for forbidden in ["agent_id=", "batch_id=", "query_id=", "bundle_hash="] {
        assert!(!body.contains(forbidden), "запрещённый label {forbidden}");
    }
    assert!(PROMETHEUS_CONTENT_TYPE.starts_with("text/plain; version=0.0.4"));
}
