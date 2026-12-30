//! Интеграционные тесты OpenTelemetry-спанов `rouse.wal.append` и `rouse.wal.group_sync` (WP1).

#![cfg(feature = "otel")]

use std::collections::BTreeSet;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use bytes::Bytes;
use opentelemetry::trace::{SpanKind, Status, TracerProvider};
use opentelemetry::{SpanId, TraceId, Value};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::trace::{InMemorySpanExporter, Sampler, SdkTracerProvider, SpanData};
use rouse_core::{
    BatchId, BatchMetadata, BundleHash, Compression, Generation, PayloadFormat, RouteTarget,
    SchemaId, TraceContext,
};
use rouse_store::{
    Durability, NewOutboxEntry, Outbox, OutboxCursor, OutboxError, ReadLimits, WalConfig, WalOutbox,
};
use rouse_telemetry::{OtelSpanKind, otel_span};
use tracing_opentelemetry::OpenTelemetryLayer;
use tracing_subscriber::Registry;
use tracing_subscriber::layer::SubscriberExt;

const REMOTE_SAMPLED: &str = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
const REMOTE_UNSAMPLED: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00";
/// Уникальный префикс trace_id для теста ограничения links (чтобы не пересекаться с другими тестами).
const CAP_TRACE_PREFIX: u8 = 0xC7;

fn exporter() -> InMemorySpanExporter {
    static EXPORTER: OnceLock<InMemorySpanExporter> = OnceLock::new();
    EXPORTER
        .get_or_init(|| {
            let exporter = InMemorySpanExporter::default();
            let provider = SdkTracerProvider::builder()
                .with_simple_exporter(exporter.clone())
                .with_sampler(Sampler::ParentBased(Box::new(Sampler::TraceIdRatioBased(
                    1.0,
                ))))
                .with_resource(
                    Resource::builder()
                        .with_service_name("rouse-store-test")
                        .build(),
                )
                .build();
            let subscriber =
                Registry::default().with(OpenTelemetryLayer::new(provider.tracer("rouse")));
            tracing::subscriber::set_global_default(subscriber)
                .expect("глобальный tracing subscriber устанавливается один раз");
            // Удерживаем провайдер живым до конца тестового процесса.
            std::mem::forget(provider);
            exporter
        })
        .clone()
}

fn wal_entry(trace_context: Option<TraceContext>) -> NewOutboxEntry {
    let batch_id = BatchId::new();
    NewOutboxEntry {
        metadata: BatchMetadata {
            batch_id,
            bundle_hash: BundleHash::compute(b"otel-wal"),
            schema_id: SchemaId(1),
            schema_generation: Generation::INITIAL,
            route_generation: Generation::INITIAL,
            stream: "db.events".to_owned(),
            target: RouteTarget::DefaultPool,
            format: PayloadFormat::RawBytes,
            compression: Compression::None,
            row_count: 1,
            uncompressed_bytes: 4,
            created_at_unix_ms: 1_800_000_000_000,
            pinned_route: None,
        },
        payload: Bytes::from_static(b"data"),
        durability: Durability::GroupSync,
        table_quota: rouse_store::TableQuota::default(),
        trace_context,
        columns: Vec::new(),
        body_kind: rouse_store::BodyKind::default(),
    }
}

fn config(dir: &std::path::Path) -> WalConfig {
    WalConfig {
        dir: dir.to_owned(),
        max_wal_bytes: 8 << 20,
        max_pending_batches: 512,
        max_frame_bytes: 64 << 10,
        group_sync_delay: Duration::from_millis(20),
        group_commit_max_commands: 256,
        command_queue_capacity: 512,
        ..WalConfig::default()
    }
}

fn attr_str<'a>(span: &'a SpanData, key: &str) -> Option<&'a str> {
    span.attributes
        .iter()
        .rev()
        .find(|kv| kv.key.as_str() == key)
        .and_then(|kv| match &kv.value {
            Value::String(s) => Some(s.as_str()),
            _ => None,
        })
}

fn attr_i64(span: &SpanData, key: &str) -> Option<i64> {
    span.attributes
        .iter()
        .rev()
        .find(|kv| kv.key.as_str() == key)
        .and_then(|kv| match &kv.value {
            Value::I64(v) => Some(*v),
            _ => None,
        })
}

fn attr_bool(span: &SpanData, key: &str) -> Option<bool> {
    span.attributes
        .iter()
        .rev()
        .find(|kv| kv.key.as_str() == key)
        .and_then(|kv| match &kv.value {
            Value::Bool(v) => Some(*v),
            _ => None,
        })
}

fn find_append_span(exporter: &InMemorySpanExporter, batch_id: BatchId) -> SpanData {
    let id_str = batch_id.to_string();
    exporter
        .get_finished_spans()
        .unwrap()
        .into_iter()
        .find(|s| s.name == "rouse.wal.append" && attr_str(s, "rouse.batch_id") == Some(&id_str))
        .unwrap_or_else(|| panic!("span rouse.wal.append для {id_str} не найден"))
}

#[tokio::test]
async fn wal_append_uses_ambient_parent_and_persists_context_across_restart() {
    let _exporter = exporter();
    let dir = tempfile::tempdir().unwrap();
    let remote = TraceContext::from_w3c(REMOTE_SAMPLED, Some("congo=t61rcWkgMzE")).unwrap();

    let entry = wal_entry(None);
    let batch_id = entry.metadata.batch_id;
    let receive = otel_span!(OtelSpanKind::Server, "rouse.ingress.receive", Some(&remote));
    let receive_span_id = receive.context().unwrap().span_id();
    let ack = receive.instrument(wal_append_once(&dir, entry)).await;
    drop(receive);

    let append_span = find_append_span(&_exporter, batch_id);
    assert_eq!(append_span.span_kind, SpanKind::Internal);
    assert_eq!(
        append_span.span_context.trace_id(),
        TraceId::from_bytes(remote.trace_id())
    );
    assert_eq!(append_span.parent_span_id.to_bytes(), receive_span_id);
    assert_eq!(
        attr_str(&append_span, "rouse.durability"),
        Some("group_sync")
    );
    assert_eq!(
        attr_i64(&append_span, "rouse.frame_bytes"),
        Some(ack.frame_bytes as i64)
    );
    assert_eq!(attr_bool(&append_span, "rouse.deduplicated"), Some(false));
    assert!(
        append_span
            .attributes
            .iter()
            .all(|kv| kv.key.as_str() != "tracestate" && kv.key.as_str() != "traceparent")
    );

    // Контекст `wal_append` (а не `receive`) сохранён в WAL и переживает restart.
    let wal = WalOutbox::open(config(dir.path())).await.unwrap();
    let entries = wal
        .read(OutboxCursor::default(), ReadLimits::default())
        .await
        .unwrap();
    let restored = entries[0].trace_context.as_ref().unwrap();
    assert_eq!(restored.trace_id(), remote.trace_id());
    assert_eq!(
        restored.span_id(),
        append_span.span_context.span_id().to_bytes()
    );
    assert_eq!(restored.tracestate(), Some("congo=t61rcWkgMzE"));
    assert!(restored.is_sampled());
    wal.shutdown().await.unwrap();
}

async fn wal_append_once(dir: &tempfile::TempDir, entry: NewOutboxEntry) -> rouse_store::OutboxAck {
    let wal = WalOutbox::open(config(dir.path())).await.unwrap();
    let batch_id = entry.metadata.batch_id;
    let res = wal.append(entry).await;
    wal.shutdown().await.unwrap();
    res.unwrap_or_else(|err| panic!("append {batch_id} не удался: {err}"))
}

#[tokio::test]
async fn wal_append_marks_duplicate_and_persists_unsampled_parent() {
    let exporter = exporter();
    let dir = tempfile::tempdir().unwrap();
    let wal = WalOutbox::open(config(dir.path())).await.unwrap();

    let first = wal_entry(None);
    let dup_id = first.metadata.batch_id;
    wal.append(first).await.unwrap();

    let dup = wal_entry(None);
    let mut dup = dup;
    dup.metadata.batch_id = dup_id;
    assert!(matches!(
        wal.append(dup).await,
        Err(OutboxError::DuplicateBatch(_))
    ));
    let dup_id_str = dup_id.to_string();
    let dup_spans: Vec<_> = exporter
        .get_finished_spans()
        .unwrap()
        .into_iter()
        .filter(|s| {
            s.name == "rouse.wal.append" && attr_str(s, "rouse.batch_id") == Some(&dup_id_str)
        })
        .collect();
    assert_eq!(dup_spans.len(), 2);
    assert_eq!(attr_bool(&dup_spans[0], "rouse.deduplicated"), Some(false));
    assert_eq!(attr_bool(&dup_spans[1], "rouse.deduplicated"), Some(true));
    assert!(matches!(dup_spans[1].status, Status::Error { .. }));

    // Unsampled remote parent не экспортируется SDK 0.33.1, но обязан сохраниться в WAL v2.
    let unsampled = TraceContext::from_w3c(REMOTE_UNSAMPLED, Some("vendor=opaque")).unwrap();
    let receive = otel_span!(
        OtelSpanKind::Server,
        "rouse.ingress.receive",
        Some(&unsampled)
    );
    let mut unsampled_entry = wal_entry(Some(unsampled.clone()));
    unsampled_entry.trace_context = None;
    receive
        .instrument(wal.append(unsampled_entry.clone()))
        .await
        .unwrap();
    drop(receive);
    let exported_for_unsampled: Vec<_> = exporter
        .get_finished_spans()
        .unwrap()
        .into_iter()
        .filter(|s| {
            attr_str(s, "rouse.batch_id")
                == Some(unsampled_entry.metadata.batch_id.to_string().as_str())
        })
        .collect();
    assert!(exported_for_unsampled.is_empty());

    let entries = wal
        .read(OutboxCursor::default(), ReadLimits::default())
        .await
        .unwrap();
    let restored = entries[1].trace_context.as_ref().unwrap();
    assert_eq!(restored.trace_id(), unsampled.trace_id());
    assert!(!restored.is_sampled());
    assert_eq!(restored.tracestate(), Some("vendor=opaque"));
    wal.shutdown().await.unwrap();
}

#[tokio::test]
async fn group_sync_is_root_span_with_links_and_fdatasync_events() {
    let exporter = exporter();
    let dir = tempfile::tempdir().unwrap();
    let wal = WalOutbox::open(config(dir.path())).await.unwrap();

    let mut handles = Vec::new();
    for _ in 0..4 {
        let wal = wal.clone();
        handles.push(tokio::spawn(async move {
            let parent = TraceContext::new([0x31; 16], [0x13; 8], 1, None).unwrap();
            let receive = otel_span!(OtelSpanKind::Server, "rouse.ingress.receive", Some(&parent));
            let entry = wal_entry(None);
            let batch_id = entry.metadata.batch_id;
            let ack = receive.instrument(wal.append(entry)).await.unwrap();
            drop(receive);
            (parent.trace_id(), batch_id, ack.sequence)
        }));
    }
    let mut expected_links = BTreeSet::new();
    let mut expected_spans = BTreeSet::new();
    let mut expected_bytes = 0i64;
    for handle in handles {
        let (trace_id, batch_id, _) = handle.await.unwrap();
        expected_links.insert(trace_id);
        let span = find_append_span(&exporter, batch_id);
        assert_eq!(span.span_context.trace_id().to_bytes(), trace_id);
        expected_spans.insert(span.span_context.span_id().to_bytes());
        expected_bytes += attr_i64(&span, "rouse.frame_bytes").unwrap();
    }

    let sync_span = wait_for_group_sync(&exporter, |span| {
        expected_spans.iter().all(|id| {
            span.links
                .iter()
                .any(|l| &l.span_context.span_id().to_bytes() == id)
        }) && span
            .links
            .iter()
            .all(|l| l.span_context.trace_id().to_bytes() == [0x31; 16])
    })
    .await;
    assert_eq!(sync_span.parent_span_id, SpanId::INVALID);
    assert_eq!(sync_span.span_kind, SpanKind::Internal);
    assert_eq!(attr_str(&sync_span, "rouse.wal.sync_result"), Some("ok"));
    assert_eq!(attr_i64(&sync_span, "rouse.wal.group_commands"), Some(4));
    assert_eq!(
        attr_i64(&sync_span, "rouse.wal.group_bytes"),
        Some(expected_bytes),
        "group_bytes должен включать первый кадр группы и все последующие"
    );

    let linked_traces: BTreeSet<[u8; 16]> = sync_span
        .links
        .iter()
        .map(|link| link.span_context.trace_id().to_bytes())
        .collect();
    assert_eq!(linked_traces, expected_links);
    let linked_spans: BTreeSet<[u8; 8]> = sync_span
        .links
        .iter()
        .map(|link| link.span_context.span_id().to_bytes())
        .collect();
    assert_eq!(linked_spans, expected_spans);
    assert_eq!(sync_span.links.len(), 4);
    for link in sync_span.links.iter() {
        assert!(link.span_context.is_sampled());
        assert!(link.span_context.is_remote());
    }

    for name in ["segment_fdatasync", "dedup_fdatasync"] {
        let event = sync_span
            .events
            .iter()
            .find(|ev| ev.name == name)
            .unwrap_or_else(|| panic!("событие {name} не найдено в group_sync"));
        let result = event
            .attributes
            .iter()
            .find(|kv| kv.key.as_str() == "result");
        assert_eq!(
            result.map(|kv| kv.value.as_str()).as_deref(),
            Some("ok"),
            "result события {name}"
        );
        let duration = event
            .attributes
            .iter()
            .find(|kv| kv.key.as_str() == "duration_ms");
        match duration.map(|kv| &kv.value) {
            Some(Value::F64(ms)) => assert!(*ms >= 0.0),
            other => panic!("duration_ms события {name} некорректен: {other:?}"),
        }
    }

    // Relaxed-группа без GroupSync не создаёт span `rouse.wal.group_sync`.
    let before = exporter
        .get_finished_spans()
        .unwrap()
        .iter()
        .filter(|s| s.name == "rouse.wal.group_sync")
        .count();
    let mut relaxed = wal_entry(None);
    relaxed.durability = Durability::Relaxed;
    wal.append(relaxed).await.unwrap();
    let after = exporter
        .get_finished_spans()
        .unwrap()
        .iter()
        .filter(|s| s.name == "rouse.wal.group_sync")
        .count();
    assert_eq!(before, after);

    wal.shutdown().await.unwrap();
}

async fn wait_for_group_sync(
    exporter: &InMemorySpanExporter,
    matches: impl Fn(&SpanData) -> bool,
) -> SpanData {
    for _ in 0..100 {
        if let Some(span) = exporter
            .get_finished_spans()
            .unwrap()
            .into_iter()
            .find(|s| s.name == "rouse.wal.group_sync" && matches(s))
        {
            return span;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("ожидаемый span rouse.wal.group_sync не экспортирован");
}

#[tokio::test]
async fn group_sync_caps_links_at_128() {
    let exporter = exporter();
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config(dir.path());
    cfg.group_sync_delay = Duration::from_millis(200);
    let wal = WalOutbox::open(cfg).await.unwrap();

    let barrier = Arc::new(tokio::sync::Barrier::new(130));
    let mut handles = Vec::new();
    for idx in 0..130u8 {
        let wal = wal.clone();
        let barrier = Arc::clone(&barrier);
        handles.push(tokio::spawn(async move {
            barrier.wait().await;
            let mut trace_id = [CAP_TRACE_PREFIX; 16];
            trace_id[1..9].copy_from_slice(&u64::from(idx).to_le_bytes());
            let mut span_id = [0x77; 8];
            span_id[0] = idx.wrapping_add(1);
            let parent = TraceContext::new(trace_id, span_id, 1, None).unwrap();
            let entry = wal_entry(Some(parent));
            wal.append(entry).await.unwrap();
        }));
    }
    for handle in handles {
        handle.await.unwrap();
    }

    let sync_span = wait_for_group_sync(&exporter, |span| {
        span.links
            .iter()
            .any(|l| l.span_context.trace_id().to_bytes()[0] == CAP_TRACE_PREFIX)
            && attr_i64(span, "rouse.trace_links_dropped") == Some(2)
    })
    .await;
    assert_eq!(sync_span.links.len(), 128);
    assert_eq!(attr_i64(&sync_span, "rouse.trace_links_dropped"), Some(2));
    wal.shutdown().await.unwrap();
}
