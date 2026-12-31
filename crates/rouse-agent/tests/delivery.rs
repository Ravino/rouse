//! Интеграционные тесты M9: восстановление WAL без schema registry, прямой ClickHouse HTTP
//! (`Native`/`RowBinary`, zstd/lz4, dedup token, DLQ постоянной ошибки).

#![cfg(feature = "clickhouse")]

use std::sync::Arc;
use std::time::Duration;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray, UInt64Array};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use rouse_agent::ch_http::{ClickHouseHttpConfig, ClickHouseHttpEgress};
use rouse_agent::delivery::{DeliveryConfig, DeliveryLoop};
use rouse_agent::{BatchingConfig, Egress, EgressBatch, EgressError, EgressTarget};
use rouse_codec::arrow::encode_arrow_ipc;
use rouse_codec::ch_type::CH_TYPE_METADATA_KEY;
use rouse_core::{
    AckStatus, BatchId, BatchMetadata, BundleHash, Compression, DeliveryAck, Generation,
    PayloadFormat, RouteTarget, SchemaId,
};
use rouse_store::{Durability, InMemoryOutbox, NewOutboxEntry, Outbox, WalConfig, WalOutbox};
use tokio_util::sync::CancellationToken;

fn test_metadata(
    stream: &str,
    format: PayloadFormat,
    compression: Compression,
    rows: u64,
) -> BatchMetadata {
    BatchMetadata {
        batch_id: BatchId::new(),
        bundle_hash: BundleHash::ZERO,
        schema_id: SchemaId(1),
        schema_generation: Generation::INITIAL,
        route_generation: Generation::INITIAL,
        stream: stream.to_owned(),
        target: RouteTarget::DefaultPool,
        format,
        compression,
        row_count: rows,
        uncompressed_bytes: 0,
        created_at_unix_ms: 1,
        pinned_route: None,
    }
}

fn sample_ipc_batch() -> (RecordBatch, Bytes) {
    let fields = vec![
        Field::new("id", DataType::UInt64, false).with_metadata(
            [(CH_TYPE_METADATA_KEY.into(), "UInt64".into())]
                .into_iter()
                .collect(),
        ),
        Field::new("tag", DataType::Utf8, false).with_metadata(
            [(CH_TYPE_METADATA_KEY.into(), "LowCardinality(String)".into())]
                .into_iter()
                .collect(),
        ),
        Field::new("val", DataType::Int64, true).with_metadata(
            [(CH_TYPE_METADATA_KEY.into(), "Nullable(Int64)".into())]
                .into_iter()
                .collect(),
        ),
    ];
    let cols: Vec<ArrayRef> = vec![
        Arc::new(UInt64Array::from(vec![10, 20])),
        Arc::new(StringArray::from(vec!["alpha", "beta"])),
        Arc::new(Int64Array::from(vec![None, None])),
    ];
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).unwrap();
    let ipc = encode_arrow_ipc(&batch).unwrap();
    (batch, ipc)
}

struct AlwaysFailEgress;

impl Egress for AlwaysFailEgress {
    async fn send(&self, _batch: EgressBatch) -> Result<DeliveryAck, EgressError> {
        Err(EgressError::Transient("network down".into()))
    }
}

#[tokio::test]
async fn wal_recovery_and_graceful_shutdown_without_registry() {
    let dir = tempfile::tempdir().unwrap();
    let (_batch, ipc) = sample_ipc_batch();
    let meta = test_metadata("db.t", PayloadFormat::ArrowIpc, Compression::None, 2);
    let batch_id = meta.batch_id;

    let wal = WalOutbox::open(WalConfig::new(dir.path(), 64 << 20))
        .await
        .unwrap();
    wal.append(NewOutboxEntry {
        metadata: meta.clone(),
        payload: ipc,
        durability: Durability::GroupSync,
        table_quota: rouse_store::TableQuota::default(),
        #[cfg(feature = "otel")]
        trace_context: None,
        columns: Vec::new(),
        body_kind: rouse_store::BodyKind::default(),
    })
    .await
    .unwrap();

    // Останавливаем цикл во время transient-сбоев: батч обязан остаться неподтверждённым в WAL.
    let cancel = CancellationToken::new();
    let failing = Arc::new(AlwaysFailEgress);
    let loop_ = DeliveryLoop::new(
        Arc::new(wal.clone()),
        failing,
        DeliveryConfig {
            max_attempts: 2,
            initial_backoff: Duration::from_millis(10),
            idle_poll_interval: Duration::from_millis(5),
            ..Default::default()
        },
        cancel.clone(),
    )
    .unwrap()
    .with_coalesce(no_coalesce());
    let stats = loop_.stats();
    let handle = tokio::spawn(loop_.run());
    tokio::time::sleep(Duration::from_millis(60)).await;
    cancel.cancel();
    handle.await.unwrap();
    assert_eq!(stats.delivered(), 0);
    assert!(stats.retries() >= 1);
    wal.shutdown().await.unwrap();
    drop(wal);

    // Переоткрываем WAL: батч восстанавливается без какого-либо schema registry.
    let wal2 = WalOutbox::open(WalConfig::new(dir.path(), 64 << 20))
        .await
        .unwrap();
    let recovered = wal2.recover().await.unwrap();
    assert_eq!(recovered.replayable_count, 1);

    struct CheckEgress {
        expected_id: BatchId,
    }
    impl Egress for CheckEgress {
        async fn send(&self, batch: EgressBatch) -> Result<DeliveryAck, EgressError> {
            assert_eq!(batch.metadata.format, PayloadFormat::Native);
            assert_eq!(&batch.payload[..2], &[3, 2]); // 3 колонки, 2 строки.
            assert_eq!(batch.dedup_token, self.expected_id.dedup_token());
            Ok(DeliveryAck::delivered(self.expected_id, 2))
        }
    }
    let cancel2 = CancellationToken::new();
    let loop2 = DeliveryLoop::new(
        Arc::new(wal2.clone()),
        Arc::new(CheckEgress {
            expected_id: batch_id,
        }),
        DeliveryConfig {
            idle_poll_interval: Duration::from_millis(5),
            ..Default::default()
        },
        cancel2.clone(),
    )
    .unwrap()
    .with_coalesce(no_coalesce());
    let stats2 = loop2.stats();
    let handle2 = tokio::spawn(loop2.run());
    for _ in 0..100 {
        if stats2.delivered() == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    cancel2.cancel();
    handle2.await.unwrap();
    assert_eq!(stats2.delivered(), 1);
    assert_eq!(wal2.checkpoint().await.unwrap().pending_count, 0);
    wal2.shutdown().await.unwrap();
}

/// Регрессия SOAK-1 на дисковом WAL: 20-секундный сбой ClickHouse исчерпывает `max_attempts`,
/// после чего цикл обязан сам перечитать батч из WAL и доставить его без рестарта процесса.
#[tokio::test]
async fn wal_transient_outage_exhausting_attempts_recovers_without_restart() {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicU64, Ordering};

    struct OutageEgress {
        fail_times: AtomicU64,
        calls: Mutex<Vec<(std::time::Instant, u32)>>,
    }

    impl Egress for OutageEgress {
        async fn send(&self, batch: EgressBatch) -> Result<DeliveryAck, EgressError> {
            let n = self.fail_times.load(Ordering::Relaxed);
            if n > 0 {
                self.fail_times.fetch_sub(1, Ordering::Relaxed);
                self.calls
                    .lock()
                    .unwrap()
                    .push((std::time::Instant::now(), batch.attempt));
                return Err(EgressError::Transient(
                    "clickhouse connection refused".into(),
                ));
            }
            self.calls
                .lock()
                .unwrap()
                .push((std::time::Instant::now(), batch.attempt));
            Ok(DeliveryAck::delivered(batch.metadata.batch_id, 1))
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let (_batch, ipc) = sample_ipc_batch();
    let wal = WalOutbox::open(WalConfig::new(dir.path(), 64 << 20))
        .await
        .unwrap();
    let meta = test_metadata("db.t", PayloadFormat::ArrowIpc, Compression::None, 2);
    wal.append(NewOutboxEntry {
        metadata: meta,
        payload: ipc,
        durability: Durability::GroupSync,
        table_quota: rouse_store::TableQuota::default(),
        #[cfg(feature = "otel")]
        trace_context: None,
        columns: Vec::new(),
        body_kind: rouse_store::BodyKind::default(),
    })
    .await
    .unwrap();

    let egress = Arc::new(OutageEgress {
        fail_times: AtomicU64::new(4),
        calls: Mutex::new(Vec::new()),
    });
    let cancel = CancellationToken::new();
    let loop_ = DeliveryLoop::new(
        Arc::new(wal.clone()),
        egress.clone(),
        DeliveryConfig {
            max_concurrency: 1,
            max_attempts: 4,
            initial_backoff: Duration::from_millis(20),
            max_backoff: Duration::from_millis(80),
            idle_poll_interval: Duration::from_millis(5),
            ..Default::default()
        },
        cancel.clone(),
    )
    .unwrap()
    .with_coalesce(no_coalesce());
    let stats = loop_.stats();
    let handle = tokio::spawn(loop_.run());
    for _ in 0..400 {
        if stats.delivered() == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    cancel.cancel();
    handle.await.unwrap();

    assert_eq!(stats.delivered(), 1);
    assert_eq!(
        stats.retries(),
        4,
        "4 временных сбоя, каждый отложен в reread без сна в слоте (1 ретрай на сбой)"
    );
    assert_eq!(wal.checkpoint().await.unwrap().pending_count, 0);
    {
        let calls = egress.calls.lock().unwrap();
        assert_eq!(
            calls.len(),
            5,
            "4 неудачные попытки + 1 после восстановления"
        );
        assert_eq!(
            calls[4].1, 0,
            "повторный цикл начинает нумерацию попыток с нуля"
        );
        let pause = calls[4].0.duration_since(calls[3].0);
        assert!(
            pause >= Duration::from_millis(8),
            "после исчерпания попыток должна быть пауза перед повторным чтением WAL: {pause:?}"
        );
    }
    wal.shutdown().await.unwrap();
}

fn no_coalesce() -> BatchingConfig {
    BatchingConfig {
        enabled: false,
        ..Default::default()
    }
}

fn docker_available() -> bool {
    std::process::Command::new("docker")
        .args(["image", "inspect", "clickhouse/clickhouse-server:25.8"])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .map(|s| s.success())
        .unwrap_or(false)
}

struct ChContainer {
    id: String,
    port: u16,
}

impl ChContainer {
    fn start() -> Option<Self> {
        let out = std::process::Command::new("docker")
            .args([
                "run",
                "-d",
                "-p",
                "127.0.0.1::8123",
                "-e",
                "CLICKHOUSE_USER=default",
                "-e",
                "CLICKHOUSE_PASSWORD=rouse-test",
                "-e",
                "CLICKHOUSE_DB=rouse_it",
                "clickhouse/clickhouse-server:25.8",
            ])
            .output()
            .ok()?;
        if !out.status.success() {
            return None;
        }
        let id = String::from_utf8(out.stdout).ok()?.trim().to_owned();
        let port_out = std::process::Command::new("docker")
            .args(["port", &id, "8123/tcp"])
            .output()
            .ok()?;
        let mapping = String::from_utf8(port_out.stdout).ok()?;
        let port = mapping.trim().rsplit_once(':')?.1.parse().ok()?;
        let container = Self { id, port };
        for _ in 0..120 {
            if container.http("SELECT 1", b"").0 == 200 {
                return Some(container);
            }
            std::thread::sleep(Duration::from_millis(250));
        }
        None
    }

    fn url(&self) -> String {
        format!("http://127.0.0.1:{}", self.port)
    }

    fn http(&self, query: &str, body: &[u8]) -> (u16, String) {
        let url = format!("{}/?query={}", self.url(), urlencode(query));
        let auth = format!(
            "Authorization: Basic {}",
            base64_basic(b"default:rouse-test")
        );
        let resp = std::process::Command::new("curl")
            .args([
                "-sS",
                "-o",
                "-",
                "-w",
                "\n%{http_code}",
                "-H",
                &auth,
                "-X",
                "POST",
                "--data-binary",
                "@-",
                &url,
            ])
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .and_then(|mut child| {
                use std::io::Write;
                child.stdin.take().unwrap().write_all(body).unwrap();
                child.wait_with_output()
            });
        let Ok(out) = resp else {
            return (0, String::new());
        };
        let text = String::from_utf8_lossy(&out.stdout);
        let Some((body_text, status)) = text.rsplit_once('\n') else {
            return (0, text.into_owned());
        };
        (status.trim().parse().unwrap_or(0), body_text.to_owned())
    }
}

impl Drop for ChContainer {
    fn drop(&mut self) {
        let _ = std::process::Command::new("docker")
            .args(["rm", "-f", &self.id])
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status();
    }
}

fn urlencode(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-' | b' ') {
            if b == b' ' {
                out.push_str("%20");
            } else {
                out.push(char::from(b));
            }
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

fn base64_basic(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for chunk in input.chunks(3) {
        let b0 = chunk[0];
        let b1 = chunk.get(1).copied().unwrap_or(0);
        let b2 = chunk.get(2).copied().unwrap_or(0);
        out.push(char::from(TABLE[usize::from(b0 >> 2)]));
        out.push(char::from(TABLE[usize::from(((b0 & 3) << 4) | (b1 >> 4))]));
        if chunk.len() > 1 {
            out.push(char::from(TABLE[usize::from(((b1 & 15) << 2) | (b2 >> 6))]));
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(char::from(TABLE[usize::from(b2 & 63)]));
        } else {
            out.push('=');
        }
    }
    out
}

#[tokio::test]
async fn clickhouse_live_native_rowbinary_dedup_and_permanent_dlq() {
    if !docker_available() {
        eprintln!("SKIP: docker или образ clickhouse/clickhouse-server:25.8 недоступен");
        return;
    }
    let Some(ch) = ChContainer::start() else {
        eprintln!("SKIP: не удалось запустить контейнер ClickHouse");
        return;
    };

    let (status, body) = ch.http("CREATE DATABASE IF NOT EXISTS rouse_it", b"");
    assert_eq!(status, 200, "{body}");
    let create_sql = r#"CREATE TABLE rouse_it.events (
        id UInt64,
        tag LowCardinality(String),
        val Nullable(Int64)
    ) ENGINE = MergeTree ORDER BY id
    SETTINGS non_replicated_deduplication_window = 10"#;
    let (status, body) = ch.http(create_sql, b"");
    assert_eq!(status, 200, "{body}");

    let egress = Arc::new(
        ClickHouseHttpEgress::new(ClickHouseHttpConfig::new(ch.url(), "default", "rouse-test"))
            .unwrap(),
    );

    for (format, compression) in [
        (PayloadFormat::Native, Compression::Zstd { level: 3 }),
        (PayloadFormat::RowBinary, Compression::Lz4),
    ] {
        let (batch, ipc) = sample_ipc_batch();
        let _ = batch;
        let outbox = Arc::new(InMemoryOutbox::new(1 << 20));
        let meta = test_metadata(
            "rouse_it.events",
            PayloadFormat::ArrowIpc,
            Compression::None,
            2,
        );
        outbox
            .append(NewOutboxEntry {
                metadata: meta,
                payload: ipc,
                durability: Durability::Relaxed,
                table_quota: rouse_store::TableQuota::default(),
                #[cfg(feature = "otel")]
                trace_context: None,
                columns: Vec::new(),
                body_kind: rouse_store::BodyKind::default(),
            })
            .await
            .unwrap();

        let cancel = CancellationToken::new();
        let loop_ = DeliveryLoop::new(
            outbox.clone(),
            egress.clone(),
            DeliveryConfig {
                output_format: format,
                compression,
                idle_poll_interval: Duration::from_millis(5),
                ..Default::default()
            },
            cancel.clone(),
        )
        .unwrap()
        .with_coalesce(no_coalesce());
        let stats = loop_.stats();
        let handle = tokio::spawn(loop_.run());
        for _ in 0..500 {
            if stats.delivered() == 1 {
                break;
            }
            if stats.dlq() > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        cancel.cancel();
        handle.await.unwrap();
        assert_eq!(
            stats.delivered(),
            1,
            "статус для {format:?}: retries={}, dlq={:?}",
            stats.retries(),
            outbox.dlq_entries().unwrap()
        );
    }

    let (status, rows) = ch.http(
        "SELECT id, tag, val FROM rouse_it.events ORDER BY id FORMAT TSV",
        b"",
    );
    assert_eq!(status, 200, "{rows}");
    assert_eq!(
        rows,
        "10\talpha\t\\N\n10\talpha\t\\N\n20\tbeta\t\\N\n20\tbeta\t\\N\n"
    );

    // Повтор с тем же insert_deduplication_token не создаёт дублей.
    let (status, _) = ch.http("TRUNCATE TABLE rouse_it.events", b"");
    assert_eq!(status, 200);
    let (batch, _) = sample_ipc_batch();
    let native = rouse_codec::clickhouse::encode_clickhouse_batch(
        &batch,
        PayloadFormat::Native,
        Compression::None,
    )
    .unwrap();
    let dedup_meta = test_metadata(
        "rouse_it.events",
        PayloadFormat::Native,
        Compression::None,
        2,
    );
    for attempt in 0..2 {
        let mut egress_batch = EgressBatch::new(
            dedup_meta.clone(),
            native.body.clone(),
            attempt,
            EgressTarget::DirectHttp,
        );
        // Фиксируем токен первой попытки для второй.
        egress_batch.dedup_token = "fixed-dedup-token".to_owned();
        let ack = egress.send(egress_batch).await.unwrap();
        assert_eq!(ack.status, AckStatus::Delivered);
    }
    let (_, count) = ch.http("SELECT count() FROM rouse_it.events FORMAT TSV", b"");
    assert_eq!(
        count.trim(),
        "2",
        "дедупликация по insert_deduplication_token"
    );

    // Несуществующая таблица (код 60 UNKNOWN_TABLE) при дефолтном drop_missing_table=true:
    // выброс без DLQ и без ретраев — кадр снят с Outbox (pending_count = 0).
    let outbox = Arc::new(InMemoryOutbox::new(1 << 20));
    let (_, ipc) = sample_ipc_batch();
    outbox
        .append(NewOutboxEntry {
            metadata: test_metadata(
                "rouse_it.missing_table",
                PayloadFormat::ArrowIpc,
                Compression::None,
                2,
            ),
            payload: ipc,
            durability: Durability::Relaxed,
            table_quota: rouse_store::TableQuota::default(),
            #[cfg(feature = "otel")]
            trace_context: None,
            columns: Vec::new(),
            body_kind: rouse_store::BodyKind::default(),
        })
        .await
        .unwrap();
    let cancel = CancellationToken::new();
    let loop_ = DeliveryLoop::new(
        outbox.clone(),
        egress.clone(),
        DeliveryConfig {
            idle_poll_interval: Duration::from_millis(5),
            ..Default::default()
        },
        cancel.clone(),
    )
    .unwrap()
    .with_coalesce(no_coalesce());
    let stats = loop_.stats();
    let handle = tokio::spawn(loop_.run());
    tokio::time::sleep(Duration::from_millis(300)).await;
    cancel.cancel();
    handle.await.unwrap();
    assert_eq!(stats.dlq(), 0, "код 60 не переводит кадр в DLQ");
    assert_eq!(stats.delivered(), 0, "выброс — не успешная доставка в CH");
    assert_eq!(
        outbox.checkpoint().await.unwrap().pending_count,
        0,
        "при дефолте drop_missing_table=true код 60 снят с Outbox без ретрая"
    );

    // Тот же живой CH, но drop_missing_table=false -> отложенный ретрай: кадр остаётся Pending, не в DLQ.
    let outbox2 = Arc::new(InMemoryOutbox::new(1 << 20));
    let (_, ipc2) = sample_ipc_batch();
    outbox2
        .append(NewOutboxEntry {
            metadata: test_metadata(
                "rouse_it.missing_table",
                PayloadFormat::ArrowIpc,
                Compression::None,
                2,
            ),
            payload: ipc2,
            durability: Durability::Relaxed,
            table_quota: rouse_store::TableQuota::default(),
            #[cfg(feature = "otel")]
            trace_context: None,
            columns: Vec::new(),
            body_kind: rouse_store::BodyKind::default(),
        })
        .await
        .unwrap();
    let mut bc_false = no_coalesce();
    bc_false.drop_missing_table = false;
    let cancel2 = CancellationToken::new();
    let loop2 = DeliveryLoop::new(
        outbox2.clone(),
        egress.clone(),
        DeliveryConfig {
            drop_missing_table: false,
            idle_poll_interval: Duration::from_millis(5),
            ..Default::default()
        },
        cancel2.clone(),
    )
    .unwrap()
    .with_coalesce(bc_false);
    let stats2 = loop2.stats();
    let handle2 = tokio::spawn(loop2.run());
    tokio::time::sleep(Duration::from_millis(300)).await;
    cancel2.cancel();
    handle2.await.unwrap();
    assert_eq!(stats2.dlq(), 0);
    assert_eq!(
        outbox2.checkpoint().await.unwrap().pending_count,
        1,
        "при drop_missing_table=false код 60 повторяется и остаётся Pending в Outbox"
    );
}
