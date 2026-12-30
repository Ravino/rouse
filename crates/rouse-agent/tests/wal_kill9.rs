//! Fault-тест M8: реальный OS-процесс `rouse-agent` получает SIGKILL после durable ACK
//! по HTTP, gRPC и UDP. После рестарта на том же каталоге все подтверждённые батчи
//! восстанавливаются из WAL, повтор по `BatchId` идемпотентно дедуплицируется,
//! а payload восстановленных записей побайтово совпадает с отправленным.

#![cfg(unix)]

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{Method, Request, StatusCode};
use hyper_util::rt::TokioIo;
use rouse_core::{BatchId, RouteTarget, SchemaId};
use rouse_proto::v1::ingest_client::IngestClient;
use rouse_proto::v1::{
    BatchMetadata as WireMetadata, Compression as WireCompression, PayloadFormat as WireFormat,
    PushBatchRequest,
};
use rouse_store::{Outbox, OutboxCursor, ReadLimits, WalConfig, WalOutbox};
use tempfile::TempDir;
use tokio::net::{TcpStream, UdpSocket};
use tonic::transport::Channel;

/// Валидный Arrow IPC с одной колонкой Binary: `DeliveryLoop` в живом бинаре не переводит
/// HTTP/gRPC батчи в DLQ по ошибке декодирования, а при закрытом порте CH оставляет их в WAL.
fn deterministic_payload(seed: usize, size: usize) -> Bytes {
    use arrow_array::{ArrayRef, BinaryArray, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use rouse_codec::arrow::encode_arrow_ipc;

    let raw: Vec<u8> = (0..size)
        .map(|i| ((seed * 31 + i * 17) % 251) as u8)
        .collect();
    let schema = std::sync::Arc::new(Schema::new(vec![Field::new(
        "payload",
        DataType::Binary,
        false,
    )]));
    let cols: Vec<ArrayRef> = vec![std::sync::Arc::new(BinaryArray::from(vec![&raw[..]]))];
    let batch = RecordBatch::try_new(schema, cols).unwrap();
    encode_arrow_ipc(&batch).unwrap()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Transport {
    Http,
    Grpc,
    GrpcDedupKey(&'static str),
    Udp,
}

#[derive(Debug, Clone)]
struct AckedBatch {
    id: BatchId,
    sequence: u64,
    payload: Bytes,
    transport: Transport,
}

struct AgentProcess {
    child: Option<Child>,
    log_path: PathBuf,
}

impl AgentProcess {
    async fn spawn(config_path: &Path, log_path: &Path) -> Self {
        let log_file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(log_path)
            .unwrap();
        let child = Command::new(env!("CARGO_BIN_EXE_rouse-agent"))
            .arg("--config")
            .arg(config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::from(log_file))
            .spawn()
            .expect("запуск rouse-agent");
        Self {
            child: Some(child),
            log_path: log_path.to_owned(),
        }
    }

    async fn wait_ready(&mut self, http_addr: SocketAddr, grpc_addr: SocketAddr) {
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            if let Some(status) = self.child.as_mut().unwrap().try_wait().unwrap() {
                let logs = std::fs::read_to_string(&self.log_path).unwrap_or_default();
                panic!("rouse-agent завершился до готовности ({status}):\n{logs}");
            }
            let http_ok = TcpStream::connect(http_addr).await.is_ok();
            let grpc_ok = TcpStream::connect(grpc_addr).await.is_ok();
            if http_ok && grpc_ok {
                return;
            }
            assert!(Instant::now() < deadline, "rouse-agent не поднялся за 15 с");
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    }

    async fn sigkill_and_wait(mut self) {
        let mut child = self.child.take().unwrap();
        let pid = child.id();
        child.kill().expect("отправка SIGKILL");
        let status = child.wait().expect("ожидание завершения");
        assert_eq!(
            status.signal(),
            Some(9),
            "процесс {pid} должен быть убит именно SIGKILL, получено: {status}"
        );
    }

    async fn sigint_graceful(mut self) {
        let mut child = self.child.take().unwrap();
        let pid = child.id();
        let sent = Command::new("kill")
            .arg("-INT")
            .arg(pid.to_string())
            .status()
            .expect("запуск kill -INT");
        assert!(sent.success());
        let status = tokio::task::spawn_blocking(move || {
            let deadline = Instant::now() + Duration::from_secs(10);
            loop {
                if let Some(status) = child.try_wait().expect("try_wait") {
                    return status;
                }
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    panic!("graceful shutdown завис");
                }
                std::thread::sleep(Duration::from_millis(20));
            }
        })
        .await
        .unwrap();
        assert!(
            status.success(),
            "при graceful shutdown ожидался exit 0: {status}"
        );
    }
}

impl Drop for AgentProcess {
    fn drop(&mut self) {
        if let Some(child) = self.child.as_mut() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn reserve_tcp_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

fn write_config(
    path: &Path,
    http_addr: SocketAddr,
    grpc_addr: SocketAddr,
    udp_addr: SocketAddr,
    wal_dir: &Path,
) {
    let config = format!(
        r#"generation = 1
listen_http = "{http_addr}"
outbox_dir = "{}"
max_outbox_bytes = 67108864

[ingress]
listen_grpc = "{grpc_addr}"
max_ingress_bytes = 4194304
max_in_flight_requests = 256
durability = "GroupSync"
retry_after_secs = 1

[ingress.udp]
listen = "{udp_addr}"
max_datagram_bytes = 1400
default_stream = "db.events"
udp_ack = true

[routes."db.events"]
default_pool = "default"
policy = {{ type = "explicit" }}
schema_validation = true

[routes."db.events".shards]
0 = "default"
1 = "default"

[routes."db.events".pools.default]
compression = "None"
max_in_flight = 4

# Доставка в этом тесте не проверяется: закрытый порт 1 не даёт фоновому DeliveryLoop
# вычитать WAL, если на хостовом 127.0.0.1:8123 случайно слушает внешний процесс.
[[routes."db.events".pools.default.replicas]]
endpoint = "http://127.0.0.1:1"
weight = 1

[schemas.1]
id = 1
generation = 1
format = "json_schema"
subject = "db.udp_raw-value"
version = 1
definition = "{{\"type\":\"object\"}}"

[[schemas.1.columns]]
source_path = "payload"
ch_column = "payload"
ch_type = "String"
nullable = false

[routes."db.udp_raw"]
default_pool = "default"
policy = {{ type = "explicit" }}
schema_validation = true

[routes."db.udp_raw".shards]
0 = "default"
1 = "default"

[routes."db.udp_raw".pools.default]
compression = "None"
max_in_flight = 4

[[routes."db.udp_raw".pools.default.replicas]]
endpoint = "http://127.0.0.1:1"
weight = 1
"#,
        wal_dir.display()
    );
    std::fs::write(path, config).unwrap();
}

async fn http_push(addr: SocketAddr, batch_id: BatchId, payload: &[u8]) -> (BatchId, u64, bool) {
    let stream = TcpStream::connect(addr).await.unwrap();
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .unwrap();
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let req = Request::builder()
        .method(Method::POST)
        .uri("/v1/batches")
        .header("x-rouse-table", "db.events@1")
        .header("x-rouse-schema-id", "42")
        .header("x-rouse-format", "arrow_ipc")
        .header("x-rouse-batch-id", batch_id.to_string())
        .header("content-type", "application/octet-stream")
        .body(Full::new(Bytes::copy_from_slice(payload)))
        .unwrap();
    let resp = sender.send_request(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::ACCEPTED);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    let id = json["batch_id"]
        .as_str()
        .unwrap()
        .parse::<BatchId>()
        .unwrap();
    (
        id,
        json["sequence"].as_u64().unwrap(),
        json["deduplicated"].as_bool().unwrap(),
    )
}

fn grpc_request(id: Option<BatchId>, dedup_key: &str, payload: &[u8]) -> PushBatchRequest {
    let batch_id = match (id, dedup_key.is_empty()) {
        (Some(id), _) => id.as_bytes().to_vec(),
        (None, false) => BatchId::from_dedup_key(dedup_key.as_bytes())
            .as_bytes()
            .to_vec(),
        (None, true) => Vec::new(),
    };
    PushBatchRequest {
        metadata: Some(WireMetadata {
            batch_id,
            bundle_hash: vec![0u8; 32],
            schema_id: 42,
            schema_generation: 0,
            route_generation: 0,
            stream: "db.events".to_owned(),
            logical_shard: 1,
            has_explicit_shard: true,
            format: WireFormat::ArrowIpc as i32,
            compression: WireCompression::None as i32,
            compression_level: 0,
            row_count: 1,
            uncompressed_bytes: payload.len() as u64,
            created_at_unix_ms: 0,
            dedup_token: String::new(),
        }),
        payload: payload.to_vec(),
        dedup_key: dedup_key.to_owned(),
    }
}

async fn grpc_push(
    client: &mut IngestClient<Channel>,
    id: Option<BatchId>,
    dedup_key: &str,
    payload: &[u8],
) -> (BatchId, u64, bool) {
    let resp = client
        .push_batch(grpc_request(id, dedup_key, payload))
        .await
        .unwrap()
        .into_inner();
    (
        BatchId::from_slice(&resp.batch_id).unwrap(),
        resp.sequence,
        resp.deduplicated,
    )
}

fn udp_datagram(id: BatchId, payload: &[u8]) -> Vec<u8> {
    let stream = b"db.udp_raw";
    let mut datagram = Vec::with_capacity(3 + 2 + stream.len() + 1 + 16 + payload.len());
    datagram.extend_from_slice(b"RU1");
    datagram.extend_from_slice(&(stream.len() as u16).to_le_bytes());
    datagram.extend_from_slice(stream);
    datagram.push(1);
    datagram.extend_from_slice(id.as_bytes());
    datagram.extend_from_slice(payload);
    datagram
}

async fn udp_push(socket: &UdpSocket, id: BatchId, payload: &[u8]) -> (u8, u64) {
    socket.send(&udp_datagram(id, payload)).await.unwrap();
    let mut buf = [0u8; 64];
    let n = tokio::time::timeout(Duration::from_secs(5), socket.recv(&mut buf))
        .await
        .expect("таймаут UDP ACK")
        .unwrap();
    assert_eq!(n, 29);
    assert_eq!(&buf[0..4], b"RUA1");
    assert_eq!(&buf[4..20], id.as_bytes());
    (buf[20], u64::from_le_bytes(buf[21..29].try_into().unwrap()))
}

async fn resend_and_assert_dedup(
    http_addr: SocketAddr,
    grpc_client: &mut IngestClient<Channel>,
    udp_socket: &UdpSocket,
    batch: &AckedBatch,
) {
    let (returned_id, seq, dedup) = match batch.transport {
        Transport::Http => http_push(http_addr, batch.id, &batch.payload).await,
        Transport::Grpc => grpc_push(grpc_client, Some(batch.id), "", &batch.payload).await,
        Transport::GrpcDedupKey(key) => grpc_push(grpc_client, None, key, &batch.payload).await,
        Transport::Udp => {
            let (status, seq) = udp_push(udp_socket, batch.id, &batch.payload).await;
            assert_eq!(
                status, 2,
                "UDP повтор после рестарта должен вернуть status=2 (dedup)"
            );
            (batch.id, seq, true)
        }
    };
    assert_eq!(returned_id, batch.id, "BatchId изменился после рестарта");
    assert!(
        dedup,
        "повтор батча {} не был распознан как дубликат",
        batch.id
    );
    assert_eq!(
        seq, batch.sequence,
        "дубликат батча {} получил новый sequence вместо исходного",
        batch.id
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agent_sigkill_preserves_acked_batches_and_deduplicates_on_restart() {
    let dir = TempDir::new().unwrap();
    let wal_dir = dir.path().join("outbox");
    let config_path = dir.path().join("agent.toml");
    let log_path = dir.path().join("agent.log");
    let http_addr: SocketAddr = format!("127.0.0.1:{}", reserve_tcp_port()).parse().unwrap();
    let grpc_addr: SocketAddr = format!("127.0.0.1:{}", reserve_tcp_port()).parse().unwrap();
    let udp_addr: SocketAddr = format!("127.0.0.1:{}", reserve_tcp_port()).parse().unwrap();
    write_config(&config_path, http_addr, grpc_addr, udp_addr, &wal_dir);

    let mut agent = AgentProcess::spawn(&config_path, &log_path).await;
    agent.wait_ready(http_addr, grpc_addr).await;

    // Волна 1: подтверждённые HTTP, gRPC (явный ID и dedup_key) и UDP батчи.
    let mut acked = Vec::new();
    let mut seq_cursor = 1u64;
    for i in 0..12usize {
        let id = BatchId::new();
        let payload = deterministic_payload(i, 256 + i * 1024);
        let (rid, seq, dedup) = http_push(http_addr, id, &payload).await;
        assert_eq!((rid, seq, dedup), (id, seq_cursor, false));
        acked.push(AckedBatch {
            id,
            sequence: seq,
            payload,
            transport: Transport::Http,
        });
        seq_cursor += 1;
    }

    let mut grpc_client = IngestClient::connect(format!("http://{grpc_addr}"))
        .await
        .unwrap();
    for i in 0..12usize {
        let id = BatchId::new();
        let payload = deterministic_payload(100 + i, 512 + i * 1536);
        let (rid, seq, dedup) = grpc_push(&mut grpc_client, Some(id), "", &payload).await;
        assert_eq!((rid, seq, dedup), (id, seq_cursor, false));
        acked.push(AckedBatch {
            id,
            sequence: seq,
            payload,
            transport: Transport::Grpc,
        });
        seq_cursor += 1;
    }
    for i in 0..6usize {
        let key: &'static str = [
            "tenant-0", "tenant-1", "tenant-2", "tenant-3", "tenant-4", "tenant-5",
        ][i];
        let id = BatchId::from_dedup_key(key.as_bytes());
        let payload = deterministic_payload(200 + i, 768);
        let (rid, seq, dedup) = grpc_push(&mut grpc_client, None, key, &payload).await;
        assert_eq!((rid, seq, dedup), (id, seq_cursor, false));
        if i == 0 {
            let (dup_id, dup_seq, dup) = grpc_push(&mut grpc_client, None, key, &payload).await;
            assert_eq!((dup_id, dup_seq, dup), (id, seq, true));
        }
        acked.push(AckedBatch {
            id,
            sequence: seq,
            payload,
            transport: Transport::GrpcDedupKey(key),
        });
        seq_cursor += 1;
    }

    let udp_client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    udp_client.connect(udp_addr).await.unwrap();
    for i in 0..6usize {
        let id = BatchId::new();
        // UDP без конверта формата несёт RawLines — шлём текстовую строку под 1-колоночный шаблон.
        let payload = Bytes::from(format!("udp-line-{i}-{id}"));
        let (status, seq) = udp_push(&udp_client, id, &payload).await;
        assert_eq!((status, seq), (1, seq_cursor));
        acked.push(AckedBatch {
            id,
            sequence: seq,
            payload,
            transport: Transport::Udp,
        });
        seq_cursor += 1;
    }

    // Мгновенный SIGKILL сразу после получения ACK (без graceful shutdown).
    agent.sigkill_and_wait().await;

    // Рестарт на том же каталоге: flock снят ядром, WAL восстанавливается, повторы дедуплицируются.
    let mut agent2 = AgentProcess::spawn(&config_path, &log_path).await;
    agent2.wait_ready(http_addr, grpc_addr).await;
    let mut grpc_client2 = IngestClient::connect(format!("http://{grpc_addr}"))
        .await
        .unwrap();
    for batch in &acked {
        resend_and_assert_dedup(http_addr, &mut grpc_client2, &udp_client, batch).await;
    }

    // Новые записи после рестарта продолжают нумерацию без коллизий.
    let mut post_restart = Vec::new();
    for i in 0..4usize {
        let id = BatchId::new();
        let payload = deterministic_payload(400 + i, 1024);
        let (rid, seq, dedup) = http_push(http_addr, id, &payload).await;
        assert_eq!((rid, seq, dedup), (id, seq_cursor, false));
        post_restart.push(AckedBatch {
            id,
            sequence: seq,
            payload,
            transport: Transport::Http,
        });
        seq_cursor += 1;
    }

    // Волна 2: SIGKILL под конкурентной нагрузкой, когда часть запросов ещё в полёте.
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{grpc_addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let base_client = IngestClient::new(channel);
    let mut in_flight = Vec::new();
    for i in 0..24usize {
        let id = BatchId::new();
        let payload = deterministic_payload(500 + i, 2048);
        let req = grpc_request(Some(id), "", &payload);
        let mut client = base_client.clone();
        let handle = tokio::spawn(async move { client.push_batch(req).await });
        in_flight.push((id, payload, handle));
    }
    let mut inflight_acked = Vec::new();
    let mut inflight_pending = Vec::new();
    // Ждём durable ACK хотя бы для 8 запросов, затем убиваем процесс посреди остальных.
    let ack_deadline = Instant::now() + Duration::from_secs(10);
    while in_flight.iter().filter(|(_, _, h)| h.is_finished()).count() < 8 {
        assert!(
            Instant::now() < ack_deadline,
            "8 запросов волны 2 не получили ACK за 10 с"
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    for (id, payload, handle) in in_flight {
        if handle.is_finished() {
            let resp = handle.await.unwrap().unwrap().into_inner();
            assert!(!resp.deduplicated);
            inflight_acked.push(AckedBatch {
                id,
                sequence: resp.sequence,
                payload,
                transport: Transport::Grpc,
            });
        } else {
            inflight_pending.push((id, payload, handle));
        }
    }
    assert!(
        !inflight_acked.is_empty(),
        "часть волны 2 должна была получить ACK до SIGKILL"
    );
    agent2.sigkill_and_wait().await;
    for (_, _, handle) in &mut inflight_pending {
        let _ = handle.await;
    }

    // Третий запуск: проверяем все ACK из обеих волн и неподтверждённые повторяем безопасно.
    let mut agent3 = AgentProcess::spawn(&config_path, &log_path).await;
    agent3.wait_ready(http_addr, grpc_addr).await;
    let mut grpc_client3 = IngestClient::connect(format!("http://{grpc_addr}"))
        .await
        .unwrap();
    let mut next_expected = seq_cursor;
    for batch in &inflight_acked {
        resend_and_assert_dedup(http_addr, &mut grpc_client3, &udp_client, batch).await;
        next_expected = next_expected.max(batch.sequence + 1);
    }
    let mut seen_retried_seqs = std::collections::BTreeSet::new();
    for (id, payload, _) in &inflight_pending {
        let (rid, seq, dedup) = grpc_push(&mut grpc_client3, Some(*id), "", payload).await;
        assert_eq!(rid, *id);
        assert!(
            seen_retried_seqs.insert(seq),
            "коллизия sequence при повторе"
        );
        // Если батч успел записаться до SIGKILL, он дедуплицируется по старому sequence;
        // иначе записывается с новым sequence после всех восстановленных записей.
        // Повтор либо находит pre-kill запись (dedup=true), либо создаёт новую запись
        // после всех восстановленных; в обоих случаях sequence уникален.
        let _ = dedup;
        next_expected = next_expected.max(seq + 1);
    }

    // Graceful shutdown (SIGINT) для снятия блокировки и проверки файлов напрямую.
    agent3.sigint_graceful().await;

    let wal = WalOutbox::open(WalConfig {
        dir: wal_dir.clone(),
        max_wal_bytes: 64 << 20,
        max_frame_bytes: 4 << 20,
        ..WalConfig::default()
    })
    .await
    .expect("открытие WAL после SIGINT");
    let entries = wal
        .read(
            OutboxCursor::default(),
            ReadLimits {
                max_entries: 1000,
                max_bytes: 64 << 20,
            },
        )
        .await
        .unwrap();
    // UDP кадры нормализуются в ArrowIpc; при недоступном ClickHouse все батчи остаются
    // неподтверждёнными в WAL (либо уходят в durable DLQ).
    let dlq_entries = wal.dlq_entries().await.unwrap();
    for dlq in &dlq_entries {
        assert_eq!(dlq.entry.metadata.schema_id, SchemaId(0));
        assert_eq!(dlq.entry.metadata.target, RouteTarget::DefaultPool);
    }

    let mut by_id = BTreeMap::new();
    let mut sequences = std::collections::BTreeSet::new();
    for entry in entries.iter().chain(dlq_entries.iter().map(|d| &d.entry)) {
        assert!(
            by_id.insert(entry.metadata.batch_id, entry).is_none(),
            "дубль BatchId между WAL и DLQ"
        );
        assert!(sequences.insert(entry.sequence), "дыра/дубль sequence");
    }
    let udp_ids: std::collections::HashSet<BatchId> = acked
        .iter()
        .filter(|b| b.transport == Transport::Udp)
        .map(|b| b.id)
        .collect();
    for entry in &entries {
        if udp_ids.contains(&entry.metadata.batch_id) {
            // UDP RawLines нормализован локальным шаблоном schemas.1 (ArrowIpc).
            assert_eq!(entry.metadata.schema_id, SchemaId(1));
            assert_eq!(entry.metadata.target, RouteTarget::DefaultPool);
        } else {
            assert_eq!(entry.metadata.schema_id, SchemaId(42));
            assert_eq!(entry.metadata.target, RouteTarget::Shard(1));
        }
    }
    let expected_total = next_expected - 1;
    assert_eq!(
        sequences,
        (1..=expected_total).collect(),
        "непрерывная нумерация sequence по WAL + DLQ после recovery"
    );
    // После введения нормализации push в Outbox кладётся канонический ArrowIpc, поэтому
    // сверяем логическое содержимое единственной колонки (а не побайтовую схему Arrow IPC).
    fn single_cell_bytes(batch: &arrow_array::RecordBatch) -> &[u8] {
        use arrow_array::{BinaryArray, StringArray};
        assert_eq!(batch.num_columns(), 1);
        assert_eq!(batch.num_rows(), 1);
        if let Some(arr) = batch.column(0).as_any().downcast_ref::<BinaryArray>() {
            arr.value(0)
        } else if let Some(arr) = batch.column(0).as_any().downcast_ref::<StringArray>() {
            arr.value(0).as_bytes()
        } else {
            panic!(
                "неожиданный тип колонки {:?}",
                batch.schema().field(0).data_type()
            );
        }
    }

    for batch in acked
        .iter()
        .chain(post_restart.iter())
        .chain(inflight_acked.iter())
    {
        let stored = by_id
            .get(&batch.id)
            .unwrap_or_else(|| panic!("потерян ACKнутый батч {}", batch.id));
        assert_eq!(stored.sequence, batch.sequence);
        let stored_cell =
            single_cell_bytes(&rouse_codec::arrow::decode_arrow_ipc(&stored.payload).unwrap())
                .to_vec();
        let expected_cell = if batch.transport == Transport::Udp {
            batch.payload.to_vec()
        } else {
            single_cell_bytes(&rouse_codec::arrow::decode_arrow_ipc(&batch.payload).unwrap())
                .to_vec()
        };
        assert_eq!(
            stored_cell, expected_cell,
            "payload батча {} повреждён",
            batch.id
        );
    }
    for (id, payload, _) in &inflight_pending {
        if let Some(stored) = by_id.get(id) {
            let stored_cell =
                single_cell_bytes(&rouse_codec::arrow::decode_arrow_ipc(&stored.payload).unwrap())
                    .to_vec();
            let expected_cell =
                single_cell_bytes(&rouse_codec::arrow::decode_arrow_ipc(payload).unwrap()).to_vec();
            assert_eq!(stored_cell, expected_cell);
        }
    }

    for entry in &entries {
        wal.mark_delivered(entry.metadata.batch_id).await.unwrap();
    }
    assert_eq!(wal.used_bytes(), 0);
    let cp = wal.checkpoint().await.unwrap();
    assert_eq!(cp.pending_count, 0);
    assert_eq!(cp.pending_bytes, 0);
    assert_eq!(cp.contiguous_sequence, expected_total);
    wal.shutdown().await.unwrap();
}
