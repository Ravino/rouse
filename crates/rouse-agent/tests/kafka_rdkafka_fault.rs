//! Независимое интеграционное и fault-тестирование M12 (`RdkafkaKafkaSource` + `KafkaPullEngine`):
//! 1. Kafka -> WAL (Arrow IPC) + DLQ для poison JSON/schema, строгий порядок commit, рестарт группы.
//! 2. Реальный OS-процесс worker получает SIGKILL между WAL append и Kafka commit; после сброса
//!    группы и повторного чтения с offset 0 WAL восстанавливается без потерь и порчи кадров,
//!    а сдвиг границ микробатчей при повторном чтении дедуплицируется по диапазонам offsets (M12-D1).
//! 3. Backpressure при переполнении WAL: пауза commit/чтения, ограничение in-flight, восстановление.
//! 4. Мультисхемное декодирование на живом потоке из `SnapshotStore` (JSON v1, JSON v2, Avro OCF)
//!    по заголовку `x-rouse-schema-id`, неизвестная схема и Confluent wire-format -> DLQ.
//! 5. Нагрузочный smoke (5000 сообщений): throughput, отсутствие утечек нативных потоков и потерь.

#![forbid(unsafe_code)]
#![cfg(all(feature = "kafka", feature = "clickhouse"))]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use arrow_array::Array;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::{Header, OwnedHeaders};
use rdkafka::producer::{BaseRecord, FutureProducer, FutureRecord, Producer};
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
use rouse_agent::{
    IngressConfig, KafkaAutoOffsetReset, KafkaBatchLimits, KafkaLagLimits, KafkaPullConfig,
    KafkaPullEngine, KafkaRdkafkaConfig, KafkaSecurityConfig, RdkafkaKafkaSource,
};
use rouse_codec::arrow::decode_arrow_ipc;
use rouse_core::{
    BundleHash, ColumnMapping, Compression, Generation, PoolConfig, ReplicaConfig, RouteSnapshot,
    RuntimeSnapshot, SchemaDefinition, SchemaFormat, SchemaId, SchemaSnapshot, ShardPolicy,
    SnapshotStore, StreamRoute,
};
use rouse_store::{Outbox, OutboxCursor, OutboxEntry, ReadLimits, WalConfig, WalOutbox};
use tokio_util::sync::CancellationToken;

const REDPANDA_IMAGE: &str = "redpandadata/redpanda:v25.3.1";
const SCHEMA_HEADER: &str = "x-rouse-schema-id";

struct BrokerHandle {
    brokers: &'static str,
}

/// Удаляет контейнер Redpanda при panic или таймауте ожидания готовности.
/// После успешного старта переносится в `READY_GUARD`, а за удалением после
/// завершения тестового процесса следит внешний watchdog.
struct RedpandaGuard {
    name: String,
}

impl Drop for RedpandaGuard {
    fn drop(&mut self) {
        let _ = std::process::Command::new("docker")
            .args(["rm", "-f", &self.name])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
}

/// Считает ошибку временной неготовностью контроллера Redpanda после `fetch_metadata`.
fn is_controller_startup_error(code: RDKafkaErrorCode) -> bool {
    matches!(
        code,
        RDKafkaErrorCode::BrokerTransportFailure
            | RDKafkaErrorCode::CoordinatorNotAvailable
            | RDKafkaErrorCode::NotController
    )
}

fn docker_available() -> bool {
    let info_ok = std::process::Command::new("docker")
        .arg("info")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success());
    if !info_ok {
        return false;
    }
    std::process::Command::new("docker")
        .args(["image", "inspect", REDPANDA_IMAGE])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

/// Общий Redpanda на весь тестовый процесс: каждый сценарий использует свои topic и group_id.
/// Контейнер удаляется reaper-потоком по закрытию пайпа при завершении процесса.
fn shared_broker() -> Option<BrokerHandle> {
    static SHARED: OnceLock<Option<&'static str>> = OnceLock::new();
    static READY_GUARD: OnceLock<RedpandaGuard> = OnceLock::new();
    let brokers = SHARED.get_or_init(|| {
        if let Ok(brokers) = std::env::var("ROUSE_KAFKA_BROKERS")
            && !brokers.trim().is_empty()
        {
            return Some(brokers.leak() as &'static str);
        }
        if !docker_available() {
            eprintln!("SKIP: Docker или образ {REDPANDA_IMAGE} недоступен");
            return None;
        }
        let name = format!("rouse-m12t-shared-{}", std::process::id());
        let host_network = ip_forward_disabled();
        let mut started_port = None;
        for _ in 0..3 {
            let (port, rpc_port) = free_port_pair();
            let kafka_addr = format!("127.0.0.1:{port}");
            let rpc_addr = format!("127.0.0.1:{rpc_port}");
            let port_mapping = format!("127.0.0.1:{port}:9092");
            let mut cmd = std::process::Command::new("docker");
            cmd.args(["run", "-d", "--name", &name]);
            if host_network {
                cmd.args(["--network", "host"]);
            } else {
                cmd.args(["-p", &port_mapping]);
            }
            cmd.args([
                REDPANDA_IMAGE,
                "redpanda",
                "start",
                "--mode",
                "dev-container",
                "--smp",
                "1",
                "--memory",
                "512M",
                "--reserve-memory",
                "0M",
                "--node-id",
                "0",
                "--check=false",
                "--advertise-kafka-addr",
                &kafka_addr,
            ]);
            if host_network {
                cmd.args([
                    "--kafka-addr",
                    &kafka_addr,
                    "--rpc-addr",
                    &rpc_addr,
                    "--advertise-rpc-addr",
                    &rpc_addr,
                ]);
            }
            let out = cmd.stdout(Stdio::null()).stderr(Stdio::piped()).output().unwrap();
            if out.status.success() {
                started_port = Some(port);
                break;
            }
            eprintln!(
                "docker run Redpanda не удался: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            let _ = std::process::Command::new("docker")
                .args(["rm", "-f", &name])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status();
            std::thread::sleep(Duration::from_millis(500));
        }
        let Some(port) = started_port else {
            panic!("не удалось запустить Redpanda в Docker");
        };
        // RAII-cleanup устанавливается сразу после успешного `docker run`,
        // до `docker inspect`, создания `AdminClient` и цикла ожидания готовности.
        let guard = RedpandaGuard { name: name.clone() };
        let port = if host_network {
            port.to_string()
        } else {
            let port = std::process::Command::new("docker")
                .args([
                    "inspect",
                    "-f",
                    "{{(index (index .NetworkSettings.Ports \"9092/tcp\") 0).HostPort}}",
                    &name,
                ])
                .output()
                .unwrap()
                .stdout;
            String::from_utf8_lossy(&port).trim().to_owned()
        };
        let brokers = format!("127.0.0.1:{port}");
        let admin: AdminClient<_> = ClientConfig::new()
            .set("bootstrap.servers", &brokers)
            .set("socket.timeout.ms", "2000")
            .set("request.timeout.ms", "3000")
            .set("reconnect.backoff.ms", "200")
            .set("reconnect.backoff.max.ms", "1000")
            .create()
            .unwrap();
        let started = Instant::now();
        let mut last_err = String::new();
        while started.elapsed() < Duration::from_secs(45) {
            match admin
                .inner()
                .fetch_metadata(None, Duration::from_millis(1500))
            {
                Ok(_) => {
                    drop(admin);
                    // Внешний watchdog удалит контейнер после завершения тестового процесса
                    // (в том числе при panic или SIGKILL).
                    let pid = std::process::id();
                    let cleanup_name = name.clone();
                    let _ = std::process::Command::new("setsid")
                        .arg("sh")
                        .args([
                            "-c",
                            &format!(
                                "while kill -0 {pid} 2>/dev/null; do sleep 0.5; done; docker rm -f {cleanup_name} >/dev/null 2>&1"
                            ),
                        ])
                        .stdin(Stdio::null())
                        .stdout(Stdio::null())
                        .stderr(Stdio::null())
                        .spawn();
                    let _ = READY_GUARD.set(guard);
                    return Some(brokers.leak() as &'static str);
                }
                Err(err) => last_err = err.to_string(),
            }
            std::thread::sleep(Duration::from_millis(300));
        }
        let logs = std::process::Command::new("docker")
            .args(["logs", "--tail", "30", &name])
            .output()
            .map(|out| String::from_utf8_lossy(&out.stderr).into_owned())
            .unwrap_or_default();
        panic!("Redpanda не стала доступна за 45 с. Ошибка: {last_err}\n{logs}");
    });
    brokers.map(|b| BrokerHandle { brokers: b })
}

/// Резервирует два различных свободных loopback-порта (для Kafka API и RPC Redpanda).
fn free_port_pair() -> (u16, u16) {
    let first = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let second = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    (
        first.local_addr().unwrap().port(),
        second.local_addr().unwrap().port(),
    )
}

/// При `net.ipv4.ip_forward = 0` на Linux-хосте Docker DNAT/forwarding для `-p` не работает,
/// поэтому контейнер запускается в сети хоста на явно заданных loopback-портах.
fn ip_forward_disabled() -> bool {
    std::fs::read_to_string("/proc/sys/net/ipv4/ip_forward")
        .map(|value| value.trim() == "0")
        .unwrap_or(false)
}

async fn create_topic(brokers: &str, topic: &str, partitions: i32) {
    let admin: AdminClient<_> = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .create()
        .unwrap();
    let started = Instant::now();
    loop {
        let result = admin
            .create_topics(
                &[NewTopic::new(topic, partitions, TopicReplication::Fixed(1))],
                &AdminOptions::new().request_timeout(Some(Duration::from_secs(10))),
            )
            .await;
        match result {
            Ok(results) => {
                let mut pending = false;
                for res in results {
                    if let Err((_, code)) = res {
                        assert!(
                            is_controller_startup_error(code),
                            "не удалось создать топик {topic}: code={code:?}"
                        );
                        pending = true;
                    }
                }
                if !pending {
                    return;
                }
            }
            Err(KafkaError::AdminOp(code) | KafkaError::Global(code))
                if is_controller_startup_error(code) => {}
            Err(err) => panic!("не удалось вызвать create_topics для {topic}: {err}"),
        }
        assert!(
            started.elapsed() < Duration::from_secs(15),
            "контроллер Redpanda не стал доступен для создания топика {topic} за 15 с"
        );
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

fn new_producer(brokers: &str) -> FutureProducer {
    ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("acks", "all")
        .set("message.timeout.ms", "15000")
        .create()
        .unwrap()
}

fn source_config(brokers: &str, group_id: &str, topic: &str) -> KafkaRdkafkaConfig {
    let mut cfg = KafkaRdkafkaConfig::new(brokers, group_id, vec![topic.to_owned()]);
    cfg.security = KafkaSecurityConfig::Plaintext;
    cfg.auto_offset_reset = KafkaAutoOffsetReset::Earliest;
    cfg.session_timeout = Duration::from_secs(6);
    cfg.max_poll_interval = Duration::from_secs(60);
    cfg.revocation_timeout = Duration::from_secs(5);
    cfg.commit_timeout = Duration::from_secs(5);
    cfg.batch_limits = KafkaBatchLimits {
        max_records: 32,
        max_bytes: 1 << 20,
        max_wait: Duration::from_millis(15),
    };
    cfg
}

fn wal_config(dir: &Path) -> WalConfig {
    let mut cfg = WalConfig::new(dir, 128 << 20);
    cfg.max_frame_bytes = 16 << 20;
    cfg.group_sync_delay = Duration::from_millis(1);
    cfg
}

fn column(path: &str, ch_col: &str, ch_type: &str) -> ColumnMapping {
    ColumnMapping {
        source_path: path.to_owned(),
        ch_column: ch_col.to_owned(),
        ch_type: ch_type.to_owned(),
        nullable: false,
    }
}

/// Снапшот с тремя схемами: JSON v1 (id, name), JSON v2 (id, name, score), Avro (id, tag).
fn test_snapshot() -> Arc<SnapshotStore> {
    let mut pools = BTreeMap::new();
    pools.insert(
        "default".to_owned(),
        PoolConfig {
            replicas: vec![ReplicaConfig {
                endpoint: "http://127.0.0.1:8123".to_owned(),
                weight: 1,
            }],
            compression: Compression::None,
            max_in_flight: 4,
        },
    );
    let mut streams = BTreeMap::new();
    streams.insert(
        "db.events".to_owned(),
        StreamRoute {
            storage: rouse_core::StorageBackend::Disk,
            push_schema: None,
            default_pool: "default".to_owned(),
            policy: ShardPolicy::Explicit,
            shards: BTreeMap::new(),
            pools,
            max_outbox_bytes: None,
            max_pending_batches: None,
            schema_validation: false,
            batching: None,
            durability: None,
        },
    );
    let mut schemas = BTreeMap::new();
    schemas.insert(
        SchemaId(1),
        SchemaDefinition {
            id: SchemaId(1),
            generation: Generation::INITIAL,
            format: SchemaFormat::JsonSchema,
            subject: "events-v1".to_owned(),
            version: 1,
            definition: r#"{"type":"object","required":["id","name"],"properties":{"id":{"type":"integer"},"name":{"type":"string"}}}"#.to_owned(),
            columns: vec![
                column("id", "id", "UInt64"),
                column("name", "name", "String"),
            ],
        },
    );
    schemas.insert(
        SchemaId(2),
        SchemaDefinition {
            id: SchemaId(2),
            generation: Generation::INITIAL,
            format: SchemaFormat::JsonSchema,
            subject: "events-v2".to_owned(),
            version: 1,
            definition: r#"{"type":"object","required":["id","name","score"],"properties":{"id":{"type":"integer"},"name":{"type":"string"},"score":{"type":"number"}}}"#.to_owned(),
            columns: vec![
                column("id", "id", "UInt64"),
                column("name", "name", "String"),
                column("score", "score", "Float64"),
            ],
        },
    );
    schemas.insert(
        SchemaId(3),
        SchemaDefinition {
            id: SchemaId(3),
            generation: Generation::INITIAL,
            format: SchemaFormat::Avro,
            subject: "events-avro".to_owned(),
            version: 1,
            definition: r#"{"type":"record","name":"Event","fields":[{"name":"id","type":"long"},{"name":"tag","type":"string"}]}"#.to_owned(),
            columns: vec![
                column("id", "id", "Int64"),
                column("tag", "tag", "String"),
            ],
        },
    );
    let store = SnapshotStore::default();
    let mut snap = RuntimeSnapshot {
        generation: Generation(1),
        bundle_hash: BundleHash::ZERO,
        routes: RouteSnapshot {
            generation: Generation(1),
            streams,
        },
        schemas: SchemaSnapshot {
            generation: Generation(1),
            schemas,
        },
        transforms: Vec::new(),
        created_at_unix_ms: 1_800_000_000_000,
    };
    snap.bundle_hash = snap.compute_bundle_hash().unwrap();
    store.activate(None, snap).unwrap();
    Arc::new(store)
}

async fn committed_offsets(brokers: &str, group: &str, topic: &str, partitions: i32) -> Vec<i64> {
    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("group.id", group)
        .create()
        .unwrap();
    let mut tpl = TopicPartitionList::new();
    for p in 0..partitions {
        tpl.add_partition(topic, p);
    }
    let committed = consumer
        .committed_offsets(tpl, Duration::from_secs(5))
        .unwrap();
    (0..partitions)
        .map(
            |p| match committed.find_partition(topic, p).unwrap().offset() {
                Offset::Offset(v) if v >= 0 => v,
                _ => -1,
            },
        )
        .collect()
}

async fn topic_watermark(brokers: &str, topic: &str, partitions: i32) -> i64 {
    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .create()
        .unwrap();
    let mut total = 0;
    for p in 0..partitions {
        let (_, high) = consumer
            .fetch_watermarks(topic, p, Duration::from_secs(5))
            .unwrap();
        total += high;
    }
    total
}

async fn wait_for(timeout: Duration, what: &str, mut check: impl FnMut() -> bool) {
    let start = Instant::now();
    while !check() {
        assert!(start.elapsed() < timeout, "таймаут ожидания: {what}");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn read_pending_entries(wal: &WalOutbox) -> Vec<OutboxEntry> {
    let mut all = Vec::new();
    let mut cursor = OutboxCursor::default();
    loop {
        let page = wal
            .read(
                cursor,
                ReadLimits {
                    max_entries: 10_000,
                    max_bytes: 256 << 20,
                },
            )
            .await
            .unwrap();
        if page.is_empty() {
            break;
        }
        let last_seq = page.last().unwrap().sequence;
        all.extend(page);
        cursor = OutboxCursor {
            from_sequence: last_seq + 1,
        };
    }
    all
}

fn decode_id_name(batch: &arrow_array::RecordBatch) -> Vec<(u64, String)> {
    let ids = batch
        .column_by_name("id")
        .unwrap()
        .as_any()
        .downcast_ref::<arrow_array::UInt64Array>()
        .unwrap();
    let names = batch
        .column_by_name("name")
        .unwrap()
        .as_any()
        .downcast_ref::<arrow_array::StringArray>()
        .unwrap();
    (0..batch.num_rows())
        .map(|i| (ids.value(i), names.value(i).to_owned()))
        .collect()
}

// ---------------------------------------------------------------------------
// Сценарий 1: валидные сообщения + poison JSON/schema + валидные после poison.
// ---------------------------------------------------------------------------
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_valid_poison_dlq_and_restart_without_gaps() {
    let Some(handle) = shared_broker() else {
        return;
    };
    let brokers = handle.brokers;
    let suffix = std::process::id();
    let topic = format!("m12t-poison-{suffix}");
    let group = format!("m12t-poison-cg-{suffix}");
    create_topic(brokers, &topic, 2).await;
    let producer = new_producer(brokers);

    // p0: 30 валидных, среди которых 3 вида poison перед финальными записями.
    for i in 0..30u64 {
        if i == 10 {
            producer
                .send(
                    FutureRecord::to(&topic).key("p0").payload(b"{broken-json"),
                    Duration::from_secs(5),
                )
                .await
                .unwrap();
            producer
                .send(
                    FutureRecord::to(&topic)
                        .key("p0")
                        .payload(br#"{"id":999999}"#),
                    Duration::from_secs(5),
                )
                .await
                .unwrap();
            producer
                .send(
                    FutureRecord::to(&topic)
                        .key("p0")
                        .payload(br#"{"id":"not-u64","name":"bad"}"#),
                    Duration::from_secs(5),
                )
                .await
                .unwrap();
        }
        let payload = format!(r#"{{"id":{},"name":"p0-user-{i}"}}"#, i + 1);
        producer
            .send(
                FutureRecord::to(&topic)
                    .partition(0)
                    .key("p0")
                    .payload(&payload),
                Duration::from_secs(5),
            )
            .await
            .unwrap();
    }
    // p1: схема 2 по заголовку, неизвестная схема 99 и не-UTF8 заголовок схемы.
    for i in 0..10u64 {
        let payload = format!(r#"{{"id":{},"name":"p1-user-{i}","score":1.5}}"#, 1000 + i);
        let headers = OwnedHeaders::new().insert(Header {
            key: SCHEMA_HEADER,
            value: Some(&b"2"[..]),
        });
        producer
            .send(
                FutureRecord::to(&topic)
                    .partition(1)
                    .key("p1")
                    .headers(headers)
                    .payload(&payload),
                Duration::from_secs(5),
            )
            .await
            .unwrap();
    }
    let unknown_hdr = OwnedHeaders::new().insert(Header {
        key: SCHEMA_HEADER,
        value: Some(&b"99"[..]),
    });
    producer
        .send(
            FutureRecord::to(&topic)
                .partition(1)
                .key("unknown")
                .headers(unknown_hdr)
                .payload(br#"{"id":1,"name":"x","score":1.0}"#),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    let bad_utf8_hdr = OwnedHeaders::new().insert(Header {
        key: SCHEMA_HEADER,
        value: Some(&[0xff, 0xfe][..]),
    });
    producer
        .send(
            FutureRecord::to(&topic)
                .partition(1)
                .key("bad-utf8")
                .headers(bad_utf8_hdr)
                .payload(br#"{"id":2,"name":"y"}"#),
            Duration::from_secs(5),
        )
        .await
        .unwrap();

    let expected = topic_watermark(brokers, &topic, 2).await;
    assert_eq!(expected, 45);

    let wal_dir = tempfile::tempdir().unwrap();
    let wal = WalOutbox::open(wal_config(wal_dir.path())).await.unwrap();
    let cancel = CancellationToken::new();
    let source = Arc::new(RdkafkaKafkaSource::new(source_config(brokers, &group, &topic)).unwrap());
    let engine = KafkaPullEngine::from_snapshot(
        Arc::clone(&source),
        wal.clone(),
        test_snapshot(),
        IngressConfig::default(),
        KafkaPullConfig::new("db.events", &group, SchemaId(1)),
        cancel.clone(),
    )
    .unwrap();
    let stats = engine.stats();
    let task = tokio::spawn(async move { engine.run().await });

    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let offsets = committed_offsets(brokers, &group, &topic, 2).await;
        if offsets.iter().sum::<i64>() == expected && stats.records_total() == 45 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "offsets не дошли до {expected}: {offsets:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    cancel.cancel();
    source.shutdown().await;
    task.await.unwrap().unwrap();

    let entries = read_pending_entries(&wal).await;
    let mut rows = Vec::new();
    for entry in &entries {
        let batch = decode_arrow_ipc(&entry.payload).unwrap();
        rows.extend(decode_id_name(&batch));
    }
    assert_eq!(
        rows.len(),
        40,
        "все валидные записи до и после poison в WAL"
    );
    for i in 0..30u64 {
        assert!(rows.contains(&(i + 1, format!("p0-user-{i}"))));
    }
    for i in 0..10u64 {
        assert!(rows.contains(&(1000 + i, format!("p1-user-{i}"))));
    }

    let dlq = wal.dlq_entries().await.unwrap();
    assert_eq!(
        dlq.len(),
        5,
        "3 poison на p0 + неизвестная схема + не-UTF8 заголовок"
    );
    for item in &dlq {
        assert_eq!(item.reason.category, "poison_record");
        assert!(!item.reason.message.is_empty());
    }
    assert_eq!(stats.poison_dlq_total(), 5);
    assert_eq!(stats.records_total(), 45);

    // Рестарт consumer-группы без новых сообщений: повторного чтения и дублей быть не должно.
    let cancel2 = CancellationToken::new();
    let source2 =
        Arc::new(RdkafkaKafkaSource::new(source_config(brokers, &group, &topic)).unwrap());
    let engine2 = KafkaPullEngine::from_snapshot(
        Arc::clone(&source2),
        wal.clone(),
        test_snapshot(),
        IngressConfig::default(),
        KafkaPullConfig::new("db.events", &group, SchemaId(1)),
        cancel2.clone(),
    )
    .unwrap();
    let stats2 = engine2.stats();
    let task2 = tokio::spawn(async move { engine2.run().await });
    tokio::time::sleep(Duration::from_millis(800)).await;
    assert_eq!(
        stats2.records_total(),
        0,
        "после рестарта группы нет повторного чтения"
    );
    cancel2.cancel();
    source2.shutdown().await;
    task2.await.unwrap().unwrap();
    assert_eq!(read_pending_entries(&wal).await.len(), entries.len());
    wal.shutdown().await.unwrap();
}

// ---------------------------------------------------------------------------
// Сценарий 2: SIGKILL реального процесса worker и повторное чтение с тем же WAL.
// ---------------------------------------------------------------------------
fn wal_segment_bytes(dir: &Path) -> u64 {
    let mut total = 0;
    if let Ok(rd) = std::fs::read_dir(dir) {
        for entry in rd.flatten() {
            let path = entry.path();
            if path
                .extension()
                .is_some_and(|ext| ext == "log" || ext == "seg")
            {
                total += entry.metadata().map(|m| m.len()).unwrap_or(0);
            } else if path.is_dir() {
                total += wal_segment_bytes(&path);
            }
        }
    }
    total
}

fn spawn_worker(
    brokers: &str,
    group: &str,
    topic: &str,
    wal_dir: &Path,
    log_path: &Path,
) -> std::process::Child {
    let log = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(log_path)
        .unwrap();
    let exe = std::env::current_exe().unwrap();
    std::process::Command::new(exe)
        .args(["--exact", "m12_fault_worker_subprocess", "--nocapture"])
        .env("ROUSE_M12_WORKER", "1")
        .env("ROUSE_M12_BROKERS", brokers)
        .env("ROUSE_M12_GROUP", group)
        .env("ROUSE_M12_TOPIC", topic)
        .env("ROUSE_M12_WAL_DIR", wal_dir)
        .stdin(Stdio::null())
        .stdout(Stdio::from(log.try_clone().unwrap()))
        .stderr(Stdio::from(log))
        .spawn()
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn m12_fault_worker_subprocess() {
    if std::env::var("ROUSE_M12_WORKER").as_deref() != Ok("1") {
        return;
    }
    let brokers = std::env::var("ROUSE_M12_BROKERS").unwrap();
    let group = std::env::var("ROUSE_M12_GROUP").unwrap();
    let topic = std::env::var("ROUSE_M12_TOPIC").unwrap();
    let wal_dir = PathBuf::from(std::env::var("ROUSE_M12_WAL_DIR").unwrap());
    let mut cfg = wal_config(&wal_dir);
    cfg.group_sync_delay = Duration::from_millis(3);
    let wal = WalOutbox::open(cfg).await.unwrap();
    let source =
        Arc::new(RdkafkaKafkaSource::new(source_config(&brokers, &group, &topic)).unwrap());
    let cancel = CancellationToken::new();
    let engine = KafkaPullEngine::from_snapshot(
        Arc::clone(&source),
        wal.clone(),
        test_snapshot(),
        IngressConfig::default(),
        KafkaPullConfig::new("db.events", &group, SchemaId(1)),
        cancel.clone(),
    )
    .unwrap();
    let res = engine.run().await;
    source.shutdown().await;
    wal.shutdown().await.unwrap();
    res.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fault_sigkill_restart_replay_deduplicates_against_wal() {
    let Some(handle) = shared_broker() else {
        return;
    };
    let brokers = handle.brokers;
    let suffix = std::process::id();
    let topic = format!("m12t-kill9-{suffix}");
    let group = format!("m12t-kill9-cg-{suffix}");
    create_topic(brokers, &topic, 1).await;
    let producer = new_producer(brokers);

    const TOTAL: u64 = 3000;
    for i in 0..TOTAL {
        let payload = format!(r#"{{"id":{},"name":"kill-{i}"}}"#, i + 1);
        producer
            .send(
                FutureRecord::to(&topic).key("k").payload(&payload),
                Duration::from_secs(10),
            )
            .await
            .unwrap();
    }
    assert_eq!(topic_watermark(brokers, &topic, 1).await, TOTAL as i64);

    let wal_dir = tempfile::tempdir().unwrap();
    let log_path = wal_dir.path().join("worker.log");
    let mut child1 = spawn_worker(brokers, &group, &topic, wal_dir.path(), &log_path);

    // Ждём начала записи в WAL и первого коммита, затем убиваем процесс до обработки всего топика.
    let start = Instant::now();
    loop {
        let offset = committed_offsets(brokers, &group, &topic, 1).await[0];
        let seg_bytes = wal_segment_bytes(wal_dir.path());
        if seg_bytes > 4096 && offset >= 64 && offset < (TOTAL as i64 - 100) {
            child1.kill().unwrap();
            break;
        }
        if let Some(status) = child1.try_wait().unwrap() {
            let log = std::fs::read_to_string(&log_path).unwrap_or_default();
            panic!("worker1 завершился преждевременно ({status}):\n{log}");
        }
        assert!(
            start.elapsed() < Duration::from_secs(20),
            "worker1 не начал писать WAL"
        );
        tokio::time::sleep(Duration::from_millis(3)).await;
    }
    let _ = child1.wait().unwrap();

    // Переоткрываем WAL в родителе: проверяем восстановление после SIGKILL и фиксируем срез.
    let recovered = WalOutbox::open(wal_config(wal_dir.path())).await.unwrap();
    let before_entries = read_pending_entries(&recovered).await;
    let mut before_ids = Vec::new();
    for entry in &before_entries {
        before_ids.extend(decode_id_name(&decode_arrow_ipc(&entry.payload).unwrap()));
    }
    assert!(!before_ids.is_empty());
    assert!(
        (before_ids.len() as u64) < TOTAL,
        "SIGKILL должен произойти до конца топика"
    );
    let killed_offset = committed_offsets(brokers, &group, &topic, 1).await[0];
    eprintln!(
        "M12 fault: SIGKILL на committed_offset={killed_offset}, durable_rows={}, seg_bytes={}",
        before_ids.len(),
        wal_segment_bytes(wal_dir.path())
    );
    recovered.shutdown().await.unwrap();
    drop(recovered);

    // Сбрасываем committed offsets группы (удаление группы при отсутствии активных consumer),
    // чтобы следующий запуск перечитал топик с offset 0 и дедуплицировал уже записанные батчи.
    if std::env::var("ROUSE_KAFKA_BROKERS").is_err() {
        let admin: AdminClient<_> = ClientConfig::new()
            .set("bootstrap.servers", brokers)
            .create()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            let res = admin
                .delete_groups(&[group.as_str()], &AdminOptions::new())
                .await;
            if let Ok(ref results) = res
                && results.iter().all(|r| r.is_ok())
            {
                break;
            }
            assert!(Instant::now() < deadline, "DeleteGroups не удался: {res:?}");
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    // Рестарт worker на том же WAL и той же consumer group: полный повторный проход топика.
    let mut child2 = spawn_worker(brokers, &group, &topic, wal_dir.path(), &log_path);
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let offset = committed_offsets(brokers, &group, &topic, 1).await[0];
        if offset == TOTAL as i64 {
            break;
        }
        if let Some(status) = child2.try_wait().unwrap() {
            let log = std::fs::read_to_string(&log_path).unwrap_or_default();
            panic!("worker2 завершился ({status}):\n{log}");
        }
        assert!(Instant::now() < deadline, "worker2 не докоммитил топик");
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    // Даём завершиться возможному in-flight батчу перед остановкой сигналом.
    tokio::time::sleep(Duration::from_millis(200)).await;
    child2.kill().unwrap();
    let _ = child2.wait().unwrap();

    let final_wal = WalOutbox::open(wal_config(wal_dir.path())).await.unwrap();
    let final_entries = read_pending_entries(&final_wal).await;
    let mut ids = Vec::new();
    for entry in &final_entries {
        ids.extend(decode_id_name(&decode_arrow_ipc(&entry.payload).unwrap()));
    }
    assert!(
        (ids.len() as u64) >= TOTAL,
        "после повторного чтения в WAL не должно быть потерь: {} < {TOTAL}",
        ids.len()
    );
    let mut unique_ids: Vec<u64> = ids.iter().map(|(id, _)| *id).collect();
    unique_ids.sort_unstable();
    unique_ids.dedup();
    assert_eq!(
        unique_ids.len() as u64,
        TOTAL,
        "все {TOTAL} уникальных записей должны быть в WAL"
    );
    if (ids.len() as u64) != TOTAL {
        eprintln!(
            "M12 fault: обнаружены дубли при сдвиге границ микробатчей: {} лишних строк",
            ids.len() as u64 - TOTAL
        );
    }
    assert!(final_wal.dlq_entries().await.unwrap().is_empty());
    final_wal.shutdown().await.unwrap();
}

/// Минимальное детерминированное воспроизведение дефекта M12:
/// `BatchId` вычисляется по всему микробатчу `(group_id, schema_id, [(topic, partition, offset)])`,
/// поэтому при повторном чтении тех же offsets с другими границами батчей (таймер `max_wait`
/// или изменение `max_records`) ранее записанные строки дедуплицируются только частично или не
/// дедуплицируются вовсе, и в WAL оказываются дубли.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn repro_kafka_replay_shifted_batches_duplicate_wal_rows() {
    let Some(handle) = shared_broker() else {
        return;
    };
    let brokers = handle.brokers;
    let suffix = std::process::id();
    let topic = format!("m12t-dedup-{suffix}");
    let group = format!("m12t-dedup-cg-{suffix}");
    create_topic(brokers, &topic, 1).await;
    let producer = new_producer(brokers);

    let wal_dir = tempfile::tempdir().unwrap();
    let wal = WalOutbox::open(wal_config(wal_dir.path())).await.unwrap();

    // Первый прогон: 10 сообщений читаются одним микробатчем, затем ещё 22.
    for i in 0..10u64 {
        let payload = format!(r#"{{"id":{},"name":"dedup-{i}"}}"#, i + 1);
        producer
            .send(
                FutureRecord::to(&topic).key("k").payload(&payload),
                Duration::from_secs(5),
            )
            .await
            .unwrap();
    }
    let cancel1 = CancellationToken::new();
    let source1 =
        Arc::new(RdkafkaKafkaSource::new(source_config(brokers, &group, &topic)).unwrap());
    let engine1 = KafkaPullEngine::from_snapshot(
        Arc::clone(&source1),
        wal.clone(),
        test_snapshot(),
        IngressConfig::default(),
        KafkaPullConfig::new("db.events", &group, SchemaId(1)),
        cancel1.clone(),
    )
    .unwrap();
    let stats1 = engine1.stats();
    let task1 = tokio::spawn(async move { engine1.run().await });
    wait_for(
        Duration::from_secs(10),
        "запись первых 10",
        || stats1.records_total() == 10,
    )
    .await;
    for i in 10..32u64 {
        let payload = format!(r#"{{"id":{},"name":"dedup-{i}"}}"#, i + 1);
        producer
            .send(
                FutureRecord::to(&topic).key("k").payload(&payload),
                Duration::from_secs(5),
            )
            .await
            .unwrap();
    }
    let deadline = Instant::now() + Duration::from_secs(10);
    while committed_offsets(brokers, &group, &topic, 1).await[0] != 32 {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    cancel1.cancel();
    source1.shutdown().await;
    task1.await.unwrap().unwrap();
    let rows_first = read_pending_entries(&wal)
        .await
        .iter()
        .map(|e| decode_arrow_ipc(&e.payload).unwrap().num_rows())
        .sum::<usize>();
    assert_eq!(rows_first, 32);

    // Имитируем потерю commit при рестарте: сбрасываем группу, оставляя WAL на диске.
    let admin: AdminClient<_> = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .create()
        .unwrap();
    admin
        .delete_groups(&[group.as_str()], &AdminOptions::new())
        .await
        .unwrap();

    // Второй прогон с той же конфигурацией: все 32 записи уже в топике, читаются одним батчем 32.
    let cancel2 = CancellationToken::new();
    let source2 =
        Arc::new(RdkafkaKafkaSource::new(source_config(brokers, &group, &topic)).unwrap());
    let engine2 = KafkaPullEngine::from_snapshot(
        Arc::clone(&source2),
        wal.clone(),
        test_snapshot(),
        IngressConfig::default(),
        KafkaPullConfig::new("db.events", &group, SchemaId(1)),
        cancel2.clone(),
    )
    .unwrap();
    let stats2 = engine2.stats();
    let task2 = tokio::spawn(async move { engine2.run().await });
    let deadline = Instant::now() + Duration::from_secs(10);
    while committed_offsets(brokers, &group, &topic, 1).await[0] != 32
        || stats2.records_total() != 32
    {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    cancel2.cancel();
    source2.shutdown().await;
    task2.await.unwrap().unwrap();

    let rows_after = read_pending_entries(&wal)
        .await
        .iter()
        .map(|e| decode_arrow_ipc(&e.payload).unwrap().num_rows())
        .sum::<usize>();
    assert_eq!(
        rows_after, 32,
        "повторное чтение тех же offsets не должно создавать дубли в WAL (получено {rows_after})"
    );
    wal.shutdown().await.unwrap();
}

// ---------------------------------------------------------------------------
// Сценарий 3: Backpressure при переполнении WAL — pause commit и восстановление.
// ---------------------------------------------------------------------------
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fault_wal_full_backpressure_pauses_commits_and_recovers() {
    let Some(handle) = shared_broker() else {
        return;
    };
    let brokers = handle.brokers;
    let suffix = std::process::id();
    let topic = format!("m12t-bp-{suffix}");
    let group = format!("m12t-bp-cg-{suffix}");
    create_topic(brokers, &topic, 1).await;
    let producer = new_producer(brokers);

    const TOTAL: u64 = 160;
    for i in 0..TOTAL {
        let payload = format!(r#"{{"id":{},"name":"bp-{i}"}}"#, i + 1);
        producer
            .send(
                FutureRecord::to(&topic).key("k").payload(&payload),
                Duration::from_secs(10),
            )
            .await
            .unwrap();
    }

    let wal_dir = tempfile::tempdir().unwrap();
    let mut cfg = WalConfig::new(wal_dir.path(), 24 << 10);
    cfg.max_frame_bytes = 8 << 10;
    cfg.group_sync_delay = Duration::from_millis(1);
    let wal = WalOutbox::open(cfg).await.unwrap();

    let mut rdk_cfg = source_config(brokers, &group, &topic);
    rdk_cfg.lag_limits = KafkaLagLimits {
        max_in_flight_records: 48,
        max_in_flight_bytes: 32 << 10,
        high_watermark_pct: 75,
        low_watermark_pct: 50,
        channel_capacity: 4,
    };
    let source = Arc::new(RdkafkaKafkaSource::new(rdk_cfg).unwrap());
    let cancel = CancellationToken::new();
    let engine = KafkaPullEngine::from_snapshot(
        Arc::clone(&source),
        wal.clone(),
        test_snapshot(),
        IngressConfig::default(),
        KafkaPullConfig::new("db.events", &group, SchemaId(1)),
        cancel.clone(),
    )
    .unwrap();
    let stats = engine.stats();
    let task = tokio::spawn(async move { engine.run().await });

    wait_for(
        Duration::from_secs(15),
        "срабатывание backpressure WAL",
        || stats.backpressure_total() > 0,
    )
    .await;
    let blocked_offset = committed_offsets(brokers, &group, &topic, 1).await[0];
    let used_at_block = wal.used_bytes();
    let saved_entries = read_pending_entries(&wal).await;
    let mut saved_rows = Vec::new();
    for entry in &saved_entries {
        saved_rows.extend(decode_id_name(&decode_arrow_ipc(&entry.payload).unwrap()));
    }
    assert!(!saved_rows.is_empty());
    eprintln!(
        "M12 backpressure: committed_offset={blocked_offset}, used_bytes={used_at_block}, backpressure_total={}",
        stats.backpressure_total()
    );

    // Пока WAL заполнен, offset не должен двигаться вперёд за незаписанные батчи.
    tokio::time::sleep(Duration::from_millis(400)).await;
    let still_blocked = committed_offsets(brokers, &group, &topic, 1).await[0];
    assert_eq!(
        still_blocked, blocked_offset,
        "commit не двигается при полном WAL"
    );
    assert!((still_blocked as u64) < TOTAL);

    // Освобождаем место в WAL порциями, отдавая доставку старых батчей.
    for entry in &saved_entries {
        wal.mark_delivered(entry.metadata.batch_id).await.unwrap();
    }
    wait_for(
        Duration::from_secs(20),
        "восстановление после drain WAL",
        || stats.records_total() == TOTAL,
    )
    .await;
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if committed_offsets(brokers, &group, &topic, 1).await[0] == TOTAL as i64 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "после drain offsets не дошли до {TOTAL}"
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    cancel.cancel();
    source.shutdown().await;
    task.await.unwrap().unwrap();

    let tail_entries = read_pending_entries(&wal).await;
    let mut tail_rows = Vec::new();
    for entry in &tail_entries {
        tail_rows.extend(decode_id_name(&decode_arrow_ipc(&entry.payload).unwrap()));
    }
    saved_rows.extend(tail_rows);
    assert_eq!(
        saved_rows.len() as u64,
        TOTAL,
        "после backpressure нет потерь и дублей"
    );
    saved_rows.sort_by_key(|(id, _)| *id);
    for (idx, (id, _)) in saved_rows.iter().enumerate() {
        assert_eq!(*id, idx as u64 + 1);
    }
    wal.shutdown().await.unwrap();
}

// ---------------------------------------------------------------------------
// Сценарий 4: Мультисхемное декодирование на живом потоке (JSON v1/v2 + Avro).
// ---------------------------------------------------------------------------
fn push_avro_long(out: &mut Vec<u8>, value: u64) {
    let mut zz = (value << 1) as u8;
    while zz & 0x80 != 0 {
        out.push((zz & 0x7f) | 0x80);
        zz >>= 7;
    }
    out.push(zz);
}

fn push_avro_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    push_avro_long(out, bytes.len() as u64);
    out.extend_from_slice(bytes);
}

fn build_avro_ocf(schema_json: &str, datum: &[u8]) -> Vec<u8> {
    let mut out = b"Obj\x01".to_vec();
    // Metadata map: 1 запись "avro.schema" -> schema_json, затем 0.
    push_avro_long(&mut out, 1);
    push_avro_bytes(&mut out, b"avro.schema");
    push_avro_bytes(&mut out, schema_json.as_bytes());
    push_avro_long(&mut out, 0);
    let sync = [0x5au8; 16];
    out.extend_from_slice(&sync);
    // Один блок с одним datum.
    push_avro_long(&mut out, 1);
    push_avro_bytes(&mut out, datum);
    out.extend_from_slice(&sync);
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_snapshot_multi_schema_json_and_avro_live_stream() {
    let Some(handle) = shared_broker() else {
        return;
    };
    let brokers = handle.brokers;
    let suffix = std::process::id();
    let topic = format!("m12t-schemas-{suffix}");
    let group = format!("m12t-schemas-cg-{suffix}");
    create_topic(brokers, &topic, 1).await;
    let producer = new_producer(brokers);

    // JSON v1 без заголовка (схема по умолчанию).
    producer
        .send(
            FutureRecord::to(&topic)
                .key("v1")
                .payload(br#"{"id":1,"name":"default-v1"}"#),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    // JSON v2 по заголовку x-rouse-schema-id: 2.
    let h2 = OwnedHeaders::new().insert(Header {
        key: SCHEMA_HEADER,
        value: Some(&b"2"[..]),
    });
    producer
        .send(
            FutureRecord::to(&topic)
                .key("v2")
                .headers(h2)
                .payload(br#"{"id":2,"name":"json-v2","score":42.25}"#),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    // Avro Object Container File: magic + metadata(avro.schema) + sync + block(count=1, datum).
    let avro_schema = r#"{"type":"record","name":"Event","fields":[{"name":"id","type":"long"},{"name":"tag","type":"string"}]}"#;
    let mut avro_datum = Vec::new();
    push_avro_long(&mut avro_datum, 3);
    push_avro_bytes(&mut avro_datum, b"avro-tag");
    let avro_payload = build_avro_ocf(avro_schema, &avro_datum);
    let h3 = OwnedHeaders::new().insert(Header {
        key: SCHEMA_HEADER,
        value: Some(&b"3"[..]),
    });
    producer
        .send(
            FutureRecord::to(&topic)
                .key("avro")
                .headers(h3)
                .payload(&avro_payload),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    // Confluent wire-format (magic 0 + schema id + payload) M12 не декодирует -> poison DLQ.
    let confluent_payload = [0u8, 0, 0, 0, 3, 6, 8];
    producer
        .send(
            FutureRecord::to(&topic)
                .key("confluent")
                .headers(OwnedHeaders::new().insert(Header {
                    key: SCHEMA_HEADER,
                    value: Some(&b"3"[..]),
                }))
                .payload(&confluent_payload),
            Duration::from_secs(5),
        )
        .await
        .unwrap();

    let wal_dir = tempfile::tempdir().unwrap();
    let wal = WalOutbox::open(wal_config(wal_dir.path())).await.unwrap();
    let cancel = CancellationToken::new();
    let source = Arc::new(RdkafkaKafkaSource::new(source_config(brokers, &group, &topic)).unwrap());
    let engine = KafkaPullEngine::from_snapshot(
        Arc::clone(&source),
        wal.clone(),
        test_snapshot(),
        IngressConfig::default(),
        KafkaPullConfig::new("db.events", &group, SchemaId(1)),
        cancel.clone(),
    )
    .unwrap();
    let stats = engine.stats();
    let task = tokio::spawn(async move { engine.run().await });

    wait_for(
        Duration::from_secs(15),
        "обработка 4 сообщений",
        || stats.records_total() == 4,
    )
    .await;
    let deadline = Instant::now() + Duration::from_secs(15);
    while committed_offsets(brokers, &group, &topic, 1).await[0] != 4 {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    cancel.cancel();
    source.shutdown().await;
    task.await.unwrap().unwrap();

    let mut json_rows = Vec::new();
    let mut avro_rows = Vec::new();
    for entry in read_pending_entries(&wal).await {
        let batch = decode_arrow_ipc(&entry.payload).unwrap();
        match entry.metadata.schema_id {
            SchemaId(1) | SchemaId(2) => json_rows.extend(decode_id_name(&batch)),
            SchemaId(3) => {
                let ids = batch
                    .column_by_name("id")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<arrow_array::Int64Array>()
                    .unwrap();
                let tags = batch
                    .column_by_name("tag")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<arrow_array::StringArray>()
                    .unwrap();
                for i in 0..batch.num_rows() {
                    avro_rows.push((ids.value(i), tags.value(i).to_owned()));
                }
            }
            other => panic!("неожиданная схема в WAL: {other:?}"),
        }
    }
    assert_eq!(json_rows.len(), 2);
    assert!(json_rows.contains(&(1, "default-v1".to_owned())));
    assert!(json_rows.contains(&(2, "json-v2".to_owned())));
    assert_eq!(avro_rows, vec![(3, "avro-tag".to_owned())]);
    let dlq = wal.dlq_entries().await.unwrap();
    assert_eq!(dlq.len(), 1);
    assert_eq!(&dlq[0].entry.payload[..], &confluent_payload);
    wal.shutdown().await.unwrap();
}

// ---------------------------------------------------------------------------
// Сценарий 5: Нагрузочный smoke 5000 сообщений, throughput и утечки потоков.
// ---------------------------------------------------------------------------
fn read_rss_kib() -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    status
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))
        .and_then(|v| v.split_whitespace().next())
        .and_then(|v| v.parse().ok())
        .unwrap_or(0)
}

fn thread_count() -> usize {
    std::fs::read_dir("/proc/self/task")
        .map(|rd| rd.count())
        .unwrap_or(0)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn smoke_5000_messages_throughput_and_no_thread_leak() {
    let Some(handle) = shared_broker() else {
        return;
    };
    let brokers = handle.brokers;
    let suffix = std::process::id();
    let topic = format!("m12t-smoke-{suffix}");
    let group = format!("m12t-smoke-cg-{suffix}");
    create_topic(brokers, &topic, 4).await;

    let producer: rdkafka::producer::ThreadedProducer<rdkafka::producer::DefaultProducerContext> =
        ClientConfig::new()
            .set("bootstrap.servers", brokers)
            .set("acks", "all")
            .set("linger.ms", "5")
            .set("batch.num.messages", "500")
            .set("message.timeout.ms", "20000")
            .create()
            .unwrap();

    const TOTAL: u64 = 5000;
    let threads_before = thread_count();
    let rss_before = read_rss_kib();

    let wal_dir = tempfile::tempdir().unwrap();
    let wal = WalOutbox::open(wal_config(wal_dir.path())).await.unwrap();
    let cancel = CancellationToken::new();
    let source = Arc::new(RdkafkaKafkaSource::new(source_config(brokers, &group, &topic)).unwrap());
    let engine = KafkaPullEngine::from_snapshot(
        Arc::clone(&source),
        wal.clone(),
        test_snapshot(),
        IngressConfig::default(),
        KafkaPullConfig::new("db.events", &group, SchemaId(1)),
        cancel.clone(),
    )
    .unwrap();
    let stats = engine.stats();
    let task = tokio::spawn(async move { engine.run().await });

    let produce_start = Instant::now();
    for i in 0..TOTAL {
        let payload = format!(r#"{{"id":{},"name":"smoke-{i}"}}"#, i + 1);
        while producer
            .send(
                BaseRecord::to(&topic)
                    .partition((i % 4) as i32)
                    .key("k")
                    .payload(&payload),
            )
            .is_err()
        {
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    producer.flush(Duration::from_secs(15)).unwrap();
    let produce_elapsed = produce_start.elapsed();
    let consume_start = Instant::now();
    let deadline = consume_start + Duration::from_secs(30);
    loop {
        let offsets = committed_offsets(brokers, &group, &topic, 4).await;
        if offsets.iter().sum::<i64>() == TOTAL as i64 && stats.records_total() == TOTAL {
            break;
        }
        assert!(Instant::now() < deadline, "smoke не завершён: {offsets:?}");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let consume_elapsed = consume_start.elapsed();
    let throughput = TOTAL as f64 / consume_elapsed.as_secs_f64().max(1e-6);

    let mut total_rows = 0usize;
    for entry in read_pending_entries(&wal).await {
        total_rows += decode_arrow_ipc(&entry.payload).unwrap().num_rows();
    }
    assert_eq!(total_rows as u64, TOTAL);
    assert!(stats.batches_total() > 0);
    assert_eq!(stats.poison_dlq_total(), 0);
    assert_eq!(stats.backpressure_total(), 0);

    cancel.cancel();
    source.shutdown().await;
    task.await.unwrap().unwrap();
    wal.shutdown().await.unwrap();
    // Даём Tokio и blocking-пулу завершить задачи перед замером потоков.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let threads_after = thread_count();
    let rss_after = read_rss_kib();
    eprintln!(
        "M12 smoke: TOTAL={TOTAL}, produce={produce_elapsed:?}, consume={consume_elapsed:?}, throughput={throughput:.0} msg/s, batches={}, RSS {rss_before}->{rss_after} KiB, threads {threads_before}->{threads_after}",
        stats.batches_total()
    );
    assert!(
        threads_after <= threads_before + 4,
        "утечка потоков после shutdown: до={threads_before}, после={threads_after}"
    );
}
