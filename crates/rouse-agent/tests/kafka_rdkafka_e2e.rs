//! Живой E2E-тест M12: Redpanda/Kafka в Docker -> `RdkafkaKafkaSource` -> `KafkaPullEngine`
//! -> WAL + DLQ -> ручной commit offset -> рестарт без дублей -> rebalance и SASL/SCRAM.
//!
//! Запускается автоматически при наличии локального образа `redpandadata/redpanda:v25.3.1` и Docker.
//! Для внешнего PLAIN-брокера задайте `ROUSE_KAFKA_BROKERS`. Без брокера/образа тесты пропускаются.

#![forbid(unsafe_code)]
#![cfg(all(feature = "kafka", feature = "clickhouse"))]

use std::collections::BTreeMap;
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};

use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
use rouse_agent::{
    IngressConfig, KafkaAutoOffsetReset, KafkaPullConfig, KafkaPullEngine, KafkaRdkafkaConfig,
    KafkaSaslMechanism, KafkaSecurityConfig, RdkafkaKafkaSource,
};
use rouse_codec::arrow::decode_arrow_ipc;
use rouse_core::{
    BundleHash, ColumnMapping, Compression, Generation, PoolConfig, ReplicaConfig, RouteSnapshot,
    RuntimeSnapshot, SchemaDefinition, SchemaFormat, SchemaId, SchemaSnapshot, ShardPolicy,
    SnapshotStore, StreamRoute,
};
use rouse_store::{Outbox, OutboxCursor, ReadLimits, WalConfig, WalOutbox};
use tokio_util::sync::CancellationToken;

const REDPANDA_IMAGE: &str = "redpandadata/redpanda:v25.3.1";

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

struct BrokerHandle {
    _guard: Option<RedpandaGuard>,
    brokers: String,
}

/// Резервирует два различных свободных loopback-порта (для Kafka API и RPC Redpanda).
fn free_ports() -> (u16, u16, u16) {
    let first = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let second = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let third = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    (
        first.local_addr().unwrap().port(),
        second.local_addr().unwrap().port(),
        third.local_addr().unwrap().port(),
    )
}

/// При `net.ipv4.ip_forward = 0` на Linux-хосте Docker DNAT/forwarding для `-p` не работает,
/// поэтому контейнер запускается в сети хоста на явно заданных loopback-портах.
fn ip_forward_disabled() -> bool {
    std::fs::read_to_string("/proc/sys/net/ipv4/ip_forward")
        .map(|value| value.trim() == "0")
        .unwrap_or(false)
}

fn docker_available() -> bool {
    if let Ok(brokers) = std::env::var("ROUSE_KAFKA_BROKERS") {
        return !brokers.trim().is_empty();
    }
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

async fn wait_broker(brokers: &str, container: Option<&str>) {
    wait_broker_until(brokers, container, Duration::from_secs(40))
        .await
        .expect("брокер Kafka не стал доступен");
}

async fn wait_broker_until(
    brokers: &str,
    container: Option<&str>,
    limit: Duration,
) -> Result<(), String> {
    let start = Instant::now();
    let brokers_owned = brokers.to_owned();
    let admin = std::sync::Arc::new(
        tokio::task::spawn_blocking(move || {
            ClientConfig::new()
                .set("bootstrap.servers", &brokers_owned)
                .set("socket.timeout.ms", "1000")
                .set("request.timeout.ms", "2000")
                .set("reconnect.backoff.ms", "200")
                .set("reconnect.backoff.max.ms", "1000")
                .create::<AdminClient<rdkafka::client::DefaultClientContext>>()
        })
        .await
        .map_err(|err| format!("join admin client: {err}"))?
        .map_err(|err| format!("create admin client: {err}"))?,
    );
    loop {
        let ready = tokio::task::spawn_blocking({
            let admin = admin.clone();
            move || {
                admin
                    .inner()
                    .fetch_metadata(None, Duration::from_millis(800))
                    .is_ok()
            }
        })
        .await
        .map_err(|err| format!("join metadata probe: {err}"))?;
        if ready {
            return Ok(());
        }
        if let Some(name) = container {
            let running = std::process::Command::new("docker")
                .args(["inspect", "-f", "{{.State.Running}}", name])
                .output()
                .ok()
                .filter(|out| out.status.success())
                .map(|out| String::from_utf8_lossy(&out.stdout).trim().to_owned());
            if running.as_deref() == Some("false") {
                return Err(format!(
                    "контейнер Redpanda завершился преждевременно: {}",
                    container_logs(name)
                ));
            }
        }
        if start.elapsed() >= limit {
            let details = container.map_or_else(String::new, container_logs);
            let probe_err = admin
                .inner()
                .fetch_metadata(None, Duration::from_millis(500))
                .err()
                .map_or_else(
                    || "metadata без ошибки, но брокер не готов".to_owned(),
                    |err| err.to_string(),
                );
            return Err(format!(
                "Kafka/Redpanda {brokers} не стал доступен за {limit:?}. Ошибка: {probe_err}. Логи: {details}"
            ));
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

fn container_logs(name: &str) -> String {
    std::process::Command::new("docker")
        .args(["logs", "--tail", "30", name])
        .output()
        .map(|out| {
            let mut logs = String::from_utf8_lossy(&out.stdout).into_owned();
            logs.push_str(&String::from_utf8_lossy(&out.stderr));
            logs
        })
        .unwrap_or_default()
}

/// Поднимает Redpanda в Docker. При гонке сетевого стека Docker после удаления предыдущего
/// контейнера повторяет запуск на новом свободном порту (до 3 попыток по 45 секунд).
/// Старт контейнеров сериализован: конкурентный `docker run` двух Redpanda приводит к гонке
/// портов Docker и замедлению bootstrap брокера.
async fn start_redpanda_container(tag: &str) -> (RedpandaGuard, String) {
    static STARTUP_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    let _startup_guard = STARTUP_LOCK.lock().await;
    let host_network = ip_forward_disabled();
    let mut last_logs = String::new();
    for attempt in 0..3 {
        let (port, rpc_port, admin_port) = free_ports();
        let kafka_addr = format!("127.0.0.1:{port}");
        let rpc_addr = format!("127.0.0.1:{rpc_port}");
        let port_mapping = format!("127.0.0.1:{port}:9092");
        let name = format!("rouse-rp-{tag}-{}-{attempt}", std::process::id());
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
                "-X",
                &format!("admin.hosts=127.0.0.1:{admin_port}"),
            ]);
        }
        let output = cmd
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .output()
            .unwrap();
        if !output.status.success() {
            // После `docker rm -f` освобождение порта docker-proxy асинхронно: повторяем
            // `docker run` на новом порту, а при окончательном отказе показываем stderr.
            last_logs = format!(
                "docker run (попытка {attempt}) завершился с ошибкой: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            let _ = std::process::Command::new("docker")
                .args(["rm", "-f", &name])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status();
            tokio::time::sleep(Duration::from_secs(2)).await;
            continue;
        }
        let guard = RedpandaGuard { name: name.clone() };
        let brokers = format!("127.0.0.1:{port}");
        match tokio::time::timeout(
            Duration::from_secs(50),
            wait_broker_until(&brokers, Some(&name), Duration::from_secs(45)),
        )
        .await
        {
            Ok(Ok(())) => return (guard, brokers),
            Ok(Err(reason)) => last_logs = reason,
            Err(_) => {
                last_logs = format!(
                    "таймаут ожидания Redpanda (попытка {attempt}): {}",
                    container_logs(&name)
                );
            }
        }
        drop(guard);
        // Docker на хосте завершает очистку сетевого namespace асинхронно; без паузы новый
        // контейнер может оставаться недоступен по advertised-адресу (BrokerTransportFailure).
        tokio::time::sleep(Duration::from_secs(8)).await;
    }
    panic!("Redpanda не стала доступна после 3 попыток. Последние логи: {last_logs}");
}

async fn start_plain_broker() -> Option<BrokerHandle> {
    if let Ok(brokers) = std::env::var("ROUSE_KAFKA_BROKERS")
        && !brokers.trim().is_empty()
    {
        wait_broker(&brokers, None).await;
        return Some(BrokerHandle {
            _guard: None,
            brokers,
        });
    }
    let (guard, brokers) = start_redpanda_container("m12").await;
    Some(BrokerHandle {
        _guard: Some(guard),
        brokers,
    })
}

fn test_snapshot(schema_id: SchemaId, stream: &str) -> Arc<SnapshotStore> {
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
    let route = StreamRoute {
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
    };
    let mut streams = BTreeMap::new();
    streams.insert(stream.to_owned(), route);
    let mut schemas = BTreeMap::new();
    schemas.insert(
        schema_id,
        SchemaDefinition {
            id: schema_id,
            generation: Generation::INITIAL,
            format: SchemaFormat::JsonSchema,
            subject: "m12-events".to_owned(),
            version: 1,
            definition: r#"{"type":"object","required":["id","name"],"properties":{"id":{"type":"integer"},"name":{"type":"string"}}}"#.to_owned(),
            columns: vec![
                ColumnMapping {
                    source_path: "id".to_owned(),
                    ch_column: "id".to_owned(),
                    ch_type: "UInt64".to_owned(),
                    nullable: false,
                },
                ColumnMapping {
                    source_path: "name".to_owned(),
                    ch_column: "name".to_owned(),
                    ch_type: "String".to_owned(),
                    nullable: false,
                },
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

fn apply_security(cfg: &mut ClientConfig, security: &KafkaSecurityConfig) {
    match security {
        KafkaSecurityConfig::SaslPlaintext {
            mechanism,
            username,
            password,
        }
        | KafkaSecurityConfig::SaslSsl {
            mechanism,
            username,
            password,
            ..
        } => {
            let sasl_mechanism = match mechanism {
                KafkaSaslMechanism::Plain => "PLAIN",
                KafkaSaslMechanism::ScramSha256 => "SCRAM-SHA-256",
                KafkaSaslMechanism::ScramSha512 => "SCRAM-SHA-512",
            };
            cfg.set("sasl.mechanism", sasl_mechanism)
                .set("sasl.username", username)
                .set("sasl.password", password)
                .set(
                    "security.protocol",
                    if matches!(security, KafkaSecurityConfig::SaslSsl { .. }) {
                        "SASL_SSL"
                    } else {
                        "SASL_PLAINTEXT"
                    },
                );
        }
        _ => {}
    }
    if let KafkaSecurityConfig::SaslSsl {
        ca_pem: Some(pem), ..
    } = security
    {
        cfg.set("ssl.ca.pem", pem);
    }
}

/// Считает ошибку временной неготовностью контроллера Redpanda после `fetch_metadata`.
fn is_controller_startup_error(code: RDKafkaErrorCode) -> bool {
    matches!(
        code,
        RDKafkaErrorCode::BrokerTransportFailure
            | RDKafkaErrorCode::CoordinatorNotAvailable
            | RDKafkaErrorCode::NotController
            | RDKafkaErrorCode::OperationTimedOut
    )
}

async fn create_topic(brokers: &str, security: &KafkaSecurityConfig, topic: &str, partitions: i32) {
    let mut cfg = ClientConfig::new();
    cfg.set("bootstrap.servers", brokers);
    apply_security(&mut cfg, security);
    let admin: AdminClient<_> = cfg.create().unwrap();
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
            started.elapsed() < Duration::from_secs(30),
            "контроллер Redpanda не стал доступен для создания топика {topic} за 30 с"
        );
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

fn source_config(
    brokers: &str,
    group_id: &str,
    topic: &str,
    security: &KafkaSecurityConfig,
) -> KafkaRdkafkaConfig {
    let mut cfg = KafkaRdkafkaConfig::new(brokers, group_id, vec![topic.to_owned()]);
    cfg.security = security.clone();
    cfg.auto_offset_reset = KafkaAutoOffsetReset::Earliest;
    cfg.session_timeout = Duration::from_secs(10);
    cfg.max_poll_interval = Duration::from_secs(60);
    cfg.revocation_timeout = Duration::from_secs(5);
    cfg.batch_limits.max_records = 16;
    cfg.batch_limits.max_wait = Duration::from_millis(30);
    cfg
}

fn wal_config(dir: &std::path::Path) -> WalConfig {
    let mut cfg = WalConfig::new(dir, 64 << 20);
    cfg.max_frame_bytes = 16 << 20;
    cfg.group_sync_delay = Duration::from_millis(1);
    cfg
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_produce_wal_dlq_commit_restart_and_rebalance() {
    if !docker_available() {
        eprintln!("SKIP: Docker или образ {REDPANDA_IMAGE} недоступен");
        return;
    }
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_test_writer()
        .try_init();
    let Some(handle) = start_plain_broker().await else {
        return;
    };
    let brokers = handle.brokers.as_str();
    let suffix = std::process::id();
    let topic = format!("rouse-m12-e2e-{suffix}");
    let group_id = format!("rouse-m12-group-{suffix}");
    let security = KafkaSecurityConfig::Plaintext;
    create_topic(brokers, &security, &topic, 2).await;

    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .create()
        .unwrap();
    for (next_id, i) in (1u64..).zip(0..20u64) {
        if i == 7 {
            let poison = b"poison-not-json";
            producer
                .send(
                    FutureRecord::to(&topic).payload(poison).key("poison"),
                    Duration::from_secs(5),
                )
                .await
                .unwrap();
        }
        let payload = format!(r#"{{"id":{},"name":"user-{i}"}}"#, next_id);
        producer
            .send(
                FutureRecord::to(&topic)
                    .payload(&payload)
                    .key(&i.to_string()),
                Duration::from_secs(5),
            )
            .await
            .unwrap();
    }

    let wal_dir = tempfile::tempdir().unwrap();
    let wal = WalOutbox::open(wal_config(wal_dir.path())).await.unwrap();
    let schema_id = SchemaId(1);
    let cancel = CancellationToken::new();
    let source = Arc::new(
        RdkafkaKafkaSource::new(source_config(brokers, &group_id, &topic, &security)).unwrap(),
    );
    let engine = KafkaPullEngine::from_snapshot(
        Arc::clone(&source),
        wal.clone(),
        test_snapshot(schema_id, "db.events"),
        IngressConfig::default(),
        KafkaPullConfig::new("db.events", &group_id, schema_id),
        cancel.clone(),
    )
    .unwrap();
    let stats = engine.stats();
    let engine_task = tokio::spawn(async move { engine.run().await });

    let expected_committed = producer_watermark(brokers, &topic).await;
    wait_for_async(|| async {
        let mut total = 0i64;
        for p in 0..2 {
            total += committed_offset(
                brokers,
                &KafkaSecurityConfig::Plaintext,
                &group_id,
                &topic,
                p,
            )
            .await
            .unwrap_or(0);
        }
        total == expected_committed
    })
    .await;

    assert_eq!(stats.poison_dlq_total(), 1);
    let dlq = wal.dlq_entries().await.unwrap();
    assert_eq!(dlq.len(), 1);
    assert_eq!(dlq[0].reason.category, "poison_record");
    assert_eq!(&dlq[0].entry.payload[..], b"poison-not-json");

    let wal_entries = wal
        .read(OutboxCursor::default(), ReadLimits::default())
        .await
        .unwrap();
    let mut total_rows = 0;
    for entry in &wal_entries {
        let batch = decode_arrow_ipc(&entry.payload).unwrap();
        total_rows += batch.num_rows();
    }
    assert_eq!(total_rows, 20);

    cancel.cancel();
    source.shutdown().await;
    engine_task.await.unwrap().unwrap();

    // Рестарт с той же consumer group: новых сообщений ещё нет, повторного чтения быть не должно.
    let payload = br#"{"id":999,"name":"after-restart"}"#;
    producer
        .send(
            FutureRecord::to(&topic).payload(payload).key("restart"),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    let expected_after_restart = producer_watermark(brokers, &topic).await;

    let source2 = Arc::new(
        RdkafkaKafkaSource::new(source_config(brokers, &group_id, &topic, &security)).unwrap(),
    );
    let cancel2 = CancellationToken::new();
    let engine2 = KafkaPullEngine::from_snapshot(
        Arc::clone(&source2),
        wal.clone(),
        test_snapshot(schema_id, "db.events"),
        IngressConfig::default(),
        KafkaPullConfig::new("db.events", &group_id, schema_id),
        cancel2.clone(),
    )
    .unwrap();
    let engine2_task = tokio::spawn(async move { engine2.run().await });
    wait_for_async(|| async {
        let mut total = 0i64;
        for p in 0..2 {
            total += committed_offset(
                brokers,
                &KafkaSecurityConfig::Plaintext,
                &group_id,
                &topic,
                p,
            )
            .await
            .unwrap_or(0);
        }
        total == expected_after_restart
    })
    .await;
    let entries_after = wal
        .read(OutboxCursor::default(), ReadLimits::default())
        .await
        .unwrap();
    let mut rows_after = 0;
    for entry in &entries_after {
        rows_after += decode_arrow_ipc(&entry.payload).unwrap().num_rows();
    }
    assert_eq!(
        rows_after, 21,
        "после рестарта прочитана только новая запись"
    );

    // Второй consumer в той же группе вызывает cooperative rebalance во время работы.
    let source3 = Arc::new(
        RdkafkaKafkaSource::new(source_config(brokers, &group_id, &topic, &security)).unwrap(),
    );
    let cancel3 = CancellationToken::new();
    let engine3 = KafkaPullEngine::from_snapshot(
        Arc::clone(&source3),
        wal.clone(),
        test_snapshot(schema_id, "db.events"),
        IngressConfig::default(),
        KafkaPullConfig::new("db.events", &group_id, schema_id),
        cancel3.clone(),
    )
    .unwrap();
    let engine3_task = tokio::spawn(async move { engine3.run().await });
    for i in 0..10u64 {
        let payload = format!(r#"{{"id":{},"name":"rebalance-{i}"}}"#, 1000 + i);
        producer
            .send(
                FutureRecord::to(&topic)
                    .payload(&payload)
                    .key(&i.to_string()),
                Duration::from_secs(5),
            )
            .await
            .unwrap();
    }
    let expected_final = producer_watermark(brokers, &topic).await;
    wait_for_async(|| async {
        let mut total = 0i64;
        for p in 0..2 {
            total += committed_offset(
                brokers,
                &KafkaSecurityConfig::Plaintext,
                &group_id,
                &topic,
                p,
            )
            .await
            .unwrap_or(0);
        }
        total == expected_final
    })
    .await;

    let final_entries = wal
        .read(OutboxCursor::default(), ReadLimits::default())
        .await
        .unwrap();
    let mut final_rows = 0;
    for entry in &final_entries {
        final_rows += decode_arrow_ipc(&entry.payload).unwrap().num_rows();
    }
    assert_eq!(
        final_rows, 31,
        "rebalance не потерял и не продублировал записи"
    );

    cancel2.cancel();
    cancel3.cancel();
    source2.shutdown().await;
    source3.shutdown().await;
    engine2_task.await.unwrap().unwrap();
    engine3_task.await.unwrap().unwrap();
    wal.shutdown().await.unwrap();
}

async fn producer_watermark(brokers: &str, topic: &str) -> i64 {
    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .create()
        .unwrap();
    let metadata = consumer
        .fetch_metadata(Some(topic), Duration::from_secs(5))
        .unwrap();
    let mut total = 0;
    for t in metadata.topics() {
        if t.name() != topic {
            continue;
        }
        for p in t.partitions() {
            let (low, high) = consumer
                .fetch_watermarks(topic, p.id(), Duration::from_secs(5))
                .unwrap();
            let _ = low;
            total += high;
        }
    }
    total
}

async fn committed_offset(
    brokers: &str,
    security: &KafkaSecurityConfig,
    group: &str,
    topic: &str,
    partition: i32,
) -> Option<i64> {
    let mut cfg = ClientConfig::new();
    cfg.set("bootstrap.servers", brokers).set("group.id", group);
    apply_security(&mut cfg, security);
    let consumer: StreamConsumer = cfg.create().ok()?;
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition(topic, partition);
    let committed = consumer
        .committed_offsets(tpl, Duration::from_secs(5))
        .ok()?;
    let elem = committed.find_partition(topic, partition)?;
    match elem.offset() {
        Offset::Offset(value) if value >= 0 => Some(value),
        _ => None,
    }
}

async fn wait_for_async<F, Fut>(mut check: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    tokio::time::timeout(Duration::from_secs(15), async {
        while !check().await {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("ожидаемое состояние Kafka/WAL не достигнуто за 15 секунд");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_sasl_scram256_authentication() {
    if std::env::var("ROUSE_KAFKA_BROKERS").is_ok() {
        // Для внешнего брокера матрица SASL/TLS задаётся конфигурацией окружения.
        return;
    }
    if !docker_available() {
        return;
    }
    let (guard, brokers) = start_redpanda_container("scram").await;
    let name = guard.name.clone();

    // Создаём пользователя и ACL до включения SASL: так избегаем гонки с кэшем
    // авторизации брокера, а rpk не требует SASL-флагов на ранней фазе.
    let create_user = std::process::Command::new("docker")
        .args([
            "exec",
            &name,
            "rpk",
            "security",
            "user",
            "create",
            "alice",
            "--password",
            "s3cret-pass",
            "--mechanism",
            "SCRAM-SHA-256",
        ])
        .stdout(Stdio::null())
        .status()
        .unwrap();
    assert!(create_user.success());

    for resource_args in [
        vec!["--cluster"],
        vec!["--topic", "*"],
        vec!["--group", "*"],
    ] {
        let output = std::process::Command::new("docker")
            .args(["exec", &name, "rpk", "security", "acl", "create"])
            .args(["--allow-principal", "alice", "--operation", "all"])
            .args(resource_args)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "не удалось выдать ACL для alice: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    let enable = std::process::Command::new("docker")
        .args([
            "exec",
            &name,
            "rpk",
            "cluster",
            "config",
            "set",
            "enable_sasl",
            "true",
        ])
        .status()
        .unwrap();
    assert!(enable.success());

    let security = KafkaSecurityConfig::SaslPlaintext {
        mechanism: KafkaSaslMechanism::ScramSha256,
        username: "alice".to_owned(),
        password: "s3cret-pass".to_owned(),
    };
    let topic = format!("rouse-m12-scram-{}", std::process::id());
    create_topic(&brokers, &security, &topic, 1).await;

    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .set("security.protocol", "SASL_PLAINTEXT")
        .set("sasl.mechanism", "SCRAM-SHA-256")
        .set("sasl.username", "alice")
        .set("sasl.password", "s3cret-pass")
        .create()
        .unwrap();
    let payload = br#"{"id":1,"name":"scram"}"#;
    producer
        .send(
            FutureRecord::to(&topic).payload(payload).key("1"),
            Duration::from_secs(5),
        )
        .await
        .unwrap();

    let wal_dir = tempfile::tempdir().unwrap();
    let wal = WalOutbox::open(wal_config(wal_dir.path())).await.unwrap();
    let cancel = CancellationToken::new();
    let source = Arc::new(
        RdkafkaKafkaSource::new(source_config(&brokers, "scram-group", &topic, &security)).unwrap(),
    );
    let engine = KafkaPullEngine::from_snapshot(
        Arc::clone(&source),
        wal.clone(),
        test_snapshot(SchemaId(1), "db.events"),
        IngressConfig::default(),
        KafkaPullConfig::new("db.events", "scram-group", SchemaId(1)),
        cancel.clone(),
    )
    .unwrap();
    let stats = engine.stats();
    let task = tokio::spawn(async move { engine.run().await });
    wait_for_async(|| async { stats.batches_total() >= 1 }).await;
    assert_eq!(
        committed_offset(&brokers, &security, "scram-group", &topic, 0).await,
        Some(1)
    );
    cancel.cancel();
    source.shutdown().await;
    task.await.unwrap().unwrap();
    wal.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_hot_schema_reload_without_consumer_restart() {
    if !docker_available() {
        eprintln!("SKIP: Docker или образ {REDPANDA_IMAGE} недоступен");
        return;
    }
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_test_writer()
        .try_init();
    let Some(handle) = start_plain_broker().await else {
        return;
    };
    let brokers = handle.brokers.as_str();
    let suffix = std::process::id();
    let topic = format!("rouse-m12-hot-{suffix}");
    let group_id = format!("rouse-m12-hot-group-{suffix}");
    let security = KafkaSecurityConfig::Plaintext;
    create_topic(brokers, &security, &topic, 1).await;

    let store = test_snapshot(SchemaId(1), "db.events");
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .create()
        .unwrap();
    producer
        .send(
            FutureRecord::to(&topic)
                .payload(r#"{"id":1,"name":"before-reload"}"#)
                .key("1"),
            Duration::from_secs(5),
        )
        .await
        .unwrap();

    let wal_dir = tempfile::tempdir().unwrap();
    let wal = WalOutbox::open(wal_config(wal_dir.path())).await.unwrap();
    let cancel = CancellationToken::new();
    let source = Arc::new(
        RdkafkaKafkaSource::new(source_config(brokers, &group_id, &topic, &security)).unwrap(),
    );
    let engine = KafkaPullEngine::from_snapshot(
        Arc::clone(&source),
        wal.clone(),
        Arc::clone(&store),
        IngressConfig::default(),
        KafkaPullConfig::new("db.events", &group_id, SchemaId(1)),
        cancel.clone(),
    )
    .unwrap();
    let stats = engine.stats();
    let engine_task = tokio::spawn(async move { engine.run().await });
    wait_for_async(|| async {
        committed_offset(brokers, &security, &group_id, &topic, 0).await == Some(1)
    })
    .await;
    assert_eq!(stats.schema_reloads_total(), 0);

    // Активируем v2 в том же SnapshotStore: новая колонка value у схемы 1 + новая схема 2.
    let mut next = store.load_full().as_ref().clone();
    next.generation = Generation(2);
    next.routes.generation = Generation(2);
    next.schemas.generation = Generation(2);
    next.bundle_hash = BundleHash::ZERO;
    let schema_v2 = next.schemas.schemas.get_mut(&SchemaId(1)).unwrap();
    schema_v2.generation = Generation(2);
    schema_v2.version = 2;
    schema_v2.definition = r#"{"type":"object","required":["id","name","value"],"properties":{"id":{"type":"integer"},"name":{"type":"string"},"value":{"type":"integer"}}}"#.to_owned();
    schema_v2.columns.push(ColumnMapping {
        source_path: "value".to_owned(),
        ch_column: "value".to_owned(),
        ch_type: "Int64".to_owned(),
        nullable: false,
    });
    next.schemas.schemas.insert(
        SchemaId(2),
        SchemaDefinition {
            id: SchemaId(2),
            generation: Generation(2),
            format: SchemaFormat::JsonSchema,
            subject: "m12-events-aux".to_owned(),
            version: 1,
            definition: r#"{"type":"object","required":["id","event"],"properties":{"id":{"type":"integer"},"event":{"type":"string"}}}"#.to_owned(),
            columns: vec![
                ColumnMapping {
                    source_path: "id".to_owned(),
                    ch_column: "id".to_owned(),
                    ch_type: "UInt64".to_owned(),
                    nullable: false,
                },
                ColumnMapping {
                    source_path: "event".to_owned(),
                    ch_column: "event".to_owned(),
                    ch_type: "String".to_owned(),
                    nullable: false,
                },
            ],
        },
    );
    store.activate(None, next).unwrap();

    let headers = rdkafka::message::OwnedHeaders::new().insert(rdkafka::message::Header {
        key: "x-rouse-schema-id",
        value: Some("2"),
    });
    for (key, payload) in [
        ("2", r#"{"id":2,"name":"after-reload","value":42}"#),
        ("4", r#"{"id":4,"name":"missing-value"}"#),
    ] {
        producer
            .send(
                FutureRecord::to(&topic).payload(payload).key(key),
                Duration::from_secs(5),
            )
            .await
            .unwrap();
    }
    producer
        .send(
            FutureRecord::to(&topic)
                .payload(r#"{"id":3,"event":"signup"}"#)
                .key("3")
                .headers(headers),
            Duration::from_secs(5),
        )
        .await
        .unwrap();

    wait_for_async(|| async {
        committed_offset(brokers, &security, &group_id, &topic, 0).await == Some(4)
            && stats.schema_reloads_total() == 1
            && stats.poison_dlq_total() == 1
    })
    .await;

    // Дополнительная запись по новой схеме: без рестарта consumer group replay и дубли отсутствуют.
    producer
        .send(
            FutureRecord::to(&topic)
                .payload(r#"{"id":5,"name":"final","value":7}"#)
                .key("5"),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    wait_for_async(|| async {
        committed_offset(brokers, &security, &group_id, &topic, 0).await == Some(5)
    })
    .await;
    assert_eq!(stats.deduplicated_records_total(), 0);
    assert_eq!(stats.schema_reloads_total(), 1);

    cancel.cancel();
    source.shutdown().await;
    engine_task.await.unwrap().unwrap();

    let entries = wal
        .read(OutboxCursor::default(), ReadLimits::default())
        .await
        .unwrap();
    let v1 = entries
        .iter()
        .find(|e| {
            e.metadata.schema_id == SchemaId(1) && e.metadata.schema_generation == Generation(1)
        })
        .expect("ожидался WAL-батч схемы 1 поколения 1");
    let v1_batch = decode_arrow_ipc(&v1.payload).unwrap();
    assert_eq!(v1_batch.num_columns(), 2);
    assert_eq!(v1_batch.num_rows(), 1);

    let v2_rows: Vec<_> = entries
        .iter()
        .filter(|e| {
            e.metadata.schema_id == SchemaId(1) && e.metadata.schema_generation == Generation(2)
        })
        .collect();
    assert!(!v2_rows.is_empty(), "ожидался WAL-батч схемы 1 поколения 2");
    let mut values = Vec::new();
    for entry in v2_rows {
        let batch = decode_arrow_ipc(&entry.payload).unwrap();
        assert_eq!(batch.num_columns(), 3);
        let col = batch
            .column(2)
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .unwrap();
        values.extend((0..col.len()).map(|i| col.value(i)));
    }
    values.sort_unstable();
    assert_eq!(values, vec![7, 42]);

    let aux = entries
        .iter()
        .find(|e| e.metadata.schema_id == SchemaId(2))
        .expect("ожидался WAL-батч новой схемы 2");
    let aux_batch = decode_arrow_ipc(&aux.payload).unwrap();
    let events = aux_batch
        .column(1)
        .as_any()
        .downcast_ref::<arrow_array::StringArray>()
        .unwrap();
    assert_eq!(events.value(0), "signup");

    let dlq = wal.dlq_entries().await.unwrap();
    assert_eq!(dlq.len(), 1);
    assert_eq!(
        &dlq[0].entry.payload[..],
        br#"{"id":4,"name":"missing-value"}"#
    );
    wal.shutdown().await.unwrap();
}
