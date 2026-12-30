//! Живой E2E-тест Этапа 3 (SR-4): Redpanda Schema Registry -> `KafkaPullEngine` -> WAL + DLQ.
//!
//! Покрывает Avro binary datum, JSON Schema, Protobuf с message indexes, эволюцию схем
//! без рестарта consumer, выбор mapping-шаблона, приоритет wire/header, недоступность реестра
//! (retry без DLQ/commit) и фатальную ошибку авторизации.
//!
//! Запускается при наличии локального образа `redpandadata/redpanda:v25.3.1` и Docker.
//! Для внешнего брокера задайте `ROUSE_KAFKA_BROKERS` и `ROUSE_SCHEMA_REGISTRY_URL`.

#![forbid(unsafe_code)]
#![cfg(all(feature = "kafka", feature = "clickhouse", feature = "schemas"))]

use std::collections::BTreeMap;
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::config::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::util::Timeout;
use rouse_agent::telemetry::{KafkaMetrics, Telemetry};
use rouse_agent::{
    HttpSchemaRegistry, IngressConfig, KafkaAutoOffsetReset, KafkaPullConfig, KafkaPullEngine,
    KafkaRdkafkaConfig, KafkaSchemaRegistryConfig, KafkaSchemaRegistryRuntime,
    KafkaSchemaWireFormat, KafkaSubjectNameStrategy, RdkafkaKafkaSource, SchemaRegistry,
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
    sr_url: String,
}

fn free_ports(count: usize) -> Vec<u16> {
    let mut listeners = Vec::with_capacity(count);
    let mut ports = Vec::with_capacity(count);
    for _ in 0..count {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        ports.push(listener.local_addr().unwrap().port());
        listeners.push(listener);
    }
    ports
}

fn ip_forward_disabled() -> bool {
    std::fs::read_to_string("/proc/sys/net/ipv4/ip_forward")
        .map(|value| value.trim() == "0")
        .unwrap_or(false)
}

fn docker_available() -> bool {
    if std::env::var("ROUSE_KAFKA_BROKERS").is_ok() {
        return true;
    }
    let info_ok = std::process::Command::new("docker")
        .arg("info")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success());
    info_ok
        && std::process::Command::new("docker")
            .args(["image", "inspect", REDPANDA_IMAGE])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .is_ok_and(|s| s.success())
}

async fn wait_broker(brokers: &str, container: Option<&str>) -> Result<(), String> {
    let start = Instant::now();
    loop {
        if let Some(name) = container {
            let running = std::process::Command::new("docker")
                .args(["inspect", "-f", "{{.State.Running}}", name])
                .output()
                .ok()
                .filter(|out| out.status.success())
                .map(|out| String::from_utf8_lossy(&out.stdout).trim() == "true")
                .unwrap_or(false);
            if !running {
                let logs = std::process::Command::new("docker")
                    .args(["logs", "--tail", "40", name])
                    .output()
                    .map(|out| String::from_utf8_lossy(&out.stderr).into_owned())
                    .unwrap_or_default();
                return Err(format!(
                    "контейнер Redpanda {name} завершился до готовности брокера:\n{logs}"
                ));
            }
        }
        let ready = tokio::task::spawn_blocking({
            let brokers = brokers.to_owned();
            move || {
                ClientConfig::new()
                    .set("bootstrap.servers", brokers)
                    .set("socket.timeout.ms", "1000")
                    .create::<AdminClient<rdkafka::client::DefaultClientContext>>()
                    .ok()
                    .and_then(|admin| {
                        admin
                            .inner()
                            .fetch_metadata(None, Duration::from_millis(800))
                            .ok()
                    })
                    .is_some()
            }
        })
        .await
        .unwrap();
        if ready {
            return Ok(());
        }
        if start.elapsed() >= Duration::from_secs(90) {
            return Err("брокер не готов за 90 с".to_owned());
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

async fn wait_sr_ready(url: &str) -> Result<(), String> {
    let client = reqwest::Client::new();
    let start = Instant::now();
    loop {
        if let Ok(resp) = client.get(format!("{url}/subjects")).send().await
            && resp.status().is_success()
        {
            return Ok(());
        }
        if start.elapsed() >= Duration::from_secs(60) {
            return Err("Schema Registry не готов за 60 с".to_owned());
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

async fn start_redpanda(tag: &str) -> BrokerHandle {
    static STARTUP_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    let _startup_guard = STARTUP_LOCK.lock().await;
    if let (Ok(brokers), Ok(sr_url)) = (
        std::env::var("ROUSE_KAFKA_BROKERS"),
        std::env::var("ROUSE_SCHEMA_REGISTRY_URL"),
    ) {
        wait_broker(&brokers, None).await.unwrap();
        wait_sr_ready(&sr_url).await.unwrap();
        return BrokerHandle {
            _guard: None,
            brokers,
            sr_url,
        };
    }
    let host_network = ip_forward_disabled();
    let mut last_error = String::new();
    for attempt in 0..3 {
        let ports = free_ports(4);
        let (port, rpc_port, sr_port, admin_port) = (ports[0], ports[1], ports[2], ports[3]);
        let kafka_addr = format!("127.0.0.1:{port}");
        let rpc_addr = format!("127.0.0.1:{rpc_port}");
        let sr_addr = format!("127.0.0.1:{sr_port}");
        let name = format!("rouse-rp-sr-{tag}-{}-{attempt}", std::process::id());
        let mut cmd = std::process::Command::new("docker");
        cmd.args(["run", "-d", "--name", &name]);
        if host_network {
            cmd.args(["--network", "host"]);
        } else {
            cmd.args([
                "-p",
                &format!("127.0.0.1:{port}:9092"),
                "-p",
                &format!("127.0.0.1:{sr_port}:8081"),
            ]);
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
                "--schema-registry-addr",
                &sr_addr,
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
            tokio::time::sleep(Duration::from_secs(2)).await;
            continue;
        }
        let guard = RedpandaGuard { name };
        let brokers = kafka_addr;
        let sr_url = format!("http://127.0.0.1:{sr_port}");
        match wait_broker(&brokers, Some(&guard.name)).await {
            Ok(()) => {
                if let Err(err) = wait_sr_ready(&sr_url).await {
                    last_error = err;
                } else {
                    return BrokerHandle {
                        _guard: Some(guard),
                        brokers,
                        sr_url,
                    };
                }
            }
            Err(err) => last_error = err,
        }
        drop(guard);
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    panic!("Redpanda не стала доступна: {last_error}");
}

async fn create_topic(brokers: &str, topic: &str) {
    let admin: AdminClient<_> = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .create()
        .unwrap();
    let started = Instant::now();
    loop {
        let result = admin
            .create_topics(
                &[NewTopic::new(topic, 1, TopicReplication::Fixed(1))],
                &AdminOptions::new().request_timeout(Some(Duration::from_secs(5))),
            )
            .await;
        match result {
            Ok(results) => {
                let mut retry = false;
                for res in results {
                    if let Err((_, code)) = res {
                        assert!(
                            matches!(
                                code,
                                rdkafka::error::RDKafkaErrorCode::TopicAlreadyExists
                                    | rdkafka::error::RDKafkaErrorCode::OperationTimedOut
                                    | rdkafka::error::RDKafkaErrorCode::NotController
                                    | rdkafka::error::RDKafkaErrorCode::BrokerTransportFailure
                            ),
                            "create_topic {topic}: {code:?}"
                        );
                        retry |= code != rdkafka::error::RDKafkaErrorCode::TopicAlreadyExists;
                    }
                }
                if !retry {
                    return;
                }
            }
            Err(_) if started.elapsed() < Duration::from_secs(20) => {}
            Err(err) => panic!("не удалось создать топик {topic}: {err}"),
        }
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "топик {topic} не создан за 20 с"
        );
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

async fn register_schema(url: &str, subject: &str, body: serde_json::Value) -> u32 {
    let resp = reqwest::Client::new()
        .post(format!("{url}/subjects/{subject}/versions"))
        .header("content-type", "application/vnd.schemaregistry.v1+json")
        .body(serde_json::to_vec(&body).unwrap())
        .send()
        .await
        .unwrap();
    let status = resp.status();
    let bytes = resp.bytes().await.unwrap();
    assert!(
        status.is_success(),
        "register {subject}: {}",
        String::from_utf8_lossy(&bytes)
    );
    serde_json::from_slice::<serde_json::Value>(&bytes).unwrap()["id"]
        .as_u64()
        .unwrap() as u32
}

fn test_snapshot(stream: &str, mappings: &[SchemaDefinition]) -> Arc<SnapshotStore> {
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
        stream.to_owned(),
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
    let schemas: BTreeMap<SchemaId, SchemaDefinition> =
        mappings.iter().map(|def| (def.id, def.clone())).collect();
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

fn mapping(
    id: u64,
    format: SchemaFormat,
    subject: &str,
    proto_msg: &str,
    cols: &[(&str, &str)],
) -> SchemaDefinition {
    SchemaDefinition {
        id: SchemaId(id),
        generation: Generation(1),
        format,
        subject: subject.to_owned(),
        version: 1,
        definition: match format {
            SchemaFormat::Avro => {
                r#"{"type":"record","name":"Placeholder","fields":[{"name":"id","type":"long"}]}"#
                    .to_owned()
            }
            SchemaFormat::JsonSchema => r#"{"type":"object"}"#.to_owned(),
            SchemaFormat::Protobuf => {
                format!("syntax = \"proto3\"; message {proto_msg} {{ uint64 id = 1; }}")
            }
        },
        columns: cols
            .iter()
            .map(|(name, ty)| ColumnMapping {
                source_path: (*name).to_owned(),
                ch_column: (*name).to_owned(),
                ch_type: (*ty).to_owned(),
                nullable: false,
            })
            .collect(),
    }
}

fn wal_config(dir: &std::path::Path) -> WalConfig {
    let mut cfg = WalConfig::new(dir, 64 << 20);
    cfg.max_frame_bytes = 16 << 20;
    cfg.group_sync_delay = Duration::from_millis(1);
    cfg
}

/// Локальный управляемый reverse-proxy перед Schema Registry: позволяет имитировать outage и 401.
struct SrProxy {
    url: String,
    enabled: Arc<AtomicBool>,
    force_unauthorized: Arc<AtomicBool>,
    requests: Arc<std::sync::atomic::AtomicUsize>,
}

impl SrProxy {
    async fn start(upstream: String) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let enabled = Arc::new(AtomicBool::new(true));
        let force_unauthorized = Arc::new(AtomicBool::new(false));
        let requests = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let client = reqwest::Client::builder()
            .timeout(Duration::from_millis(800))
            .build()
            .unwrap();
        let state = (
            upstream,
            enabled.clone(),
            force_unauthorized.clone(),
            requests.clone(),
            client,
        );
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let state = state.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |req: Request<Incoming>| {
                        let state = state.clone();
                        async move {
                            if !state.1.load(Ordering::Relaxed) {
                                tokio::time::sleep(Duration::from_secs(5)).await;
                                return Ok::<_, std::convert::Infallible>(
                                    Response::builder()
                                        .status(503)
                                        .body(Full::new(Bytes::from_static(b"proxy down")))
                                        .unwrap(),
                                );
                            }
                            if state.2.load(Ordering::Relaxed) {
                                return Ok(Response::builder()
                                    .status(401)
                                    .body(Full::new(Bytes::from_static(b"unauthorized")))
                                    .unwrap());
                            }
                            state.3.fetch_add(1, Ordering::Relaxed);
                            let path = req
                                .uri()
                                .path_and_query()
                                .map(|p| p.as_str())
                                .unwrap_or("/");
                            let resp = state.4.get(format!("{}{}", state.0, path)).send().await;
                            match resp {
                                Ok(r) => {
                                    let status = StatusCode::from_u16(r.status().as_u16()).unwrap();
                                    let bytes = r.bytes().await.unwrap_or_default();
                                    Ok(Response::builder()
                                        .status(status)
                                        .body(Full::new(bytes))
                                        .unwrap())
                                }
                                Err(_) => Ok(Response::builder()
                                    .status(503)
                                    .body(Full::new(Bytes::from_static(b"upstream error")))
                                    .unwrap()),
                            }
                        }
                    });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        Self {
            url: format!("http://{addr}"),
            enabled,
            force_unauthorized,
            requests,
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_schema_registry_avro_json_protobuf_evolution_outage_and_auth() {
    if !docker_available() {
        eprintln!("Docker/образ Redpanda недоступен — тест Schema Registry пропущен");
        return;
    }
    let broker = start_redpanda("sr-main").await;
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "rouse_agent=debug".into()),
        )
        .with_test_writer()
        .try_init();
    let topic = format!("sr-orders-{}", std::process::id());
    create_topic(&broker.brokers, &topic).await;
    let proxy = SrProxy::start(broker.sr_url.clone()).await;

    // 1. Avro с независимым golden-вектором binary datum:
    // record demo.AvroUser { long id; string name } -> id=42 (0x54), name="alice" (0x0a + bytes).
    let avro_def = r#"{"type":"record","name":"AvroUser","namespace":"demo","fields":[{"name":"id","type":"long"},{"name":"name","type":"string"}]}"#;
    let avro_id = register_schema(
        &broker.sr_url,
        &format!("{topic}-demo.AvroUser"),
        serde_json::json!({"schemaType": "AVRO", "schema": avro_def}),
    )
    .await;

    // 2. JSON Schema (title = JsonEvent).
    let json_def = r#"{"$schema":"https://json-schema.org/draft/2020-12/schema","title":"JsonEvent","type":"object","required":["id","code"],"properties":{"id":{"type":"integer"},"code":{"type":"string"}}}"#;
    let json_id = register_schema(
        &broker.sr_url,
        &format!("{topic}-JsonEvent"),
        serde_json::json!({"schemaType": "JSON", "schema": json_def}),
    )
    .await;

    // 3. Protobuf с двумя top-level сообщениями (indexes [0] и [1]).
    let proto_def = r#"syntax = "proto3"; package pb; message User { uint64 id = 1; string name = 2; } message Order { uint64 id = 1; uint32 quantity = 2; }"#;
    let proto_id = register_schema(
        &broker.sr_url,
        &format!("{topic}-pb.User"),
        serde_json::json!({"schemaType": "PROTOBUF", "schema": proto_def}),
    )
    .await;

    let store = test_snapshot(
        &format!("db.{topic}"),
        &[
            mapping(
                900,
                SchemaFormat::Avro,
                &format!("{topic}-demo.AvroUser"),
                "",
                &[("id", "UInt64"), ("name", "String")],
            ),
            mapping(
                901,
                SchemaFormat::JsonSchema,
                &format!("{topic}-JsonEvent"),
                "",
                &[("id", "UInt64"), ("code", "String")],
            ),
            mapping(
                902,
                SchemaFormat::Protobuf,
                &format!("{topic}-pb.User"),
                "User",
                &[("id", "UInt64"), ("name", "String")],
            ),
            mapping(
                903,
                SchemaFormat::Protobuf,
                &format!("{topic}-pb.Order"),
                "Order",
                &[("id", "UInt64"), ("quantity", "UInt32")],
            ),
        ],
    );

    let mut source_cfg = KafkaRdkafkaConfig::new(&broker.brokers, "cg-sr", vec![topic.clone()]);
    source_cfg.auto_offset_reset = KafkaAutoOffsetReset::Earliest;
    source_cfg.batch_limits.max_records = 16;
    source_cfg.batch_limits.max_wait = Duration::from_millis(30);
    let source = Arc::new(
        RdkafkaKafkaSource::with_cancellation(source_cfg, CancellationToken::new()).unwrap(),
    );

    let dir = tempfile::tempdir().unwrap();
    let wal = WalOutbox::open(wal_config(dir.path())).await.unwrap();
    let cancel = CancellationToken::new();
    let telemetry = Telemetry::new();
    let sr_cfg = KafkaSchemaRegistryConfig {
        url: proxy.url.clone(),
        subject_name_strategy: KafkaSubjectNameStrategy::TopicRecordName,
        request_timeout: Duration::from_millis(600),
        ..KafkaSchemaRegistryConfig::default()
    };
    let registry: Arc<dyn SchemaRegistry> =
        Arc::new(HttpSchemaRegistry::new(sr_cfg.clone(), None).unwrap());
    let engine = KafkaPullEngine::from_snapshot_with_registry(
        Arc::clone(&source),
        wal.clone(),
        Arc::clone(&store),
        IngressConfig::default(),
        KafkaPullConfig::new(format!("db.{topic}"), "cg-sr", SchemaId(1)),
        Some(rouse_agent::KafkaSchemaRegistryRuntime {
            registry,
            config: sr_cfg.clone(),
            stats: None,
        }),
        cancel.child_token(),
    )
    .unwrap();
    let stats = engine.stats();

    // Готовим wire-сообщения.
    let mut avro_payload = vec![0x00];
    avro_payload.extend_from_slice(&avro_id.to_be_bytes());
    avro_payload.extend_from_slice(&[0x54, 0x0a, b'a', b'l', b'i', b'c', b'e']);
    let mut json_payload = vec![0x00];
    json_payload.extend_from_slice(&json_id.to_be_bytes());
    json_payload.extend_from_slice(br#"{"id":7,"code":"ok"}"#);
    let mut proto_user = vec![0x00];
    proto_user.extend_from_slice(&proto_id.to_be_bytes());
    proto_user.extend_from_slice(&[0x00, 0x08, 0x07, 0x12, 0x03, b'a', b'b', b'c']);
    let mut proto_order = vec![0x00];
    proto_order.extend_from_slice(&proto_id.to_be_bytes());
    proto_order.extend_from_slice(&[0x02, 0x02, 0x08, 0x09, 0x10, 0x03]);
    let mut unknown = vec![0x00, 0, 0, 0xFF, 0xFF, 0x12, 0x00];
    let _ = &mut unknown;
    let _ = &telemetry;

    // Приостанавливаем SR ДО первого чтения: порция не должна коммититься или попадать в DLQ.
    proxy.enabled.store(false, Ordering::Relaxed);
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &broker.brokers)
        .create()
        .unwrap();
    for payload in [
        &avro_payload,
        &json_payload,
        &proto_user,
        &proto_order,
        &unknown,
    ] {
        producer
            .send(
                FutureRecord::to(&topic)
                    .payload(payload.as_slice())
                    .key("sr-key"),
                Timeout::After(Duration::from_secs(5)),
            )
            .await
            .unwrap();
    }

    let handle = tokio::spawn(async move { engine.run().await });
    tokio::time::sleep(Duration::from_millis(800)).await;
    assert_eq!(stats.records_total(), 5);
    assert_eq!(
        stats.batches_total(),
        0,
        "при недоступном SR батчи не пишутся"
    );

    // Восстанавливаем SR: вся порция обрабатывается ровно один раз, неизвестный ID уходит в DLQ.
    proxy.enabled.store(true, Ordering::Relaxed);
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let dlq_len = wal.dlq_entries().await.unwrap().len();
            if stats.batches_total() >= 3 && dlq_len == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "порция не обработалась после восстановления SR: batches={}, retries={}, records={}, engine_finished={}",
            stats.batches_total(),
            stats.registry_retries_total(),
            stats.records_total(),
            handle.is_finished()
        )
    });
    cancel.cancel();
    source.shutdown().await;
    handle.await.unwrap().unwrap();
    let entries = wal
        .read(OutboxCursor::default(), ReadLimits::default())
        .await
        .unwrap();
    assert_eq!(
        entries.len(),
        4,
        "Avro, JSON и два Protobuf message должны дать 4 группы"
    );
    let dlq = wal.dlq_entries().await.unwrap();
    assert_eq!(dlq.len(), 1);
    assert_eq!(dlq[0].entry.metadata.schema_id, SchemaId(65535));
    assert_eq!(dlq[0].entry.payload.as_ref(), &unknown[..]);
    assert!(proxy.requests.load(Ordering::Relaxed) >= 3);

    // Эволюция без рестарта consumer: регистрируем совместимую v2 (добавлено поле age с default),
    // публикуем запись с новым global ID в ту же группу.
    let avro_v2_def = r#"{"type":"record","name":"AvroUser","namespace":"demo","fields":[{"name":"id","type":"long"},{"name":"name","type":"string"},{"name":"age","type":["null","int"],"default":null}]}"#;
    let avro_v2_id = register_schema(
        &broker.sr_url,
        &format!("{topic}-demo.AvroUser"),
        serde_json::json!({"schemaType": "AVRO", "schema": avro_v2_def}),
    )
    .await;
    assert_ne!(avro_id, avro_v2_id);
    // id=100 -> zig-zag 200 = 0x80 0x01; name="bob" -> 0x06 "bob"; age=null -> 0x00.
    let avro_v2_payload = [
        vec![0x00],
        avro_v2_id.to_be_bytes().to_vec(),
        vec![0x80, 0x01, 0x06, b'b', b'o', b'b', 0x00],
    ]
    .concat();
    let mut second_cfg = KafkaRdkafkaConfig::new(&broker.brokers, "cg-sr-v2", vec![topic.clone()]);
    second_cfg.auto_offset_reset = KafkaAutoOffsetReset::Earliest;
    let second_cancel = CancellationToken::new();
    let second_source = Arc::new(
        RdkafkaKafkaSource::with_cancellation(second_cfg, second_cancel.child_token()).unwrap(),
    );
    let second_dir = tempfile::tempdir().unwrap();
    let second_wal = WalOutbox::open(wal_config(second_dir.path()))
        .await
        .unwrap();
    let second_engine = KafkaPullEngine::from_snapshot_with_registry(
        Arc::clone(&second_source),
        second_wal.clone(),
        store,
        IngressConfig::default(),
        KafkaPullConfig::new(format!("db.{topic}"), "cg-sr-v2", SchemaId(1)),
        Some(rouse_agent::KafkaSchemaRegistryRuntime {
            registry: Arc::new(HttpSchemaRegistry::new(sr_cfg.clone(), None).unwrap()),
            config: sr_cfg,
            stats: None,
        }),
        second_cancel.child_token(),
    )
    .unwrap();
    let second_stats = second_engine.stats();
    let second_handle = tokio::spawn(async move { second_engine.run().await });
    producer
        .send(
            FutureRecord::to(&topic)
                .payload(avro_v2_payload.as_slice())
                .key("sr-key"),
            Timeout::After(Duration::from_secs(5)),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(15), async {
        while second_stats.records_total() < 6 || second_stats.batches_total() < 4 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "эволюционная запись v2 не обработана: records={}, batches={}, retries={}, engine_finished={}",
            second_stats.records_total(),
            second_stats.batches_total(),
            second_stats.registry_retries_total(),
            second_handle.is_finished()
        )
    });
    second_cancel.cancel();
    second_handle.await.unwrap().unwrap();
    second_source.shutdown().await;
    let all_entries = second_wal
        .read(OutboxCursor::default(), ReadLimits::default())
        .await
        .unwrap();
    assert_eq!(all_entries.len(), 5);
    let avro_batches: Vec<_> = all_entries
        .iter()
        .filter(|e| e.metadata.schema_id == SchemaId(u64::from(avro_v2_id)))
        .collect();
    assert_eq!(avro_batches.len(), 1);
    assert_eq!(avro_batches[0].metadata.row_count, 1);
    second_wal.shutdown().await.unwrap();
    wal.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_schema_registry_required_poison_auth_metrics_and_restart() {
    if !docker_available() {
        eprintln!("Docker/образ Redpanda недоступен — тест Schema Registry пропущен");
        return;
    }
    let broker = start_redpanda("sr-poison").await;
    let topic = format!("sr-poison-{}", std::process::id());
    create_topic(&broker.brokers, &topic).await;
    let proxy = SrProxy::start(broker.sr_url.clone()).await;

    let json_def = r#"{"$schema":"https://json-schema.org/draft/2020-12/schema","title":"PoisonEvent","type":"object","required":["id"],"properties":{"id":{"type":"integer"}}}"#;
    let json_id = register_schema(
        &broker.sr_url,
        &format!("{topic}-PoisonEvent"),
        serde_json::json!({"schemaType": "JSON", "schema": json_def}),
    )
    .await;

    let store = test_snapshot(
        &format!("db.{topic}"),
        &[
            mapping(
                900,
                SchemaFormat::JsonSchema,
                "PoisonEvent",
                "",
                &[("id", "UInt64")],
            ),
            mapping(
                1,
                SchemaFormat::JsonSchema,
                "fallback",
                "",
                &[("id", "UInt64")],
            ),
        ],
    );

    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &broker.brokers)
        .create()
        .unwrap();
    // 1. Валидная запись с wire ID и конфликтующим ASCII header (wire побеждает).
    let mut valid = vec![0x00];
    valid.extend_from_slice(&json_id.to_be_bytes());
    valid.extend_from_slice(br#"{"id":1}"#);
    // 2. Unframed запись — в Required режиме обязана уйти в DLQ.
    let unframed = br#"{"id":2}"#;
    // 3. Короткий/повреждённый header с 0x00.
    let short = vec![0x00, 0, 0];
    // 4. Схема с title, но без совпадающего mapping? Нет: под title PoisonEvent маппинг есть,
    //    а вот schema ID 65000 отсутствует в реестре -> unknown DLQ.
    let unknown = vec![0x00, 0, 0, 0xFD, 0xE8, 0x12, 0x00];
    for payload in [&valid, &unframed[..], &short, &unknown] {
        producer
            .send(
                FutureRecord::to(&topic).payload(payload).key("k"),
                Timeout::After(Duration::from_secs(5)),
            )
            .await
            .unwrap();
    }

    let dir = tempfile::tempdir().unwrap();
    let wal = WalOutbox::open(wal_config(dir.path())).await.unwrap();
    let cancel = CancellationToken::new();
    let telemetry = Telemetry::new();
    let mut source_cfg = KafkaRdkafkaConfig::new(&broker.brokers, "cg-poison", vec![topic.clone()]);
    source_cfg.auto_offset_reset = KafkaAutoOffsetReset::Earliest;
    let source =
        Arc::new(RdkafkaKafkaSource::with_cancellation(source_cfg, cancel.child_token()).unwrap());
    let sr_cfg = KafkaSchemaRegistryConfig {
        url: proxy.url.clone(),
        wire_format: KafkaSchemaWireFormat::Required,
        subject_name_strategy: KafkaSubjectNameStrategy::RecordName,
        request_timeout: Duration::from_millis(600),
        ..KafkaSchemaRegistryConfig::default()
    };
    let stats = Arc::new(rouse_agent::telemetry::SchemaRegistryStats::new());
    let kafka_metrics = Arc::new(KafkaMetrics::new(Arc::new(
        rouse_agent::KafkaPullStats::default(),
    )));
    kafka_metrics.enable_schema_registry();
    let collector: Arc<dyn rouse_agent::telemetry::MetricsCollector> = kafka_metrics.clone();
    telemetry.register_collector(collector);
    let engine = KafkaPullEngine::from_snapshot_with_registry(
        Arc::clone(&source),
        wal.clone(),
        store,
        IngressConfig::default(),
        KafkaPullConfig::new(format!("db.{topic}"), "cg-poison", SchemaId(1)),
        Some(KafkaSchemaRegistryRuntime {
            registry: Arc::new(
                HttpSchemaRegistry::new(sr_cfg.clone(), Some(stats.clone())).unwrap(),
            ),
            config: sr_cfg.clone(),
            stats: Some(stats),
        }),
        cancel.child_token(),
    )
    .unwrap();
    let handle = tokio::spawn(async move { engine.run().await });
    tokio::time::timeout(Duration::from_secs(15), async {
        while wal.dlq_entries().await.unwrap().len() < 3 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("poison-записи не попали в DLQ");
    cancel.cancel();
    source.shutdown().await;
    handle.await.unwrap().unwrap();

    let entries = wal
        .read(OutboxCursor::default(), ReadLimits::default())
        .await
        .unwrap();
    assert_eq!(entries.len(), 1);
    let batch = decode_arrow_ipc(&entries[0].payload).unwrap();
    assert_eq!(batch.num_rows(), 1);
    let dlq = wal.dlq_entries().await.unwrap();
    assert_eq!(dlq.len(), 3);
    assert!(dlq.iter().any(|d| d.entry.payload.as_ref() == &short[..]));

    let mut body = String::new();
    let rendered = telemetry.render_prometheus();
    body.push_str(&rendered);
    assert!(rendered.contains("rouse_kafka_schema_registry_requests_total"));
    assert!(rendered.contains("rouse_kafka_schema_registry_wire_decode_errors_total"));
    assert!(
        !rendered.contains(&proxy.url),
        "URL реестра не должен попадать в labels"
    );
    wal.shutdown().await.unwrap();

    // Фатальная 401 на новом ID останавливает engine без DLQ и commit.
    let auth_topic = format!("sr-auth-{}", std::process::id());
    create_topic(&broker.brokers, &auth_topic).await;
    let auth_json_id = register_schema(
        &broker.sr_url,
        &format!("{auth_topic}-PoisonEvent"),
        serde_json::json!({"schemaType": "JSON", "schema": json_def}),
    )
    .await;
    let mut auth_payload = vec![0x00];
    auth_payload.extend_from_slice(&auth_json_id.to_be_bytes());
    auth_payload.extend_from_slice(br#"{"id":9}"#);
    producer
        .send(
            FutureRecord::to(&auth_topic)
                .payload(auth_payload.as_slice())
                .key("k"),
            Timeout::After(Duration::from_secs(5)),
        )
        .await
        .unwrap();
    proxy.force_unauthorized.store(true, Ordering::Relaxed);
    let auth_dir = tempfile::tempdir().unwrap();
    let auth_wal = WalOutbox::open(wal_config(auth_dir.path())).await.unwrap();
    let auth_cancel = CancellationToken::new();
    let mut auth_source_cfg =
        KafkaRdkafkaConfig::new(&broker.brokers, "cg-auth", vec![auth_topic.clone()]);
    auth_source_cfg.auto_offset_reset = KafkaAutoOffsetReset::Earliest;
    let auth_source = Arc::new(
        RdkafkaKafkaSource::with_cancellation(auth_source_cfg, auth_cancel.child_token()).unwrap(),
    );
    let auth_store = test_snapshot(
        &format!("db.{auth_topic}"),
        &[mapping(
            900,
            SchemaFormat::JsonSchema,
            "PoisonEvent",
            "",
            &[("id", "UInt64")],
        )],
    );
    let auth_engine = KafkaPullEngine::from_snapshot_with_registry(
        Arc::clone(&auth_source),
        auth_wal.clone(),
        auth_store,
        IngressConfig::default(),
        KafkaPullConfig::new(format!("db.{auth_topic}"), "cg-auth", SchemaId(1)),
        Some(KafkaSchemaRegistryRuntime {
            registry: Arc::new(HttpSchemaRegistry::new(sr_cfg.clone(), None).unwrap()),
            config: sr_cfg,
            stats: None,
        }),
        auth_cancel.child_token(),
    )
    .unwrap();
    let auth_handle = tokio::spawn(async move { auth_engine.run().await });
    let result = tokio::time::timeout(Duration::from_secs(15), auth_handle)
        .await
        .expect("engine должен завершиться при 401")
        .unwrap();
    assert!(
        result.is_err(),
        "при 401 engine обязан остановиться с ошибкой"
    );
    assert!(auth_wal.dlq_entries().await.unwrap().is_empty());
    auth_source.shutdown().await;
    auth_wal.shutdown().await.unwrap();
}
