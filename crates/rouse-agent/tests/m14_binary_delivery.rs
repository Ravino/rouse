//! Бинарный E2E-тест M14: живой `rouse-agent` принимает `POST /v1/batches`, подтверждает durable ACK
//! до доставки, выгружает данные в ClickHouse через `Router`/`DeliveryLoop` и после рестарта
//! доигрывает старый WAL без повторного ingress.

#![cfg(feature = "clickhouse")]

use std::convert::Infallible;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use arrow_array::{ArrayRef, RecordBatch, StringArray, UInt64Array};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use rouse_codec::arrow::encode_arrow_ipc;
use rouse_codec::ch_type::CH_TYPE_METADATA_KEY;
use rouse_store::{Outbox, WalConfig, WalOutbox};

struct MockClickHouse {
    url: String,
    fail_inserts: Arc<AtomicBool>,
    inserts: Arc<Mutex<Vec<Bytes>>>,
}

impl MockClickHouse {
    async fn start() -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let fail_inserts = Arc::new(AtomicBool::new(true));
        let inserts = Arc::new(Mutex::new(Vec::new()));

        let accept_state = (Arc::clone(&fail_inserts), Arc::clone(&inserts));
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let (fail_inserts, inserts) =
                    (Arc::clone(&accept_state.0), Arc::clone(&accept_state.1));
                tokio::spawn(async move {
                    let service = service_fn(move |mut req: Request<hyper::body::Incoming>| {
                        let fail_inserts = Arc::clone(&fail_inserts);
                        let inserts = Arc::clone(&inserts);
                        async move {
                            let is_insert = req.method() == Method::POST
                                && req.uri().query().is_some_and(|q| q.contains("INSERT"));
                            if is_insert {
                                let compressed = req
                                    .headers()
                                    .get("Content-Encoding")
                                    .is_some_and(|v| v.as_bytes().eq_ignore_ascii_case(b"zstd"));
                                let mut raw = Vec::new();
                                while let Some(Ok(frame)) = req.body_mut().frame().await {
                                    if let Ok(data) = frame.into_data() {
                                        raw.extend_from_slice(&data);
                                    }
                                }
                                if fail_inserts.load(Ordering::SeqCst) {
                                    return Ok::<_, Infallible>(
                                        Response::builder()
                                            .status(StatusCode::SERVICE_UNAVAILABLE)
                                            .body(
                                                Full::new(Bytes::from("mock transient"))
                                                    .map_err(|never| match never {})
                                                    .boxed(),
                                            )
                                            .unwrap(),
                                    );
                                }
                                let decoded = if compressed {
                                    zstd::stream::decode_all(raw.as_slice()).unwrap()
                                } else {
                                    raw
                                };
                                inserts.lock().unwrap().push(Bytes::from(decoded));
                            }
                            Ok::<_, Infallible>(
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .header("X-ClickHouse-Summary", r#"{"written_rows":"2"}"#)
                                    .body(
                                        Full::new(Bytes::new())
                                            .map_err(|never| match never {})
                                            .boxed(),
                                    )
                                    .unwrap(),
                            )
                        }
                    });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        Self {
            url,
            fail_inserts,
            inserts,
        }
    }
}

struct AgentProc {
    child: Option<Child>,
    log_path: PathBuf,
    port: u16,
}

impl AgentProc {
    fn spawn(dir: &Path, ch_url: &str, extra_env: &[(&str, &str)]) -> Self {
        let port = free_port();
        let config_path = dir.join("agent.toml");
        std::fs::write(
            &config_path,
            format!(
                r#"generation = 1
listen_http = "127.0.0.1:{port}"
outbox_dir = "{}"
max_outbox_bytes = 67108864

[ingress]
durability = "GroupSync"

[routes."db.events"]
default_pool = "default"
policy = {{ type = "explicit" }}

[routes."db.events".pools.default]
compression = "None"
max_in_flight = 4

[[routes."db.events".pools.default.replicas]]
endpoint = "{ch_url}"
weight = 1
"#,
                dir.join("wal").display()
            ),
        )
        .unwrap();
        let log_path = dir.join(format!("agent-{port}.log"));
        let log = std::fs::File::create(&log_path).unwrap();
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_rouse-agent"));
        cmd.arg("--config")
            .arg(&config_path)
            .stdout(Stdio::from(log.try_clone().unwrap()))
            .stderr(Stdio::from(log));
        for (key, value) in extra_env {
            cmd.env(key, value);
        }
        let child = cmd.spawn().expect("запуск rouse-agent");
        Self {
            child: Some(child),
            log_path,
            port,
        }
    }

    fn logs(&self) -> String {
        std::fs::read_to_string(&self.log_path).unwrap_or_default()
    }

    async fn wait_ready(&mut self, client: &reqwest::Client) {
        let url = format!("http://127.0.0.1:{}/metrics", self.port);
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Some(status) = self.child.as_mut().unwrap().try_wait().unwrap() {
                panic!(
                    "rouse-agent завершился до готовности ({status}):\n{}",
                    self.logs()
                );
            }
            if let Ok(resp) = client.get(&url).send().await
                && resp.status().is_success()
            {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "rouse-agent не готов:\n{}",
                self.logs()
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    fn sigint_and_wait(self) {
        self.signal_and_wait("INT");
    }

    fn sigterm_and_wait(self) {
        self.signal_and_wait("TERM");
    }

    fn signal_and_wait(mut self, signal: &str) {
        let mut child = self.child.take().unwrap();
        let sent = Command::new("kill")
            .arg(format!("-{signal}"))
            .arg(child.id().to_string())
            .status()
            .unwrap();
        assert!(sent.success());
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if let Some(status) = child.try_wait().unwrap() {
                assert!(
                    status.success(),
                    "выход по SIG{signal} {status}:\n{}",
                    self.logs()
                );
                return;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        let _ = child.kill();
        let _ = child.wait();
        panic!(
            "rouse-agent не остановился по SIG{signal}:\n{}",
            self.logs()
        );
    }
}

impl Drop for AgentProc {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn sample_ipc(ids: Vec<u64>, tags: Vec<&str>) -> Bytes {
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
    ];
    let cols: Vec<ArrayRef> = vec![
        Arc::new(UInt64Array::from(ids)),
        Arc::new(StringArray::from(tags)),
    ];
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).unwrap();
    encode_arrow_ipc(&batch).unwrap()
}

async fn post_batch(client: &reqwest::Client, port: u16, payload: &Bytes) -> serde_json::Value {
    let resp = client
        .post(format!("http://127.0.0.1:{port}/v1/batches"))
        .header("content-type", "application/octet-stream")
        .header("x-rouse-table", "db.events")
        .header("x-rouse-format", "arrow_ipc")
        .header("x-rouse-row-count", "2")
        .body(payload.clone())
        .send()
        .await
        .unwrap();
    let status = resp.status();
    let body = resp.text().await.unwrap();
    assert_eq!(status, reqwest::StatusCode::ACCEPTED, "{body}");
    serde_json::from_str(&body).unwrap()
}

#[tokio::test]
async fn binary_acks_to_wal_before_ch_delivery_and_replays_after_restart() {
    let ch = MockClickHouse::start().await;
    let dir = tempfile::tempdir().unwrap();
    let client = reqwest::Client::new();

    let mut first = AgentProc::spawn(dir.path(), &ch.url, &[]);
    first.wait_ready(&client).await;

    // ClickHouse отвечает 503, но ingress подтверждает запись только после fsync WAL.
    let ack = post_batch(
        &client,
        first.port,
        &sample_ipc(vec![10, 20], vec!["alpha", "beta"]),
    )
    .await;
    assert_eq!(ack["sequence"], 1);
    assert_eq!(ack["deduplicated"], false);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(ch.inserts.lock().unwrap().is_empty());
    first.sigint_and_wait();

    // Батч остался неподтверждённым в WAL после остановки процесса.
    let wal = WalOutbox::open(WalConfig::new(dir.path().join("wal"), 64 << 20))
        .await
        .unwrap();
    let recovered = wal.recover().await.unwrap();
    assert_eq!(recovered.replayable_count, 1);
    wal.shutdown().await.unwrap();
    drop(wal);

    // Рестарт без повторного POST /v1/batches: старый WAL выгружается автоматически.
    ch.fail_inserts.store(false, Ordering::SeqCst);
    let mut second = AgentProc::spawn(dir.path(), &ch.url, &[]);
    second.wait_ready(&client).await;
    let deadline = Instant::now() + Duration::from_secs(10);
    while ch.inserts.lock().unwrap().is_empty() {
        assert!(
            Instant::now() < deadline,
            "WAL не выгружен:\n{}",
            second.logs()
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let recorded = ch.inserts.lock().unwrap()[0].clone();
    assert_eq!(
        &recorded[..2],
        &[2, 2],
        "Native header: 2 колонки, 2 строки"
    );
    assert!(
        recorded.windows(2).any(|w| w == b"id") && recorded.windows(3).any(|w| w == b"tag"),
        "имена колонок присутствуют в Native payload"
    );
    second.sigint_and_wait();

    let wal = WalOutbox::open(WalConfig::new(dir.path().join("wal"), 64 << 20))
        .await
        .unwrap();
    let recovered = wal.recover().await.unwrap();
    assert_eq!(recovered.replayable_count, 0);
    wal.shutdown().await.unwrap();
}

#[tokio::test]
async fn binary_gracefully_shuts_down_on_sigterm() {
    let ch = MockClickHouse::start().await;
    let dir = tempfile::tempdir().unwrap();
    let client = reqwest::Client::new();

    let mut agent = AgentProc::spawn(dir.path(), &ch.url, &[]);
    agent.wait_ready(&client).await;
    let ack = post_batch(&client, agent.port, &sample_ipc(vec![30], vec!["sigterm"])).await;
    assert_eq!(ack["sequence"], 1);
    ch.fail_inserts.store(false, Ordering::SeqCst);
    let deadline = Instant::now() + Duration::from_secs(10);
    while ch.inserts.lock().unwrap().is_empty() {
        assert!(
            Instant::now() < deadline,
            "батч не выгружен до SIGTERM:\n{}",
            agent.logs()
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    agent.sigterm_and_wait();

    let wal = WalOutbox::open(WalConfig::new(dir.path().join("wal"), 64 << 20))
        .await
        .unwrap();
    let recovered = wal.recover().await.unwrap();
    assert_eq!(
        recovered.replayable_count, 0,
        "SIGTERM обязан дождаться выгрузки и штатно закрыть WAL"
    );
    wal.shutdown().await.unwrap();
}

struct ChContainer {
    id: String,
    port: u16,
}

impl ChContainer {
    fn start() -> Option<(Self, String)> {
        let out = Command::new("docker")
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
        let port_out = Command::new("docker")
            .args(["port", &id, "8123/tcp"])
            .output()
            .ok()?;
        let mapping = String::from_utf8(port_out.stdout).ok()?;
        let port: u16 = mapping.trim().rsplit_once(':')?.1.parse().ok()?;
        let container = Self { id, port };
        let url = format!("http://127.0.0.1:{port}");
        for _ in 0..120 {
            if container.query("SELECT 1", b"").0 == 200 {
                return Some((container, url));
            }
            std::thread::sleep(Duration::from_millis(250));
        }
        let logs = Command::new("docker")
            .args(["logs", &container.id])
            .output()
            .map(|out| String::from_utf8_lossy(&out.stdout).into_owned())
            .unwrap_or_default();
        panic!("контейнер ClickHouse запущен, но не стал готов за 30 с:\n{logs}");
    }

    fn query(&self, sql: &str, body: &[u8]) -> (u16, String) {
        let url = format!("http://127.0.0.1:{}/?query={}", self.port, urlencode(sql));
        let out = Command::new("curl")
            .args([
                "-sS",
                "-w",
                "\n%{http_code}",
                "-u",
                "default:rouse-test",
                "-X",
                "POST",
                "--data-binary",
                "@-",
                &url,
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .and_then(|mut child| {
                use std::io::Write;
                child.stdin.take().unwrap().write_all(body).unwrap();
                child.wait_with_output()
            });
        let Ok(out) = out else {
            return (0, String::new());
        };
        let text = String::from_utf8_lossy(&out.stdout);
        let Some((body, status)) = text.rsplit_once('\n') else {
            return (0, text.into_owned());
        };
        (status.trim().parse().unwrap_or(0), body.to_owned())
    }
}

impl Drop for ChContainer {
    fn drop(&mut self) {
        let _ = Command::new("docker")
            .args(["rm", "-f", &self.id])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
}

fn urlencode(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-') {
            out.push(char::from(b));
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

#[tokio::test]
async fn binary_delivers_arrow_ipc_to_real_clickhouse_25_8() {
    if !docker_available() {
        eprintln!("SKIP: Docker daemon или образ clickhouse/clickhouse-server:25.8 недоступен");
        return;
    }
    let (ch, ch_url) =
        ChContainer::start().expect("Docker доступен, но контейнер ClickHouse 25.8 не запустился");
    let (status, body) = ch.query("CREATE DATABASE db", b"");
    assert_eq!(status, 200, "{body}");
    let (status, body) = ch.query(
        "CREATE TABLE db.events (id UInt64, tag LowCardinality(String)) ENGINE = MergeTree ORDER BY id",
        b"",
    );
    assert_eq!(status, 200, "{body}");

    let dir = tempfile::tempdir().unwrap();
    let mut agent = AgentProc::spawn(
        dir.path(),
        &ch_url,
        &[
            ("ROUSE_CLICKHOUSE_USER", "default"),
            ("ROUSE_CLICKHOUSE_PASSWORD", "rouse-test"),
        ],
    );
    let client = reqwest::Client::new();
    agent.wait_ready(&client).await;
    let payload = sample_ipc(vec![10, 20], vec!["alpha", "beta"]);
    let ack = post_batch(&client, agent.port, &payload).await;
    assert_eq!(ack["deduplicated"], false);

    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let (status, rows) = ch.query("SELECT id, tag FROM db.events ORDER BY id FORMAT TSV", b"");
        if status == 200 && rows == "10\talpha\n20\tbeta\n" {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "строки не появились в CH: {rows:?}\n{}",
            agent.logs()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    agent.sigint_and_wait();
}

fn docker_available() -> bool {
    if std::process::Command::new("docker")
        .args(["image", "inspect", "clickhouse/clickhouse-server:25.8"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
    {
        return true;
    }
    // Если демон Docker доступен, пробуем скачать образ; при успехе ошибки старта —
    // это уже реальная ошибка теста, а не повод для молчаливого SKIP.
    std::process::Command::new("docker")
        .args(["pull", "-q", "clickhouse/clickhouse-server:25.8"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

#[cfg(not(feature = "kafka"))]
#[test]
fn binary_rejects_kafka_pull_config_without_kafka_feature() {
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("kafka.toml");
    std::fs::write(
        &config_path,
        r#"generation = 1
outbox_dir = "/tmp/unused-rouse-wal"

[routes."db.events"]
default_pool = "default"
policy = { type = "explicit" }

[routes."db.events".pools.default]
compression = "None"
max_in_flight = 4

[[routes."db.events".pools.default.replicas]]
endpoint = "http://127.0.0.1:8123"
weight = 1

[[kafka_pull]]
stream = "db.events"
schema_id = 1
bootstrap_servers = "127.0.0.1:9092"
group_id = "rouse"
topics = ["events"]
"#,
    )
    .unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_rouse-agent"))
        .arg("--config")
        .arg(&config_path)
        .arg("--lint")
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("фичи kafka"), "{stderr}");
}
