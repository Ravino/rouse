//! Интеграционные fault-тесты M9: ретраи и backoff `DeliveryLoop` против mock ClickHouse,
//! таймауты медленных ответов, постоянная ошибка 60, битый Arrow IPC в WAL и живой
//! ClickHouse 25.8 для проверки дедупликации при таймауте после фактической вставки.

#![cfg(feature = "clickhouse")]

use std::convert::Infallible;
use std::io::Read;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use arrow_array::{ArrayRef, Int64Array, RecordBatch, UInt64Array};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Bytes as HyperBytes;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use rouse_agent::ch_http::{ClickHouseHttpConfig, ClickHouseHttpEgress};
use rouse_agent::delivery::{DeliveryConfig, DeliveryLoop};
use rouse_codec::arrow::encode_arrow_ipc;
use rouse_codec::ch_type::CH_TYPE_METADATA_KEY;
use rouse_core::{
    BatchId, BatchMetadata, BundleHash, Compression, Generation, PayloadFormat, RouteTarget,
    SchemaId,
};
use rouse_store::{DlqEntry, Durability, InMemoryOutbox, NewOutboxEntry, Outbox};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::sync::CancellationToken;

fn sample_batch() -> RecordBatch {
    let fields = vec![
        Field::new("id", DataType::UInt64, false).with_metadata(
            [(CH_TYPE_METADATA_KEY.to_owned(), "UInt64".to_owned())]
                .into_iter()
                .collect(),
        ),
        Field::new("val", DataType::Int64, true).with_metadata(
            [(
                CH_TYPE_METADATA_KEY.to_owned(),
                "Nullable(Int64)".to_owned(),
            )]
            .into_iter()
            .collect(),
        ),
    ];
    RecordBatch::try_new(
        Arc::new(Schema::new(fields)),
        vec![
            Arc::new(UInt64Array::from(vec![10u64, 20, 30])) as ArrayRef,
            Arc::new(Int64Array::from(vec![Some(1), None, Some(-3)])) as ArrayRef,
        ],
    )
    .unwrap()
}

fn meta(stream: &str, rows: u64) -> BatchMetadata {
    BatchMetadata {
        batch_id: BatchId::new(),
        bundle_hash: BundleHash::ZERO,
        schema_id: SchemaId(1),
        schema_generation: Generation::INITIAL,
        route_generation: Generation::INITIAL,
        stream: stream.to_owned(),
        target: RouteTarget::DefaultPool,
        format: PayloadFormat::ArrowIpc,
        compression: Compression::None,
        row_count: rows,
        uncompressed_bytes: 0,
        created_at_unix_ms: 1,
        pinned_route: None,
    }
}

async fn append_ipc<O: Outbox>(outbox: &O, stream: &str, payload: Bytes, rows: u64) -> BatchId {
    let m = meta(stream, rows);
    let id = m.batch_id;
    outbox
        .append(NewOutboxEntry {
            metadata: m,
            payload,
            durability: Durability::Relaxed,
            table_quota: rouse_store::TableQuota::default(),
            #[cfg(feature = "otel")]
            trace_context: None,
            columns: Vec::new(),
            body_kind: rouse_store::BodyKind::default(),
        })
        .await
        .unwrap();
    id
}

#[derive(Debug, Clone)]
struct CapturedRequest {
    at: Instant,
    query: String,
    query_id: String,
    dedup_token: String,
    content_encoding: Option<String>,
    body: Bytes,
}

#[derive(Debug, Clone)]
enum Step {
    Error {
        status: u16,
        code: Option<u32>,
        body: &'static str,
    },
    Slow {
        delay: Duration,
        then_status: u16,
    },
    Ok(u64),
}

type TableScripts = Arc<(
    Vec<(String, Vec<Step>)>,
    Mutex<std::collections::HashMap<String, usize>>,
)>;

struct MockCh {
    url: String,
    requests: Arc<Mutex<Vec<CapturedRequest>>>,
    cancel: CancellationToken,
}

impl MockCh {
    async fn start(steps: Vec<Step>) -> Self {
        Self::start_inner(steps, None).await
    }

    /// Сценарии `Step` отдельно для таблицы (подстрока `INSERT INTO` SQL): индекс шага считается
    /// per `dedup_token`, поэтому параллельная/чередующаяся доставка батчей не ломает скрипт.
    async fn start_for_tables(scripts: Vec<(&str, Vec<Step>)>) -> Self {
        let table_scripts: TableScripts = Arc::new((
            scripts
                .into_iter()
                .map(|(k, v)| (k.to_owned(), v))
                .collect(),
            Mutex::new(std::collections::HashMap::new()),
        ));
        Self::start_inner(vec![Step::Ok(0)], Some(table_scripts)).await
    }

    async fn start_inner(steps: Vec<Step>, table_scripts: Option<TableScripts>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let steps = Arc::new(steps);
        let idx = Arc::new(AtomicU64::new(0));
        let cancel = CancellationToken::new();

        let server_cancel = cancel.clone();
        let server_reqs = requests.clone();
        tokio::spawn(async move {
            loop {
                let accepted = tokio::select! {
                    _ = server_cancel.cancelled() => break,
                    res = listener.accept() => res,
                };
                let Ok((stream, _)) = accepted else { break };
                let reqs = server_reqs.clone();
                let steps = steps.clone();
                let idx = idx.clone();
                let table_scripts = table_scripts.clone();
                tokio::spawn(async move {
                    let _ = handle_conn(stream, reqs, steps, idx, table_scripts).await;
                });
            }
        });

        Self {
            url: format!("http://{addr}"),
            requests,
            cancel,
        }
    }

    fn captured(&self) -> Vec<CapturedRequest> {
        self.requests.lock().unwrap().clone()
    }
}

impl Drop for MockCh {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

async fn handle_conn(
    stream: TcpStream,
    requests: Arc<Mutex<Vec<CapturedRequest>>>,
    steps: Arc<Vec<Step>>,
    idx: Arc<AtomicU64>,
    table_scripts: Option<TableScripts>,
) -> Result<(), hyper::Error> {
    let service = service_fn(move |req: Request<hyper::body::Incoming>| {
        let requests = requests.clone();
        let steps = steps.clone();
        let idx = idx.clone();
        let table_scripts = table_scripts.clone();
        async move {
            let at = Instant::now();
            let (parts, body) = req.into_parts();
            let Ok(collected) = body.collect().await else {
                return Ok::<_, Infallible>(Response::new(Full::new(HyperBytes::new())));
            };
            let raw_body = collected.to_bytes();
            let params = parse_params(parts.uri.query().unwrap_or(""));
            let query = params
                .iter()
                .find(|(k, _)| k == "query")
                .map(|(_, v)| v.clone())
                .unwrap_or_default();
            let query_id = params
                .iter()
                .find(|(k, _)| k == "query_id")
                .map(|(_, v)| v.clone())
                .unwrap_or_default();
            let dedup_token = extract_dedup_token(&query);
            let content_encoding = parts
                .headers
                .get("content-encoding")
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned);
            requests.lock().unwrap().push(CapturedRequest {
                at,
                query: query.clone(),
                query_id,
                dedup_token: dedup_token.clone(),
                content_encoding,
                body: raw_body,
            });

            let step = if let Some(ts) = &table_scripts {
                let found = ts.0.iter().find(|(k, _)| query.contains(k));
                if let Some((_, script)) = found {
                    let mut map = ts.1.lock().unwrap();
                    let n = map.entry(dedup_token.clone()).or_insert(0);
                    let step = script
                        .get(*n)
                        .unwrap_or_else(|| script.last().unwrap())
                        .clone();
                    *n += 1;
                    step
                } else {
                    let step_idx = idx.fetch_add(1, Ordering::SeqCst) as usize;
                    steps
                        .get(step_idx)
                        .unwrap_or_else(|| steps.last().unwrap())
                        .clone()
                }
            } else {
                let step_idx = idx.fetch_add(1, Ordering::SeqCst) as usize;
                steps
                    .get(step_idx)
                    .unwrap_or_else(|| steps.last().unwrap())
                    .clone()
            };
            let (status, code, body_text, delay, rows) = match step {
                Step::Error { status, code, body } => (status, code, body, Duration::ZERO, 0),
                Step::Slow { delay, then_status } => (then_status, None, "", delay, 3),
                Step::Ok(rows) => (200, None, "", Duration::ZERO, rows),
            };
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            let mut builder = Response::builder().status(StatusCode::from_u16(status).unwrap());
            if let Some(code) = code {
                builder = builder.header("X-ClickHouse-Exception-Code", code.to_string());
            }
            if status == 200 {
                builder = builder.header(
                    "X-ClickHouse-Summary",
                    format!("{{\"written_rows\":\"{rows}\",\"elapsed_ns\":\"1000\"}}"),
                );
            }
            let resp = builder
                .body(Full::new(HyperBytes::from_static(body_text.as_bytes())))
                .unwrap();
            Ok::<_, Infallible>(resp)
        }
    });
    hyper::server::conn::http1::Builder::new()
        .serve_connection(TokioIo::new(stream), service)
        .await
}

fn parse_params(query: &str) -> Vec<(String, String)> {
    query
        .split('&')
        .filter_map(|pair| {
            let (k, v) = pair.split_once('=')?;
            Some((percent_decode(k), percent_decode(v)))
        })
        .collect()
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(hex) = u8::from_str_radix(&s[i + 1..i + 3], 16) {
                out.push(hex);
                i += 3;
                continue;
            }
        } else if bytes[i] == b'+' {
            out.push(b' ');
            i += 1;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn extract_dedup_token(query: &str) -> String {
    let marker = "insert_deduplication_token = '";
    let start = query.find(marker).map_or(0, |i| i + marker.len());
    let rest = &query[start..];
    let end = rest.find('\'').unwrap_or(rest.len());
    rest[..end].to_owned()
}

async fn wait_for<F: Fn() -> bool>(pred: F) {
    for _ in 0..500 {
        if pred() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("условие не выполнилось за 5 секунд");
}

async fn run_delivery<O: Outbox + 'static>(
    outbox: Arc<O>,
    egress: Arc<ClickHouseHttpEgress>,
    format: PayloadFormat,
    compression: Compression,
) -> (Arc<rouse_agent::DeliveryStats>, CancellationToken) {
    let cancel = CancellationToken::new();
    let loop_ = DeliveryLoop::new(
        outbox,
        egress,
        DeliveryConfig {
            max_concurrency: 1,
            output_format: format,
            compression,
            initial_backoff: Duration::from_millis(10),
            max_backoff: Duration::from_millis(500),
            drop_missing_table: true,
            // Фикстура этого файла проверяет DLQ для code 16 — явно отключаем его выброс.
            drop_missing_column: false,
            idle_poll_interval: Duration::from_millis(5),
            ..Default::default()
        },
        cancel.clone(),
    )
    .unwrap()
    .with_coalesce(rouse_agent::BatchingConfig {
        enabled: false,
        drop_missing_table: true,
        drop_missing_column: false,
        ..Default::default()
    });
    let stats = loop_.stats();
    tokio::spawn(loop_.run());
    (stats, cancel)
}

#[tokio::test]
async fn transient_and_backpressure_codes_retry_with_backoff_and_stable_dedup() {
    let steps = vec![
        Step::Error {
            status: 429,
            code: Some(202),
            body: "Code: 202. Too many simultaneous queries",
        },
        Step::Error {
            status: 503,
            code: Some(203),
            body: "Code: 203. Too many simultaneous queries",
        },
        Step::Error {
            status: 500,
            code: Some(241),
            body: "Code: 241. Memory limit exceeded",
        },
        Step::Error {
            status: 500,
            code: Some(252),
            body: "Code: 252. Too many parts",
        },
        Step::Error {
            status: 400,
            code: Some(159),
            body: "Code: 159. Timeout exceeded",
        },
        Step::Error {
            status: 500,
            code: None,
            body: "Internal error",
        },
        Step::Ok(3),
    ];
    let mock = MockCh::start(steps).await;
    let outbox = Arc::new(InMemoryOutbox::new(16 << 20));
    let batch_id = append_ipc(
        &*outbox,
        "db.t",
        encode_arrow_ipc(&sample_batch()).unwrap(),
        3,
    )
    .await;

    let mut cfg = ClickHouseHttpConfig::new(&mock.url, "default", "");
    cfg.request_timeout = Duration::from_secs(5);
    let egress = Arc::new(ClickHouseHttpEgress::new(cfg).unwrap());
    let started = Instant::now();
    let (stats, cancel) = run_delivery(
        outbox.clone(),
        egress,
        PayloadFormat::Native,
        Compression::Zstd { level: 3 },
    )
    .await;
    wait_for(|| stats.delivered() == 1).await;
    let elapsed = started.elapsed();
    cancel.cancel();

    assert_eq!(stats.delivered(), 1);
    assert_eq!(
        stats.retries(),
        6,
        "5 кодов + 1 generic 500 должны дать 6 ретраев"
    );
    assert_eq!(stats.dlq(), 0);
    assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);

    // 4 backpressure-ответа дают retry_after >= 250 мс каждый на отложенном перечитывании.
    assert!(
        elapsed >= Duration::from_millis(1_000),
        "backoff слишком короткий: {elapsed:?}"
    );

    let reqs = mock.captured();
    assert_eq!(reqs.len(), 7);
    let expected_token = batch_id.dedup_token();
    let mut query_ids = std::collections::HashSet::new();
    for (attempt, req) in reqs.iter().enumerate() {
        assert_eq!(req.dedup_token, expected_token);
        // При отложенном ретрае через reread каждая попытка начинает attempt с 0,
        // но query_id обязан оставаться уникальным (случайный суффикс).
        assert!(
            req.query_id
                .starts_with(&format!("rouse-{expected_token}-")),
            "неожиданный формат query_id: {}",
            req.query_id
        );
        assert!(
            query_ids.insert(req.query_id.clone()),
            "query_id повторился на попытке {attempt}"
        );
        assert!(
            !req.query.contains("query_id"),
            "query_id не должен попадать в SQL"
        );
        if attempt > 0 {
            let gap = req.at.duration_since(reqs[attempt - 1].at);
            let min_gap = if attempt <= 4 {
                Duration::from_millis(250)
            } else if attempt == 5 {
                Duration::from_millis(5)
            } else {
                Duration::from_millis(10)
            };
            assert!(
                gap >= min_gap,
                "интервал перед попыткой {attempt} слишком мал: {gap:?}"
            );
        }
        assert_eq!(req.content_encoding.as_deref(), Some("zstd"));
        let mut decoded = Vec::new();
        zstd::stream::Decoder::new(req.body.as_ref())
            .unwrap()
            .read_to_end(&mut decoded)
            .unwrap();
        assert_eq!(&decoded[..2], &[2, 3], "Native: 2 колонки, 3 строки");
    }
}

#[tokio::test]
async fn slow_response_defers_retry_and_permanent_16_goes_to_dlq() {
    // Сценарии по таблицам: db.t — два медленных ответа (таймаут) и Ok; db.missing — сразу Permanent 16.
    // При неблокируемом reread запросы таблиц могут чередоваться — группируем проверки по dedup_token.
    let mock = MockCh::start_for_tables(vec![
        (
            "`db`.`t`",
            vec![
                Step::Slow {
                    delay: Duration::from_millis(250),
                    then_status: 200,
                },
                Step::Slow {
                    delay: Duration::from_millis(250),
                    then_status: 200,
                },
                Step::Ok(3),
            ],
        ),
        (
            "`db`.`missing`",
            vec![Step::Error {
                status: 400,
                code: Some(16),
                body: "Code: 16. No such column",
            }],
        ),
    ])
    .await;
    let outbox = Arc::new(InMemoryOutbox::new(16 << 20));
    let ipc = encode_arrow_ipc(&sample_batch()).unwrap();
    let t_id = append_ipc(&*outbox, "db.t", ipc.clone(), 3).await;
    let bad_id = append_ipc(&*outbox, "db.missing", ipc, 3).await;

    let mut cfg = ClickHouseHttpConfig::new(&mock.url, "default", "");
    cfg.request_timeout = Duration::from_millis(60);
    let egress = Arc::new(ClickHouseHttpEgress::new(cfg).unwrap());
    let (stats, cancel) = run_delivery(
        outbox.clone(),
        egress,
        PayloadFormat::RowBinary,
        Compression::Lz4,
    )
    .await;
    wait_for(|| stats.dlq() == 1).await;
    wait_for(|| stats.delivered() == 1).await;
    cancel.cancel();

    assert_eq!(stats.delivered(), 1);
    assert_eq!(stats.retries(), 2);
    assert_eq!(stats.dlq(), 1);
    let cp = outbox.checkpoint().await.unwrap();
    assert_eq!(cp.pending_count, 0);
    let dlq: Vec<DlqEntry> = outbox.dlq_entries().unwrap();
    assert_eq!(dlq.len(), 1);
    assert_eq!(dlq[0].entry.metadata.batch_id, bad_id);
    assert_eq!(dlq[0].reason.clickhouse_code, Some(16));
    assert_eq!(dlq[0].reason.http_status, Some(400));
    assert_eq!(dlq[0].reason.category, "clickhouse_permanent");

    let reqs = mock.captured();
    assert_eq!(reqs.len(), 4);
    let t_token = t_id.dedup_token();
    let bad_token = bad_id.dedup_token();
    let reqs_t: Vec<_> = reqs.iter().filter(|r| r.dedup_token == t_token).collect();
    let reqs_bad: Vec<_> = reqs.iter().filter(|r| r.dedup_token == bad_token).collect();
    assert_eq!(
        reqs_t.len(),
        3,
        "2 отложенных ретрая таймаута + 1 успех батча db.t"
    );
    assert_eq!(reqs_bad.len(), 1, "Permanent 16 повторяется 0 раз");
    let mut qids = std::collections::HashSet::new();
    for r in &reqs_t {
        assert_eq!(
            r.dedup_token, t_token,
            "dedup_token стабилен на отложенных ретраях"
        );
        assert!(
            qids.insert(&r.query_id),
            "query_id уникален на каждую попытку"
        );
        assert_eq!(r.content_encoding.as_deref(), Some("lz4"));
    }
    assert_eq!(reqs_bad[0].dedup_token, bad_token);
    let mut decoded = Vec::new();
    lz4_flex::frame::FrameDecoder::new(reqs_t[2].body.as_ref())
        .read_to_end(&mut decoded)
        .unwrap();
    // UInt64 (8) + Nullable(Int64): Some=9 байт, NULL=1 байт -> 24 + 9 + 1 + 9 = 43.
    assert_eq!(decoded.len(), 43);
}

#[tokio::test]
async fn corrupted_arrow_ipc_in_wal_goes_to_dlq_without_losing_other_batches() {
    let outbox = Arc::new(InMemoryOutbox::new(16 << 20));
    let good = encode_arrow_ipc(&sample_batch()).unwrap();
    let good_id = append_ipc(&*outbox, "db.t", good.clone(), 3).await;
    // Битый meta_len: 2 GiB при крошечном payload.
    let mut bad_len = Vec::new();
    bad_len.extend_from_slice(&[0xFF; 4]);
    bad_len.extend_from_slice(&0x7FFF_FFFFi32.to_le_bytes());
    bad_len.extend_from_slice(&[0; 16]);
    let bad_id = append_ipc(&*outbox, "db.t", Bytes::from(bad_len), 3).await;
    let tail_id = append_ipc(&*outbox, "db.t", good, 3).await;

    let mock = MockCh::start(vec![Step::Ok(3)]).await;
    let mut cfg = ClickHouseHttpConfig::new(&mock.url, "default", "");
    cfg.request_timeout = Duration::from_secs(2);
    let egress = Arc::new(ClickHouseHttpEgress::new(cfg).unwrap());
    let (stats, cancel) = run_delivery(
        outbox.clone(),
        egress,
        PayloadFormat::Native,
        Compression::None,
    )
    .await;
    wait_for(|| stats.delivered() == 2 && stats.dlq() == 1).await;
    cancel.cancel();

    let cp = outbox.checkpoint().await.unwrap();
    assert_eq!(
        cp.pending_count, 0,
        "повреждённая запись не должна зависать Pending"
    );
    let dlq = outbox.dlq_entries().unwrap();
    assert_eq!(dlq.len(), 1);
    assert_eq!(dlq[0].entry.metadata.batch_id, bad_id);
    assert_eq!(dlq[0].reason.category, "wal_decode");
    let delivered_ids: Vec<BatchId> = outbox
        .read(Default::default(), Default::default())
        .await
        .unwrap()
        .into_iter()
        .map(|e| e.metadata.batch_id)
        .collect();
    assert!(delivered_ids.is_empty());
    let _ = (good_id, tail_id);
    assert_eq!(
        mock.captured().len(),
        2,
        "два валидных батча должны дойти до CH"
    );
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
    fn start(db: &str) -> Option<Self> {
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
                &format!("CLICKHOUSE_DB={db}"),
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
            if container.http("SELECT 1").0 == 200 {
                return Some(container);
            }
            std::thread::sleep(Duration::from_millis(250));
        }
        None
    }

    fn url(&self) -> String {
        format!("http://127.0.0.1:{}", self.port)
    }

    fn http(&self, query: &str) -> (u16, String) {
        let url = format!("{}/?query={}", self.url(), urlencode(query));
        let auth = format!(
            "Authorization: Basic {}",
            base64_basic(b"default:rouse-test")
        );
        let Ok(out) = std::process::Command::new("curl")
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
                "",
                &url,
            ])
            .output()
        else {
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

/// Регрессия дефекта M9 #5: битая схема IPC (`BigEndian` + `Decimal`) отклоняется
/// декодером без паники и переводит батч в DLQ; при этом `pending_ids` очищается.
#[tokio::test]
async fn panicking_ipc_task_strands_batch_without_dlq() {
    use arrow_ipc::{
        DecimalBuilder, Endianness, FieldBuilder, MessageBuilder, MessageHeader, MetadataVersion,
        SchemaBuilder, Type, finish_message_buffer,
    };
    use flatbuffers::FlatBufferBuilder;

    let mut fbb = FlatBufferBuilder::new();
    let name = fbb.create_string("c");
    let dec = {
        let mut db = DecimalBuilder::new(&mut fbb);
        db.add_precision(10);
        db.add_scale(2);
        db.add_bitWidth(128);
        db.finish()
    };
    let field = {
        let mut fbld = FieldBuilder::new(&mut fbb);
        fbld.add_name(name);
        fbld.add_type_type(Type::Decimal);
        fbld.add_type_(dec.as_union_value());
        fbld.finish()
    };
    let fields = fbb.create_vector(&[field]);
    let schema = {
        let mut sb = SchemaBuilder::new(&mut fbb);
        sb.add_fields(fields);
        sb.add_endianness(Endianness::Big);
        sb.finish()
    };
    let msg = {
        let mut mb = MessageBuilder::new(&mut fbb);
        mb.add_version(MetadataVersion::V5);
        mb.add_header_type(MessageHeader::Schema);
        mb.add_header(schema.as_union_value());
        mb.add_bodyLength(0);
        mb.finish()
    };
    finish_message_buffer(&mut fbb, msg);
    let fb = fbb.finished_data();
    let mut bad = Vec::new();
    bad.extend_from_slice(&[0xFF; 4]);
    bad.extend_from_slice(&(fb.len() as u32).to_le_bytes());
    bad.extend_from_slice(fb);
    bad.extend_from_slice(&[0; 4]);

    let outbox = Arc::new(InMemoryOutbox::new(16 << 20));
    let bad_id = append_ipc(&*outbox, "db.t", Bytes::from(bad), 1).await;
    let mock = MockCh::start(vec![Step::Ok(1)]).await;
    let mut cfg = ClickHouseHttpConfig::new(&mock.url, "default", "");
    cfg.request_timeout = Duration::from_secs(1);
    let egress = Arc::new(ClickHouseHttpEgress::new(cfg).unwrap());
    let (stats, cancel) = run_delivery(
        outbox.clone(),
        egress,
        PayloadFormat::Native,
        Compression::None,
    )
    .await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    cancel.cancel();

    let cp = outbox.checkpoint().await.unwrap();
    assert_eq!(
        stats.dlq(),
        1,
        "паника декодера должна переводить батч {bad_id} в DLQ, а не зависать в pending_ids"
    );
    assert_eq!(cp.pending_count, 0);
}

/// Живой сценарий: ClickHouse фактически вставил батч, но HTTP-ответ задержался дольше
/// `request_timeout`. Повтор с тем же `insert_deduplication_token` не должен создать дубли.
#[tokio::test]
async fn partial_timeout_after_real_clickhouse_insert_deduplicates_on_retry() {
    if !docker_available() {
        eprintln!("SKIP: docker или образ clickhouse/clickhouse-server:25.8 недоступен");
        return;
    }
    let Some(ch) = ChContainer::start("rouse_partial") else {
        eprintln!("SKIP: не удалось запустить ClickHouse");
        return;
    };
    let (status, body) = ch.http(
        "CREATE TABLE rouse_partial.events (id UInt64, val Nullable(Int64)) ENGINE = MergeTree ORDER BY id SETTINGS non_replicated_deduplication_window = 10",
    );
    assert_eq!(status, 200, "{body}");

    // TCP-прокси перед реальным ClickHouse: первый POST прокидывается в CH, ответ CH
    // (200 OK) дропается, а клиенту отвечает задержкой 500 мс (> request_timeout=120 мс).
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_addr = listener.local_addr().unwrap();
    let upstream_port = ch.port;
    let seen_attempts = Arc::new(AtomicU64::new(0));
    let proxy_attempts = seen_attempts.clone();
    let proxy_cancel = CancellationToken::new();
    let proxy_stop = proxy_cancel.clone();
    tokio::spawn(async move {
        loop {
            let accepted = match tokio::select! {
                _ = proxy_stop.cancelled() => None,
                res = listener.accept() => res.ok(),
            } {
                Some(pair) => pair,
                None => break,
            };
            let (mut client, _) = accepted;
            let attempts = proxy_attempts.clone();
            tokio::spawn(async move {
                let mut req = Vec::new();
                let mut buf = [0u8; 4096];
                loop {
                    let n = client.read(&mut buf).await.unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    req.extend_from_slice(&buf[..n]);
                    if let Some(pos) = req.windows(4).position(|w| w == b"\r\n\r\n") {
                        let content_len = String::from_utf8_lossy(&req[..pos])
                            .lines()
                            .find_map(|l| {
                                l.split_once(':')
                                    .filter(|(k, _)| k.eq_ignore_ascii_case("content-length"))
                                    .and_then(|(_, v)| v.trim().parse::<usize>().ok())
                            })
                            .unwrap_or(0);
                        if req.len() >= pos + 4 + content_len {
                            break;
                        }
                    }
                }
                let is_insert = req.windows(6).any(|w| w == b"INSERT");
                let attempt_no = if is_insert {
                    attempts.fetch_add(1, Ordering::SeqCst)
                } else {
                    99
                };
                let mut upstream = TcpStream::connect(("127.0.0.1", upstream_port))
                    .await
                    .unwrap();
                upstream.write_all(&req).await.unwrap();
                let mut resp = Vec::new();
                loop {
                    let n = upstream.read(&mut buf).await.unwrap_or(0);
                    if n == 0 {
                        break;
                    }
                    resp.extend_from_slice(&buf[..n]);
                    if let Some(pos) = resp.windows(4).position(|w| w == b"\r\n\r\n") {
                        let headers = String::from_utf8_lossy(&resp[..pos]).to_string();
                        if headers.starts_with("HTTP/1.1 200") || headers.starts_with("HTTP/1.1 4")
                        {
                            if let Some(len) = headers.lines().find_map(|l| {
                                l.split_once(':')
                                    .filter(|(k, _)| k.eq_ignore_ascii_case("content-length"))
                                    .and_then(|(_, v)| v.trim().parse::<usize>().ok())
                            }) {
                                if resp.len() >= pos + 4 + len {
                                    break;
                                }
                            } else if headers.contains("Connection: close") {
                                continue;
                            } else {
                                break;
                            }
                        }
                    }
                }
                if attempt_no == 0 {
                    // CH уже закоммитил INSERT; клиент получит таймаут.
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    let _ = client
                        .write_all(b"HTTP/1.1 504 Gateway Timeout\r\nContent-Length: 0\r\n\r\n")
                        .await;
                } else {
                    let _ = client.write_all(&resp).await;
                }
            });
        }
    });

    let outbox = Arc::new(InMemoryOutbox::new(16 << 20));
    let ipc = encode_arrow_ipc(&sample_batch()).unwrap();
    let batch_id = append_ipc(&*outbox, "rouse_partial.events", ipc, 3).await;
    let mut cfg =
        ClickHouseHttpConfig::new(format!("http://{proxy_addr}"), "default", "rouse-test");
    cfg.request_timeout = Duration::from_millis(120);
    let egress = Arc::new(ClickHouseHttpEgress::new(cfg).unwrap());
    let (stats, cancel) = run_delivery(
        outbox.clone(),
        egress,
        PayloadFormat::Native,
        Compression::Zstd { level: 3 },
    )
    .await;
    wait_for(|| stats.delivered() == 1).await;
    cancel.cancel();
    proxy_cancel.cancel();

    assert_eq!(
        stats.retries(),
        1,
        "ожидался ровно один ретрай после таймаута"
    );
    assert_eq!(stats.dlq(), 0);
    assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);
    assert_eq!(batch_id.dedup_token().len(), 32);

    let (status, tsv) =
        ch.http("SELECT count(), sum(id), countDistinct(id) FROM rouse_partial.events FORMAT TSV");
    assert_eq!(status, 200, "{tsv}");
    assert_eq!(tsv, "3\t60\t3\n", "дубли при повторе после таймаута: {tsv}");
}
