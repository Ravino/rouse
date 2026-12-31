//! Живые проверки экспорта метрик Prometheus / VictoriaMetrics Rouse Edge (`GET /metrics`).

#![forbid(unsafe_code)]

use std::collections::{HashMap, HashSet};
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::{Frame, Incoming};
use hyper::header::CONTENT_TYPE;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use rouse_core::{
    AckStatus, BatchId, BatchMetadata, BundleHash, Compression, Generation, PayloadFormat,
    RouteTarget, SchemaId,
};
use rouse_edge::telemetry::{PROMETHEUS_CONTENT_TYPE, Telemetry};
use rouse_edge::{EdgeConfig, EdgeServer, EdgeServerHandle};
use rouse_proto::meow::{LENGTH_PREFIX_SIZE, MAGIC, MeowFrame};
use rouse_proto::v1;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;

const FORBIDDEN_LABELS: &[&str] = &[
    "agent_id",
    "batch_id",
    "query_id",
    "bundle_hash",
    "hash",
    "peer_id",
    "broker_id",
    "topic",
    "partition",
    "stream",
    "pool_id",
    "origin",
    "url",
    "route",
    "path",
    "error",
    "generation",
];

fn allowed_label(name: &str, value: &str) -> bool {
    match name {
        "transport" => matches!(value, "http" | "grpc" | "meow"),
        "direction" => matches!(value, "rx" | "tx"),
        "reason" => matches!(
            value,
            "connection_limit" | "admission_timeout" | "buffer_bytes" | "credits"
        ),
        "operation" => matches!(value, "proxy" | "insert" | "kill_query" | "stream_batch"),
        "class" => matches!(value, "timeout" | "transport" | "http_4xx" | "http_5xx"),
        "le" | "source" => true,
        _ => false,
    }
}

/// Проверяет уникальность `{metric,label-set}`, один HELP/TYPE на семейство и allowlist labels.
fn validate_prometheus(text: &str) {
    assert!(text.ends_with('\n'), "экспозиция обязана заканчиваться \\n");
    let mut help_counts: HashMap<&str, usize> = HashMap::new();
    let mut type_counts: HashMap<&str, usize> = HashMap::new();
    let mut series = HashSet::new();

    for line in text.lines() {
        if line.is_empty() {
            continue;
        }
        if let Some(rest) = line.strip_prefix("# HELP ") {
            let (name, help) = rest.split_once(' ').expect("HELP содержит текст");
            assert!(!help.is_empty(), "пустой HELP для {name}");
            *help_counts.entry(name).or_default() += 1;
            continue;
        }
        if let Some(rest) = line.strip_prefix("# TYPE ") {
            let (name, kind) = rest.split_once(' ').expect("TYPE содержит тип");
            assert!(matches!(kind, "counter" | "gauge" | "histogram"));
            *type_counts.entry(name).or_default() += 1;
            continue;
        }
        let (sample, value) = line.rsplit_once(' ').expect("sample содержит значение");
        assert!(!value.is_empty(), "пустое значение в {line}");
        let (name, labels) = match sample.split_once('{') {
            Some((name, rest)) => {
                let inner = rest.strip_suffix('}').expect("закрывающая скобка labels");
                (name, inner)
            }
            None => (sample, ""),
        };
        assert!(
            series.insert((name, labels)),
            "дубликат серии {name}{{{labels}}}"
        );
        if !labels.is_empty() {
            for pair in labels.split(',') {
                let (key, raw_val) = pair.split_once('=').expect("label key=value");
                let val = raw_val.trim_matches('"');
                assert!(
                    !FORBIDDEN_LABELS.contains(&key),
                    "запрещённый label {key} в {line}"
                );
                assert!(
                    allowed_label(key, val),
                    "недопустимое значение label {key}=\"{val}\" в {line}"
                );
            }
        }
    }

    for (name, count) in &help_counts {
        assert_eq!(*count, 1, "повторяющийся HELP для {name}");
    }
    for (name, count) in &type_counts {
        assert_eq!(*count, 1, "повторяющийся TYPE для {name}");
    }
}

fn sample_value(text: &str, name: &str, labels: &[(&str, &str)]) -> Option<u64> {
    let needle = if labels.is_empty() {
        format!("{name} ")
    } else {
        let rendered: Vec<String> = labels.iter().map(|(k, v)| format!("{k}=\"{v}\"")).collect();
        format!("{name}{{{}}} ", rendered.join(","))
    };
    text.lines()
        .find_map(|line| line.strip_prefix(&needle))?
        .trim()
        .parse()
        .ok()
}

fn histogram_count(text: &str, labels: &[(&str, &str)]) -> u64 {
    sample_value(text, "rouse_edge_request_duration_seconds_count", labels)
        .expect("серия histogram count")
}

fn histogram_sum(text: &str, labels: &[(&str, &str)]) -> f64 {
    let rendered: Vec<String> = labels.iter().map(|(k, v)| format!("{k}=\"{v}\"")).collect();
    let needle = format!(
        "rouse_edge_request_duration_seconds_sum{{{}}} ",
        rendered.join(",")
    );
    text.lines()
        .find_map(|line| line.strip_prefix(&needle))
        .expect("серия histogram sum")
        .trim()
        .parse()
        .expect("число sum")
}

async fn scrape(addr: SocketAddr) -> String {
    let resp = reqwest::get(format!("http://{addr}/metrics"))
        .await
        .expect("GET /metrics");
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    assert_eq!(
        resp.headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok()),
        Some(PROMETHEUS_CONTENT_TYPE)
    );
    let body = resp.text().await.expect("тело /metrics");
    validate_prometheus(&body);
    body
}

async fn wait_for_scrape(
    addr: SocketAddr,
    context: &str,
    mut predicate: impl FnMut(&str) -> bool,
) -> String {
    let mut last = String::new();
    for _ in 0..80 {
        let text = scrape(addr).await;
        if predicate(&text) {
            return text;
        }
        last = text;
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("таймаут ожидания метрики: {context}\nпоследний scrape:\n{last}");
}

struct RunningEdge {
    handle: EdgeServerHandle,
    telemetry: Telemetry,
    cancel: CancellationToken,
    task: JoinHandle<Result<(), rouse_edge::EdgeServerError>>,
}

impl RunningEdge {
    async fn start(mut config: EdgeConfig) -> Self {
        config.listen = "127.0.0.1:0".parse().unwrap();
        config.listen_meow = Some("127.0.0.1:0".parse().unwrap());
        let telemetry = Telemetry::new();
        let server = EdgeServer::bind_with_telemetry(config, telemetry.clone())
            .await
            .expect("bind Edge");
        let handle = server.handle();
        let cancel = CancellationToken::new();
        let task = tokio::spawn(server.run(cancel.child_token()));
        Self {
            handle,
            telemetry,
            cancel,
            task,
        }
    }

    async fn wait_local(&self, context: &str, mut predicate: impl FnMut(&str) -> bool) -> String {
        for _ in 0..80 {
            let text = self.telemetry.render_prometheus();
            if predicate(&text) {
                return text;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        panic!("таймаут ожидания локальной метрики: {context}");
    }

    async fn shutdown(self) {
        self.cancel.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(4), self.task).await;
    }
}

struct MockCh {
    url: String,
    inserts: Arc<AtomicUsize>,
    killed: Arc<AtomicUsize>,
    kill_status: Arc<AtomicUsize>,
    fail_insert: Arc<AtomicUsize>,
    cancel: CancellationToken,
    task: JoinHandle<()>,
}

impl MockCh {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let inserts = Arc::new(AtomicUsize::new(0));
        let killed = Arc::new(AtomicUsize::new(0));
        let kill_status = Arc::new(AtomicUsize::new(200));
        let fail_insert = Arc::new(AtomicUsize::new(0));
        let cancel = CancellationToken::new();
        let task_inserts = Arc::clone(&inserts);
        let task_killed = Arc::clone(&killed);
        let task_kill_status = Arc::clone(&kill_status);
        let task_fail_insert = Arc::clone(&fail_insert);
        let child = cancel.child_token();
        let task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = child.cancelled() => break,
                    accepted = listener.accept() => {
                        let Ok((stream, _)) = accepted else { continue };
                        let inserts = Arc::clone(&task_inserts);
                        let killed = Arc::clone(&task_killed);
                        let kill_status = Arc::clone(&task_kill_status);
                        let fail_insert = Arc::clone(&task_fail_insert);
                        tokio::spawn(async move {
                            let svc = service_fn(move |req: Request<Incoming>| {
                                let inserts = Arc::clone(&inserts);
                                let killed = Arc::clone(&killed);
                                let kill_status = Arc::clone(&kill_status);
                                let fail_insert = Arc::clone(&fail_insert);
                                async move {
                                    let raw_query = req.uri().query();
                                    let query = extract_query_param(raw_query, "query");
                                    let is_insert = extract_query_param(raw_query, "wait_end_of_query") == "1";
                                    let body = req.into_body().collect().await.unwrap().to_bytes();
                                    let mut status = 200u16;
                                    if query.starts_with("KILL QUERY") {
                                        killed.fetch_add(1, Ordering::SeqCst);
                                        status = kill_status.load(Ordering::SeqCst) as u16;
                                    } else if query.contains("slow-stream") {
                                        let chunks = vec![
                                            Ok(Frame::data(Bytes::from_static(b"chunk-1-"))),
                                            Ok(Frame::data(Bytes::from_static(b"chunk-2"))),
                                        ];
                                        let stream = tokio_stream::iter(chunks).then(|item| async move {
                                            tokio::time::sleep(Duration::from_millis(60)).await;
                                            item
                                        });
                                        let body = StreamBody::new(stream).boxed();
                                        let mut out = Response::new(body);
                                        *out.status_mut() = hyper::StatusCode::from_u16(status).unwrap();
                                        return Ok::<_, Infallible>(out);
                                    } else if query.contains("sleep") {
                                        tokio::time::sleep(Duration::from_millis(1500)).await;
                                    } else if is_insert {
                                        inserts.fetch_add(1, Ordering::SeqCst);
                                        tokio::time::sleep(Duration::from_millis(80)).await;
                                        if fail_insert.load(Ordering::SeqCst) == 1 {
                                            status = 500;
                                        }
                                    }
                                    let body = Full::new(body)
                                        .map_err(|never| match never {})
                                        .boxed();
                                    let mut out = Response::new(body);
                                    *out.status_mut() = hyper::StatusCode::from_u16(status).unwrap();
                                    Ok::<_, Infallible>(out)
                                }
                            });
                            let _ = hyper::server::conn::http1::Builder::new()
                                .serve_connection(TokioIo::new(stream), svc)
                                .await;
                        });
                    }
                }
            }
        });
        Self {
            url: format!("http://{addr}"),
            inserts,
            killed,
            kill_status,
            fail_insert,
            cancel,
            task,
        }
    }

    async fn shutdown(self) {
        self.cancel.cancel();
        let _ = self.task.await;
    }
}

fn extract_query_param(raw_query: Option<&str>, key: &str) -> String {
    let Some(raw_query) = raw_query else {
        return String::new();
    };
    for pair in raw_query.split('&') {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        if k == key {
            return url_decode(v);
        }
    }
    String::new()
}

fn url_decode(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => out.push(b' '),
            b'%' if i + 2 < bytes.len() => {
                if let Ok(b) = u8::from_str_radix(&raw[i + 1..i + 3], 16) {
                    out.push(b);
                    i += 2;
                }
            }
            b => out.push(b),
        }
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn sample_meta() -> BatchMetadata {
    BatchMetadata {
        batch_id: BatchId::new(),
        bundle_hash: BundleHash::ZERO,
        schema_id: SchemaId(1),
        schema_generation: Generation::INITIAL,
        route_generation: Generation::INITIAL,
        stream: "db.events".into(),
        target: RouteTarget::DefaultPool,
        format: PayloadFormat::RowBinary,
        compression: Compression::None,
        row_count: 2,
        uncompressed_bytes: 8,
        created_at_unix_ms: 1,
        pinned_route: None,
    }
}

fn grpc_batch(sequence: u64, metadata: &BatchMetadata) -> v1::StreamRequest {
    v1::StreamRequest {
        body: Some(v1::stream_request::Body::Batch(v1::BatchFrame {
            metadata: Some(metadata.into()),
            payload: b"row-data".to_vec(),
            sequence,
            traceparent: String::new(),
            tracestate: String::new(),
            sql_query: format!("INSERT INTO {} FORMAT RowBinary", metadata.stream),
            query_params: Vec::new(),
        })),
    }
}

#[tokio::test]
async fn scrape_without_upstream_excludes_self_and_restores_gauges() {
    let mut edge =
        RunningEdge::start(EdgeConfig::default_with_upstream("http://127.0.0.1:1")).await;
    let http_addr = edge.handle.http_addr;
    let meow_addr = edge.handle.meow_addr.unwrap();

    let first = scrape(http_addr).await;
    tokio::time::sleep(Duration::from_millis(15)).await;
    let second = scrape(http_addr).await;

    for metric in [
        "rouse_edge_connections",
        "rouse_edge_streams",
        "rouse_edge_bytes_total",
        "rouse_edge_messages_total",
        "rouse_edge_backpressure_total",
        "rouse_edge_kill_query_requests_total",
        "rouse_edge_upstream_errors_total",
        "rouse_edge_request_duration_seconds",
        "process_uptime_seconds",
        "process_resident_memory_bytes",
        "process_open_fds",
    ] {
        assert!(second.contains(metric), "в выводе отсутствует {metric}");
    }
    let uptime = |text: &str| -> f64 {
        text.lines()
            .find_map(|l| l.strip_prefix("process_uptime_seconds "))
            .unwrap()
            .parse()
            .unwrap()
    };
    assert!(uptime(&second) > uptime(&first));
    let rss: u64 = second
        .lines()
        .find_map(|l| l.strip_prefix("process_resident_memory_bytes "))
        .unwrap()
        .parse()
        .unwrap();
    assert!(rss > 0);

    // Два собственных scrape не создали HTTP-событий и наблюдений длительности.
    for transport in ["http", "grpc", "meow"] {
        for direction in ["rx", "tx"] {
            assert_eq!(
                sample_value(
                    &second,
                    "rouse_edge_bytes_total",
                    &[("transport", transport), ("direction", direction)]
                ),
                Some(0)
            );
            assert_eq!(
                sample_value(
                    &second,
                    "rouse_edge_messages_total",
                    &[("transport", transport), ("direction", direction)]
                ),
                Some(0)
            );
        }
    }
    assert_eq!(
        histogram_count(&second, &[("transport", "http"), ("operation", "proxy")]),
        0
    );

    // Активное HTTP-соединение видно в gauge: во время scrape активны raw-сокет и сам scrape.
    // Сокет сразу шлёт HTTP-заголовки (без завершающего CRLFCRLF), чтобы транспорт был определён как HTTP.
    let mut raw_http = TcpStream::connect(http_addr).await.unwrap();
    raw_http
        .write_all(b"GET /hold HTTP/1.1\r\nHost: localhost\r\n")
        .await
        .unwrap();
    wait_for_scrape(
        http_addr,
        "http connection = 2 во время scrape",
        |text| sample_value(text, "rouse_edge_connections", &[("transport", "http")]) == Some(2),
    )
    .await;
    raw_http.shutdown().await.unwrap();
    drop(raw_http);
    edge.wait_local("http connection = 0", |text| {
        sample_value(text, "rouse_edge_connections", &[("transport", "http")]) == Some(0)
    })
    .await;

    // Неверный magic на Meow закрывает соединение — gauge обязан вернуться к нулю.
    let mut bad_meow = TcpStream::connect(meow_addr).await.unwrap();
    bad_meow.write_all(b"HTTP").await.unwrap();
    let mut buf = [0u8; 16];
    let _ = tokio::time::timeout(Duration::from_secs(2), bad_meow.read(&mut buf)).await;
    drop(bad_meow);
    edge.wait_local("meow connection = 0 после bad magic", |text| {
        sample_value(text, "rouse_edge_connections", &[("transport", "meow")]) == Some(0)
    })
    .await;

    // Graceful shutdown с открытым Meow-стримом снимает и stream gauge, и connection gauge.
    let mut live_meow = TcpStream::connect(meow_addr).await.unwrap();
    live_meow.write_all(&MAGIC).await.unwrap();
    let mut grant = [0u8; 25];
    live_meow.read_exact(&mut grant).await.unwrap();
    edge.wait_local("meow connection = 1 и stream = 1", |text| {
        sample_value(text, "rouse_edge_connections", &[("transport", "meow")]) == Some(1)
            && sample_value(text, "rouse_edge_streams", &[("transport", "meow")]) == Some(1)
    })
    .await;
    edge.cancel.cancel();
    tokio::time::timeout(Duration::from_secs(4), &mut edge.task)
        .await
        .expect("shutdown Edge")
        .expect("join Edge")
        .expect("run Edge");
    assert!(live_meow.read(&mut buf).await.unwrap() == 0);

    let local = edge.telemetry.render_prometheus();
    validate_prometheus(&local);
    assert_eq!(
        sample_value(&local, "rouse_edge_connections", &[("transport", "meow")]),
        Some(0)
    );
    assert_eq!(
        sample_value(&local, "rouse_edge_streams", &[("transport", "meow")]),
        Some(0)
    );
}

#[tokio::test]
async fn http_proxy_streaming_duration_backpressure_and_kill_errors() {
    let ch = MockCh::start().await;
    let mut cfg = EdgeConfig::default_with_upstream(&ch.url);
    cfg.max_concurrent_requests = 1;
    cfg.admission_timeout_ms = 30;
    let edge = RunningEdge::start(cfg).await;
    let http_addr = edge.handle.http_addr;

    let started = std::time::Instant::now();
    let resp = reqwest::Client::new()
        .post(format!("http://{http_addr}/?query=slow-stream"))
        .body("SELECT 1")
        .send()
        .await
        .unwrap();
    let body = resp.bytes().await.unwrap();
    assert_eq!(body, Bytes::from_static(b"chunk-1-chunk-2"));
    assert!(started.elapsed() >= Duration::from_millis(100));

    let after_proxy = wait_for_scrape(http_addr, "proxy stream завершён", |text| {
        histogram_count(text, &[("transport", "http"), ("operation", "proxy")]) == 1
    })
    .await;
    assert_eq!(
        sample_value(
            &after_proxy,
            "rouse_edge_bytes_total",
            &[("transport", "http"), ("direction", "rx")]
        ),
        Some(8)
    );
    assert_eq!(
        sample_value(
            &after_proxy,
            "rouse_edge_bytes_total",
            &[("transport", "http"), ("direction", "tx")]
        ),
        Some(15)
    );
    assert_eq!(
        sample_value(
            &after_proxy,
            "rouse_edge_messages_total",
            &[("transport", "http"), ("direction", "rx")]
        ),
        Some(1)
    );
    assert_eq!(
        sample_value(
            &after_proxy,
            "rouse_edge_messages_total",
            &[("transport", "http"), ("direction", "tx")]
        ),
        Some(1)
    );
    assert!(
        histogram_sum(
            &after_proxy,
            &[("transport", "http"), ("operation", "proxy")]
        ) >= 0.1,
        "proxy duration обязан включать потоковое чтение тела ответа"
    );

    // Отмена первого запроса освобождает слот и ставит KILL QUERY ASYNC.
    let long_url = format!("http://{http_addr}/?query=SELECT+sleep(5)&query_id=kill-edge-1");
    let long_client = reqwest::Client::new();
    let pending = tokio::spawn(async move { long_client.get(long_url).send().await });
    wait_for_scrape(
        http_addr,
        "занят единственный слот upstream",
        |_text| ch.killed.load(Ordering::SeqCst) == 0,
    )
    .await;
    tokio::time::sleep(Duration::from_millis(60)).await;

    // Второй запрос при занятом слоте получает 429 после admission_timeout.
    let overloaded = reqwest::get(format!("http://{http_addr}/?query=SELECT+1"))
        .await
        .unwrap();
    assert_eq!(overloaded.status(), reqwest::StatusCode::TOO_MANY_REQUESTS);
    let after_429 = wait_for_scrape(http_addr, "admission backpressure", |text| {
        sample_value(
            text,
            "rouse_edge_backpressure_total",
            &[("transport", "http"), ("reason", "admission_timeout")],
        ) == Some(1)
    })
    .await;
    assert_eq!(
        sample_value(&after_429, "rouse_edge_kill_query_requests_total", &[]),
        Some(0)
    );

    pending.abort();
    let _ = pending.await;
    let after_kill = wait_for_scrape(http_addr, "KILL QUERY поставлен", |text| {
        sample_value(text, "rouse_edge_kill_query_requests_total", &[]) == Some(1)
    })
    .await;
    wait_for_scrape(http_addr, "mock CH получил KILL QUERY", |_text| {
        ch.killed.load(Ordering::SeqCst) >= 1
    })
    .await;
    assert_eq!(ch.killed.load(Ordering::SeqCst), 1);
    assert_eq!(
        sample_value(&after_kill, "rouse_edge_kill_query_requests_total", &[]),
        Some(1)
    );

    // Если ClickHouse отвечает на KILL QUERY ошибкой 500, она попадает в upstream_errors_total.
    ch.kill_status.store(500, Ordering::SeqCst);
    let kill_url = format!("http://{http_addr}/?query=SELECT+sleep(5)&query_id=kill-edge-2");
    let kill_client = reqwest::Client::new();
    let pending2 = tokio::spawn(async move { kill_client.get(kill_url).send().await });
    tokio::time::sleep(Duration::from_millis(80)).await;
    pending2.abort();
    let _ = pending2.await;
    wait_for_scrape(http_addr, "ошибка KILL QUERY http_5xx", |text| {
        sample_value(text, "rouse_edge_kill_query_requests_total", &[]) == Some(2)
            && sample_value(
                text,
                "rouse_edge_upstream_errors_total",
                &[("operation", "kill_query"), ("class", "http_5xx")],
            ) == Some(1)
    })
    .await;

    edge.shutdown().await;
    ch.shutdown().await;
}

#[tokio::test]
async fn grpc_and_meow_streams_deduplicate_batches_and_count_credits() {
    let ch = MockCh::start().await;
    let mut cfg = EdgeConfig::default_with_upstream(&ch.url);
    cfg.max_in_flight_batches = 1;
    cfg.max_in_flight_bytes = 4096;
    let edge = RunningEdge::start(cfg).await;
    let http_addr = edge.handle.http_addr;
    let meow_addr = edge.handle.meow_addr.unwrap();

    let channel = tonic::transport::Endpoint::from_shared(format!("http://{http_addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = v1::rouse_edge_client::RouseEdgeClient::new(channel);
    let (tx, rx) = mpsc::channel(8);
    let mut stream_resp = client
        .stream(ReceiverStream::new(rx))
        .await
        .unwrap()
        .into_inner();

    // Начальный Grant, затем активный stream gauge.
    let first = stream_resp.message().await.unwrap().unwrap();
    assert!(matches!(
        first.body,
        Some(v1::stream_response::Body::Grant(_))
    ));
    wait_for_scrape(http_addr, "grpc stream = 1", |text| {
        sample_value(text, "rouse_edge_streams", &[("transport", "grpc")]) == Some(1)
    })
    .await;

    let meta = sample_meta();
    tx.send(grpc_batch(1, &meta)).await.unwrap();
    tx.send(grpc_batch(2, &sample_meta())).await.unwrap();

    let mut got_credit_exhausted = false;
    let mut acked_first = false;
    for _ in 0..3 {
        let frame = stream_resp.message().await.unwrap().unwrap();
        match frame.body {
            Some(v1::stream_response::Body::Error(err)) => {
                assert_eq!(err.code, "CreditExhausted");
                assert_eq!(err.sequence, 2);
                got_credit_exhausted = true;
            }
            Some(v1::stream_response::Body::Ack(ack)) => {
                assert_eq!(ack.sequence, 1);
                acked_first = true;
            }
            other => panic!("неожиданный кадр gRPC: {other:?}"),
        }
        if got_credit_exhausted && acked_first {
            break;
        }
    }
    assert!(got_credit_exhausted && acked_first);

    // Повтор уже выполненного батча подтверждается из кэша без нового observation и INSERT.
    tx.send(grpc_batch(3, &meta)).await.unwrap();
    let dup_ack = stream_resp.message().await.unwrap().unwrap();
    assert!(matches!(
        dup_ack.body,
        Some(v1::stream_response::Body::Ack(ref ack)) if ack.sequence == 3
    ));

    let after_grpc = scrape(http_addr).await;
    assert_eq!(ch.inserts.load(Ordering::SeqCst), 1);
    assert_eq!(
        histogram_count(
            &after_grpc,
            &[("transport", "grpc"), ("operation", "stream_batch")]
        ),
        1
    );
    assert_eq!(
        sample_value(
            &after_grpc,
            "rouse_edge_backpressure_total",
            &[("transport", "grpc"), ("reason", "credits")]
        ),
        Some(1)
    );
    assert!(
        sample_value(
            &after_grpc,
            "rouse_edge_bytes_total",
            &[("transport", "grpc"), ("direction", "rx")]
        )
        .unwrap_or(0)
            > 0
    );
    assert!(
        sample_value(
            &after_grpc,
            "rouse_edge_messages_total",
            &[("transport", "grpc"), ("direction", "tx")]
        )
        .unwrap_or(0)
            >= 4
    );

    // Закрытие стрима возвращает stream gauge к нулю (RAII).
    drop(tx);
    drop(stream_resp);
    wait_for_scrape(http_addr, "grpc stream = 0", |text| {
        sample_value(text, "rouse_edge_streams", &[("transport", "grpc")]) == Some(0)
    })
    .await;

    // Meow: проверяем байты length-prefix + body, счётчик кадров и stream_batch duration.
    ch.fail_insert.store(1, Ordering::SeqCst);
    let mut sock = TcpStream::connect(meow_addr).await.unwrap();
    sock.write_all(&MAGIC).await.unwrap();
    let mut grant = [0u8; 25];
    sock.read_exact(&mut grant).await.unwrap();

    let meow_meta = sample_meta();
    let mut raw_batch = BytesMut::new();
    {
        let m = meow_meta;
        MeowFrame::Batch {
            sequence: 1,
            metadata: m.clone(),
            payload: Bytes::from_static(b"row-data"),
            sql_query: format!(
                "INSERT INTO {} SETTINGS insert_deduplication_token = '{}' FORMAT {}",
                m.stream
                    .rsplit_once('@')
                    .map_or(m.stream.as_str(), |(b, _)| b),
                m.batch_id.dedup_token(),
                match m.format {
                    rouse_core::PayloadFormat::Native => "Native",
                    rouse_core::PayloadFormat::JsonEachRow => "JSONEachRow",
                    _ => "RowBinary",
                }
            ),
            query_params: Vec::new(),
        }
    }
    .encode(&mut raw_batch)
    .unwrap();
    let batch_len = raw_batch.len() as u64;
    sock.write_all(&raw_batch).await.unwrap();

    let mut ack_prefix = [0u8; LENGTH_PREFIX_SIZE];
    sock.read_exact(&mut ack_prefix).await.unwrap();
    let ack_body_len = u32::from_le_bytes(ack_prefix) as usize;
    let mut ack_body = vec![0u8; ack_body_len];
    sock.read_exact(&mut ack_body).await.unwrap();
    let mut full_ack = BytesMut::from(&ack_prefix[..]);
    full_ack.extend_from_slice(&ack_body);
    let ack_frame = MeowFrame::decode(&full_ack, 4096).unwrap().unwrap().0;
    let meow_ack = match ack_frame {
        MeowFrame::Ack { sequence: 1, ack } => ack,
        other => panic!("ожидался Meow ACK, получен {other:?}"),
    };
    assert_eq!(meow_ack.status, AckStatus::Retryable);

    let expected_tx = (25 + LENGTH_PREFIX_SIZE + ack_body_len) as u64;
    let after_meow = wait_for_scrape(http_addr, "meow ack и ошибка insert 5xx", |text| {
        histogram_count(
            text,
            &[("transport", "meow"), ("operation", "stream_batch")],
        ) == 1
            && sample_value(
                text,
                "rouse_edge_upstream_errors_total",
                &[("operation", "insert"), ("class", "http_5xx")],
            ) == Some(1)
    })
    .await;
    assert_eq!(
        sample_value(
            &after_meow,
            "rouse_edge_bytes_total",
            &[("transport", "meow"), ("direction", "rx")]
        ),
        Some(batch_len)
    );
    assert_eq!(
        sample_value(
            &after_meow,
            "rouse_edge_bytes_total",
            &[("transport", "meow"), ("direction", "tx")]
        ),
        Some(expected_tx)
    );
    assert_eq!(
        sample_value(
            &after_meow,
            "rouse_edge_messages_total",
            &[("transport", "meow"), ("direction", "rx")]
        ),
        Some(1)
    );
    assert_eq!(
        sample_value(
            &after_meow,
            "rouse_edge_messages_total",
            &[("transport", "meow"), ("direction", "tx")]
        ),
        Some(2)
    );

    drop(sock);
    wait_for_scrape(http_addr, "meow gauges = 0", |text| {
        sample_value(text, "rouse_edge_streams", &[("transport", "meow")]) == Some(0)
            && sample_value(text, "rouse_edge_connections", &[("transport", "meow")]) == Some(0)
    })
    .await;

    edge.shutdown().await;
    ch.shutdown().await;
}

#[tokio::test]
async fn http_proxy_counts_tx_for_early_413_429_and_502_responses() {
    let ch = MockCh::start().await;
    let mut cfg = EdgeConfig::default_with_upstream(&ch.url);
    cfg.max_batch_bytes = 64;
    cfg.max_concurrent_requests = 1;
    cfg.admission_timeout_ms = 20;
    let edge = RunningEdge::start(cfg).await;
    let http_addr = edge.handle.http_addr;
    let client = reqwest::Client::new();

    let messages = |text: &str, direction: &str| {
        sample_value(
            text,
            "rouse_edge_messages_total",
            &[("transport", "http"), ("direction", direction)],
        )
    };

    // Ранний 413 по Content-Length.
    let resp = client
        .post(format!("http://{http_addr}/?query=SELECT+1"))
        .body(vec![0u8; 128])
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::PAYLOAD_TOO_LARGE);
    let after_413 = scrape(http_addr).await;
    assert_eq!(messages(&after_413, "rx"), Some(1));
    assert_eq!(messages(&after_413, "tx"), Some(1));

    // 429 при занятом слоте admission; висящий запрос даёт RX без TX до отмены.
    let slow_client = reqwest::Client::new();
    let slow_url = format!("http://{http_addr}/?query=SELECT+sleep(5)");
    let pending = tokio::spawn(async move { slow_client.get(slow_url).send().await });
    tokio::time::sleep(Duration::from_millis(60)).await;
    let resp = client
        .get(format!("http://{http_addr}/?query=SELECT+1"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::TOO_MANY_REQUESTS);
    drop(resp);
    let after_429 = scrape(http_addr).await;
    assert_eq!(messages(&after_429, "rx"), Some(3));
    assert_eq!(messages(&after_429, "tx"), Some(2));
    pending.abort();
    let _ = pending.await;
    // Ждём, пока Hyper заметит закрытие сокета pending-запроса и дропнет future без ответа.
    // Одно keep-alive соединение основного `client` остаётся в idle-пуле.
    edge.wait_local("pending-соединение закрыто", |text| {
        sample_value(text, "rouse_edge_connections", &[("transport", "http")]) == Some(1)
    })
    .await;

    // Chunked-тело превышает лимит посреди чтения: 413 после ошибки send().
    let chunked_body =
        reqwest::Body::wrap_stream(tokio_stream::iter(vec![Ok::<_, std::io::Error>(
            Bytes::from(vec![1u8; 128]),
        )]));
    let resp = client
        .post(format!("http://{http_addr}/?query=SELECT+1"))
        .body(chunked_body)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::PAYLOAD_TOO_LARGE);
    // Сформированы три ответа (413, 429, chunked 413); отменённый запрос дал RX без TX.
    let after_chunked = wait_for_scrape(http_addr, "RX == 4 && TX == 3", |text| {
        messages(text, "rx") == Some(4) && messages(text, "tx") == Some(3)
    })
    .await;
    assert_eq!(
        histogram_count(
            &after_chunked,
            &[("transport", "http"), ("operation", "proxy")]
        ),
        4
    );

    edge.shutdown().await;
    ch.shutdown().await;

    // Ошибка соединения с upstream даёт 502 и ровно одно TX-наблюдение.
    let edge_down =
        RunningEdge::start(EdgeConfig::default_with_upstream("http://127.0.0.1:1")).await;
    let resp = client
        .get(format!(
            "http://{}/?query=SELECT+1",
            edge_down.handle.http_addr
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::BAD_GATEWAY);
    let after_502 = scrape(edge_down.handle.http_addr).await;
    assert_eq!(messages(&after_502, "rx"), Some(1));
    assert_eq!(messages(&after_502, "tx"), Some(1));
    edge_down.shutdown().await;
}

#[tokio::test]
async fn http_proxy_cancelled_pending_request_counts_rx_without_tx() {
    let ch = MockCh::start().await;
    let edge = RunningEdge::start(EdgeConfig::default_with_upstream(&ch.url)).await;
    let http_addr = edge.handle.http_addr;

    // Запрос доходит до upstream, но клиент отменяет его до получения ответа.
    let slow_url = format!("http://{http_addr}/?query=SELECT+sleep(5)");
    let pending = tokio::spawn(async move { reqwest::get(slow_url).await });
    edge.wait_local("запрос принят в обработку", |text| {
        sample_value(
            text,
            "rouse_edge_messages_total",
            &[("transport", "http"), ("direction", "rx")],
        ) == Some(1)
            && sample_value(text, "rouse_edge_connections", &[("transport", "http")]) == Some(1)
    })
    .await;
    pending.abort();
    let _ = pending.await;

    edge.wait_local(
        "future отменённого запроса дропнут без TX",
        |text| sample_value(text, "rouse_edge_connections", &[("transport", "http")]) == Some(0),
    )
    .await;

    let text = scrape(http_addr).await;
    assert_eq!(
        sample_value(
            &text,
            "rouse_edge_messages_total",
            &[("transport", "http"), ("direction", "rx")],
        ),
        Some(1)
    );
    assert_eq!(
        sample_value(
            &text,
            "rouse_edge_messages_total",
            &[("transport", "http"), ("direction", "tx")],
        ),
        Some(0),
        "отменённый до формирования Response запрос не должен давать TX-сообщение"
    );

    edge.shutdown().await;
    ch.shutdown().await;
}
