//! Блок 5: post-WAL фильтр сырого Native и колоночная склейка Native-пакетов в `DeliveryLoop`.
//!
//! Все offline-тесты работают без ClickHouse (реальный дисковый `WalOutbox`/`InMemoryOutbox` +
//! mock HTTP ClickHouse на Hyper). Опциональный live-тест сам пропускается, если `127.0.0.1:8123`
//! не отвечает за 300 мс, а при наличии CH создаёт временную БД и удаляет её `DROP DATABASE ... SYNC`.

#![cfg(feature = "clickhouse")]

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode as HyperStatus};
use hyper_util::rt::TokioIo;
use rouse_agent::ch_http::{ClickHouseHttpConfig, ClickHouseHttpEgress};
use rouse_agent::delivery::{DeliveryConfig, DeliveryLoop};
use rouse_agent::ingress::{IngressMetrics, IngressServers};
use rouse_agent::telemetry::Telemetry;
use rouse_agent::{AgentConfig, BatchingConfig, IngressConfig};
use rouse_codec::native_scan::{NativeSpanKind, scan_native};
use rouse_core::{
    BatchMetadata, BundleHash, Compression, Generation, PayloadFormat, PoolConfig, ReplicaConfig,
    RouteTarget, RuntimeSnapshot, SchemaId, SchemaSnapshot, ShardPolicy, SnapshotStore,
    StreamRoute,
};
use rouse_store::{
    BodyKind, Durability, InMemoryOutbox, NewOutboxEntry, Outbox, OutboxCursor, ReadLimits,
    WalConfig, WalOutbox,
};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

// ---------------------------------------------------------------------------------------------
// Бинарные хелперы Native (ровно по проверенному на CH 26.12 layout)
// ---------------------------------------------------------------------------------------------

fn put_varint(out: &mut Vec<u8>, mut v: u64) {
    loop {
        let b = (v & 0x7f) as u8;
        v >>= 7;
        if v == 0 {
            out.push(b);
            break;
        }
        out.push(b | 0x80);
    }
}

fn read_varint(buf: &[u8], pos: &mut usize) -> u64 {
    let mut v = 0u64;
    let mut shift = 0;
    loop {
        let b = buf[*pos];
        *pos += 1;
        v |= u64::from(b & 0x7f) << shift;
        if b & 0x80 == 0 {
            return v;
        }
        shift += 7;
    }
}

fn push_col_hdr(out: &mut Vec<u8>, name: &str, ty: &str) {
    put_varint(out, name.len() as u64);
    out.extend_from_slice(name.as_bytes());
    put_varint(out, ty.len() as u64);
    out.extend_from_slice(ty.as_bytes());
}

/// Один блок `(a UInt64, b String)` (или в порядке `(b, a)` при `a_first = false`).
fn ab_native(rows: &[(u64, &str)], a_first: bool) -> Vec<u8> {
    let mut out = Vec::new();
    put_varint(&mut out, 2);
    put_varint(&mut out, rows.len() as u64);
    if a_first {
        push_col_hdr(&mut out, "a", "UInt64");
        for (id, _) in rows {
            out.extend_from_slice(&id.to_le_bytes());
        }
        push_col_hdr(&mut out, "b", "String");
        for (_, s) in rows {
            put_varint(&mut out, s.len() as u64);
            out.extend_from_slice(s.as_bytes());
        }
    } else {
        push_col_hdr(&mut out, "b", "String");
        for (_, s) in rows {
            put_varint(&mut out, s.len() as u64);
            out.extend_from_slice(s.as_bytes());
        }
        push_col_hdr(&mut out, "a", "UInt64");
        for (id, _) in rows {
            out.extend_from_slice(&id.to_le_bytes());
        }
    }
    out
}

fn decode_ab_native(buf: &[u8]) -> Vec<(u64, String)> {
    let scan = scan_native(buf).expect("INSERT body обязан быть валидным Native блоком");
    assert_eq!(
        scan.blocks.len(),
        1,
        "в одном INSERT обязан быть ровно один Native блок"
    );
    let cols = &scan.blocks[0].columns;
    assert_eq!(cols.len(), 2);
    assert_eq!(&buf[cols[0].ch_type.clone()], b"UInt64");
    assert_eq!(&buf[cols[1].ch_type.clone()], b"String");
    assert_eq!(
        cols[1].span.range.end,
        buf.len(),
        "последняя колонка заканчивается ровно на EOF"
    );
    let ids: Vec<u64> = match &cols[0].span.kind {
        NativeSpanKind::Flat => buf[cols[0].data_range()]
            .as_chunks::<8>()
            .0
            .iter()
            .map(|c| u64::from_le_bytes(*c))
            .collect(),
        _ => panic!("a must be Flat"),
    };
    let mut svals = Vec::new();
    let mut pos = cols[1].span.range.start;
    while pos < cols[1].span.range.end {
        let len = read_varint(buf, &mut pos) as usize;
        svals.push(String::from_utf8(buf[pos..pos + len].to_vec()).unwrap());
        pos += len;
    }
    ids.into_iter().zip(svals).collect()
}

/// Реальный блок `Tuple(UInt8, String)` из ClickHouse 26.12.11.7 (генерирован через SELECT ... FORMAT Native).
fn tuple_native_packet() -> Vec<u8> {
    hex_to_bytes("01030163145475706c652855496e74382c20537472696e6729000102027430027431027432")
}

fn hex_to_bytes(s: &str) -> Vec<u8> {
    fn nib(b: u8) -> u8 {
        match b {
            b'0'..=b'9' => b - b'0',
            b'a'..=b'f' => b - b'a' + 10,
            other => panic!("bad hex {other}"),
        }
    }
    s.as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|p| (nib(p[0]) << 4) | nib(p[1]))
        .collect()
}

fn ab_native_with_trailing() -> Vec<u8> {
    let mut v = ab_native(&[(77, "tail")], true);
    v.push(0x80);
    v
}

// ---------------------------------------------------------------------------------------------
// Mock HTTP ClickHouse (Hyper 1) — записывает SQL query и тело, умеет отдавать Code 252 по порогу строк
// ---------------------------------------------------------------------------------------------

#[derive(Default)]
struct MockState {
    requests: Vec<(String, Bytes)>,
}

struct MockChHttp {
    url: String,
    state: Arc<Mutex<MockState>>,
    cancel: CancellationToken,
}

impl MockChHttp {
    async fn start(max_rows_per_insert: Option<u64>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let state = Arc::new(Mutex::new(MockState::default()));
        let cancel = CancellationToken::new();

        let st = state.clone();
        let cancel_srv = cancel.clone();
        tokio::spawn(async move {
            loop {
                let accepted = tokio::select! {
                    _ = cancel_srv.cancelled() => break,
                    r = listener.accept() => r,
                };
                let Ok((stream, _)) = accepted else { break };
                let st = st.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |req: Request<hyper::body::Incoming>| {
                        let st = st.clone();
                        async move {
                            Ok::<_, Infallible>(
                                handle_mock_insert(req, &st, max_rows_per_insert).await,
                            )
                        }
                    });
                    let mut b = http1::Builder::new();
                    b.half_close(true);
                    let _ = b.serve_connection(TokioIo::new(stream), service).await;
                });
            }
        });
        Self {
            url: format!("http://{addr}"),
            state,
            cancel,
        }
    }

    fn snapshot(&self) -> Vec<(String, Bytes)> {
        self.state.lock().unwrap().requests.clone()
    }
}

impl Drop for MockChHttp {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

async fn handle_mock_insert(
    req: Request<hyper::body::Incoming>,
    state: &Arc<Mutex<MockState>>,
    max_rows_per_insert: Option<u64>,
) -> Response<Full<Bytes>> {
    let (parts, body) = req.into_parts();
    let body = body
        .collect()
        .await
        .map(|c| c.to_bytes())
        .unwrap_or_default();
    let query = parts
        .uri
        .query()
        .unwrap_or("")
        .split('&')
        .filter_map(|kv| kv.split_once('='))
        .find(|(k, _)| *k == "query")
        .map(|(_, v)| url_decode(v))
        .unwrap_or_default();
    let is_insert = query.contains("INSERT INTO");
    if is_insert {
        state.lock().unwrap().requests.push((query, body.clone()));
    }
    if is_insert && let Some(limit) = max_rows_per_insert {
        let rows = scan_native(&body).map(|s| s.total_rows).unwrap_or(u64::MAX);
        if rows > limit {
            return Response::builder()
                .status(HyperStatus::BAD_REQUEST)
                .body(Full::new(Bytes::from_static(
                    b"Code: 252. DB::Exception: Too many partitions for single INSERT block (more than 100).",
                )))
                .unwrap();
        }
    }
    Response::builder()
        .status(HyperStatus::OK)
        .body(Full::new(Bytes::new()))
        .unwrap()
}

fn url_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' && i + 2 < b.len() {
            if let Ok(v) = u8::from_str_radix(&s[i + 1..i + 3], 16) {
                out.push(v);
                i += 3;
                continue;
            }
        } else if b[i] == b'+' {
            out.push(b' ');
            i += 1;
            continue;
        }
        out.push(b[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

// ---------------------------------------------------------------------------------------------
// Общие конструкторы окружения
// ---------------------------------------------------------------------------------------------

fn raw_route_snapshot(stream: &str, schema_validation: bool) -> RuntimeSnapshot {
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
        schema_validation,
        batching: None,
        durability: None,
    };
    let mut streams = BTreeMap::new();
    streams.insert(stream.to_owned(), route);
    let mut snap = RuntimeSnapshot {
        generation: Generation(1),
        bundle_hash: BundleHash::ZERO,
        routes: rouse_core::RouteSnapshot {
            generation: Generation(1),
            streams,
        },
        schemas: SchemaSnapshot {
            generation: Generation(1),
            schemas: BTreeMap::new(),
        },
        transforms: Vec::new(),
        created_at_unix_ms: 1_800_000_000_000,
    };
    snap.bundle_hash = snap.compute_bundle_hash().unwrap();
    snap
}

fn make_new_entry(stream: &str, format: PayloadFormat, payload: Vec<u8>) -> NewOutboxEntry {
    NewOutboxEntry {
        metadata: BatchMetadata {
            batch_id: rouse_core::BatchId::new(),
            bundle_hash: BundleHash::ZERO,
            schema_id: SchemaId(0),
            schema_generation: Generation::INITIAL,
            route_generation: Generation::INITIAL,
            stream: stream.to_owned(),
            target: RouteTarget::DefaultPool,
            format,
            compression: Compression::None,
            row_count: 0,
            uncompressed_bytes: payload.len() as u64,
            created_at_unix_ms: 1,
            pinned_route: None,
        },
        payload: Bytes::from(payload),
        durability: Durability::GroupSync,
        table_quota: rouse_store::TableQuota::default(),
        #[cfg(feature = "otel")]
        trace_context: None,
        columns: Vec::new(),
        body_kind: BodyKind::Standard,
    }
}

fn delivery_cfg_no_compression() -> DeliveryConfig {
    DeliveryConfig {
        compression: Compression::None,
        initial_backoff: Duration::from_millis(10),
        max_backoff: Duration::from_millis(50),
        idle_poll_interval: Duration::from_millis(5),
        shutdown_timeout: Duration::from_secs(3),
        ..Default::default()
    }
}

fn batching_cfg(max_wait_ms: u64) -> BatchingConfig {
    BatchingConfig {
        enabled: true,
        max_rows: 50_000,
        max_bytes: 32 << 20,
        max_wait_ms,
        max_buffered_bytes: 128 << 20,
        max_open_groups: 64,
        drop_missing_table: true,
        drop_missing_column: true,
    }
}

fn ch_http_egress(url: &str) -> Arc<ClickHouseHttpEgress> {
    let mut cfg = ClickHouseHttpConfig::new(url, "default", "");
    cfg.request_timeout = Duration::from_secs(10);
    Arc::new(ClickHouseHttpEgress::new(cfg).unwrap())
}

async fn wait_pending_zero<O: Outbox + ?Sized>(outbox: &O, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    loop {
        let cp = outbox.checkpoint().await.unwrap();
        if cp.pending_count == 0 {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn metric_value(prom: &str, name: &str, label: Option<(&str, &str)>) -> u64 {
    for line in prom.lines() {
        if line.starts_with('#') || !line.starts_with(name) {
            continue;
        }
        let rest = &line[name.len()..];
        let matches_label = match label {
            None => rest.starts_with(' '),
            Some((k, v)) => rest.starts_with(&format!("{{{k}=\"{v}\"}} ")),
        };
        if matches_label {
            let val_str = rest.trim_start().split(' ').next_back().unwrap_or("0");
            return val_str
                .parse::<u64>()
                .unwrap_or_else(|_| panic!("bad metric line: {line}"));
        }
    }
    0
}

// ---------------------------------------------------------------------------------------------
// Тест 1: HTTP 202 для любого сырого Native, фильтр и склейка post-WAL, метрики, нет воскрешения после рестарта
// ---------------------------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn http_ingress_202_then_post_wal_filter_coalesce_metrics_and_restart() {
    let dir = tempfile::tempdir().unwrap();
    let wal_dir = dir.path().join("wal");
    let wal_cfg = || WalConfig {
        dir: wal_dir.clone(),
        max_wal_bytes: 64 << 20,
        max_frame_bytes: 8 << 20,
        max_segment_bytes: 64 << 20,
        group_sync_delay: Duration::from_millis(1),
        ..WalConfig::default()
    };
    let wal = WalOutbox::open(wal_cfg()).await.unwrap();
    let store = Arc::new(SnapshotStore::default());
    store
        .activate(None, raw_route_snapshot("db.events", false))
        .unwrap();

    let telemetry = Telemetry::new();
    let ingress_metrics = Arc::new(IngressMetrics::default());
    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_addr = http_listener.local_addr().unwrap();
    let mut cfg = AgentConfig {
        clickhouse: Default::default(),
        batching: batching_cfg(80),
        memory_store: Default::default(),
        schema_registries: BTreeMap::new(),
        generation: 1,
        listen_http: http_addr,
        outbox_dir: wal_dir.clone(),
        max_outbox_bytes: 64 << 20,
        ingress: IngressConfig {
            listen_grpc: None,
            max_ingress_bytes: 4 << 20,
            durability: Durability::GroupSync,
            retry_after_secs: 1,
            ..IngressConfig::default()
        },
        routes: BTreeMap::new(),
        schemas: BTreeMap::new(),
        transforms: Vec::new(),
        control: None,
        kafka_pull: Vec::new(),
        p2p: None,
        otel: None,
        config_source: Default::default(),
    };
    cfg.routes = raw_route_snapshot("db.events", false)
        .routes
        .streams
        .clone();
    let cancel = CancellationToken::new();
    let servers = IngressServers::start_with_telemetry(
        http_listener,
        &cfg,
        store.clone(),
        wal.clone(),
        ingress_metrics.clone(),
        Some(telemetry.clone()),
        cancel.child_token(),
    )
    .await
    .unwrap();

    let client = reqwest::Client::new();
    let post_url = format!("http://{http_addr}/v1/batches");
    let post_one = |body: Vec<u8>, extra_col_hdr: bool| {
        let client = client.clone();
        let post_url = post_url.clone();
        async move {
            let mut req = client
                .post(&post_url)
                .header("x-rouse-table", "db.events")
                .header("x-rouse-format", "native");
            if extra_col_hdr {
                req = req.header("x-rouse-columns", "a");
            }
            let resp = req.body(body).send().await.unwrap();
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            (status, text)
        }
    };

    // 20 хороших однострочных Native пакетов в двух порядках шапок (a,b) и (b,a).
    let mut expected_rows: Vec<(u64, String)> = Vec::new();
    for i in 0..20u64 {
        let a = 1000 + i;
        let b = format!("val-{i}");
        expected_rows.push((a, b.clone()));
        let (status, text) = post_one(ab_native(&[(a, &b)], i % 2 == 0), false).await;
        assert_eq!(status.as_u16(), 202, "valid Native ingress: {text}");
    }

    // 7 битых/неподдерживаемых пакетов: 2 truncated, 2 bad_varint, 1 trailing_bytes, 2 unsupported_type.
    let good0 = ab_native(&[(1, "abc")], true);
    let mut cut_mid = good0.clone();
    cut_mid.truncate(good0.len() / 2);
    let mut cut_tail = good0.clone();
    cut_tail.truncate(good0.len() - 1);
    let bad_var1 = vec![0x80u8; 10];
    let bad_var2 = {
        let mut v = vec![
            0x80u8, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x01,
        ];
        v.extend_from_slice(&[0u8; 4]);
        v
    };
    let trailing = ab_native_with_trailing();
    let tup1 = tuple_native_packet();
    let tup2 = tuple_native_packet();
    let bad_payloads = [cut_mid, cut_tail, bad_var1, bad_var2, trailing, tup1, tup2];

    // Самопроверка классификации фикстур сканером.
    let mut expected_by_reason = [0u64; 4];
    for p in &bad_payloads {
        let err = scan_native(p).unwrap_err();
        expected_by_reason[err.reason.index()] += 1;
    }
    assert_eq!(
        expected_by_reason,
        [2, 2, 1, 2],
        "фикстуры покрывают все 4 reason"
    );

    for p in bad_payloads {
        let (status, text) = post_one(p, false).await;
        assert_eq!(
            status.as_u16(),
            202,
            "битый Native в новой модели тоже принимается 202: {text}"
        );
    }

    // Прежняя ошибка columns для native сохраняется на входе.
    let (status, text) = post_one(ab_native(&[(5, "x")], true), true).await;
    assert_eq!(status.as_u16(), 400);
    assert!(text.contains("columns_unsupported_for_native"), "{text}");

    // До запуска DeliveryLoop все 27 принятых пакетов лежат в WAL (фильтр на ingress не срабатывал).
    assert_eq!(wal.checkpoint().await.unwrap().pending_count, 27);
    let entries_before = wal
        .read(
            OutboxCursor::default(),
            ReadLimits {
                max_entries: 100,
                max_bytes: 8 << 20,
            },
        )
        .await
        .unwrap();
    assert_eq!(entries_before.len(), 27);
    let bad_ids: std::collections::HashSet<_> = entries_before
        .iter()
        .filter(|e| scan_native(&e.payload).is_err())
        .map(|e| e.metadata.batch_id)
        .collect();
    assert_eq!(bad_ids.len(), 7);

    let mock = MockChHttp::start(None).await;
    let delivery_cancel = CancellationToken::new();
    let loop1 = DeliveryLoop::new(
        Arc::new(wal.clone()),
        ch_http_egress(&mock.url),
        delivery_cfg_no_compression(),
        delivery_cancel.clone(),
    )
    .unwrap()
    .with_coalesce(batching_cfg(80))
    .with_telemetry(telemetry.clone());
    let stats1 = loop1.stats();
    let handle1 = tokio::spawn(loop1.run());

    assert!(
        wait_pending_zero(&wal, Duration::from_secs(10)).await,
        "все хорошие и отброшенные кадры обязаны покинуть pending в Outbox"
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    while stats1.delivered() < 20 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    tokio::time::sleep(Duration::from_millis(200)).await;

    assert_eq!(
        stats1.delivered(),
        20,
        "ровно 20 хороших исходных кадров подтверждены как доставленные"
    );
    assert_eq!(stats1.dlq(), 0);
    let cp = wal.checkpoint().await.unwrap();
    assert_eq!(cp.pending_count, 0);
    assert_eq!(cp.dlq_count, 0, "отброшенные кадры не попадают в DLQ");

    let reqs = mock.snapshot();
    assert!(!reqs.is_empty(), "mock CH должен получить INSERT'ы");
    assert!(
        reqs.len() < 20,
        "20 хороших кадров обязаны склеиться в меньшее число INSERT'ов: получено {}",
        reqs.len()
    );
    let mut got_rows: Vec<(u64, String)> = Vec::new();
    for (sql, body) in &reqs {
        assert!(sql.contains("FORMAT Native"), "SQL: {sql}");
        let before_settings = sql.split("SETTINGS").next().unwrap_or(sql);
        assert!(
            !before_settings.contains('('),
            "Native INSERT не должен содержать (cols): {sql}"
        );
        got_rows.extend(decode_ab_native(body));
    }
    assert_eq!(got_rows.len(), 20);
    got_rows.sort_by_key(|r| r.0);
    expected_rows.sort_by_key(|r| r.0);
    assert_eq!(
        got_rows, expected_rows,
        "0 перепутанных или потерянных значений, 0 битых строк"
    );

    // Scrape `/metrics` по реальному HTTP с ingress — тот же реестр Telemetry.
    let prom_text = client
        .get(format!("http://{http_addr}/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    for (reason, want) in [
        ("truncated", 2u64),
        ("bad_varint", 2),
        ("trailing_bytes", 1),
        ("unsupported_type", 2),
    ] {
        let got = metric_value(
            &prom_text,
            "rouse_delivery_native_dropped_total",
            Some(("reason", reason)),
        );
        assert_eq!(got, want, "metric reason={reason}: {prom_text}");
    }
    assert_eq!(
        metric_value(&prom_text, "rouse_delivery_native_accepted_total", None),
        20
    );
    for line in prom_text
        .lines()
        .filter(|l| l.starts_with("rouse_delivery_native_"))
    {
        assert!(!line.contains("batch_id"), "в лейблах нет batch_id: {line}");
        if line.contains('{') {
            let labels = line.split('{').nth(1).unwrap().split('}').next().unwrap();
            assert_eq!(
                labels.split(',').count(),
                1,
                "только один лейбл reason: {line}"
            );
        }
    }

    // Останавливаем цикл и ingress, переоткрываем WAL на диске: отброшенные не воскресают.
    delivery_cancel.cancel();
    handle1.await.unwrap();
    cancel.cancel();
    servers.shutdown().await;
    wal.shutdown().await.unwrap();
    drop(wal);

    let wal2 = WalOutbox::open(wal_cfg()).await.unwrap();
    let rec = wal2.recover().await.unwrap();
    assert_eq!(
        rec.replayable_count, 0,
        "после перезапуска нет записей на повторную отправку"
    );
    assert_eq!(wal2.checkpoint().await.unwrap().pending_count, 0);
    let reqs_before = mock.snapshot().len();
    let dc2 = CancellationToken::new();
    let loop2 = DeliveryLoop::new(
        Arc::new(wal2.clone()),
        ch_http_egress(&mock.url),
        delivery_cfg_no_compression(),
        dc2.clone(),
    )
    .unwrap()
    .with_coalesce(batching_cfg(30))
    .with_telemetry(telemetry.clone());
    let h2 = tokio::spawn(loop2.run());
    tokio::time::sleep(Duration::from_millis(300)).await;
    dc2.cancel();
    h2.await.unwrap();
    assert_eq!(
        mock.snapshot().len(),
        reqs_before,
        "второй DeliveryLoop не отправил ничего повторно"
    );
    wal2.shutdown().await.unwrap();
}

// ---------------------------------------------------------------------------------------------
// Тест 2: много битых + несколько хороших, оба режима (run_direct и run_coalescing), memory outbox
// ---------------------------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn many_bad_with_few_good_never_starve_and_clear_memory_outbox() {
    for batching_enabled in [false, true] {
        let outbox = Arc::new(InMemoryOutbox::new(64 << 20));
        let mut expected = Vec::new();
        // 100 битых + 10 хороших вперемешку; первые 60 — битые подряд (стресс фильтра).
        for i in 0..60u64 {
            let mut p = ab_native(&[(i, "bad")], true);
            p.truncate(6 + (i as usize % 5));
            outbox
                .append(make_new_entry("db.m", PayloadFormat::Native, p))
                .await
                .unwrap();
        }
        for i in 0..10u64 {
            let good = ab_native(&[(500 + i, &format!("g{i}"))], i % 2 == 0);
            outbox
                .append(make_new_entry("db.m", PayloadFormat::Native, good))
                .await
                .unwrap();
            expected.push((500 + i, format!("g{i}")));
            for k in 0..4u64 {
                let bad = if k % 2 == 0 {
                    tuple_native_packet()
                } else {
                    ab_native_with_trailing()
                };
                outbox
                    .append(make_new_entry("db.m", PayloadFormat::Native, bad))
                    .await
                    .unwrap();
            }
        }
        let before_cp = outbox.checkpoint().await.unwrap();
        assert_eq!(before_cp.pending_count, 110);

        let mock = MockChHttp::start(None).await;
        let telemetry = Telemetry::new();
        let cancel = CancellationToken::new();
        let mut dcfg = delivery_cfg_no_compression();
        if batching_enabled {
            dcfg.max_concurrency = 4;
        }
        let loop_ = DeliveryLoop::new(
            outbox.clone(),
            ch_http_egress(&mock.url),
            dcfg,
            cancel.clone(),
        )
        .unwrap()
        .with_coalesce(batching_cfg(50))
        .with_telemetry(telemetry.clone());
        let stats = loop_.stats();
        let handle = tokio::spawn(loop_.run());
        let started = Instant::now();
        assert!(
            wait_pending_zero(&*outbox, Duration::from_secs(10)).await,
            "memory outbox очистился (batching_enabled={batching_enabled})"
        );
        let elapsed = started.elapsed();
        let deadline = Instant::now() + Duration::from_secs(5);
        while stats.delivered() < 10 && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        cancel.cancel();
        handle.await.unwrap();

        assert_eq!(stats.delivered(), 10);
        assert_eq!(stats.dlq(), 0);
        assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);
        assert_eq!(outbox.checkpoint().await.unwrap().dlq_count, 0);
        let prom = telemetry.render_prometheus();
        let dropped_sum: u64 = rouse_codec::native_scan::NativeRejectReason::ALL
            .iter()
            .map(|r| {
                metric_value(
                    &prom,
                    "rouse_delivery_native_dropped_total",
                    Some(("reason", r.as_str())),
                )
            })
            .sum();
        assert_eq!(
            dropped_sum, 100,
            "каждый из 100 битых пакетов отброшен и учтён ровно один раз"
        );
        assert_eq!(
            metric_value(&prom, "rouse_delivery_native_accepted_total", None),
            10
        );

        let mut got = Vec::new();
        for (sql, body) in mock.snapshot() {
            assert!(sql.contains("FORMAT Native"));
            got.extend(decode_ab_native(&body));
        }
        got.sort_by_key(|r| r.0);
        expected.sort_by_key(|r| r.0);
        assert_eq!(got, expected);
        eprintln!(
            "batching_enabled={batching_enabled}: delivered 10 good after 60 bad + interleaved in {elapsed:?}"
        );
    }
}

// ---------------------------------------------------------------------------------------------
// Тест 3: Code 252 на merged Native пересобирает подблоки половин участников (никакого байтового среза)
// ---------------------------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_code_252_rebuilds_half_blocks_and_delivers_all_rows() {
    let dir = tempfile::tempdir().unwrap();
    let wal = WalOutbox::open(WalConfig::new(dir.path().join("wal"), 64 << 20))
        .await
        .unwrap();
    let expected: Vec<(u64, String)> = (0..8u64).map(|i| (i, format!("p{i}"))).collect();
    for (i, &(id, ref s)) in expected.iter().enumerate() {
        let pkt = ab_native(&[(id, s.as_str())], i % 2 == 0);
        wal.append(make_new_entry("db.split_t", PayloadFormat::Native, pkt))
            .await
            .unwrap();
    }

    // Mock CH отклоняет Code 252 любой INSERT блок с >3 строками -> дерево режет 8 -> 4,4 -> 2,2,2,2.
    let mock = MockChHttp::start(Some(3)).await;
    let telemetry = Telemetry::new();
    let cancel = CancellationToken::new();
    let loop_ = DeliveryLoop::new(
        Arc::new(wal.clone()),
        ch_http_egress(&mock.url),
        delivery_cfg_no_compression(),
        cancel.clone(),
    )
    .unwrap()
    .with_coalesce(batching_cfg(60))
    .with_telemetry(telemetry.clone());
    let stats = loop_.stats();
    let handle = tokio::spawn(loop_.run());

    assert!(
        wait_pending_zero(&wal, Duration::from_secs(10)).await,
        "все кадры доставлены подкусками"
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    while stats.delivered() < 8 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    cancel.cancel();
    handle.await.unwrap();

    assert_eq!(stats.delivered(), 8);
    assert_eq!(stats.dlq(), 0);
    assert_eq!(wal.checkpoint().await.unwrap().pending_count, 0);
    assert_eq!(wal.checkpoint().await.unwrap().dlq_count, 0);

    let all = mock.snapshot();
    // 1 корень (8 строк, 252) + 2 узла половин (по 4 строки, 252) + 4 листа (по 2 строки, 200) = 7 запросов.
    assert_eq!(
        all.len(),
        7,
        "ожидали 3 неудачных узла и 4 успешных листа, получили {}: {all:?}",
        all.len()
    );
    let mut delivered_leaves: Vec<Vec<(u64, String)>> = Vec::new();
    for (sql, body) in &all {
        assert!(sql.contains("FORMAT Native"));
        let rows = decode_ab_native(body);
        if rows.len() <= 3 {
            assert_eq!(rows.len(), 2, "листья — подблоки по 2 строки");
            delivered_leaves.push(rows);
        } else {
            assert!(rows.len() == 4 || rows.len() == 8);
        }
    }
    assert_eq!(delivered_leaves.len(), 4);
    let mut flat: Vec<(u64, String)> = delivered_leaves.into_iter().flatten().collect();
    flat.sort_by_key(|r| r.0);
    assert_eq!(
        flat, expected,
        "каждый половинный подблок валиден и содержит свои строки"
    );
}

// ---------------------------------------------------------------------------------------------
// Тест 4: регрессия сырого RowBinary (без изменения кода raw-склейки)
// ---------------------------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rowbinary_regression_columns_groups_and_sql_format() {
    let outbox = Arc::new(InMemoryOutbox::new(64 << 20));
    let groups_spec: [(Option<Vec<String>>, Vec<u8>); 3] = [
        (
            Some(vec!["b".to_owned(), "a".to_owned()]),
            vec![1u8, 0, 2u8, 0],
        ),
        (Some(vec!["a".to_owned(), "b".to_owned()]), vec![3u8, 4u8]),
        (None, vec![9u8, 8u8, 7u8]),
    ];
    for (cols, payload) in &groups_spec {
        for _ in 0..2 {
            let mut e = make_new_entry("db.rb", PayloadFormat::RowBinary, payload.clone());
            e.columns = cols.clone().unwrap_or_default();
            outbox.append(e).await.unwrap();
        }
    }

    let mock = MockChHttp::start(None).await;
    let cancel = CancellationToken::new();
    let loop_ = DeliveryLoop::new(
        outbox.clone(),
        ch_http_egress(&mock.url),
        delivery_cfg_no_compression(),
        cancel.clone(),
    )
    .unwrap()
    .with_coalesce(batching_cfg(50));
    let handle = tokio::spawn(loop_.run());
    assert!(wait_pending_zero(&*outbox, Duration::from_secs(5)).await);
    tokio::time::sleep(Duration::from_millis(150)).await;
    cancel.cancel();
    handle.await.unwrap();

    let reqs = mock.snapshot();
    assert_eq!(
        reqs.len(),
        3,
        "три разных набора raw_columns -> три группы RowBinary"
    );
    let mut found_ba = false;
    let mut found_ab = false;
    let mut found_none = false;
    for (sql, body) in &reqs {
        assert!(sql.contains("FORMAT RowBinary"), "SQL: {sql}");
        assert!(
            sql.contains("(`b`,`a`)")
                || sql.contains("(`a`,`b`)")
                || !sql.split("SETTINGS").next().unwrap().contains('(')
        );
        if sql.contains("(`b`,`a`)") {
            assert_eq!(body.as_ref(), &[1, 0, 2, 0, 1, 0, 2, 0]);
            found_ba = true;
        } else if sql.contains("(`a`,`b`)") {
            assert_eq!(body.as_ref(), &[3, 4, 3, 4]);
            found_ab = true;
        } else {
            assert!(
                sql.contains("INSERT INTO `db`.`rb` SETTINGS"),
                "без (cols): {sql}"
            );
            assert_eq!(body.as_ref(), &[9, 8, 7, 9, 8, 7]);
            found_none = true;
        }
    }
    assert!(found_ba && found_ab && found_none);

    // `Outbox` в read также корректно пуст после склейки.
    let rem = outbox
        .read(OutboxCursor::default(), ReadLimits::default())
        .await
        .unwrap();
    assert!(rem.is_empty());
}

// ---------------------------------------------------------------------------------------------
// Тест 5: опциональный живой прогон против ClickHouse на 127.0.0.1:8123 (skip при недоступности)
// ---------------------------------------------------------------------------------------------

async fn ch_admin(
    client: &reqwest::Client,
    body: impl Into<reqwest::Body>,
) -> Result<Vec<u8>, String> {
    let resp = client
        .post("http://127.0.0.1:8123/")
        .body(body)
        .send()
        .await
        .map_err(|e| e.to_string())?;
    let status = resp.status();
    let bytes = resp.bytes().await.map_err(|e| e.to_string())?;
    if !status.is_success() {
        return Err(format!(
            "CH HTTP {status}: {}",
            String::from_utf8_lossy(&bytes)
                .chars()
                .take(300)
                .collect::<String>()
        ));
    }
    Ok(bytes.to_vec())
}

fn live_header_packets(ch_template: &[u8], id: u64, order: [usize; 3]) -> Vec<u8> {
    // Канонические колонки шаблона отсортированы по имени: [0]=id UInt64, [1]=s String, [2]=v UInt64.
    let s = format!("row-{id}");
    let data = [
        id.to_le_bytes().to_vec(),
        {
            let mut v = Vec::new();
            put_varint(&mut v, s.len() as u64);
            v.extend_from_slice(s.as_bytes());
            v
        },
        (id * 7 + 1).to_le_bytes().to_vec(),
    ];
    let scan = scan_native(ch_template).unwrap();
    let cols = &scan.blocks[0].columns;
    assert_eq!(&ch_template[cols[0].name.clone()], b"id");
    assert_eq!(&ch_template[cols[1].name.clone()], b"s");
    assert_eq!(&ch_template[cols[2].name.clone()], b"v");
    let mut out = Vec::new();
    put_varint(&mut out, 3);
    put_varint(&mut out, 1);
    for idx in order {
        out.extend_from_slice(&ch_template[cols[idx].header.clone()]);
        out.extend_from_slice(&data[idx]);
    }
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn live_clickhouse_5000_pushes_and_code_252_split() {
    let probe_client = reqwest::Client::builder()
        .timeout(Duration::from_millis(300))
        .connect_timeout(Duration::from_millis(250))
        .build()
        .unwrap();
    let alive = probe_client
        .post("http://127.0.0.1:8123/")
        .body("SELECT 1")
        .send()
        .await
        .ok()
        .map(|r| r.status().is_success())
        .unwrap_or(false);
    if !alive {
        eprintln!("skip live ClickHouse test: 127.0.0.1:8123 недоступен за 300 мс");
        return;
    }

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .build()
        .unwrap();
    let nonce = format!(
        "{:x}",
        u128::from_le_bytes({
            let mut b = [0u8; 16];
            b.copy_from_slice(rouse_core::BatchId::new().as_bytes());
            b
        })
    );
    let db = format!("rouse_it_native_{nonce}");

    // Гарантированный DROP DATABASE ... SYNC после завершения сценария (и фиксация чисел для отчёта).
    let run_result: Result<String, String> = async {
        ch_admin(&client, format!("CREATE DATABASE `{db}`")).await?;
        ch_admin(
            &client,
            format!("CREATE TABLE `{db}`.`t` (id UInt64, v UInt64, s String) ENGINE = MergeTree ORDER BY id"),
        )
        .await?;
        ch_admin(
            &client,
            format!("CREATE TABLE `{db}`.`t_split` (id UInt64, v UInt64, s String) ENGINE = MergeTree PARTITION BY id % 200 ORDER BY id"),
        )
        .await?;

        let template = ch_admin(
            &client,
            "SELECT toUInt64(0) AS id, toUInt64(0) AS v, 'x' AS s FROM numbers(1) FORMAT Native",
        )
        .await?;

        let dir = tempfile::tempdir().map_err(|e| e.to_string())?;
        let wal = WalOutbox::open(WalConfig::new(dir.path().join("wal"), 512 << 20))
            .await
            .map_err(|e| e.to_string())?;
        let table_main = format!("{db}.t");
        let table_split = format!("{db}.t_split");
        let mut snap = raw_route_snapshot(&table_main, false);
        snap.routes
            .streams
            .insert(table_split.clone(), snap.routes.streams[&table_main].clone());
        snap.bundle_hash = snap.compute_bundle_hash().map_err(|e| e.to_string())?;
        let store = Arc::new(SnapshotStore::default());
        let route_streams = snap.routes.streams.clone();
        store.activate(None, snap).map_err(|e| e.to_string())?;

        let telemetry = Telemetry::new();
        let listener = TcpListener::bind("127.0.0.1:0").await.map_err(|e| e.to_string())?;
        let addr = listener.local_addr().map_err(|e| e.to_string())?;
        let mut cfg = AgentConfig {
            clickhouse: Default::default(),
            batching: batching_cfg(150),
            memory_store: Default::default(),
            schema_registries: BTreeMap::new(),
            generation: 1,
            listen_http: addr,
            outbox_dir: dir.path().join("wal"),
            max_outbox_bytes: 512 << 20,
            ingress: IngressConfig {
                listen_grpc: None,
                max_ingress_bytes: 4 << 20,
                durability: Durability::GroupSync,
                retry_after_secs: 1,
                ..IngressConfig::default()
            },
            routes: BTreeMap::new(),
            schemas: BTreeMap::new(),
            transforms: Vec::new(),
            control: None,
            kafka_pull: Vec::new(),
            p2p: None,
            otel: None,
            config_source: Default::default(),
        };
        cfg.routes = route_streams;
        let ingress_cancel = CancellationToken::new();
        let servers = IngressServers::start_with_telemetry(
            listener,
            &cfg,
            store,
            wal.clone(),
            Arc::new(IngressMetrics::default()),
            Some(telemetry.clone()),
            ingress_cancel.child_token(),
        )
        .await
        .map_err(|e| e.to_string())?;

        let ch_url = "http://127.0.0.1:8123";
        let mut dcfg = delivery_cfg_no_compression();
        dcfg.max_concurrency = 32;
        let dc = CancellationToken::new();
        let loop1 = DeliveryLoop::new(Arc::new(wal.clone()), ch_http_egress(ch_url), dcfg, dc.clone())
            .map_err(|e| e.to_string())?
            .with_coalesce(batching_cfg(150))
            .with_telemetry(telemetry.clone());
        let stats1 = loop1.stats();
        let h1 = tokio::spawn(loop1.run());

        // 5000 здоровых + 5 обрезанных пакетов в поток на `/v1/batches`.
        let push_client = reqwest::Client::builder()
            .pool_max_idle_per_host(64)
            .build()
            .map_err(|e| e.to_string())?;
        let started = Instant::now();
        let t1 = &table_main;
        use futures_util::StreamExt;
        futures_util::stream::iter(0..5005u64)
            .map(|i| {
                let client = push_client.clone();
                let url = format!("http://{addr}/v1/batches");
                let table = t1.clone();
                let order: [usize; 3] = if i % 2 == 0 { [0, 1, 2] } else { [1, 0, 2] }; // (id,s,v) и (s,id,v)
                let mut pkt = live_header_packets(&template, i, order);
                if i >= 5000 {
                    pkt.truncate(pkt.len() / 2); // 5 обрезанных пакетов поверх 5000 здоровых
                }
                async move {
                    let resp = client
                        .post(url)
                        .header("x-rouse-table", table)
                        .header("x-rouse-format", "native")
                        .body(pkt)
                        .send()
                        .await
                        .map_err(|e| e.to_string())?;
                    if resp.status().as_u16() != 202 {
                        return Err(format!("push status {}", resp.status()));
                    }
                    Ok(())
                }
            })
            .buffer_unordered(32)
            .collect::<Vec<Result<(), String>>>()
            .await
            .into_iter()
            .collect::<Result<Vec<()>, String>>()?;

        let deadline = Instant::now() + Duration::from_secs(60);
        while (!wait_pending_zero(&wal, Duration::from_millis(100)).await || stats1.delivered() < 5000)
            && Instant::now() < deadline
        {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let main_ms = started.elapsed().as_millis();
        dc.cancel();
        h1.await.map_err(|e| e.to_string())?;

        if stats1.delivered() != 5000 {
            return Err(format!("main delivered stats = {}, ожидали 5000", stats1.delivered()));
        }
        let count_main: String = String::from_utf8(
            ch_admin(&client, format!("SELECT count() FROM `{db}`.`t`"))
                .await?,
        )
        .map_err(|e| e.to_string())?;
        let bad_rows: String = String::from_utf8(
            ch_admin(&client, format!("SELECT count() FROM `{db}`.`t` WHERE v != id * 7 + 1 OR s != concat('row-', toString(id))"))
                .await?,
        )
        .map_err(|e| e.to_string())?;
        let uniq_ids: String = String::from_utf8(
            ch_admin(&client, format!("SELECT uniqExact(id) FROM `{db}`.`t`"))
                .await?,
        )
        .map_err(|e| e.to_string())?;
        if count_main.trim() != "5000" || bad_rows.trim() != "0" || uniq_ids.trim() != "5000" {
            return Err(format!(
                "main table mismatch: count={} (ожидали 5000 здоровых!), bad_rows={}, uniq={}",
                count_main.trim(), bad_rows.trim(), uniq_ids.trim()
            ));
        }
        let parts: String = String::from_utf8(
            ch_admin(&client, format!("SELECT count() FROM system.parts WHERE database = '{db}' AND table = 't' AND active"))
                .await?,
        )
        .map_err(|e| e.to_string())?;

        // Сценарий Code 252 на реальной таблице PARTITION BY id % 200 (>100 партиций в одном блоке).
        let mut co_cfg2 = batching_cfg(400);
        co_cfg2.max_rows = 10_000;
        let dc2 = CancellationToken::new();
        let loop2 = DeliveryLoop::new(
            Arc::new(wal.clone()),
            ch_http_egress(ch_url),
            delivery_cfg_no_compression(),
            dc2.clone(),
        )
        .map_err(|e| e.to_string())?
        .with_coalesce(co_cfg2)
        .with_telemetry(telemetry.clone());
        let stats2 = loop2.stats();
        let h2 = tokio::spawn(loop2.run());

        let t2 = &table_split;
        futures_util::stream::iter(0..400u64)
            .map(|i| {
                let client = push_client.clone();
                let url = format!("http://{addr}/v1/batches");
                let table = t2.clone();
                let order: [usize; 3] = if i % 2 == 0 { [1, 0, 2] } else { [0, 2, 1] };
                let pkt = live_header_packets(&template, i % 180, order);
                async move {
                    let resp = client
                        .post(url)
                        .header("x-rouse-table", table)
                        .header("x-rouse-format", "native")
                        .body(pkt)
                        .send()
                        .await
                        .map_err(|e| e.to_string())?;
                    if resp.status().as_u16() != 202 {
                        return Err(format!("push2 status {}", resp.status()));
                    }
                    Ok(())
                }
            })
            .buffer_unordered(64)
            .collect::<Vec<Result<(), String>>>()
            .await
            .into_iter()
            .collect::<Result<Vec<()>, String>>()?;

        let deadline2 = Instant::now() + Duration::from_secs(90);
        while (!wait_pending_zero(&wal, Duration::from_millis(100)).await || stats2.delivered() < 400)
            && Instant::now() < deadline2
        {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        dc2.cancel();
        h2.await.map_err(|e| e.to_string())?;
        let split_count: String = String::from_utf8(
            ch_admin(&client, format!("SELECT count() FROM `{db}`.`t_split`"))
                .await?,
        )
        .map_err(|e| e.to_string())?;
        let split_bad: String = String::from_utf8(
            ch_admin(&client, format!("SELECT count() FROM `{db}`.`t_split` WHERE v != id * 7 + 1 OR s != concat('row-', toString(id))"))
                .await?,
        )
        .map_err(|e| e.to_string())?;
        if split_count.trim() != "400" || split_bad.trim() != "0" {
            return Err(format!(
                "split table mismatch: count={} bad={} stats2_delivered={}",
                split_count.trim(), split_bad.trim(), stats2.delivered()
            ));
        }
        if wal.checkpoint().await.map_err(|e| e.to_string())?.pending_count != 0 {
            return Err("wal pending != 0 после живого прогона".to_owned());
        }

        // Фактическое число INSERT-запросов в system.query_log по главной таблице `t`.
        ch_admin(&client, "SYSTEM FLUSH LOGS").await?;
        tokio::time::sleep(Duration::from_millis(500)).await;
        let qlog: String = String::from_utf8(
            ch_admin(
                &client,
                format!("SELECT query FROM system.query_log WHERE type = 'QueryFinish' AND query_kind = 'Insert' AND positionCaseInsensitive(query, '{db}') > 0 FORMAT TabSeparated"),
            )
            .await?,
        )
        .map_err(|e| e.to_string())?;
        let t_needle = format!("`{db}`.`t`");
        let ts_needle = format!("`{db}`.`t_split`");
        let inserts_t = qlog.lines().filter(|q| q.contains(&t_needle)).count();
        let inserts_ts = qlog.lines().filter(|q| q.contains(&ts_needle)).count();
        let qlog_252: String = String::from_utf8(
            ch_admin(
                &client,
                format!("SELECT count() FROM system.query_log WHERE query_kind = 'Insert' AND exception_code = 252 AND positionCaseInsensitive(query, '{ts_needle}') > 0"),
            )
            .await?,
        )
        .map_err(|e| e.to_string())?;
        let errs_252: u64 = qlog_252.trim().parse().map_err(|_| format!("bad count {qlog_252}"))?;
        if errs_252 == 0 {
            return Err("ожидали срабатывание Code 252 на живом CH в сценарии t_split, а ошибок 252 = 0".to_owned());
        }
        if inserts_t == 0 || inserts_t >= 500 {
            return Err(format!("слишком много INSERT'ов в t: {inserts_t} на 4995 строк"));
        }

        let prom = telemetry.render_prometheus();
        let dropped_trunc = metric_value(&prom, "rouse_delivery_native_dropped_total", Some(("reason", "truncated")));
        if dropped_trunc != 5 {
            return Err(format!("ожидали 5 dropped truncated, получили {dropped_trunc}"));
        }

        ingress_cancel.cancel();
        servers.shutdown().await;
        wal.shutdown().await.map_err(|e| e.to_string())?;
        drop(wal);

        Ok(format!(
            "main: 5005 пушей (5000 здоровых + 5 обрезанных) -> {inserts_t} INSERT в t за {main_ms} мс, active parts={parts}, count={}, ошибок значений=0, dropped_truncated={dropped_trunc}; Code252 split: 400 пушей -> {inserts_ts} успешных INSERT в t_split при {errs_252} реальных Code 252 отказах, rows={}",
            count_main.trim(),
            split_count.trim()
        ))
    }
    .await;

    let _ = ch_admin(&client, format!("DROP DATABASE IF EXISTS `{db}` SYNC")).await;
    match run_result {
        Ok(summary) => eprintln!("LIVE_NATIVE_SUMMARY: {summary}"),
        Err(err) => panic!("live ClickHouse test failed (БД {db} удалена): {err}"),
    }
}

// ---------------------------------------------------------------------------------------------
// Тест: Date32 + IPv6 идут в склейку без drop/unsupported_type (ревью Блока 5)
// ---------------------------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn date32_and_ipv6_packets_coalesce_without_drop() {
    fn build_packet(rows: &[(i32, [u8; 16])], date_first: bool) -> Vec<u8> {
        let mut out = Vec::new();
        put_varint(&mut out, 2);
        put_varint(&mut out, rows.len() as u64);
        let push_d = |out: &mut Vec<u8>| {
            push_col_hdr(out, "d", "Date32");
            for (d, _) in rows {
                out.extend_from_slice(&d.to_le_bytes());
            }
        };
        let push_ip = |out: &mut Vec<u8>| {
            push_col_hdr(out, "ip", "IPv6");
            for (_, ip) in rows {
                out.extend_from_slice(ip);
            }
        };
        if date_first {
            push_d(&mut out);
            push_ip(&mut out);
        } else {
            push_ip(&mut out);
            push_d(&mut out);
        }
        out
    }

    let outbox = Arc::new(InMemoryOutbox::new(16 << 20));
    let mut expected: Vec<(i32, [u8; 16])> = Vec::new();
    for i in 0..6i32 {
        let d = -20_000 + i * 777;
        let mut ip = [0u8; 16];
        ip[0..4].copy_from_slice(&[0x20, 0x01, 0x0d, 0xb8]);
        ip[15] = (i + 1) as u8;
        expected.push((d, ip));
        let pkt = build_packet(&[(d, ip)], i % 2 == 0);
        outbox
            .append(make_new_entry("db.d32t", PayloadFormat::Native, pkt))
            .await
            .unwrap();
    }

    let mock = MockChHttp::start(None).await;
    let telemetry = Telemetry::new();
    let cancel = CancellationToken::new();
    let loop_ = DeliveryLoop::new(
        outbox.clone(),
        ch_http_egress(&mock.url),
        delivery_cfg_no_compression(),
        cancel.clone(),
    )
    .unwrap()
    .with_coalesce(batching_cfg(60))
    .with_telemetry(telemetry.clone());
    let handle = tokio::spawn(loop_.run());
    assert!(wait_pending_zero(&*outbox, Duration::from_secs(5)).await);
    tokio::time::sleep(Duration::from_millis(150)).await;
    cancel.cancel();
    handle.await.unwrap();

    let prom = telemetry.render_prometheus();
    for reason in rouse_codec::native_scan::NativeRejectReason::ALL {
        assert_eq!(
            metric_value(
                &prom,
                "rouse_delivery_native_dropped_total",
                Some(("reason", reason.as_str()))
            ),
            0,
            "Date32/IPv6 не должны отбрасываться ({reason:?})"
        );
    }
    assert_eq!(
        metric_value(&prom, "rouse_delivery_native_accepted_total", None),
        6
    );
    assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);

    let reqs = mock.snapshot();
    assert!(
        !reqs.is_empty() && reqs.len() < 6,
        "пакеты должны склеиться: {} INSERT",
        reqs.len()
    );
    let mut got: Vec<(i32, [u8; 16])> = Vec::new();
    for (sql, body) in &reqs {
        assert!(sql.contains("FORMAT Native"));
        assert!(!sql.split("SETTINGS").next().unwrap_or("").contains('('));
        let scan = scan_native(body).unwrap();
        assert_eq!(scan.blocks.len(), 1);
        let cols = &scan.blocks[0].columns;
        assert_eq!(&body[cols[0].ch_type.clone()], b"Date32");
        assert_eq!(&body[cols[1].ch_type.clone()], b"IPv6");
        let ds: Vec<i32> = body[cols[0].data_range()]
            .as_chunks::<4>()
            .0
            .iter()
            .map(|c| i32::from_le_bytes(*c))
            .collect();
        let ips: Vec<[u8; 16]> = body[cols[1].data_range()].as_chunks::<16>().0.to_vec();
        assert_eq!(cols[1].data_range().end, body.len());
        got.extend(ds.into_iter().zip(ips));
    }
    got.sort_by_key(|r| r.0);
    expected.sort_by_key(|r| r.0);
    assert_eq!(got, expected);
}
