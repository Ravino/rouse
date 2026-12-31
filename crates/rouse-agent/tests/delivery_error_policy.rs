//! Политика ошибок доставки: дробление окна ошибок разбора данных для всех форматов с выбросом
//! доказанного одиночного мусора без DLQ и единый отложенный экспоненциальный ретрай временных/
//! настроечных ошибок (503, 60, 242, Max query size) без занятия слота доставки во время паузы.

#![cfg(feature = "clickhouse")]

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::convert::Infallible;
use std::io::{Read as _, Write as _};
use std::net::{SocketAddr, TcpStream as StdTcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use rouse_agent::ch_http::{ClickHouseHttpConfig, ClickHouseHttpEgress};
use rouse_agent::delivery::{DeliveryConfig, DeliveryLoop};
use rouse_agent::router::{ReplicaClientConfig, Router, RouterConfig, resolve_pinned_route};
use rouse_agent::telemetry::{Telemetry, ValueDropReason};
use rouse_agent::{BatchingConfig, Egress};
use rouse_codec::native_scan::scan_native;
use rouse_core::{
    BatchId, BatchMetadata, BundleHash, Compression, DeliveryAck, Generation, PayloadFormat,
    PoolConfig, ReplicaConfig, RouteSnapshot, RouteTarget, RuntimeSnapshot, SchemaId,
    SchemaSnapshot, ShardPolicy, SnapshotStore, StorageBackend, StreamRoute,
};
use rouse_store::{
    BodyKind, Durability, InMemoryOutbox, NewOutboxEntry, Outbox, OutboxCompletion, ReadLimits,
    TableQuota, WalConfig, WalOutbox,
};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

// ---------------------------------------------------------------------------------------------
// Mock ClickHouse HTTP
// ---------------------------------------------------------------------------------------------

struct MockConfig {
    /// Подстрока имени таблицы в SQL для ошибки UNKNOWN_TABLE (60).
    missing_token: String,
    /// Подстрока таблицы для ответа No such column (код 16 на HTTP 500).
    col16_token: String,
    parse_code: u32,
    parse_status: u16,
    bad_marker: Vec<u8>,
}

impl Default for MockConfig {
    fn default() -> Self {
        Self {
            missing_token: "missing".to_owned(),
            col16_token: String::new(),
            parse_code: 6,
            parse_status: 400,
            bad_marker: b"BAD".to_vec(),
        }
    }
}

#[derive(Clone)]
struct MockReq {
    query: String,
}

#[derive(Default)]
struct MockLog {
    reqs: Vec<MockReq>,
    ok_bodies: Vec<Bytes>,
    missing_times: Vec<Instant>,
}

struct MockShared {
    cfg: MockConfig,
    log: Mutex<MockLog>,
    missing_active: AtomicBool,
    right_503_active: AtomicBool,
    right_503_count: AtomicUsize,
}

struct MockCh {
    url: String,
    shared: Arc<MockShared>,
    cancel: CancellationToken,
}

impl MockCh {
    async fn start(cfg: MockConfig) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let shared = Arc::new(MockShared {
            cfg,
            log: Mutex::new(MockLog::default()),
            missing_active: AtomicBool::new(true),
            right_503_active: AtomicBool::new(true),
            right_503_count: AtomicUsize::new(0),
        });
        let cancel = CancellationToken::new();
        let st = shared.clone();
        let srv_cancel = cancel.clone();
        tokio::spawn(async move {
            loop {
                let accepted = tokio::select! {
                    _ = srv_cancel.cancelled() => break,
                    r = listener.accept() => r,
                };
                let Ok((stream, _)) = accepted else { break };
                let st = st.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |req: Request<hyper::body::Incoming>| {
                        let st = st.clone();
                        async move { Ok::<_, Infallible>(handle_mock(req, &st).await) }
                    });
                    let mut b = http1::Builder::new();
                    b.half_close(true);
                    let _ = b.serve_connection(TokioIo::new(stream), service).await;
                });
            }
        });
        Self {
            url: format!("http://{addr}"),
            shared,
            cancel,
        }
    }

    fn set_missing(&self, active: bool) {
        self.shared.missing_active.store(active, Ordering::SeqCst);
    }

    fn set_right_503(&self, active: bool) {
        self.shared.right_503_active.store(active, Ordering::SeqCst);
    }

    fn missing_times(&self) -> Vec<Instant> {
        self.shared.log.lock().unwrap().missing_times.clone()
    }

    fn insert_count(&self) -> usize {
        self.shared.log.lock().unwrap().reqs.len()
    }

    fn ok_bodies(&self) -> Vec<Bytes> {
        self.shared.log.lock().unwrap().ok_bodies.clone()
    }

    fn queries(&self) -> Vec<String> {
        self.shared
            .log
            .lock()
            .unwrap()
            .reqs
            .iter()
            .map(|r| r.query.clone())
            .collect()
    }
}

impl Drop for MockCh {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

fn resp_with_code(status: u16, code: Option<u32>, body: String) -> Response<Full<Bytes>> {
    let mut b = Response::builder().status(status);
    if let Some(c) = code {
        b = b.header("X-ClickHouse-Exception-Code", c.to_string());
    }
    b.body(Full::new(Bytes::from(body))).unwrap()
}

async fn handle_mock(
    req: Request<hyper::body::Incoming>,
    st: &Arc<MockShared>,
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
    if !query.contains("INSERT INTO") {
        return resp_with_code(200, None, "Ok.".into());
    }

    let is_missing = !st.cfg.missing_token.is_empty()
        && query.contains(&st.cfg.missing_token)
        && st.missing_active.load(Ordering::SeqCst);
    let is_col16 = !st.cfg.col16_token.is_empty() && query.contains(&st.cfg.col16_token);
    let is_right_503 =
        st.right_503_active.load(Ordering::SeqCst) && body.windows(5).any(|w| w == b"right");
    let is_bad = !st.cfg.bad_marker.is_empty()
        && body
            .windows(st.cfg.bad_marker.len())
            .any(|w| w == st.cfg.bad_marker.as_slice());

    let now = Instant::now();
    {
        let mut log = st.log.lock().unwrap();
        log.reqs.push(MockReq {
            query: query.clone(),
        });
        if is_missing {
            log.missing_times.push(now);
        } else if !is_col16 && !is_right_503 && !is_bad {
            log.ok_bodies.push(body);
        }
    }
    if is_right_503 {
        st.right_503_count.fetch_add(1, Ordering::SeqCst);
    }

    // Порядок: UNKNOWN_TABLE -> ошибка парсинга (BAD) -> временный 503 для right-хвоста.
    if is_missing {
        return resp_with_code(
            404,
            Some(60),
            "Code: 60. DB::Exception: Table does not exist".into(),
        );
    }
    if is_col16 {
        // HTTP 500 + X-ClickHouse-Exception-Code: 16: классификация обязана идти по числовому коду.
        return resp_with_code(
            500,
            Some(16),
            "Code: 16. DB::Exception: No such column 'a' in table".into(),
        );
    }
    if is_bad {
        return resp_with_code(
            st.cfg.parse_status,
            Some(st.cfg.parse_code),
            format!(
                "Code: {}. DB::Exception: Cannot parse value in mock INSERT",
                st.cfg.parse_code
            ),
        );
    }
    if is_right_503 {
        return resp_with_code(
            503,
            None,
            "Service Unavailable (injected right outage)".into(),
        );
    }
    resp_with_code(200, None, "Ok.".into())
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
// Форматы кадров и окружение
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

fn rb_frame(id: u64, s: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(16);
    out.extend_from_slice(&id.to_le_bytes());
    put_varint(&mut out, s.len() as u64);
    out.extend_from_slice(s.as_bytes());
    out
}

fn rb_rows(mut buf: &[u8]) -> Vec<(u64, String)> {
    let mut out = Vec::new();
    while !buf.is_empty() {
        assert!(buf.len() >= 9, "обрезанная строка RowBinary в OK теле");
        let mut a = [0u8; 8];
        a.copy_from_slice(&buf[..8]);
        buf = &buf[8..];
        let mut shift = 0;
        let mut len = 0u64;
        loop {
            let b = buf[0];
            buf = &buf[1..];
            len |= u64::from(b & 0x7f) << shift;
            if b & 0x80 == 0 {
                break;
            }
            shift += 7;
        }
        let len = len as usize;
        let s = String::from_utf8(buf[..len].to_vec()).unwrap();
        buf = &buf[len..];
        out.push((u64::from_le_bytes(a), s));
    }
    out
}

/// Один блок `(a UInt64, b String)` для Native-кадра (b всегда String — см. live Native тест).
fn ab_native(a: u64, b: &str) -> Vec<u8> {
    let mut out = Vec::new();
    put_varint(&mut out, 2);
    put_varint(&mut out, 1);
    push_col_hdr(&mut out, "a", "UInt64");
    out.extend_from_slice(&a.to_le_bytes());
    push_col_hdr(&mut out, "b", "String");
    put_varint(&mut out, b.len() as u64);
    out.extend_from_slice(b.as_bytes());
    out
}

fn push_col_hdr(out: &mut Vec<u8>, name: &str, ty: &str) {
    put_varint(out, name.len() as u64);
    out.extend_from_slice(name.as_bytes());
    put_varint(out, ty.len() as u64);
    out.extend_from_slice(ty.as_bytes());
}

fn native_a_ids(buf: &[u8]) -> Vec<u64> {
    let scan = scan_native(buf).expect("OK Native тело обязано быть валидным Native");
    let mut ids = Vec::new();
    for blk in &scan.blocks {
        let col_a = &blk.columns[0];
        let bytes = &buf[col_a.span.range.clone()];
        for chunk in bytes.as_chunks::<8>().0 {
            ids.push(u64::from_le_bytes(*chunk));
        }
    }
    ids
}

fn make_entry(
    stream: &str,
    format: PayloadFormat,
    body_kind: BodyKind,
    payload: Vec<u8>,
    row_count: u64,
    columns: Vec<String>,
) -> NewOutboxEntry {
    NewOutboxEntry {
        metadata: BatchMetadata {
            batch_id: BatchId::new(),
            bundle_hash: BundleHash::ZERO,
            schema_id: SchemaId(0),
            schema_generation: Generation::INITIAL,
            route_generation: Generation::INITIAL,
            stream: stream.to_owned(),
            target: RouteTarget::DefaultPool,
            format,
            compression: Compression::None,
            row_count,
            uncompressed_bytes: payload.len() as u64,
            created_at_unix_ms: 1,
            pinned_route: None,
        },
        payload: Bytes::from(payload),
        durability: Durability::Relaxed,
        table_quota: TableQuota::default(),
        #[cfg(feature = "otel")]
        trace_context: None,
        columns,
        body_kind,
    }
}

fn values_entry(stream: &str, payload: String) -> NewOutboxEntry {
    make_entry(
        stream,
        PayloadFormat::RawBytes,
        BodyKind::ValuesTuples,
        payload.into_bytes(),
        1,
        vec!["a".to_owned(), "b".to_owned()],
    )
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

fn no_coalesce_cfg() -> BatchingConfig {
    BatchingConfig {
        enabled: false,
        ..Default::default()
    }
}

fn delivery_cfg(coalesce_max_wait_ms: u64) -> DeliveryConfig {
    let _ = coalesce_max_wait_ms;
    DeliveryConfig {
        compression: Compression::None,
        max_concurrency: 8,
        read_limits: ReadLimits {
            max_entries: 20_000,
            max_bytes: 64 << 20,
        },
        initial_backoff: Duration::from_millis(20),
        max_backoff: Duration::from_millis(400),
        idle_poll_interval: Duration::from_millis(5),
        shutdown_timeout: Duration::from_secs(5),
        ..Default::default()
    }
}

fn ch_http_egress(url: &str) -> Arc<ClickHouseHttpEgress> {
    let mut cfg = ClickHouseHttpConfig::new(url, "default", "");
    cfg.request_timeout = Duration::from_secs(10);
    Arc::new(ClickHouseHttpEgress::new(cfg).unwrap())
}

async fn open_wal(dir: &std::path::Path) -> WalOutbox {
    let cfg = WalConfig {
        dir: dir.to_path_buf(),
        max_wal_bytes: 128 << 20,
        max_frame_bytes: 16 << 20,
        max_segment_bytes: 64 << 20,
        group_sync_delay: Duration::from_millis(1),
        ..WalConfig::default()
    };
    WalOutbox::open(cfg).await.unwrap()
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
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

fn values_a_ids_in_ok(bodies: &[Bytes]) -> Vec<u64> {
    let mut ids = Vec::new();
    for b in bodies {
        let s = std::str::from_utf8(b).unwrap();
        for seg in s.split('(').skip(1) {
            let first = seg.split(',').next().unwrap_or("").trim();
            if let Ok(v) = first.parse::<u64>() {
                ids.push(v);
            }
        }
    }
    ids
}

fn metric_line_value(prom: &str, name: &str, reason: &str) -> u64 {
    let prefix = format!("{name}{{reason=\"{reason}\"}} ");
    for line in prom.lines() {
        if let Some(rest) = line.strip_prefix(&prefix) {
            return rest.trim().parse::<u64>().unwrap_or(0);
        }
    }
    panic!("метрика не найдена: {name} reason={reason}\n{prom}");
}

// ---------------------------------------------------------------------------------------------
// Тест (а): 3000 values кадров с 2 мусорными -> < 200 INSERT, 0 в DLQ, 0 Pending, нет воскрешения
// ---------------------------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn values_3000_two_bad_window_drops_garbage_under_200_inserts_and_survives_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let wal_dir = dir.path().join("wal");
    let wal = open_wal(&wal_dir).await;

    for i in 0..3000u64 {
        if i == 1234 || i == 2345 {
            wal.append(values_entry("db.events", format!("('not_num','BAD{i}')")))
                .await
                .unwrap();
        } else {
            wal.append(values_entry("db.events", format!("({i},'s{i}')")))
                .await
                .unwrap();
        }
    }

    let mock = MockCh::start(MockConfig::default()).await;
    let telemetry = Telemetry::new();
    let cancel = CancellationToken::new();
    let loop_ = DeliveryLoop::new(
        Arc::new(wal.clone()),
        ch_http_egress(&mock.url),
        delivery_cfg(200),
        cancel.clone(),
    )
    .unwrap()
    .with_coalesce(batching_cfg(200))
    .with_telemetry(telemetry.clone());
    let stats = loop_.stats();
    let handle = tokio::spawn(loop_.run());

    assert!(wait_pending_zero(&wal, Duration::from_secs(20)).await);
    cancel.cancel();
    handle.await.unwrap();

    let cp = wal.checkpoint().await.unwrap();
    assert_eq!(cp.dlq_count, 0, "мусор не должен попадать в DLQ");
    assert_eq!(stats.dlq(), 0);
    assert_eq!(telemetry.delivery_dropped(ValueDropReason::ParseValue), 2);
    assert_eq!(
        metric_line_value(
            &telemetry.render_prometheus(),
            "rouse_delivery_dropped_total",
            "parse_value"
        ),
        2
    );

    let ok_ids = values_a_ids_in_ok(&mock.ok_bodies());
    let expected: BTreeSet<u64> = (0..3000u64).filter(|i| *i != 1234 && *i != 2345).collect();
    assert_eq!(
        ok_ids.len(),
        2998,
        "каждая здоровая строка вставлена ровно один раз (без дублей и потерь)"
    );
    assert_eq!(ok_ids.into_iter().collect::<BTreeSet<_>>(), expected);

    let inserts = mock.insert_count();
    assert!(
        inserts < 200,
        "адаптивное окно должно уложиться в < 200 INSERT, фактически {inserts}"
    );
    eprintln!("FACT values_3000_2bad inserts={inserts}");

    // Переоткрытие WAL: выброшенные кадры помечены Delivered и не воскресают.
    wal.shutdown().await.unwrap();
    drop(wal);
    let wal2 = open_wal(&wal_dir).await;
    let rec = wal2.recover().await.unwrap();
    assert_eq!(rec.replayable_count, 0);
    assert_eq!(wal2.checkpoint().await.unwrap().pending_count, 0);
    let reqs_before = mock.insert_count();
    let cancel2 = CancellationToken::new();
    let loop2 = DeliveryLoop::new(
        Arc::new(wal2.clone()),
        ch_http_egress(&mock.url),
        delivery_cfg(50),
        cancel2.clone(),
    )
    .unwrap()
    .with_coalesce(batching_cfg(50));
    let h2 = tokio::spawn(loop2.run());
    tokio::time::sleep(Duration::from_millis(300)).await;
    cancel2.cancel();
    h2.await.unwrap();
    assert_eq!(
        mock.insert_count(),
        reqs_before,
        "после reopen ничего не пересылается"
    );
    wal2.shutdown().await.unwrap();
}

// ---------------------------------------------------------------------------------------------
// Тест (б): 10 мусорных подряд в начале + 5 в конце, 4000 здоровых между ними (рост окна вверх)
// ---------------------------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn burst_bad_prefix_suffix_window_recovers_growth_without_dlq() {
    let dir = tempfile::tempdir().unwrap();
    let wal = open_wal(&dir.path().join("wal")).await;

    for i in 0..10u32 {
        wal.append(values_entry("db.burst", format!("('bad','BAD_START_{i}')")))
            .await
            .unwrap();
    }
    for i in 0..4000u64 {
        wal.append(values_entry("db.burst", format!("({i},'h{i}')")))
            .await
            .unwrap();
    }
    for i in 0..5u32 {
        wal.append(values_entry("db.burst", format!("('bad','BAD_END_{i}')")))
            .await
            .unwrap();
    }

    let mock = MockCh::start(MockConfig::default()).await;
    let telemetry = Telemetry::new();
    let cancel = CancellationToken::new();
    let loop_ = DeliveryLoop::new(
        Arc::new(wal.clone()),
        ch_http_egress(&mock.url),
        delivery_cfg(200),
        cancel.clone(),
    )
    .unwrap()
    .with_coalesce(batching_cfg(200))
    .with_telemetry(telemetry.clone());
    let handle = tokio::spawn(loop_.run());

    assert!(wait_pending_zero(&wal, Duration::from_secs(20)).await);
    cancel.cancel();
    handle.await.unwrap();

    let ok_ids = values_a_ids_in_ok(&mock.ok_bodies());
    assert_eq!(
        ok_ids.len(),
        4000,
        "все 4000 здоровых строк вставлены без дублей"
    );
    assert_eq!(ok_ids.into_iter().collect::<BTreeSet<_>>().len(), 4000);
    assert_eq!(
        telemetry.delivery_dropped(ValueDropReason::ParseValue),
        15,
        "15 мусорных кадров выброшены ровно по одному разу"
    );
    let cp = wal.checkpoint().await.unwrap();
    assert_eq!(cp.dlq_count, 0);
    assert_eq!(cp.pending_count, 0);
    let inserts = mock.insert_count();
    assert!(
        inserts < 500,
        "общее число INSERT сильно меньше числа кадров: {inserts}"
    );
    eprintln!("FACT burst_4015_bad15 inserts={inserts}");
    wal.shutdown().await.unwrap();
}

// ---------------------------------------------------------------------------------------------
// Тест (в): общий SplitLayout резак на RowBinary (code 32 HTTP 500), JSONEachRow (27) и Native (6)
// ---------------------------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn window_splitting_works_across_rowbinary_json_and_native() {
    // 1) RowBinary с code 32 на HTTP 500 -> reason="truncated_binary".
    {
        let dir = tempfile::tempdir().unwrap();
        let wal = open_wal(&dir.path().join("wal")).await;
        let mut expected = BTreeSet::new();
        for i in 0..400u64 {
            let bad = matches!(i, 7 | 111 | 389);
            if bad {
                wal.append(make_entry(
                    "db.rb",
                    PayloadFormat::RowBinary,
                    BodyKind::Standard,
                    rb_frame(i, "BADBAD"),
                    1,
                    vec![],
                ))
                .await
                .unwrap();
            } else {
                expected.insert(i);
                wal.append(make_entry(
                    "db.rb",
                    PayloadFormat::RowBinary,
                    BodyKind::Standard,
                    rb_frame(i, &format!("s{i}")),
                    1,
                    vec![],
                ))
                .await
                .unwrap();
            }
        }
        let mock = MockCh::start(MockConfig {
            parse_code: 32,
            parse_status: 500,
            ..Default::default()
        })
        .await;
        let telemetry = Telemetry::new();
        let cancel = CancellationToken::new();
        let loop_ = DeliveryLoop::new(
            Arc::new(wal.clone()),
            ch_http_egress(&mock.url),
            delivery_cfg(120),
            cancel.clone(),
        )
        .unwrap()
        .with_coalesce(batching_cfg(120))
        .with_telemetry(telemetry.clone());
        let handle = tokio::spawn(loop_.run());
        assert!(wait_pending_zero(&wal, Duration::from_secs(15)).await);
        cancel.cancel();
        handle.await.unwrap();

        let mut got = Vec::new();
        for b in mock.ok_bodies() {
            for (a, s) in rb_rows(&b) {
                assert_ne!(s, "BADBAD");
                got.push(a);
            }
        }
        assert_eq!(got.len(), 397);
        assert_eq!(got.into_iter().collect::<BTreeSet<_>>(), expected);
        assert_eq!(
            telemetry.delivery_dropped(ValueDropReason::TruncatedBinary),
            3
        );
        assert_eq!(telemetry.delivery_dropped(ValueDropReason::ParseValue), 0);
        assert_eq!(wal.checkpoint().await.unwrap().dlq_count, 0);
        assert!(
            mock.queries()
                .iter()
                .all(|q| q.contains("min_insert_block_size_rows = 1000000000")),
            "на корне и подкусках RowBinary выставлен пин одного блока"
        );
        wal.shutdown().await.unwrap();
    }

    // 2) JSONEachRow с code 27 -> reason="parse_json".
    {
        let dir = tempfile::tempdir().unwrap();
        let wal = open_wal(&dir.path().join("wal")).await;
        let mut expected = BTreeSet::new();
        for i in 0..200u64 {
            if i == 30 || i == 170 {
                wal.append(make_entry(
                    "db.json",
                    PayloadFormat::JsonEachRow,
                    BodyKind::Standard,
                    format!("{{\"a\":\"BAD{i}\",\"b\":\"x\"}}").into_bytes(),
                    1,
                    vec![],
                ))
                .await
                .unwrap();
            } else {
                expected.insert(i);
                wal.append(make_entry(
                    "db.json",
                    PayloadFormat::JsonEachRow,
                    BodyKind::Standard,
                    format!("{{\"a\":{i},\"b\":\"ok\"}}").into_bytes(),
                    1,
                    vec![],
                ))
                .await
                .unwrap();
            }
        }
        let mock = MockCh::start(MockConfig {
            parse_code: 27,
            parse_status: 400,
            ..Default::default()
        })
        .await;
        let telemetry = Telemetry::new();
        let cancel = CancellationToken::new();
        let loop_ = DeliveryLoop::new(
            Arc::new(wal.clone()),
            ch_http_egress(&mock.url),
            delivery_cfg(120),
            cancel.clone(),
        )
        .unwrap()
        .with_coalesce(batching_cfg(120))
        .with_telemetry(telemetry.clone());
        let handle = tokio::spawn(loop_.run());
        assert!(wait_pending_zero(&wal, Duration::from_secs(15)).await);
        cancel.cancel();
        handle.await.unwrap();

        let mut got = BTreeSet::new();
        let mut cnt = 0usize;
        for b in mock.ok_bodies() {
            for line in std::str::from_utf8(&b)
                .unwrap()
                .lines()
                .filter(|l| !l.trim().is_empty())
            {
                let v: serde_json::Value = serde_json::from_str(line).unwrap();
                let a = v["a"].as_u64().expect("a должен быть числом UInt64");
                cnt += 1;
                got.insert(a);
            }
        }
        assert_eq!(cnt, 198);
        assert_eq!(got, expected);
        assert_eq!(telemetry.delivery_dropped(ValueDropReason::ParseJson), 2);
        assert_eq!(wal.checkpoint().await.unwrap().dlq_count, 0);
        wal.shutdown().await.unwrap();
    }

    // 3) Native с code 6 на содержимое колонки String "BAD..." -> reason="parse_value".
    {
        let dir = tempfile::tempdir().unwrap();
        let wal = open_wal(&dir.path().join("wal")).await;
        let mut expected = BTreeSet::new();
        for i in 0..200u64 {
            let bad = i == 5 || i == 190;
            if bad {
                wal.append(make_entry(
                    "db.nat",
                    PayloadFormat::Native,
                    BodyKind::Standard,
                    ab_native(i, "BADROW"),
                    1,
                    vec![],
                ))
                .await
                .unwrap();
            } else {
                expected.insert(i);
                wal.append(make_entry(
                    "db.nat",
                    PayloadFormat::Native,
                    BodyKind::Standard,
                    ab_native(i, &format!("s{i}")),
                    1,
                    vec![],
                ))
                .await
                .unwrap();
            }
        }
        let mock = MockCh::start(MockConfig {
            parse_code: 6,
            parse_status: 400,
            bad_marker: b"BADROW".to_vec(),
            ..Default::default()
        })
        .await;
        let telemetry = Telemetry::new();
        let cancel = CancellationToken::new();
        let loop_ = DeliveryLoop::new(
            Arc::new(wal.clone()),
            ch_http_egress(&mock.url),
            delivery_cfg(120),
            cancel.clone(),
        )
        .unwrap()
        .with_coalesce(batching_cfg(120))
        .with_telemetry(telemetry.clone());
        let handle = tokio::spawn(loop_.run());
        assert!(wait_pending_zero(&wal, Duration::from_secs(15)).await);
        cancel.cancel();
        handle.await.unwrap();

        let mut got: Vec<u64> = Vec::new();
        for b in mock.ok_bodies() {
            assert!(
                scan_native(&b).is_ok(),
                "каждый подкусок Native обязан быть валидным блоком"
            );
            got.extend(native_a_ids(&b));
        }
        assert_eq!(got.len(), 198);
        assert_eq!(got.into_iter().collect::<BTreeSet<_>>(), expected);
        assert_eq!(telemetry.delivery_dropped(ValueDropReason::ParseValue), 2);
        assert_eq!(wal.checkpoint().await.unwrap().dlq_count, 0);
        wal.shutdown().await.unwrap();
    }
}

// ---------------------------------------------------------------------------------------------
// Тест (г): левая половина вставлена, правая получает 503 -> левая НЕ повторяется, хвост доезжает
// ---------------------------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn window_left_delivered_right_503_defers_without_redelivering_left() {
    let dir = tempfile::tempdir().unwrap();
    let wal = open_wal(&dir.path().join("wal")).await;
    // Индексы 0..200; один BAD в правой половине (индекс 150) -> корень падает с code 6.
    for i in 0..200u64 {
        if i == 150 {
            wal.append(values_entry("db.half", "('not_num','BAD150')".to_owned()))
                .await
                .unwrap();
        } else {
            let tag = if i < 100 {
                format!("left{i:03}")
            } else {
                format!("right{i:03}")
            };
            wal.append(values_entry("db.half", format!("({i},'{tag}')")))
                .await
                .unwrap();
        }
    }

    let mock = MockCh::start(MockConfig {
        bad_marker: b"BAD150".to_vec(),
        ..Default::default()
    })
    .await;
    let telemetry = Telemetry::new();
    let cancel = CancellationToken::new();
    let mut dcfg = delivery_cfg(120);
    dcfg.max_concurrency = 4;
    let loop_ = DeliveryLoop::new(
        Arc::new(wal.clone()),
        ch_http_egress(&mock.url),
        dcfg,
        cancel.clone(),
    )
    .unwrap()
    .with_coalesce(batching_cfg(120))
    .with_telemetry(telemetry.clone());
    let handle = tokio::spawn(loop_.run());

    // Ждём, пока правая половина хотя бы 3 раза получит 503 (несколько циклов reread без сна в слоте).
    let mut right_503_seen = 0usize;
    for _ in 0..200 {
        right_503_seen = mock.shared.right_503_count.load(Ordering::SeqCst);
        if right_503_seen >= 3 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        right_503_seen >= 3,
        "правая половина должна несколько раз повториться через отложенный reread, видно {right_503_seen}"
    );
    // Пока right_503_active=true: левая половина уже доставлена и ни разу не переотправлена.
    {
        let bodies = mock.ok_bodies();
        let left_count = values_a_ids_in_ok(&bodies)
            .into_iter()
            .filter(|id| *id < 100)
            .count();
        assert_eq!(
            left_count, 100,
            "все 100 левых строк в OK INSERT ровно 1 раз до снятия 503"
        );
        assert_eq!(
            values_a_ids_in_ok(&bodies)
                .into_iter()
                .filter(|id| *id >= 100)
                .count(),
            0,
            "правая половина ещё ни разу не вставлена (503 до INSERT)"
        );
    }

    // Снимаем 503 — правый хвост доезжает (BAD150 изолируется окном и выбрасывается).
    mock.set_right_503(false);
    assert!(wait_pending_zero(&wal, Duration::from_secs(20)).await);
    cancel.cancel();
    handle.await.unwrap();

    let mut healthy_ids = Vec::new();
    for b in mock.ok_bodies() {
        healthy_ids.extend(values_a_ids_in_ok(&[b]));
    }
    let expected: BTreeSet<u64> = (0..200).filter(|i| *i != 150).collect();
    assert_eq!(
        healthy_ids.len(),
        expected.len(),
        "левая половина не переотправилась, здоровые без дублей"
    );
    assert_eq!(healthy_ids.into_iter().collect::<BTreeSet<_>>(), expected);
    assert_eq!(telemetry.delivery_dropped(ValueDropReason::ParseValue), 1);
    assert_eq!(wal.checkpoint().await.unwrap().dlq_count, 0);
    wal.shutdown().await.unwrap();
}

// ---------------------------------------------------------------------------------------------
// Тест 3: UNKNOWN_TABLE (60) не блокирует очередь/слоты, пауза не busy-loop, пересоздание таблицы
// ---------------------------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unknown_table_60_does_not_block_ok_batches_and_recovers_after_recreate() {
    let dir = tempfile::tempdir().unwrap();
    let wal = open_wal(&dir.path().join("wal")).await;

    let mock_a = MockCh::start(MockConfig {
        missing_token: "missing".to_owned(),
        ..Default::default()
    })
    .await;
    mock_a.set_missing(true);
    // Decoy endpoint: активный конфиг пула указывает на него, но кадры имеют pinned_route на mock_a.
    let mock_b = MockCh::start(MockConfig::default()).await;
    mock_b.set_missing(false);

    let mk_route = |endpoint: &str| {
        let mut pools = BTreeMap::new();
        pools.insert(
            "default".to_owned(),
            PoolConfig {
                replicas: vec![ReplicaConfig {
                    endpoint: endpoint.to_owned(),
                    weight: 1,
                }],
                compression: Compression::None,
                max_in_flight: 4,
            },
        );
        StreamRoute {
            storage: StorageBackend::Disk,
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
        }
    };
    // Admission-маршруты: ОБА потока (в т.ч. db.missing) ЕСТЬ в routes.streams.
    let mut admission_streams = BTreeMap::new();
    admission_streams.insert("db.missing".to_owned(), mk_route(&mock_a.url));
    admission_streams.insert("db.ok".to_owned(), mk_route(&mock_a.url));
    let admission_snap = RuntimeSnapshot {
        generation: Generation(1),
        bundle_hash: BundleHash::ZERO,
        routes: RouteSnapshot {
            generation: Generation(1),
            streams: admission_streams,
        },
        schemas: SchemaSnapshot {
            generation: Generation(1),
            schemas: BTreeMap::new(),
        },
        transforms: Vec::new(),
        created_at_unix_ms: 1_800_000_000_000,
    };
    let admission_snap = RuntimeSnapshot {
        bundle_hash: admission_snap.compute_bundle_hash().unwrap(),
        ..admission_snap
    };

    for i in 1000u64..1008 {
        let mut e = values_entry("db.missing", format!("({i},'m{i}')"));
        e.metadata.route_generation = Generation(1);
        e.metadata.bundle_hash = admission_snap.bundle_hash;
        e.metadata.pinned_route =
            Some(resolve_pinned_route(&admission_snap.routes, &e.metadata, &e.payload).unwrap());
        wal.append(e).await.unwrap();
    }
    for i in 0..20u64 {
        let mut e = values_entry("db.ok", format!("({i},'ok{i}')"));
        e.metadata.route_generation = Generation(1);
        e.metadata.bundle_hash = admission_snap.bundle_hash;
        e.metadata.pinned_route =
            Some(resolve_pinned_route(&admission_snap.routes, &e.metadata, &e.payload).unwrap());
        wal.append(e).await.unwrap();
    }

    // Активный снапшот в store указывает на decoy mock_b — проверяем, что retry 60 идёт по pinned_route.
    let mut active_streams = BTreeMap::new();
    active_streams.insert("db.missing".to_owned(), mk_route(&mock_b.url));
    active_streams.insert("db.ok".to_owned(), mk_route(&mock_b.url));
    let mut active_snap = RuntimeSnapshot {
        generation: Generation(2),
        bundle_hash: BundleHash::ZERO,
        routes: RouteSnapshot {
            generation: Generation(2),
            streams: active_streams,
        },
        schemas: SchemaSnapshot {
            generation: Generation(1),
            schemas: BTreeMap::new(),
        },
        transforms: Vec::new(),
        created_at_unix_ms: 1_800_000_001_000,
    };
    active_snap.bundle_hash = active_snap.compute_bundle_hash().unwrap();
    let store = Arc::new(SnapshotStore::default());
    store.activate(None, active_snap).unwrap();
    let router = Arc::new(Router::new(
        store,
        RouterConfig {
            replica_client: ReplicaClientConfig::DirectHttp(ClickHouseHttpConfig::new(
                &mock_a.url,
                "default",
                "",
            )),
            ..Default::default()
        },
    ));

    let telemetry = Telemetry::new();
    let cancel = CancellationToken::new();
    let mut dcfg = delivery_cfg(40);
    dcfg.max_concurrency = 4;
    dcfg.initial_backoff = Duration::from_millis(30);
    dcfg.max_backoff = Duration::from_millis(500);
    // Флаг drop_missing_table=false: код 60 повторяется отложенно и доезжает после пересоздания таблицы.
    dcfg.drop_missing_table = false;
    let mut bc60 = batching_cfg(40);
    bc60.drop_missing_table = false;
    let loop_ = DeliveryLoop::new_with_router(Arc::new(wal.clone()), router, dcfg, cancel.clone())
        .unwrap()
        .with_coalesce(bc60)
        .with_telemetry(telemetry.clone());
    let handle = tokio::spawn(loop_.run());

    // БЕЗ снятия missing=true все 20 батчей db.ok должны доставиться на закреплённый mock_a.
    let deadline = Instant::now() + Duration::from_secs(6);
    loop {
        let cnt = values_a_ids_in_ok(&mock_a.ok_bodies()).len();
        if cnt == 20 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "батчи db.ok заблокированы зависшими db.missing: доставлено {cnt}/20"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(
        mock_b.insert_count(),
        0,
        "ретрай/доставка не перескакивают на endpoint активного конфига вне pinned_route"
    );
    assert_eq!(wal.checkpoint().await.unwrap().dlq_count, 0);
    assert_eq!(telemetry.delivery_dropped(ValueDropReason::UnknownTable), 0);
    assert_eq!(telemetry.delivery_dropped(ValueDropReason::ParseValue), 0);

    // Даём отложенным повторам missing отработать ещё несколько раундов (паузы растут).
    tokio::time::sleep(Duration::from_millis(450)).await;
    let mt = mock_a.missing_times();
    assert!(
        mt.len() >= 3,
        "missing должен повторяться отложенно: {} попыток",
        mt.len()
    );
    assert!(
        mt.len() < 80,
        "missing не должен крутиться в busy-loop: {} попыток",
        mt.len()
    );
    let last_gap = mt[mt.len() - 1].duration_since(mt[mt.len() - 2]);
    assert!(
        last_gap >= Duration::from_millis(15),
        "интервал между отложенными повторами missing не мал: {last_gap:?}"
    );

    // «Пересоздаём таблицу» — зависшие батчи сами доезжают без рестарта цикла на закреплённый пул.
    mock_a.set_missing(false);
    assert!(wait_pending_zero(&wal, Duration::from_secs(10)).await);
    cancel.cancel();
    handle.await.unwrap();

    let mut all_ok_ids = values_a_ids_in_ok(&mock_a.ok_bodies());
    all_ok_ids.sort_unstable();
    let expected: Vec<u64> = (0..20).chain(1000..1008).collect();
    assert_eq!(
        all_ok_ids, expected,
        "все строки db.ok и пересозданной db.missing доставлены без дублей на закреплённый пул"
    );
    assert_eq!(mock_b.insert_count(), 0);
    assert_eq!(wal.checkpoint().await.unwrap().dlq_count, 0);
    assert_eq!(wal.checkpoint().await.unwrap().pending_count, 0);
    wal.shutdown().await.unwrap();
}

// ---------------------------------------------------------------------------------------------
// Тест 4: InMemoryOutbox + completion_listener (offsets) и стабильный dedup_token на ретраях
// ---------------------------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn memory_outbox_dropped_offsets_resolved_via_completion_listener() {
    for coalesce in [false, true] {
        let outbox = Arc::new(InMemoryOutbox::new(16 << 20));
        type Track = (HashMap<BatchId, Vec<i64>>, BTreeSet<i64>, BTreeSet<BatchId>);
        let track: Arc<Mutex<Track>> = Arc::new(Mutex::new((
            HashMap::new(),
            BTreeSet::new(),
            BTreeSet::new(),
        )));
        let cb_track = track.clone();
        outbox.set_completion_listener(Some(Arc::new(move |id, completion| {
            if completion == OutboxCompletion::Delivered {
                let mut g = cb_track.lock().unwrap();
                if let Some(offsets) = g.0.remove(&id) {
                    g.1.extend(offsets);
                }
                g.2.insert(id);
            }
        })));

        for i in 0..60i64 {
            let e = if i == 7 || i == 42 {
                values_entry("db.mem", format!("('not_num','BAD_{i}')"))
            } else {
                values_entry("db.mem", format!("({i},'ok{i}')"))
            };
            let id = e.metadata.batch_id;
            outbox.append(e).await.unwrap();
            track.lock().unwrap().0.insert(id, vec![i * 2, i * 2 + 1]);
        }
        // Один кадр на недоступную таблицу остаётся Pending (его offsets НЕ коммитятся).
        let missing_entry = values_entry("db.missing", "(999,'m')".to_owned());
        let missing_id = missing_entry.metadata.batch_id;
        outbox.append(missing_entry).await.unwrap();
        track.lock().unwrap().0.insert(missing_id, vec![1000, 1001]);

        let mock = MockCh::start(MockConfig {
            missing_token: "missing".to_owned(),
            ..Default::default()
        })
        .await;
        mock.set_missing(true);
        let telemetry = Telemetry::new();
        let cancel = CancellationToken::new();
        // drop_missing_table=false, чтобы кадр missing(60) оставался Pending со своими offsets.
        let mut dcfg_mem = delivery_cfg(60);
        dcfg_mem.drop_missing_table = false;
        let mut bc_mem = batching_cfg(60);
        bc_mem.drop_missing_table = false;
        let mut nbc_mem = no_coalesce_cfg();
        nbc_mem.drop_missing_table = false;
        let loop_ = DeliveryLoop::new(
            outbox.clone(),
            ch_http_egress(&mock.url),
            dcfg_mem,
            cancel.clone(),
        )
        .unwrap()
        .with_coalesce(if coalesce { bc_mem } else { nbc_mem })
        .with_telemetry(telemetry.clone());
        let handle = tokio::spawn(loop_.run());

        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let done_ids = track.lock().unwrap().2.len();
            if done_ids >= 60 {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "coalesce={coalesce}: ожидание завершения 60 кадров: {done_ids}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        assert_eq!(
            telemetry.delivery_dropped(ValueDropReason::ParseValue),
            2,
            "coalesce={coalesce}: ровно 2 мусорных кадра учтены метрикой (без дублей счётчика)"
        );
        {
            let g = track.lock().unwrap();
            // mark_delivered_many для выброшенных вызывает listener Delivered — offsets сняты и разрешены.
            assert_eq!(
                g.1.len(),
                120,
                "offsets 58 доставленных + 2 терминально снятых разрешены"
            );
            assert!(
                g.0.contains_key(&missing_id),
                "Pending missing offsets ещё висят"
            );
            assert!(!g.2.contains(&missing_id));
        }
        assert_eq!(outbox.checkpoint().await.unwrap().dlq_count, 0);

        mock.set_missing(false);
        assert!(wait_pending_zero(&*outbox, Duration::from_secs(10)).await);
        cancel.cancel();
        handle.await.unwrap();
        assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deferred_retry_keeps_original_dedup_token_across_rereads() {
    let outbox = Arc::new(InMemoryOutbox::new(4 << 20));
    let e = values_entry("db.token", "(1,'a')".to_owned());
    let expected_token = e.metadata.batch_id.dedup_token();
    outbox.append(e).await.unwrap();

    struct FlakyEgress {
        calls: AtomicUsize,
        tokens: Mutex<Vec<String>>,
    }
    impl Egress for FlakyEgress {
        async fn send(
            &self,
            batch: rouse_agent::EgressBatch,
        ) -> Result<DeliveryAck, rouse_agent::EgressError> {
            self.tokens.lock().unwrap().push(batch.dedup_token.clone());
            let n = self.calls.fetch_add(1, Ordering::SeqCst);
            if n < 4 {
                Err(rouse_agent::EgressError::Transient("503".into()))
            } else {
                Ok(DeliveryAck::delivered(batch.metadata.batch_id, 1))
            }
        }
    }
    let flaky = Arc::new(FlakyEgress {
        calls: AtomicUsize::new(0),
        tokens: Mutex::new(Vec::new()),
    });
    let cancel = CancellationToken::new();
    let loop_ = DeliveryLoop::new(
        outbox.clone(),
        flaky.clone(),
        delivery_cfg(10),
        cancel.clone(),
    )
    .unwrap()
    .with_coalesce(no_coalesce_cfg());
    let handle = tokio::spawn(loop_.run());
    assert!(wait_pending_zero(&*outbox, Duration::from_secs(5)).await);
    cancel.cancel();
    handle.await.unwrap();
    assert_eq!(
        *flaky.tokens.lock().unwrap(),
        vec![expected_token; 5],
        "при отложенных повторах через Outbox dedup_token исходного кадра стабилен"
    );
}

// ---------------------------------------------------------------------------------------------
// Тест 5: живой ClickHouse opt-in (auto-skip за 300 мс, временная БД удаляется гарантированно)
// ---------------------------------------------------------------------------------------------

struct LiveDbGuard {
    addr: SocketAddr,
    db: String,
}

impl Drop for LiveDbGuard {
    fn drop(&mut self) {
        let _ = ch_http_sync(
            self.addr,
            &format!("DROP DATABASE IF EXISTS {} SYNC", self.db),
            b"",
        );
    }
}

fn ch_http_sync(addr: SocketAddr, sql: &str, body: &[u8]) -> (u16, String, String) {
    let mut stream = match StdTcpStream::connect_timeout(&addr, Duration::from_millis(300)) {
        Ok(s) => s,
        Err(_) => return (0, String::new(), String::new()),
    };
    let _ = stream.set_read_timeout(Some(Duration::from_secs(30)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(30)));
    let sql_bytes = sql.as_bytes();
    let mut payload = Vec::with_capacity(sql_bytes.len() + 1 + body.len());
    payload.extend_from_slice(sql_bytes);
    if !body.is_empty() {
        payload.push(b'\n');
        payload.extend_from_slice(body);
    }
    let req = format!(
        "POST / HTTP/1.1\r\nHost: {addr}\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        payload.len()
    );
    if stream.write_all(req.as_bytes()).is_err() || stream.write_all(&payload).is_err() {
        return (0, String::new(), String::new());
    }
    let mut raw = Vec::new();
    if stream.read_to_end(&mut raw).is_err() {
        return (0, String::new(), String::new());
    }
    let text = String::from_utf8_lossy(&raw).into_owned();
    let (head, body_part) = text.split_once("\r\n\r\n").unwrap_or(("", ""));
    // Для HTTP/1.1 chunked тело может содержать размер чанка — CH с Connection: close шлёт либо
    // content-length, либо chunked. Разберём простейшим способом: ищем числовые поля TSV.
    let status = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|c| c.parse::<u16>().ok())
        .unwrap_or(0);
    let exc_code = head
        .lines()
        .find_map(|l| {
            let (k, v) = l.split_once(':')?;
            if k.eq_ignore_ascii_case("x-clickhouse-exception-code") {
                Some(v.trim().to_owned())
            } else {
                None
            }
        })
        .unwrap_or_default();
    let body_clean = dechunk_if_needed(head, body_part);
    (status, exc_code, body_clean)
}

fn dechunk_if_needed(head: &str, body: &str) -> String {
    if !head
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked")
    {
        return body.to_owned();
    }
    let mut rest = body;
    let mut out = String::new();
    while let Some((size_hex, after)) = rest.split_once("\r\n") {
        let size_str = size_hex.split(';').next().unwrap_or("0").trim();
        let Ok(n) = usize::from_str_radix(size_str, 16) else {
            break;
        };
        if n == 0 || after.len() < n {
            break;
        }
        out.push_str(&after[..n]);
        rest = after.get(n + 2..).unwrap_or("");
    }
    if out.is_empty() { body.to_owned() } else { out }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_clickhouse_value_window_no_duplicates_values_and_native() {
    let live_url =
        std::env::var("ROUSE_LIVE_CH_URL").unwrap_or_else(|_| "http://127.0.0.1:8123".to_owned());
    let addr: SocketAddr = "127.0.0.1:8123".parse().unwrap();
    let (ping_status, _, _) = ch_http_sync(addr, "SELECT 1", b"");
    if ping_status != 200 {
        eprintln!("SKIP: живой ClickHouse 127.0.0.1:8123 недоступен");
        return;
    }

    let db = format!("rouse_errpol_it_{}", std::process::id());
    let guard = LiveDbGuard {
        addr,
        db: db.clone(),
    };
    let (st, _, body) = ch_http_sync(
        addr,
        &format!("DROP DATABASE IF EXISTS {} SYNC", guard.db),
        b"",
    );
    assert_eq!(st, 200, "pre-drop db: {body}");
    let (st, _, body) = ch_http_sync(addr, &format!("CREATE DATABASE {}", guard.db), b"");
    assert_eq!(st, 200, "create db: {body}");

    // (1) Values на живом CH: 4000 здоровых (0..4000 кроме 5 битых) + 5 битых 'not_num' -> код 6.
    let (st, _, body) = ch_http_sync(
        addr,
        &format!(
            "CREATE TABLE {}.t_vals (a UInt64, b String) ENGINE=MergeTree ORDER BY tuple()",
            guard.db
        ),
        b"",
    );
    assert_eq!(st, 200, "create t_vals: {body}");

    // (2) Native: таблица (a UInt64, b UInt64), Native-кадры имеют колонку b String:
    // здоровые значения — числа в строке, битые 'not_num' — CH парсит String->UInt64 (code 6).
    let (st, _, body) = ch_http_sync(
        addr,
        &format!(
            "CREATE TABLE {}.t_nat (a UInt64, b UInt64) ENGINE=MergeTree ORDER BY tuple()",
            guard.db
        ),
        b"",
    );
    assert_eq!(st, 200, "create t_nat: {body}");

    for (table, is_native) in [("t_vals", false), ("t_nat", true)] {
        let dir = tempfile::tempdir().unwrap();
        let wal = open_wal(&dir.path().join("wal")).await;
        let bad_ids: HashSet<u64> = [111u64, 777, 1901, 2600, 3333].into_iter().collect();
        let bad_nat: HashSet<u64> = [11u64, 512, 1400, 2222, 2990].into_iter().collect();
        let n_total = if is_native { 3000u64 } else { 4000u64 };
        let stream_name = format!("{}.{}", guard.db, table);
        for i in 0..n_total {
            if !is_native {
                if bad_ids.contains(&i) {
                    wal.append(values_entry(&stream_name, format!("('not_num','BAD{i}')")))
                        .await
                        .unwrap();
                } else {
                    wal.append(values_entry(&stream_name, format!("({i},'s{i}')")))
                        .await
                        .unwrap();
                }
            } else if bad_nat.contains(&i) {
                wal.append(make_entry(
                    &stream_name,
                    PayloadFormat::Native,
                    BodyKind::Standard,
                    ab_native(i, "not_num"),
                    1,
                    vec![],
                ))
                .await
                .unwrap();
            } else {
                wal.append(make_entry(
                    &stream_name,
                    PayloadFormat::Native,
                    BodyKind::Standard,
                    ab_native(i, &i.to_string()),
                    1,
                    vec![],
                ))
                .await
                .unwrap();
            }
        }

        let telemetry = Telemetry::new();
        let cancel = CancellationToken::new();
        let mut dcfg = delivery_cfg(250);
        dcfg.max_concurrency = 4;
        let loop_ = DeliveryLoop::new(
            Arc::new(wal.clone()),
            ch_http_egress(&live_url),
            dcfg,
            cancel.clone(),
        )
        .unwrap()
        .with_coalesce(batching_cfg(250))
        .with_telemetry(telemetry.clone());
        let handle = tokio::spawn(loop_.run());
        assert!(
            wait_pending_zero(&wal, Duration::from_secs(40)).await,
            "live {table} pending не обнулился"
        );
        cancel.cancel();
        handle.await.unwrap();

        let cp = wal.checkpoint().await.unwrap();
        assert_eq!(cp.dlq_count, 0, "live {table} dlq");
        assert_eq!(
            telemetry.delivery_dropped(ValueDropReason::ParseValue),
            5,
            "live {table} выброшено ровно 5 мусорных кадров"
        );

        let (st, _, out) = ch_http_sync(
            addr,
            &format!(
                "SELECT count(), uniqExact(a), sum(a) FROM {}.{} FORMAT TSV",
                guard.db, table
            ),
            b"",
        );
        assert_eq!(st, 200, "select {table}: {out}");
        let parts: Vec<&str> = out.split_whitespace().collect();
        assert_eq!(parts.len(), 3, "unexpected select output: {out}");
        let (cnt, uniq, sum): (u64, u64, u128) = (
            parts[0].parse().unwrap(),
            parts[1].parse().unwrap(),
            parts[2].parse().unwrap(),
        );
        assert_eq!(cnt, n_total - 5, "{table} count без дублей/потерь");
        assert_eq!(uniq, n_total - 5, "{table} uniqExact");
        let expected_sum: u64 = (0..n_total)
            .filter(|i| {
                if is_native {
                    !bad_nat.contains(i)
                } else {
                    !bad_ids.contains(i)
                }
            })
            .sum();
        assert_eq!(sum, u128::from(expected_sum), "{table} sum значений");
        eprintln!(
            "FACT live {table}: rows={cnt} uniq={uniq} sum={sum} dropped=5 dlq={} pending={}",
            cp.dlq_count, cp.pending_count
        );
        wal.shutdown().await.unwrap();
    }

    let (st, _, body) = ch_http_sync(addr, &format!("DROP DATABASE {} SYNC", guard.db), b"");
    assert_eq!(st, 200, "drop db: {body}");
}

// ---------------------------------------------------------------------------------------------
// Флаги drop_missing_table / drop_missing_column (дефолт true = выброс в «/dev/null»)
// ---------------------------------------------------------------------------------------------

fn dedup_token_from_query(q: &str) -> String {
    let marker = "insert_deduplication_token = '";
    let start = q.find(marker).map_or(0, |i| i + marker.len());
    let rest = &q[start..];
    let end = rest.find('\'').unwrap_or(rest.len());
    rest[..end].to_owned()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn default_flags_drop_code60_and_code16_whole_groups_on_wal_no_dlq_no_retry_no_resurrect() {
    let dir = tempfile::tempdir().unwrap();
    let wal_dir = dir.path().join("wal");
    let wal = open_wal(&wal_dir).await;

    // Mock: таблица missing_table -> HTTP 404 code 60; таблица missing_col -> HTTP 500 code 16.
    let mock = MockCh::start(MockConfig {
        missing_token: "missing_table".to_owned(),
        col16_token: "missing_col".to_owned(),
        ..Default::default()
    })
    .await;
    mock.set_missing(true);

    // Оба потока ЕСТЬ в routes.streams (маршрут в конфиге есть), pinned_route ведёт к mock CH.
    let mut pools = BTreeMap::new();
    pools.insert(
        "default".to_owned(),
        PoolConfig {
            replicas: vec![ReplicaConfig {
                endpoint: mock.url.clone(),
                weight: 1,
            }],
            compression: Compression::None,
            max_in_flight: 4,
        },
    );
    let mk_route = || StreamRoute {
        storage: StorageBackend::Disk,
        push_schema: None,
        default_pool: "default".to_owned(),
        policy: ShardPolicy::Explicit,
        shards: BTreeMap::new(),
        pools: pools.clone(),
        max_outbox_bytes: None,
        max_pending_batches: None,
        schema_validation: false,
        batching: None,
        durability: None,
    };
    let mut streams = BTreeMap::new();
    streams.insert("db.missing_table".to_owned(), mk_route());
    streams.insert("db.missing_col".to_owned(), mk_route());
    let routes = RouteSnapshot {
        generation: Generation(1),
        streams,
    };

    // 12 пакетов на missing_table и 9 на missing_col — смешаны в потоке Outbox.
    for i in 0..12u64 {
        let mut e = values_entry("db.missing_table", format!("({i},'mt{i}')"));
        e.metadata.pinned_route =
            Some(resolve_pinned_route(&routes, &e.metadata, &e.payload).unwrap());
        wal.append(e).await.unwrap();
        if i < 9 {
            let mut e2 = values_entry("db.missing_col", format!("({i},'mc{i}')"));
            e2.metadata.pinned_route =
                Some(resolve_pinned_route(&routes, &e2.metadata, &e2.payload).unwrap());
            wal.append(e2).await.unwrap();
        }
    }

    let telemetry = Telemetry::new();
    let cancel = CancellationToken::new();
    let loop_ = DeliveryLoop::new(
        Arc::new(wal.clone()),
        ch_http_egress(&mock.url),
        // DeliveryConfig::default() содержит drop_missing_* = true, но DeliveryLoop::new берёт
        // дефолтную структуру — явно передаём дефолтные флаги через delivery_cfg (тоже true).
        delivery_cfg(100),
        cancel.clone(),
    )
    .unwrap()
    // Флаги не переопределяем — batching_cfg имеет drop_missing_table/column = true (как в конфиге по умолчанию).
    .with_coalesce(batching_cfg(100))
    .with_telemetry(telemetry.clone());
    let handle = tokio::spawn(loop_.run());
    assert!(wait_pending_zero(&wal, Duration::from_secs(15)).await);
    cancel.cancel();
    handle.await.unwrap();

    let cp = wal.checkpoint().await.unwrap();
    assert_eq!(cp.dlq_count, 0, "выброшенные 60/16 не попадают в DLQ");
    assert_eq!(cp.pending_count, 0);
    // Метрика считает КАДРЫ (пакеты), а не merged группы: ровно 12 и 9.
    assert_eq!(
        telemetry.delivery_dropped(ValueDropReason::UnknownTable),
        12
    );
    assert_eq!(
        telemetry.delivery_dropped(ValueDropReason::UnknownColumn),
        9
    );
    assert_eq!(telemetry.delivery_dropped(ValueDropReason::ParseValue), 0);
    let prom = telemetry.render_prometheus();
    assert_eq!(
        metric_line_value(&prom, "rouse_delivery_dropped_total", "unknown_table"),
        12
    );
    assert_eq!(
        metric_line_value(&prom, "rouse_delivery_dropped_total", "unknown_column"),
        9
    );
    assert!(prom.contains("rouse_delivery_dropped_total{reason=\"parse_json\"} 0"));

    // Каждая группа/одиночный INSERT отправлен РОВНО ОДИН РАЗ: все insert_deduplication_token уникальны,
    // ни одного повторного INSERT и ни одного успешного INSERT в CH по этим таблицам.
    let queries = mock.queries();
    assert!(!queries.is_empty());
    let tokens: BTreeSet<String> = queries.iter().map(|q| dedup_token_from_query(q)).collect();
    assert_eq!(
        tokens.len(),
        queries.len(),
        "каждый dedup_token отправлен один раз — ни ретраев, ни дробления 60/16"
    );
    assert!(
        mock.ok_bodies().is_empty(),
        "ни одна строка не записалась в CH"
    );
    let total_inserts = queries.len();

    // Reopen WAL: выброшенные кадры не воскресают и ничего не пересылают.
    wal.shutdown().await.unwrap();
    drop(wal);
    let wal2 = open_wal(&wal_dir).await;
    let rec = wal2.recover().await.unwrap();
    assert_eq!(rec.replayable_count, 0);
    assert_eq!(wal2.checkpoint().await.unwrap().pending_count, 0);
    let cancel2 = CancellationToken::new();
    let loop2 = DeliveryLoop::new(
        Arc::new(wal2.clone()),
        ch_http_egress(&mock.url),
        delivery_cfg(40),
        cancel2.clone(),
    )
    .unwrap()
    .with_coalesce(batching_cfg(40))
    .with_telemetry(telemetry.clone());
    let h2 = tokio::spawn(loop2.run());
    tokio::time::sleep(Duration::from_millis(300)).await;
    cancel2.cancel();
    h2.await.unwrap();
    assert_eq!(
        mock.queries().len(),
        total_inserts,
        "после reopen INSERT не повторяются"
    );
    wal2.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn default_drop_60_16_resolves_outbox_completion_listener_offsets() {
    for coalesce in [false, true] {
        let outbox = Arc::new(InMemoryOutbox::new(8 << 20));
        let seen: Arc<Mutex<BTreeSet<BatchId>>> = Arc::new(Mutex::new(BTreeSet::new()));
        let cb_seen = seen.clone();
        outbox.set_completion_listener(Some(Arc::new(move |id, completion| {
            if completion == OutboxCompletion::Delivered {
                cb_seen.lock().unwrap().insert(id);
            }
        })));

        let mut ids = Vec::new();
        for i in 0..3 {
            let e = values_entry("db.missing", format!("({i},'a')"));
            ids.push(e.metadata.batch_id);
            outbox.append(e).await.unwrap();
        }
        for i in 3..5 {
            let e = values_entry("db.col16", format!("({i},'a')"));
            ids.push(e.metadata.batch_id);
            outbox.append(e).await.unwrap();
        }
        let mock = MockCh::start(MockConfig {
            missing_token: "missing".to_owned(),
            col16_token: "col16".to_owned(),
            ..Default::default()
        })
        .await;
        mock.set_missing(true);
        let cancel = CancellationToken::new();
        let loop_ = DeliveryLoop::new(
            outbox.clone(),
            ch_http_egress(&mock.url),
            delivery_cfg(40),
            cancel.clone(),
        )
        .unwrap()
        .with_coalesce(if coalesce {
            batching_cfg(40)
        } else {
            no_coalesce_cfg()
        });
        let handle = tokio::spawn(loop_.run());

        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if seen.lock().unwrap().len() == 5 {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "listener Delivered не вызван для всех 5 выброшенных кадров"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(wait_pending_zero(&*outbox, Duration::from_secs(5)).await);
        cancel.cancel();
        handle.await.unwrap();
        for id in ids {
            assert!(
                seen.lock().unwrap().contains(&id),
                "каждый выброшенный пакет прошёл OutboxCompletion::Delivered (Kafka offsets)"
            );
        }
        assert_eq!(outbox.checkpoint().await.unwrap().dlq_count, 0);
        let _ = &mock;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drop_missing_column_false_keeps_single_code16_on_dlq_path() {
    // drop_missing_column = false: одиночный кадр code 16 (на HTTP 500) -> прежний DLQ, без выброса.
    {
        let outbox = Arc::new(InMemoryOutbox::new(8 << 20));
        let e = values_entry("db.col16", "(1,'bad')".to_owned());
        outbox.append(e).await.unwrap();
        let mock = MockCh::start(MockConfig {
            missing_token: String::new(),
            col16_token: "col16".to_owned(),
            ..Default::default()
        })
        .await;
        let mut dcfg = delivery_cfg(20);
        dcfg.drop_missing_column = false;
        let mut bc = no_coalesce_cfg();
        bc.drop_missing_column = false;
        let telemetry = Telemetry::new();
        let cancel = CancellationToken::new();
        let loop_ = DeliveryLoop::new(
            outbox.clone(),
            ch_http_egress(&mock.url),
            dcfg,
            cancel.clone(),
        )
        .unwrap()
        .with_coalesce(bc)
        .with_telemetry(telemetry.clone());
        let handle = tokio::spawn(loop_.run());
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if outbox.checkpoint().await.unwrap().dlq_count == 1 {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "code 16 при drop_missing_column=false должен уйти в DLQ"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        cancel.cancel();
        handle.await.unwrap();
        assert_eq!(
            telemetry.delivery_dropped(ValueDropReason::UnknownColumn),
            0
        );
        assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);
        assert_eq!(
            outbox.dlq_entries().unwrap()[0].reason.clickhouse_code,
            Some(16)
        );
    }

    // И merged при drop_missing_column=false: Fallback -> одиночный DLQ всех 3 кадров.
    {
        let outbox = Arc::new(InMemoryOutbox::new(8 << 20));
        for i in 0..3 {
            outbox
                .append(values_entry("db.col16", format!("({i},'b')")))
                .await
                .unwrap();
        }
        let mock = MockCh::start(MockConfig {
            missing_token: String::new(),
            col16_token: "col16".to_owned(),
            ..Default::default()
        })
        .await;
        let mut dcfg = delivery_cfg(40);
        dcfg.drop_missing_column = false;
        let mut bc = batching_cfg(40);
        bc.drop_missing_column = false;
        let telemetry = Telemetry::new();
        let cancel = CancellationToken::new();
        let loop_ = DeliveryLoop::new(
            outbox.clone(),
            ch_http_egress(&mock.url),
            dcfg,
            cancel.clone(),
        )
        .unwrap()
        .with_coalesce(bc)
        .with_telemetry(telemetry.clone());
        let handle = tokio::spawn(loop_.run());
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if outbox.checkpoint().await.unwrap().dlq_count == 3 {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "merged 16 при флаге false -> Fallback -> DLQ всех трёх"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        cancel.cancel();
        handle.await.unwrap();
        assert_eq!(
            telemetry.delivery_dropped(ValueDropReason::UnknownColumn),
            0
        );
        assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);
    }
}
