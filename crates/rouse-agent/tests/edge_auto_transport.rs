//! Автовыбор транспорта Agent ↔ Edge: единый параметр (`auto`/`grpc`/`meow`/`http`), кэш
//! «не Edge», лестница Meow → gRPC → HTTP и cooldown, запрет перекрёстного транспорта для
//! явного `grpc`/`meow` и отправка всех подготовленных форматов в стрим с готовым `sql_query`.

#![cfg(feature = "clickhouse")]

use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use rouse_agent::ch_http::ClickHouseHttpConfig;
use rouse_agent::edge::{AutoEgress, EdgeEgressConfig, EdgeTransportPreference};
use rouse_agent::{Egress, EgressBatch, EgressTarget, InsertFormat};
use rouse_core::{
    AckStatus, BatchId, BatchMetadata, BundleHash, Compression, CreditGrant, DeliveryAck,
    Generation, PayloadFormat, RouteTarget, SchemaId,
};
use rouse_proto::meow::{MAGIC, MeowFrame};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

fn sample_meta(format: PayloadFormat, rows: u64) -> BatchMetadata {
    BatchMetadata {
        batch_id: BatchId::new(),
        bundle_hash: BundleHash::ZERO,
        schema_id: SchemaId(1),
        schema_generation: Generation::INITIAL,
        route_generation: Generation::INITIAL,
        stream: "db.events".to_owned(),
        target: RouteTarget::DefaultPool,
        format,
        compression: Compression::None,
        row_count: rows,
        uncompressed_bytes: 32,
        created_at_unix_ms: 1,
        pinned_route: None,
    }
}

fn native_batch(rows: u64) -> EgressBatch {
    EgressBatch::new(
        sample_meta(PayloadFormat::Native, rows),
        Bytes::from_static(b"native-block-placeholder"),
        0,
        EgressTarget::DirectHttp,
    )
}

fn decode_component(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let Ok(hex) = u8::from_str_radix(&raw[i + 1..i + 3], 16)
        {
            out.push(hex);
            i += 3;
            continue;
        }
        out.push(if bytes[i] == b'+' { b' ' } else { bytes[i] });
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

struct HttpMock {
    origin: String,
    discovery_gets: Arc<AtomicUsize>,
    insert_posts: Arc<AtomicUsize>,
    grpc_prefaces: Arc<AtomicUsize>,
    queries: Arc<Mutex<Vec<String>>>,
    task: JoinHandle<()>,
}

impl Drop for HttpMock {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn caps_json(meow_addr: &str) -> Vec<u8> {
    serde_json::to_vec(&serde_json::json!({
        "product": "rouse-edge",
        "stream_versions": [1],
        "transports": ["grpc-http2", "tcp-meow"],
        "max_batch_bytes": 33_554_432u64,
        "max_in_flight_batches": 64,
        "max_in_flight_bytes": 268_435_456u64,
        "features": { "meow_addr": meow_addr }
    }))
    .unwrap()
}

async fn start_http_mock(discovery_status: u16, discovery_body: Vec<u8>) -> HttpMock {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let discovery_gets = Arc::new(AtomicUsize::new(0));
    let insert_posts = Arc::new(AtomicUsize::new(0));
    let grpc_prefaces = Arc::new(AtomicUsize::new(0));
    let queries = Arc::new(Mutex::new(Vec::new()));

    let dg = Arc::clone(&discovery_gets);
    let ip = Arc::clone(&insert_posts);
    let gp = Arc::clone(&grpc_prefaces);
    let qs = Arc::clone(&queries);
    let task = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let dg = Arc::clone(&dg);
            let ip = Arc::clone(&ip);
            let gp = Arc::clone(&gp);
            let qs = Arc::clone(&qs);
            let disc_body = discovery_body.clone();
            tokio::spawn(async move {
                handle_http_conn(stream, discovery_status, disc_body, &dg, &ip, &gp, &qs).await;
            });
        }
    });
    HttpMock {
        origin: format!("http://{addr}"),
        discovery_gets,
        insert_posts,
        grpc_prefaces,
        queries,
        task,
    }
}

async fn handle_http_conn(
    mut stream: TcpStream,
    discovery_status: u16,
    disc_body: Vec<u8>,
    discovery_gets: &AtomicUsize,
    insert_posts: &AtomicUsize,
    grpc_prefaces: &AtomicUsize,
    queries: &Mutex<Vec<String>>,
) {
    let mut buf = Vec::with_capacity(1024);
    let mut tmp = [0u8; 2048];
    let header_end = loop {
        if buf.starts_with(b"PRI * HTTP/2.0") {
            grpc_prefaces.fetch_add(1, Ordering::SeqCst);
            return;
        }
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
        if buf.len() > 64 * 1024 {
            return;
        }
        match tokio::time::timeout(Duration::from_secs(3), stream.read(&mut tmp)).await {
            Ok(Ok(n)) if n > 0 => buf.extend_from_slice(&tmp[..n]),
            _ => return,
        }
    };
    let head = String::from_utf8_lossy(&buf[..header_end]).into_owned();
    let mut lines = head.lines();
    let first = lines.next().unwrap_or_default().to_owned();
    let mut parts = first.split_whitespace();
    let method = parts.next().unwrap_or_default().to_owned();
    let target = parts.next().unwrap_or_default().to_owned();
    if method != "GET" && method != "POST" {
        return;
    }
    let content_len = head
        .lines()
        .find_map(|l| {
            let (k, v) = l.split_once(':')?;
            k.eq_ignore_ascii_case("content-length")
                .then(|| v.trim().parse::<usize>().ok())?
        })
        .unwrap_or(0);
    let mut received = buf.len() - header_end;
    while received < content_len {
        match tokio::time::timeout(Duration::from_secs(3), stream.read(&mut tmp)).await {
            Ok(Ok(n)) if n > 0 => received += n,
            _ => return,
        }
    }

    let path = target.split('?').next().unwrap_or("");
    let (status, body, content_type) = if method == "GET" && path == "/.well-known/rouse-edge" {
        discovery_gets.fetch_add(1, Ordering::SeqCst);
        (discovery_status, disc_body, "application/json")
    } else if method == "POST" {
        insert_posts.fetch_add(1, Ordering::SeqCst);
        let sql = target
            .split('?')
            .nth(1)
            .into_iter()
            .flat_map(|q| q.split('&'))
            .find_map(|kv| kv.strip_prefix("query=").map(decode_component))
            .unwrap_or_default();
        queries.lock().unwrap().push(sql);
        (200, b"Ok".to_vec(), "text/plain")
    } else {
        (404, b"Not Found".to_vec(), "text/plain")
    };

    let resp = format!(
        "HTTP/1.1 {status} X\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let _ = stream.write_all(resp.as_bytes()).await;
    let _ = stream.write_all(&body).await;
    let _ = stream.shutdown().await;
}

struct MeowMock {
    addr: String,
    accepts: Arc<AtomicUsize>,
    batches: Arc<AtomicUsize>,
    formats: Arc<Mutex<Vec<PayloadFormat>>>,
    sql_queries: Arc<Mutex<Vec<String>>>,
    task: JoinHandle<()>,
}

impl Drop for MeowMock {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn start_meow_mock(working: bool) -> MeowMock {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr: SocketAddr = listener.local_addr().unwrap();
    let accepts = Arc::new(AtomicUsize::new(0));
    let batches = Arc::new(AtomicUsize::new(0));
    let formats = Arc::new(Mutex::new(Vec::new()));
    let sql_queries = Arc::new(Mutex::new(Vec::new()));
    let acc = Arc::clone(&accepts);
    let bat = Arc::clone(&batches);
    let fmts = Arc::clone(&formats);
    let sqls = Arc::clone(&sql_queries);
    let task = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            acc.fetch_add(1, Ordering::SeqCst);
            let bat = Arc::clone(&bat);
            let fmts = Arc::clone(&fmts);
            let sqls = Arc::clone(&sqls);
            tokio::spawn(async move {
                if working {
                    run_meow_session(stream, bat, fmts, sqls).await;
                } else {
                    // Принимаем TCP, читаем hello и закрываем без Grant: handshake Meow падает.
                    let mut stream = stream;
                    let mut tmp = [0u8; 64];
                    let _ =
                        tokio::time::timeout(Duration::from_secs(1), stream.read(&mut tmp)).await;
                    drop(stream);
                }
            });
        }
    });
    MeowMock {
        addr: addr.to_string(),
        accepts,
        batches,
        formats,
        sql_queries,
        task,
    }
}

async fn run_meow_session(
    mut stream: TcpStream,
    batches: Arc<AtomicUsize>,
    formats: Arc<Mutex<Vec<PayloadFormat>>>,
    sql_queries: Arc<Mutex<Vec<String>>>,
) {
    let mut magic = [0u8; 4];
    if tokio::time::timeout(Duration::from_secs(2), stream.read_exact(&mut magic))
        .await
        .ok()
        .and_then(Result::ok)
        .is_none()
        || magic != MAGIC
    {
        return;
    }
    let (out_tx, mut out_rx) = tokio::sync::mpsc::channel::<MeowFrame>(64);
    let (mut rd, mut wr) = stream.into_split();
    let writer = tokio::spawn(async move {
        let mut buf = BytesMut::with_capacity(4096);
        let mut scratch = Vec::with_capacity(256);
        while let Some(frame) = out_rx.recv().await {
            if frame.encode_with_scratch(&mut buf, &mut scratch).is_err() {
                break;
            }
            if wr.write_all(&buf).await.is_err() {
                break;
            }
            buf.clear();
        }
    });

    if out_tx
        .send(MeowFrame::Grant(CreditGrant {
            max_in_flight_batches: 64,
            max_in_flight_bytes: 64 << 20,
            sequence: 1,
        }))
        .await
        .is_err()
    {
        writer.abort();
        return;
    }

    let mut buf = BytesMut::with_capacity(4096);
    let mut tmp = [0u8; 4096];
    loop {
        let n = match tokio::time::timeout(Duration::from_secs(10), rd.read(&mut tmp)).await {
            Ok(Ok(0)) | Err(_) | Ok(Err(_)) => break,
            Ok(Ok(n)) => n,
        };
        buf.extend_from_slice(&tmp[..n]);
        loop {
            match MeowFrame::decode(&buf, 16 << 20) {
                Ok(Some((frame, used))) => {
                    let _ = buf.split_to(used);
                    if let MeowFrame::Batch {
                        sequence,
                        metadata,
                        sql_query,
                        ..
                    } = frame
                    {
                        batches.fetch_add(1, Ordering::SeqCst);
                        formats.lock().unwrap().push(metadata.format);
                        sql_queries.lock().unwrap().push(sql_query);
                        let ack = DeliveryAck::delivered(metadata.batch_id, metadata.row_count);
                        if out_tx.send(MeowFrame::Ack { sequence, ack }).await.is_err() {
                            break;
                        }
                    }
                }
                Ok(None) => break,
                Err(_) => {
                    writer.abort();
                    return;
                }
            }
        }
    }
    writer.abort();
}

fn base_cfg(origin: &str, transport: EdgeTransportPreference) -> EdgeEgressConfig {
    let mut cfg = EdgeEgressConfig::new(origin);
    cfg.transport = transport;
    cfg.discovery_timeout = Duration::from_millis(400);
    cfg.connect_timeout = Duration::from_millis(400);
    cfg.reconnect_min = Duration::from_millis(20);
    cfg.reconnect_max = Duration::from_millis(100);
    cfg
}

#[tokio::test]
async fn non_edge_discovery_is_cached_and_never_touches_streams() {
    for (status, body) in [
        (200u16, b"Ok.".to_vec()),
        (404u16, b"Not Found".to_vec()),
        (200u16, b"{\"product\":\"other\"}".to_vec()),
    ] {
        let http = start_http_mock(status, body).await;
        let meow = start_meow_mock(false).await;
        let mut cfg = base_cfg(&http.origin, EdgeTransportPreference::Auto);
        cfg.negative_ttl = Duration::from_secs(30);
        cfg.meow_endpoint = Some(meow.addr.clone());
        cfg.fallback = Some(ClickHouseHttpConfig::new(&http.origin, "default", ""));
        let auto = AutoEgress::new(cfg).unwrap();

        let results = futures_util::future::join_all((0..40).map(|i| {
            let batch = if i % 2 == 0 {
                native_batch(2)
            } else {
                let mut b = EgressBatch::new(
                    sample_meta(PayloadFormat::RawBytes, 2),
                    Bytes::from_static(b"(1,'a'),(2,'b')"),
                    0,
                    EgressTarget::DirectHttp,
                )
                .with_insert_format(InsertFormat::Values);
                let cols: Arc<[String]> = vec!["id".into(), "s".into()].into();
                b = b.with_columns(cols);
                b
            };
            auto.send(batch)
        }))
        .await;
        assert!(
            results
                .iter()
                .all(|r| matches!(r, Ok(ack) if ack.status == AckStatus::Delivered))
        );

        assert_eq!(http.discovery_gets.load(Ordering::SeqCst), 1, "ровно 1 GET");
        assert_eq!(
            http.insert_posts.load(Ordering::SeqCst),
            40,
            "все 40 по HTTP"
        );
        assert_eq!(meow.accepts.load(Ordering::SeqCst), 0, "Meow не трогается");
        assert_eq!(
            http.grpc_prefaces.load(Ordering::SeqCst),
            0,
            "gRPC не трогается"
        );
        assert!(
            http.queries
                .lock()
                .unwrap()
                .iter()
                .any(|q| q.contains("FORMAT Values") && q.contains("(`id`,`s`)")),
            "сырой Values ушёл по HTTP с корректным SQL"
        );
        auto.edge().shutdown().await;
    }
}

#[tokio::test]
async fn unreachable_discovery_does_not_storm_reconnects() {
    // Порт origin принимает TCP и сразу закрывает сокет без HTTP-ответа.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bad_addr = listener.local_addr().unwrap();
    let origin_accepts = Arc::new(AtomicUsize::new(0));
    let acc = Arc::clone(&origin_accepts);
    let origin_task = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            acc.fetch_add(1, Ordering::SeqCst);
            drop(stream);
        }
    });

    let http = start_http_mock(404, b"Not Found".to_vec()).await;
    let mut cfg = base_cfg(&format!("http://{bad_addr}"), EdgeTransportPreference::Auto);
    cfg.negative_ttl = Duration::from_secs(30);
    cfg.fallback = Some(ClickHouseHttpConfig::new(&http.origin, "default", ""));
    let auto = AutoEgress::new(cfg).unwrap();

    let results = futures_util::future::join_all((0..25).map(|_| auto.send(native_batch(3)))).await;
    assert!(results.iter().all(|r| r.is_ok()));
    assert_eq!(
        origin_accepts.load(Ordering::SeqCst),
        1,
        "одна попытка discovery на окно negative TTL"
    );
    assert_eq!(http.insert_posts.load(Ordering::SeqCst), 25);
    assert_eq!(http.discovery_gets.load(Ordering::SeqCst), 0);

    auto.edge().shutdown().await;
    origin_task.abort();
}

#[tokio::test]
async fn auto_ladder_meow_to_grpc_to_http_with_cooldown_and_recovery() {
    let meow = start_meow_mock(false).await;
    let caps = caps_json(&meow.addr);
    let http = start_http_mock(200, caps).await;
    let mut cfg = base_cfg(&http.origin, EdgeTransportPreference::Auto);
    cfg.transport_cooldown = Duration::from_millis(700);
    cfg.fallback = Some(ClickHouseHttpConfig::new(&http.origin, "default", ""));
    let auto = AutoEgress::new(cfg).unwrap();

    let first = auto
        .send(native_batch(1))
        .await
        .expect("первый батч по HTTP");
    assert_eq!(first.status, AckStatus::Delivered);
    let meow_after_first = meow.accepts.load(Ordering::SeqCst);
    let grpc_after_first = http.grpc_prefaces.load(Ordering::SeqCst);
    assert!(meow_after_first >= 1, "Meow пробовался первым");
    assert!(grpc_after_first >= 1, "после падения Meow пробовался gRPC");

    for _ in 0..11 {
        let ack = auto.send(native_batch(1)).await.expect("батч по HTTP");
        assert_eq!(ack.status, AckStatus::Delivered);
    }
    assert_eq!(
        meow.accepts.load(Ordering::SeqCst),
        meow_after_first,
        "Meow не перебирается на каждом батче"
    );
    assert_eq!(
        http.grpc_prefaces.load(Ordering::SeqCst),
        grpc_after_first,
        "gRPC тоже в cooldown"
    );
    assert_eq!(http.insert_posts.load(Ordering::SeqCst), 12);
    assert_eq!(
        http.discovery_gets.load(Ordering::SeqCst),
        1,
        "caps закэшированы"
    );

    // После окончания cooldown лестница снова пробует верхнюю ступень Meow.
    tokio::time::sleep(Duration::from_millis(800)).await;
    auto.send(native_batch(1)).await.unwrap();
    assert!(
        meow.accepts.load(Ordering::SeqCst) > meow_after_first,
        "после cooldown Meow перепроверен"
    );
    assert_eq!(http.insert_posts.load(Ordering::SeqCst), 13);

    auto.edge().shutdown().await;
}

#[tokio::test]
async fn explicit_grpc_never_touches_meow_and_falls_back_to_http() {
    let meow = start_meow_mock(false).await;
    let caps = caps_json(&meow.addr);
    let http = start_http_mock(200, caps).await;
    let mut cfg = base_cfg(&http.origin, EdgeTransportPreference::Grpc);
    cfg.meow_endpoint = Some(meow.addr.clone());
    cfg.transport_cooldown = Duration::from_secs(10);
    cfg.fallback = Some(ClickHouseHttpConfig::new(&http.origin, "default", ""));
    let auto = AutoEgress::new(cfg).unwrap();

    for _ in 0..8 {
        let ack = auto.send(native_batch(1)).await.unwrap();
        assert_eq!(ack.status, AckStatus::Delivered);
    }
    assert_eq!(
        http.grpc_prefaces.load(Ordering::SeqCst),
        1,
        "gRPC пробуется"
    );
    assert_eq!(
        meow.accepts.load(Ordering::SeqCst),
        0,
        "Meow НИКОГДА не трогается"
    );
    assert_eq!(http.insert_posts.load(Ordering::SeqCst), 8);
    auto.edge().shutdown().await;
}

#[tokio::test]
async fn explicit_meow_never_touches_grpc_and_falls_back_to_http() {
    let meow = start_meow_mock(false).await;
    let caps = caps_json(&meow.addr);
    let http = start_http_mock(200, caps).await;
    let mut cfg = base_cfg(&http.origin, EdgeTransportPreference::Meow);
    cfg.meow_endpoint = Some(meow.addr.clone());
    cfg.transport_cooldown = Duration::from_secs(10);
    cfg.fallback = Some(ClickHouseHttpConfig::new(&http.origin, "default", ""));
    let auto = AutoEgress::new(cfg).unwrap();

    for _ in 0..8 {
        let ack = auto.send(native_batch(1)).await.unwrap();
        assert_eq!(ack.status, AckStatus::Delivered);
    }
    assert!(meow.accepts.load(Ordering::SeqCst) >= 1, "Meow пробуется");
    assert_eq!(
        http.grpc_prefaces.load(Ordering::SeqCst),
        0,
        "gRPC НИКОГДА не трогается"
    );
    assert_eq!(http.insert_posts.load(Ordering::SeqCst), 8);
    auto.edge().shutdown().await;
}

#[tokio::test]
async fn all_formats_go_meow_stream_with_agent_sql_query() {
    let meow = start_meow_mock(true).await;
    let caps = caps_json(&meow.addr);
    let http = start_http_mock(200, caps).await;
    let mut cfg = base_cfg(&http.origin, EdgeTransportPreference::Auto);
    cfg.transport_cooldown = Duration::from_secs(5);
    cfg.fallback = Some(ClickHouseHttpConfig::new(&http.origin, "default", ""));
    let auto = AutoEgress::new(cfg).unwrap();

    // Сырой `values`: с временным guard Блока 2 уходил по HTTP, теперь идёт в стрим с готовым SQL.
    let cols: Arc<[String]> = vec!["id".into(), "tag".into()].into();
    let raw_values = EgressBatch::new(
        sample_meta(PayloadFormat::RawBytes, 2),
        Bytes::from_static(b"(1,'a'),(2,'b')"),
        0,
        EgressTarget::RouseEdge,
    )
    .with_insert_format(InsertFormat::Values)
    .with_columns(Arc::clone(&cols))
    .with_pinned_insert_block();
    let values_token = raw_values.dedup_token.clone();
    let ack = auto
        .send(raw_values)
        .await
        .expect("raw values доставлен через Meow стрим");
    assert_eq!(ack.status, AckStatus::Delivered);

    // RowBinary с подмножеством колонок: тоже идёт в стрим с `(<cols>)` в SQL.
    let mut row_bin_meta = sample_meta(PayloadFormat::RowBinary, 1);
    row_bin_meta.compression = Compression::None;
    let row_bin = EgressBatch::new(
        row_bin_meta,
        Bytes::from_static(b"\x2a\x00\x00\x00\x00\x00\x00\x00"),
        0,
        EgressTarget::RouseEdge,
    )
    .with_insert_format(InsertFormat::RowBinary)
    .with_columns(cols);
    let rb_token = row_bin.dedup_token.clone();
    let ack = auto
        .send(row_bin)
        .await
        .expect("RowBinary с cols доставлен через Meow стрим");
    assert_eq!(ack.status, AckStatus::Delivered);

    // Колоночный Native и Arrow→RowBinary (`insert_format = None`, полный `columns`) идут в стрим.
    let ack = auto.send(native_batch(2)).await.expect("Native через Meow");
    assert_eq!(ack.status, AckStatus::Delivered);

    let cols_rb: Arc<[String]> = vec!["id".into(), "value".into()].into();
    let arrow_rb = EgressBatch::new(
        sample_meta(PayloadFormat::RowBinary, 1),
        Bytes::from_static(b"\x01\x00\x00\x00\x00\x00\x00\x00"),
        0,
        EgressTarget::DirectHttp,
    )
    .with_columns(cols_rb);
    let ack = auto
        .send(arrow_rb)
        .await
        .expect("Arrow RowBinary идёт по Meow");
    assert_eq!(ack.status, AckStatus::Delivered);

    assert_eq!(
        meow.batches.load(Ordering::SeqCst),
        4,
        "все 4 батча в стриме"
    );
    assert_eq!(
        meow.formats.lock().unwrap().as_slice(),
        &[
            PayloadFormat::RawBytes,
            PayloadFormat::RowBinary,
            PayloadFormat::Native,
            PayloadFormat::RowBinary
        ]
    );
    assert_eq!(
        http.insert_posts.load(Ordering::SeqCst),
        0,
        "ни один батч не ушёл в HTTP fallback"
    );
    {
        let queries = meow.sql_queries.lock().unwrap();
        assert_eq!(queries.len(), 4, "SQL кадры: {queries:?}");
        assert!(
            queries[0].contains("(`id`,`tag`)")
                && queries[0].contains("FORMAT Values")
                && queries[0].contains(&format!("insert_deduplication_token = '{values_token}'"))
                && queries[0].contains("min_insert_block_size_rows = 1000000000"),
            "SQL raw values: {}",
            queries[0]
        );
        assert!(
            queries[1].contains("(`id`,`tag`)")
                && queries[1].contains("FORMAT RowBinary")
                && queries[1].contains(&format!("insert_deduplication_token = '{rb_token}'")),
            "SQL raw RowBinary: {}",
            queries[1]
        );
        assert!(
            queries[2].contains("FORMAT Native"),
            "SQL Native: {}",
            queries[2]
        );
        assert!(
            queries[3].contains("(`id`,`value`)") && queries[3].contains("FORMAT RowBinary"),
            "SQL Arrow RowBinary: {}",
            queries[3]
        );
    }

    auto.edge().shutdown().await;
}

#[tokio::test]
async fn http_mode_never_discovers_or_opens_streams() {
    let meow = start_meow_mock(true).await;
    let caps = caps_json(&meow.addr);
    let http = start_http_mock(200, caps).await;
    let mut cfg = base_cfg(&http.origin, EdgeTransportPreference::Http);
    cfg.meow_endpoint = Some(meow.addr.clone());
    cfg.fallback = Some(ClickHouseHttpConfig::new(&http.origin, "default", ""));
    let auto = AutoEgress::new(cfg).unwrap();

    for i in 0..12 {
        let batch = if i % 2 == 0 {
            native_batch(1)
        } else {
            EgressBatch::new(
                sample_meta(PayloadFormat::RawBytes, 1),
                Bytes::from_static(b"(1,'a')"),
                0,
                EgressTarget::DirectHttp,
            )
            .with_insert_format(InsertFormat::Values)
        };
        let ack = auto.send(batch).await.unwrap();
        assert_eq!(ack.status, AckStatus::Delivered);
    }
    assert_eq!(
        http.discovery_gets.load(Ordering::SeqCst),
        0,
        "0 discovery GET"
    );
    assert_eq!(meow.accepts.load(Ordering::SeqCst), 0, "0 Meow подключений");
    assert_eq!(meow.batches.load(Ordering::SeqCst), 0, "0 Meow батчей");
    assert_eq!(
        http.grpc_prefaces.load(Ordering::SeqCst),
        0,
        "0 gRPC префиксов"
    );
    assert_eq!(
        http.insert_posts.load(Ordering::SeqCst),
        12,
        "все 12 через HTTP POST"
    );

    auto.edge().shutdown().await;
}

#[tokio::test]
async fn explicit_grpc_and_meow_on_non_edge_use_http_without_stream_attempts() {
    for pref in [EdgeTransportPreference::Grpc, EdgeTransportPreference::Meow] {
        let http = start_http_mock(404, b"Not Found".to_vec()).await;
        let mut cfg = base_cfg(&http.origin, pref);
        cfg.negative_ttl = Duration::from_secs(30);
        cfg.fallback = Some(ClickHouseHttpConfig::new(&http.origin, "default", ""));
        let auto = AutoEgress::new(cfg).unwrap();

        for _ in 0..5 {
            let ack = auto.send(native_batch(1)).await.unwrap();
            assert_eq!(ack.status, AckStatus::Delivered);
        }
        assert_eq!(http.discovery_gets.load(Ordering::SeqCst), 1);
        assert_eq!(http.insert_posts.load(Ordering::SeqCst), 5);
        assert_eq!(http.grpc_prefaces.load(Ordering::SeqCst), 0);
        auto.edge().shutdown().await;
    }
}
