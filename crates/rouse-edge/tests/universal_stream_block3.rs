//! Блок 3: универсальный кадр стрима (`sql_query` + `query_params`), флаг `kill_query_on_cancel`
//! и сквозная доставка сырых `Values`/`RowBinary` с колонками через реальный Edge в ClickHouse.

#![forbid(unsafe_code)]

use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use rouse_agent::InsertFormat;
use rouse_agent::ch_http::ClickHouseHttpConfig;
use rouse_agent::edge::{AutoEgress, EdgeTransportPreference};
use rouse_agent::{Egress, EgressBatch, EgressTarget};
use rouse_core::{
    AckStatus, BatchId, BatchMetadata, BundleHash, Compression, Generation, PayloadFormat,
    RouteTarget, SchemaId,
};
use rouse_edge::{EdgeConfig, EdgeServer, EdgeServerHandle};
use rouse_proto::meow::{LENGTH_PREFIX_SIZE, MAGIC, MeowFrame};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

fn sample_meta(stream: &str, format: PayloadFormat) -> BatchMetadata {
    BatchMetadata {
        batch_id: BatchId::new(),
        bundle_hash: BundleHash::ZERO,
        schema_id: SchemaId(1),
        schema_generation: Generation::INITIAL,
        route_generation: Generation::INITIAL,
        stream: stream.to_owned(),
        target: RouteTarget::DefaultPool,
        format,
        compression: Compression::None,
        row_count: 1,
        uncompressed_bytes: 16,
        created_at_unix_ms: 1,
        pinned_route: None,
    }
}

// ---------------------------------------------------------------------------
// Mock ClickHouse HTTP/1.1
// ---------------------------------------------------------------------------

#[derive(Default)]
struct MockState {
    kills: Mutex<Vec<String>>,
    /// (SQL query, raw query-string, тело POST)
    posts: Mutex<Vec<(String, String, Bytes)>>,
    active: AtomicU64,
    delay_ms: AtomicU64,
}

struct MockCh {
    url: String,
    state: Arc<MockState>,
    cancel: CancellationToken,
    task: JoinHandle<()>,
}

impl MockCh {
    async fn start(delay_ms: u64) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let state = Arc::new(MockState::default());
        state.delay_ms.store(delay_ms, Ordering::SeqCst);
        let cancel = CancellationToken::new();
        let child = cancel.child_token();
        let st = Arc::clone(&state);
        let task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = child.cancelled() => break,
                    accepted = listener.accept() => {
                        let Ok((stream, _)) = accepted else { continue };
                        let st = Arc::clone(&st);
                        tokio::spawn(async move {
                            let svc = service_fn(move |req: Request<Incoming>| {
                                let st = Arc::clone(&st);
                                async move { handle_mock(req, st).await }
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
            state,
            cancel,
            task,
        }
    }

    async fn shutdown(self) {
        self.cancel.cancel();
        let _ = self.task.await;
    }
}

fn extract_quoted(sql: &str, marker: &str) -> Option<String> {
    let start = sql.find(marker)? + marker.len();
    let rest = &sql[start..];
    let end = rest.find('\'')?;
    Some(rest[..end].to_owned())
}

async fn handle_mock(
    req: Request<Incoming>,
    state: Arc<MockState>,
) -> Result<Response<Full<Bytes>>, Infallible> {
    let raw_query = req.uri().query().unwrap_or("").to_owned();
    let sql =
        rouse_edge::proxy::extract_query_param(req.uri().query(), "query").unwrap_or_default();
    if sql.to_ascii_uppercase().starts_with("KILL QUERY") {
        if let Some(qid) = extract_quoted(&sql, "query_id = '") {
            state.kills.lock().unwrap().push(qid);
        }
        return Ok(Response::new(Full::new(Bytes::new())));
    }
    let body = req
        .into_body()
        .collect()
        .await
        .map(|c| c.to_bytes())
        .unwrap_or_default();
    state.active.fetch_add(1, Ordering::SeqCst);
    state.posts.lock().unwrap().push((sql, raw_query, body));
    let delay = state.delay_ms.load(Ordering::SeqCst);
    if delay > 0 {
        tokio::time::sleep(Duration::from_millis(delay)).await;
    }
    state.active.fetch_sub(1, Ordering::SeqCst);
    let mut resp = Response::new(Full::new(Bytes::new()));
    resp.headers_mut().insert(
        "x-clickhouse-summary",
        "{\"written_rows\":\"1\",\"elapsed_ns\":\"100\"}"
            .parse()
            .unwrap(),
    );
    Ok(resp)
}

struct RunningEdge {
    cancel: CancellationToken,
    task: JoinHandle<()>,
    handle: EdgeServerHandle,
}

async fn start_edge(mut cfg: EdgeConfig) -> RunningEdge {
    cfg.listen = "127.0.0.1:0".parse().unwrap();
    cfg.listen_meow = None;
    let server = EdgeServer::bind(cfg).await.unwrap();
    let handle = server.handle();
    let cancel = CancellationToken::new();
    let child = cancel.child_token();
    let task = tokio::spawn(async move {
        let _ = server.run(child).await;
    });
    RunningEdge {
        cancel,
        task,
        handle,
    }
}

impl RunningEdge {
    async fn shutdown(self) {
        self.cancel.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(3), self.task).await;
    }
}

async fn meow_handshake(addr: SocketAddr) -> TcpStream {
    let mut sock = TcpStream::connect(addr).await.unwrap();
    sock.write_all(&MAGIC).await.unwrap();
    // Первый кадр сервера — Grant.
    let mut len_buf = [0u8; 4];
    sock.read_exact(&mut len_buf).await.unwrap();
    let len = u32::from_le_bytes(len_buf) as usize;
    let mut rest = vec![0u8; len];
    sock.read_exact(&mut rest).await.unwrap();
    sock
}

async fn meow_send(sock: &mut TcpStream, frame: &MeowFrame) {
    let mut buf = BytesMut::new();
    frame.encode(&mut buf).unwrap();
    sock.write_all(&buf).await.unwrap();
}

async fn meow_recv(sock: &mut TcpStream) -> MeowFrame {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let mut head = [0u8; LENGTH_PREFIX_SIZE];
            sock.read_exact(&mut head).await.unwrap();
            let body_len = u32::from_le_bytes(head) as usize;
            let mut full = Vec::with_capacity(LENGTH_PREFIX_SIZE + body_len);
            full.extend_from_slice(&head);
            let mut body = vec![0u8; body_len];
            sock.read_exact(&mut body).await.unwrap();
            full.extend_from_slice(&body);
            if let Ok(Some((frame, _))) = MeowFrame::decode(&full, 64 << 20) {
                return frame;
            }
        }
    })
    .await
    .expect("таймаут ожидания Meow кадра")
}

async fn wait_until<F: FnMut() -> bool>(timeout: Duration, mut pred: F) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if pred() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    pred()
}

#[tokio::test]
async fn kill_query_on_cancel_controls_stream_and_http_proxy_kills() {
    for enabled in [false, true] {
        let ch = MockCh::start(1500).await;
        let mut cfg = EdgeConfig::default_with_upstream(&ch.url);
        cfg.kill_query_on_cancel = enabled;
        cfg.upstream_timeout_secs = 30;
        let edge = start_edge(cfg).await;
        let addr = edge.handle.http_addr;

        // 1) Обрыв Meow-сессии с активным запросом к CH.
        let mut sock = meow_handshake(addr).await;
        let meta = sample_meta("db.t", PayloadFormat::RowBinary);
        meow_send(
            &mut sock,
            &MeowFrame::Batch {
                sequence: 1,
                metadata: meta,
                payload: Bytes::from_static(b"abcdefgh"),
                sql_query: "INSERT INTO db.t FORMAT RowBinary".into(),
                query_params: Vec::new(),
            },
        )
        .await;
        assert!(
            wait_until(Duration::from_secs(2), || {
                !ch.state.posts.lock().unwrap().is_empty()
            })
            .await,
            "CH получил INSERT из стрима (enabled={enabled})"
        );
        drop(sock);
        if enabled {
            assert!(
                wait_until(Duration::from_secs(2), || {
                    !ch.state.kills.lock().unwrap().is_empty()
                })
                .await,
                "при kill_query_on_cancel=true разрыв сессии обязан отправить KILL QUERY"
            );
        } else {
            tokio::time::sleep(Duration::from_millis(400)).await;
            assert!(
                ch.state.kills.lock().unwrap().is_empty(),
                "при kill_query_on_cancel=false KILL QUERY запрещён, получено: {:?}",
                ch.state.kills.lock().unwrap()
            );
        }

        // 2) Обрыв обычного HTTP reverse-proxy клиента до заголовков ответа CH.
        let baseline_kills = ch.state.kills.lock().unwrap().len();
        let baseline_posts = ch.state.posts.lock().unwrap().len();
        let proxy_qid = format!("proxy-kill-{enabled}");
        let mut http_sock = TcpStream::connect(addr).await.unwrap();
        let req = format!(
            "POST /?query=INSERT+INTO+db.t+FORMAT+RowBinary&query_id={proxy_qid} HTTP/1.1\r\nHost: {addr}\r\nContent-Length: 0\r\n\r\n"
        );
        http_sock.write_all(req.as_bytes()).await.unwrap();
        assert!(
            wait_until(Duration::from_secs(2), || {
                ch.state.posts.lock().unwrap().len() > baseline_posts
            })
            .await,
            "mock CH получил проксированный POST"
        );
        drop(http_sock);
        if enabled {
            assert!(
                wait_until(Duration::from_secs(2), || {
                    ch.state.kills.lock().unwrap().contains(&proxy_qid)
                })
                .await,
                "при kill_query_on_cancel=true обрыв HTTP клиента шлёт KILL QUERY для {proxy_qid}"
            );
        } else {
            tokio::time::sleep(Duration::from_millis(400)).await;
            assert_eq!(
                ch.state.kills.lock().unwrap().len(),
                baseline_kills,
                "при kill_query_on_cancel=false обрыв HTTP клиента не шлёт KILL QUERY"
            );
        }

        edge.shutdown().await;
        ch.shutdown().await;
    }
}

#[tokio::test]
async fn empty_sql_query_rejected_and_system_params_protected() {
    let ch = MockCh::start(0).await;
    let cfg = EdgeConfig::default_with_upstream(&ch.url);
    let edge = start_edge(cfg).await;
    let mut sock = meow_handshake(edge.handle.http_addr).await;

    // Пустой SQL — Permanent 400 `empty_sql_query` без запроса в CH.
    meow_send(
        &mut sock,
        &MeowFrame::Batch {
            sequence: 1,
            metadata: sample_meta("db.t", PayloadFormat::RowBinary),
            payload: Bytes::from_static(b"1234"),
            sql_query: "  ".into(),
            query_params: Vec::new(),
        },
    )
    .await;
    match meow_recv(&mut sock).await {
        MeowFrame::Ack { sequence, ack } => {
            assert_eq!(sequence, 1);
            assert_eq!(ack.status, AckStatus::Permanent);
            assert_eq!(ack.http_status, Some(400));
            assert!(
                ack.message.contains("empty_sql_query"),
                "message: {}",
                ack.message
            );
        }
        other => panic!("ожидался Ack для пустого SQL, получен {other:?}"),
    }
    assert!(
        ch.state.posts.lock().unwrap().is_empty(),
        "CH не получил пустой SQL"
    );

    // Готовый SQL отличается от `metadata.stream`; системные ключи кадра не перебивают системные параметры Edge.
    let sql = "INSERT INTO `db`.`custom` (`x`) SETTINGS insert_deduplication_token = 'tok123' FORMAT RowBinary";
    let params = vec![
        ("query".to_owned(), "DROP TABLE db.t".to_owned()),
        ("query_id".to_owned(), "evil-qid".to_owned()),
        ("async_insert".to_owned(), "1".to_owned()),
        ("wait_end_of_query".to_owned(), "0".to_owned()),
        (
            "max_partitions_per_insert_block".to_owned(),
            "500".to_owned(),
        ),
    ];
    meow_send(
        &mut sock,
        &MeowFrame::Batch {
            sequence: 2,
            metadata: sample_meta("db.t", PayloadFormat::RowBinary),
            payload: Bytes::from_static(b"payload-2"),
            sql_query: sql.to_owned(),
            query_params: params,
        },
    )
    .await;
    match meow_recv(&mut sock).await {
        MeowFrame::Ack { sequence, ack } => {
            assert_eq!(sequence, 2);
            assert_eq!(ack.status, AckStatus::Delivered, "ack: {ack:?}");
        }
        other => panic!("ожидался Delivered Ack, получен {other:?}"),
    }

    {
        let posts = ch.state.posts.lock().unwrap();
        assert_eq!(posts.len(), 1, "1 пакет кадра → 1 POST в CH: {posts:?}");
        let (_, raw_q, body) = &posts[0];
        assert_eq!(
            rouse_edge::proxy::extract_query_param(Some(raw_q), "query").as_deref(),
            Some(sql)
        );
        let qid =
            rouse_edge::proxy::extract_query_param(Some(raw_q), "query_id").unwrap_or_default();
        assert!(qid.starts_with("rouse-edge-"), "query_id Edge: {qid}");
        assert_eq!(
            rouse_edge::proxy::extract_query_param(Some(raw_q), "async_insert").as_deref(),
            Some("0")
        );
        assert_eq!(
            rouse_edge::proxy::extract_query_param(Some(raw_q), "wait_end_of_query").as_deref(),
            Some("1")
        );
        assert_eq!(
            rouse_edge::proxy::extract_query_param(Some(raw_q), "max_partitions_per_insert_block")
                .as_deref(),
            Some("500")
        );
        assert_eq!(
            raw_q
                .split('&')
                .filter(|p| p.starts_with("query=") || p.starts_with("query_id="))
                .count(),
            2,
            "ровно по одному query и query_id без дублей: {raw_q}"
        );
        assert_eq!(body.as_ref(), b"payload-2");
    }

    drop(sock);
    edge.shutdown().await;
    ch.shutdown().await;
}

// ---------------------------------------------------------------------------
// Живой ClickHouse (`rouse-ch-test` на 127.0.0.1:8123)
// ---------------------------------------------------------------------------

const LIVE_CH: &str = "http://127.0.0.1:8123";

async fn ch_exec(client: &reqwest::Client, sql: &str) -> (u16, String) {
    let resp = client
        .post(format!("{LIVE_CH}/"))
        .body(sql.to_owned())
        .send()
        .await
        .expect("HTTP запрос к живому ClickHouse");
    let status = resp.status().as_u16();
    let body = resp.text().await.unwrap_or_default();
    (status, body)
}

async fn ch_exec_ok(client: &reqwest::Client, sql: &str) -> String {
    let (status, body) = ch_exec(client, sql).await;
    assert_eq!(status, 200, "SQL `{sql}` завершился ошибкой: {body}");
    body
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_ch_stream_values_and_rowbinary_subset_columns() {
    let client = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(2))
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    let ping = tokio::time::timeout(
        Duration::from_secs(2),
        client.get(format!("{LIVE_CH}/ping")).send(),
    )
    .await;
    if !matches!(ping, Ok(Ok(resp)) if resp.status().is_success()) {
        eprintln!("живой ClickHouse на {LIVE_CH} недоступен — тест пропущен");
        return;
    }

    let db = format!(
        "rouse_blk3_{}_{}",
        std::process::id(),
        &BatchId::new().dedup_token()[..8]
    );
    ch_exec_ok(&client, &format!("CREATE DATABASE {db}")).await;

    let result = run_live_stream_checks(&client, &db).await;

    let _ = ch_exec(&client, &format!("DROP DATABASE IF EXISTS {db} SYNC")).await;
    result.expect("сквозная проверка стрима в живом ClickHouse");
}

async fn run_live_stream_checks(client: &reqwest::Client, db: &str) -> Result<(), String> {
    let t_val = format!("{db}.t_val");
    let t_rb = format!("{db}.t_rb");
    ch_exec_ok(
        client,
        &format!("CREATE TABLE {t_val} (a UInt64, b String) ENGINE = MergeTree ORDER BY a"),
    )
    .await;
    ch_exec_ok(
        client,
        &format!(
            "CREATE TABLE {t_rb} (c1 UInt64 DEFAULT 111, c2 UInt64 DEFAULT 222, c3 UInt64 DEFAULT 333) \
             ENGINE = MergeTree ORDER BY c2"
        ),
    )
    .await;

    // Один Edge с общим портом HTTP/gRPC/Meow.
    let mut cfg = EdgeConfig::default_with_upstream(LIVE_CH);
    cfg.upstream_username = "default".into();
    cfg.upstream_password = String::new();
    cfg.upstream_timeout_secs = 30;
    let edge = start_edge(cfg).await;
    let origin = format!("http://{}", edge.handle.http_addr);

    let make_auto = |transport: EdgeTransportPreference| {
        let mut ec = rouse_agent::edge::EdgeEgressConfig::new(&origin);
        ec.transport = transport;
        ec.connect_timeout = Duration::from_secs(3);
        ec.discovery_timeout = Duration::from_secs(2);
        ec.reconnect_min = Duration::from_millis(20);
        ec.reconnect_max = Duration::from_millis(200);
        ec.fallback = Some(ClickHouseHttpConfig::new(LIVE_CH, "default", ""));
        AutoEgress::new(ec).map_err(|e| format!("AutoEgress::new: {e}"))
    };

    let res = async {
        let auto_meow = make_auto(EdgeTransportPreference::Meow)?;
        for _ in 0..50 {
            if auto_meow.edge().discover().await.is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        // (а.1) Сырой Values с колонками (b, a) против схемы (a, b) через Meow.
        let cols_v: Arc<[String]> = vec!["b".to_owned(), "a".to_owned()].into();
        let mut m1 = sample_meta(&t_val, PayloadFormat::RawBytes);
        m1.row_count = 2;
        let b1 = EgressBatch::new(
            m1,
            Bytes::from_static(b"('one',11),('two',22)"),
            0,
            EgressTarget::RouseEdge,
        )
        .with_columns(Arc::clone(&cols_v))
        .with_insert_format(InsertFormat::Values)
        .with_pinned_insert_block();
        let ack = auto_meow
            .send(b1)
            .await
            .map_err(|e| format!("Meow Values send: {e}"))?;
        if ack.status != AckStatus::Delivered {
            return Err(format!("Meow Values ack: {ack:?}"));
        }

        // (а.2) Тот же тип батча через gRPC на отдельном `AutoEgress`.
        let auto_grpc = make_auto(EdgeTransportPreference::Grpc)?;
        for _ in 0..50 {
            if auto_grpc.edge().discover().await.is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let mut m2 = sample_meta(&t_val, PayloadFormat::RawBytes);
        m2.row_count = 2;
        let b2 = EgressBatch::new(
            m2,
            Bytes::from_static(b"('three',33),('four',44)"),
            0,
            EgressTarget::RouseEdge,
        )
        .with_columns(cols_v)
        .with_insert_format(InsertFormat::Values);
        let ack = auto_grpc
            .send(b2)
            .await
            .map_err(|e| format!("gRPC Values send: {e}"))?;
        if ack.status != AckStatus::Delivered {
            return Err(format!("gRPC Values ack: {ack:?}"));
        }

        // (б) Сырой RowBinary с поднабором колонок (`c2` из `(c1, c2, c3)`) через Meow.
        let cols_rb: Arc<[String]> = vec!["c2".to_owned()].into();
        let b3 = EgressBatch::new(
            sample_meta(&t_rb, PayloadFormat::RowBinary),
            Bytes::from(42u64.to_le_bytes().to_vec()),
            0,
            EgressTarget::RouseEdge,
        )
        .with_columns(cols_rb)
        .with_insert_format(InsertFormat::RowBinary);
        let ack = auto_meow
            .send(b3)
            .await
            .map_err(|e| format!("Meow RowBinary send: {e}"))?;
        if ack.status != AckStatus::Delivered {
            return Err(format!("Meow RowBinary ack: {ack:?}"));
        }

        auto_meow.edge().shutdown().await;
        auto_grpc.edge().shutdown().await;

        let (_, val_rows) = ch_exec(
            client,
            &format!("SELECT a, b FROM {t_val} ORDER BY a FORMAT TabSeparated"),
        )
        .await;
        if val_rows != "11\tone\n22\ttwo\n33\tthree\n44\tfour\n" {
            return Err(format!("значения t_val перепутаны или не доставлены: {val_rows:?}"));
        }
        let (_, rb_rows) = ch_exec(
            client,
            &format!("SELECT c1, c2, c3 FROM {t_rb} FORMAT TabSeparated"),
        )
        .await;
        if rb_rows != "111\t42\t333\n" {
            return Err(format!("RowBinary поднабор колонок неверен: {rb_rows:?}"));
        }

        // Проверяем по system.query_log, что все 3 INSERT прошли именно через стрим Edge
        // (`query_id` с префиксом `rouse-edge-`), а не через HTTP fallback агента.
        ch_exec_ok(client, "SYSTEM FLUSH LOGS").await;
        let (_, edge_cnt) = ch_exec(
            client,
            &format!(
                "SELECT count() FROM system.query_log \
                 WHERE type = 'QueryFinish' AND query_kind = 'Insert' \
                 AND query_id LIKE 'rouse-edge-%' \
                 AND query LIKE '%{db}%'"
            ),
        )
        .await;
        if edge_cnt.trim() != "3" {
            let (_, sample_qids) = ch_exec(
                client,
                &format!(
                    "SELECT groupArray((query_id, substring(query, 1, 80))) FROM system.query_log \
                     WHERE event_time > now() - INTERVAL 5 MINUTE AND query LIKE '%{db}%' \
                     AND query_kind = 'Insert' AND type = 'QueryFinish' FORMAT JSONCompact"
                ),
            )
            .await;
            return Err(format!(
                "ожидались 3 INSERT через Edge (`rouse-edge-%`), получено {edge_cnt:?}; лог: {sample_qids}"
            ));
        }
        Ok(())
    }
    .await;

    edge.shutdown().await;
    res
}
