//! Интеграционные тесты per-route `routes.<stream>.batching` override и hot-reload порогов
//! в едином post-WAL цикле `DeliveryLoop` через `Router`.

#![cfg(feature = "clickhouse")]

use std::collections::{BTreeMap, BTreeSet};
use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use rouse_agent::BatchingConfig;
use rouse_agent::ch_http::ClickHouseHttpConfig;
use rouse_agent::delivery::{DeliveryConfig, DeliveryLoop};
use rouse_agent::router::{ReplicaClientConfig, Router, RouterConfig};
use rouse_core::{
    BatchId, BatchMetadata, BundleHash, Compression, Generation, PayloadFormat, PoolConfig,
    ReplicaConfig, RouteBatchingOverride, RouteTarget, RuntimeSnapshot, SchemaId, SchemaSnapshot,
    ShardPolicy, SnapshotStore, StreamRoute,
};
use rouse_store::{BodyKind, Durability, InMemoryOutbox, NewOutboxEntry, Outbox, TableQuota};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

struct MockCh {
    url: String,
    queries: Arc<Mutex<Vec<String>>>,
    bodies: Arc<Mutex<Vec<Bytes>>>,
    cancel: CancellationToken,
}

impl MockCh {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let queries = Arc::new(Mutex::new(Vec::new()));
        let bodies = Arc::new(Mutex::new(Vec::new()));
        let cancel = CancellationToken::new();
        let child = cancel.child_token();
        let q = Arc::clone(&queries);
        let b = Arc::clone(&bodies);
        tokio::spawn(async move {
            loop {
                let accepted = tokio::select! {
                    _ = child.cancelled() => break,
                    r = listener.accept() => r,
                };
                let Ok((stream, _)) = accepted else { break };
                let q = Arc::clone(&q);
                let b = Arc::clone(&b);
                tokio::spawn(async move {
                    let svc =
                        hyper::service::service_fn(move |req: Request<hyper::body::Incoming>| {
                            let q = Arc::clone(&q);
                            let b = Arc::clone(&b);
                            async move {
                                let (parts, body) = req.into_parts();
                                let bytes = body.collect().await.unwrap().to_bytes();
                                let raw_q = parts.uri.query().unwrap_or("");
                                let sql = raw_q
                                    .split('&')
                                    .find_map(|pair| pair.strip_prefix("query="))
                                    .map(percent_decode)
                                    .unwrap_or_default();
                                q.lock().unwrap().push(sql);
                                b.lock().unwrap().push(bytes);
                                let body = "";
                                Ok::<_, Infallible>(
                                    Response::builder()
                                        .status(200)
                                        .header("content-length", body.len())
                                        .body(Full::new(Bytes::from_static(b"")))
                                        .unwrap(),
                                )
                            }
                        });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });
        Self {
            url: format!("http://{addr}"),
            queries,
            bodies,
            cancel,
        }
    }
}

impl Drop for MockCh {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'+' {
            out.push(b' ');
            i += 1;
        } else if bytes[i] == b'%' && i + 2 < bytes.len() {
            let hex = |b: u8| match b {
                b'0'..=b'9' => Some(b - b'0'),
                b'a'..=b'f' => Some(b - b'a' + 10),
                b'A'..=b'F' => Some(b - b'A' + 10),
                _ => None,
            };
            if let (Some(hi), Some(lo)) = (hex(bytes[i + 1]), hex(bytes[i + 2])) {
                out.push(hi << 4 | lo);
                i += 3;
            } else {
                out.push(bytes[i]);
                i += 1;
            }
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn route(endpoint: &str, batching: Option<RouteBatchingOverride>) -> StreamRoute {
    StreamRoute {
        storage: rouse_core::StorageBackend::Disk,
        push_schema: None,
        default_pool: "default".to_owned(),
        policy: ShardPolicy::Explicit,
        shards: BTreeMap::new(),
        pools: [(
            "default".to_owned(),
            PoolConfig {
                replicas: vec![ReplicaConfig {
                    endpoint: endpoint.to_owned(),
                    weight: 1,
                }],
                compression: Compression::None,
                max_in_flight: 8,
            },
        )]
        .into_iter()
        .collect(),
        max_outbox_bytes: None,
        max_pending_batches: None,
        schema_validation: false,
        batching,
        durability: None,
    }
}

fn make_snapshot(
    generation: u64,
    endpoint: &str,
    overrides: &[(&str, Option<RouteBatchingOverride>)],
) -> RuntimeSnapshot {
    RuntimeSnapshot {
        generation: Generation(generation),
        bundle_hash: BundleHash::ZERO,
        routes: rouse_core::RouteSnapshot {
            generation: Generation(generation),
            streams: overrides
                .iter()
                .map(|(name, ov)| ((*name).to_owned(), route(endpoint, ov.clone())))
                .collect(),
        },
        schemas: SchemaSnapshot {
            generation: Generation(generation),
            schemas: BTreeMap::new(),
        },
        transforms: Vec::new(),
        created_at_unix_ms: generation as i64 as u64,
    }
}

async fn append_tuple(outbox: &InMemoryOutbox, stream: &str, body: &str) -> BatchId {
    let id = BatchId::new();
    outbox
        .append(NewOutboxEntry {
            metadata: BatchMetadata {
                batch_id: id,
                bundle_hash: BundleHash::ZERO,
                schema_id: SchemaId(0),
                schema_generation: Generation::INITIAL,
                route_generation: Generation::INITIAL,
                stream: stream.to_owned(),
                target: RouteTarget::DefaultPool,
                format: PayloadFormat::RawBytes,
                compression: Compression::None,
                row_count: 1,
                uncompressed_bytes: body.len() as u64,
                created_at_unix_ms: 1,
                pinned_route: None,
            },
            payload: Bytes::from(body.to_owned()),
            durability: Durability::Relaxed,
            table_quota: TableQuota::default(),
            #[cfg(feature = "otel")]
            trace_context: None,
            columns: vec!["id".to_owned()],
            body_kind: BodyKind::ValuesTuples,
        })
        .await
        .unwrap();
    id
}

async fn wait_until<F: FnMut() -> bool>(what: &str, mut cond: F) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !cond() {
        if tokio::time::Instant::now() >= deadline {
            panic!("таймаут ожидания: {what}");
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

fn router_for(store: Arc<SnapshotStore>, ch_url: &str) -> Arc<Router> {
    Arc::new(Router::new(
        store,
        RouterConfig {
            replica_client: ReplicaClientConfig::DirectHttp(ClickHouseHttpConfig::new(
                ch_url, "default", "",
            )),
            ..Default::default()
        },
    ))
}

#[tokio::test]
async fn route_override_disables_or_customizes_batching_over_global_config() {
    let ch = MockCh::start().await;
    let store = Arc::new(SnapshotStore::default());
    let ov_off = RouteBatchingOverride {
        enabled: Some(false),
        ..Default::default()
    };
    let ov_rows = RouteBatchingOverride {
        max_rows: Some(2),
        max_wait_ms: Some(30_000),
        ..Default::default()
    };
    store
        .activate(
            None,
            make_snapshot(
                1,
                &ch.url,
                &[
                    ("db.no_coal", Some(ov_off)),
                    ("db.fast_rows", Some(ov_rows)),
                    ("db.plain", None),
                ],
            ),
        )
        .unwrap();

    let outbox = Arc::new(InMemoryOutbox::new(64 << 20));
    for i in 0..3 {
        append_tuple(&outbox, "db.no_coal", &format!("({i})")).await;
    }
    for i in 10..12 {
        append_tuple(&outbox, "db.fast_rows", &format!("({i})")).await;
    }

    let cancel = CancellationToken::new();
    let router = router_for(Arc::clone(&store), &ch.url);
    let loop_ = DeliveryLoop::new_with_router(
        Arc::clone(&outbox),
        router,
        DeliveryConfig {
            compression: Compression::None,
            idle_poll_interval: Duration::from_millis(5),
            ..Default::default()
        },
        cancel.clone(),
    )
    .unwrap()
    .with_coalesce(BatchingConfig {
        enabled: true,
        max_rows: 1000,
        max_bytes: 64 << 20,
        max_wait_ms: 30_000,
        ..BatchingConfig::default()
    });
    let stats = loop_.stats();
    let handle = tokio::spawn(loop_.run());

    // no_coal (override enabled=false) -> 3 одиночных INSERT, fast_rows -> 1 merged INSERT по max_rows=2.
    wait_until("оба маршрута доставлены", || {
        stats.delivered() == 5
    })
    .await;
    cancel.cancel();
    handle.await.unwrap();

    let queries = ch.queries.lock().unwrap().clone();
    let bodies = ch.bodies.lock().unwrap().clone();
    let no_coal_bodies: Vec<&Bytes> = queries
        .iter()
        .zip(bodies.iter())
        .filter(|(q, _)| q.contains("`no_coal`"))
        .map(|(_, b)| b)
        .collect();
    assert_eq!(
        no_coal_bodies.len(),
        3,
        "override enabled=false: 3 одиночных INSERT"
    );
    for b in &no_coal_bodies {
        let s = std::str::from_utf8(b).unwrap();
        assert!(s.starts_with('(') && !s.contains("),("), "без склейки: {s}");
    }
    let fast_bodies: Vec<&Bytes> = queries
        .iter()
        .zip(bodies.iter())
        .filter(|(q, _)| q.contains("`fast_rows`"))
        .map(|(_, b)| b)
        .collect();
    assert_eq!(
        fast_bodies.len(),
        1,
        "override max_rows=2 склеил 2 кадра в 1 INSERT"
    );
    assert_eq!(fast_bodies[0].as_ref(), b"(10),(11)");
    assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);
}

#[tokio::test]
async fn route_override_enables_batching_when_global_disabled() {
    let ch = MockCh::start().await;
    let store = Arc::new(SnapshotStore::default());
    let ov_on = RouteBatchingOverride {
        enabled: Some(true),
        max_rows: Some(2),
        max_wait_ms: Some(30_000),
        ..Default::default()
    };
    store
        .activate(
            None,
            make_snapshot(
                1,
                &ch.url,
                &[("db.on_only", Some(ov_on)), ("db.plain", None)],
            ),
        )
        .unwrap();

    let outbox = Arc::new(InMemoryOutbox::new(64 << 20));
    append_tuple(&outbox, "db.on_only", "(1)").await;
    append_tuple(&outbox, "db.on_only", "(2)").await;
    append_tuple(&outbox, "db.plain", "(9)").await;

    let cancel = CancellationToken::new();
    let router = router_for(Arc::clone(&store), &ch.url);
    let loop_ = DeliveryLoop::new_with_router(
        Arc::clone(&outbox),
        router,
        DeliveryConfig {
            compression: Compression::None,
            idle_poll_interval: Duration::from_millis(5),
            ..Default::default()
        },
        cancel.clone(),
    )
    .unwrap()
    // Глобально склейка выключена: цикл обязан подняться из-за override на одном маршруте.
    .with_coalesce(BatchingConfig {
        enabled: false,
        ..BatchingConfig::default()
    });
    let stats = loop_.stats();
    let handle = tokio::spawn(loop_.run());
    wait_until("все 3 кадра доставлены", || {
        stats.delivered() == 3
    })
    .await;
    cancel.cancel();
    handle.await.unwrap();

    let bodies = ch.bodies.lock().unwrap().clone();
    assert_eq!(
        bodies.len(),
        2,
        "1 merged INSERT для on_only + 1 одиночный для plain"
    );
    assert!(bodies.iter().any(|b| b.as_ref() == b"(1),(2)"));
    assert!(bodies.iter().any(|b| b.as_ref() == b"(9)"));
}

#[tokio::test]
async fn hot_reload_limits_separate_groups_and_old_group_keeps_its_deadline() {
    let ch = MockCh::start().await;
    let store = Arc::new(SnapshotStore::default());
    let old_ov = RouteBatchingOverride {
        max_rows: Some(100),
        max_wait_ms: Some(1200),
        ..Default::default()
    };
    store
        .activate(None, make_snapshot(1, &ch.url, &[("db.hot", Some(old_ov))]))
        .unwrap();

    let outbox = Arc::new(InMemoryOutbox::new(64 << 20));
    append_tuple(&outbox, "db.hot", "(1)").await;
    append_tuple(&outbox, "db.hot", "(2)").await;

    let cancel = CancellationToken::new();
    let router = router_for(Arc::clone(&store), &ch.url);
    let loop_ = DeliveryLoop::new_with_router(
        Arc::clone(&outbox),
        router,
        DeliveryConfig {
            compression: Compression::None,
            idle_poll_interval: Duration::from_millis(5),
            ..Default::default()
        },
        cancel.clone(),
    )
    .unwrap()
    .with_coalesce(BatchingConfig {
        enabled: true,
        max_rows: 1000,
        max_bytes: 64 << 20,
        max_wait_ms: 30_000,
        ..BatchingConfig::default()
    });
    let stats = loop_.stats();
    let handle = tokio::spawn(loop_.run());

    // Даём старой группе открыться и убеждаемся, что она ещё не отправлена.
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert!(
        ch.bodies.lock().unwrap().is_empty(),
        "старая группа ждёт свой max_rows=100/deadline"
    );

    let new_ov = RouteBatchingOverride {
        max_rows: Some(2),
        max_wait_ms: Some(30_000),
        ..Default::default()
    };
    store
        .activate(None, make_snapshot(2, &ch.url, &[("db.hot", Some(new_ov))]))
        .unwrap();
    append_tuple(&outbox, "db.hot", "(3)").await;
    append_tuple(&outbox, "db.hot", "(4)").await;

    // Новая группа с новым limits_hash (max_rows=2) флашится быстро, НЕ дожидаясь старого дедлайна.
    let t0 = Instant::now();
    wait_until(
        "новая группа (3),(4) слилась по новому max_rows",
        || {
            ch.bodies
                .lock()
                .unwrap()
                .iter()
                .any(|b| b.as_ref() == b"(3),(4)")
        },
    )
    .await;
    assert!(
        t0.elapsed() < Duration::from_millis(700),
        "новая группа не должна ждать старый max_wait_ms"
    );

    // Старая группа с (1),(2) не потеряна и флашится не позднее своего старого дедлайна (1200 мс).
    wait_until(
        "старая группа (1),(2) слита по старому дедлайну",
        || stats.delivered() == 4,
    )
    .await;
    cancel.cancel();
    handle.await.unwrap();

    assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);
    let bodies: BTreeSet<String> = ch
        .bodies
        .lock()
        .unwrap()
        .iter()
        .map(|b| String::from_utf8(b.to_vec()).unwrap())
        .collect();
    assert_eq!(
        bodies.len(),
        2,
        "два отдельных INSERT: старая и новая группа не смешались"
    );
    assert!(bodies.contains("(1),(2)") && bodies.contains("(3),(4)"));
}

#[tokio::test]
async fn hot_reload_enables_route_batching_from_initial_global_disabled() {
    let ch = MockCh::start().await;
    let store = Arc::new(SnapshotStore::default());
    // На старте ни у одного маршрута нет enabled=true, глобально batching.enabled=false -> run_direct.
    let stay_off_ov = RouteBatchingOverride {
        enabled: Some(false),
        ..Default::default()
    };
    store
        .activate(
            None,
            make_snapshot(
                1,
                &ch.url,
                &[
                    ("db.dyn_on", None),
                    ("db.stay_off", Some(stay_off_ov.clone())),
                ],
            ),
        )
        .unwrap();

    let outbox = Arc::new(InMemoryOutbox::new(64 << 20));
    append_tuple(&outbox, "db.stay_off", "(0)").await;

    let cancel = CancellationToken::new();
    let router = router_for(Arc::clone(&store), &ch.url);
    let loop_ = DeliveryLoop::new_with_router(
        Arc::clone(&outbox),
        router,
        DeliveryConfig {
            compression: Compression::None,
            idle_poll_interval: Duration::from_millis(5),
            ..Default::default()
        },
        cancel.clone(),
    )
    .unwrap()
    .with_coalesce(BatchingConfig {
        enabled: false,
        ..BatchingConfig::default()
    });
    let stats = loop_.stats();
    let handle = tokio::spawn(loop_.run());

    // Стартовый режим run_direct: кадр доставлен сразу одиночным INSERT.
    wait_until(
        "стартовый Direct доставил кадр stay_off",
        || stats.delivered() == 1,
    )
    .await;
    assert_eq!(ch.bodies.lock().unwrap().len(), 1);
    let mark = ch.queries.lock().unwrap().len();

    // Hot-reload: только `db.dyn_on` получает batching.enabled=Some(true), max_rows=2.
    let dyn_on_ov = RouteBatchingOverride {
        enabled: Some(true),
        max_rows: Some(2),
        max_wait_ms: Some(30_000),
        ..Default::default()
    };
    store
        .activate(
            None,
            make_snapshot(
                2,
                &ch.url,
                &[
                    ("db.dyn_on", Some(dyn_on_ov)),
                    ("db.stay_off", Some(stay_off_ov)),
                ],
            ),
        )
        .unwrap();

    for body in ["(20)", "(21)", "(22)"] {
        append_tuple(&outbox, "db.stay_off", body).await;
    }
    append_tuple(&outbox, "db.dyn_on", "(10)").await;
    append_tuple(&outbox, "db.dyn_on", "(11)").await;

    // `stay_off` продолжает доставляться мгновенно и поодиночке (не ждёт дедлайн dyn_on 30 с),
    // а `dyn_on` склеивается в 1 merged INSERT из 2 кадров — цикл перешёл без рестарта.
    wait_until(
        "после reload stay_off поодиночке и dyn_on merged",
        || stats.delivered() == 6,
    )
    .await;
    cancel.cancel();
    handle.await.unwrap();

    assert_eq!(outbox.checkpoint().await.unwrap().pending_count, 0);
    let queries = ch.queries.lock().unwrap().clone();
    let bodies = ch.bodies.lock().unwrap().clone();
    let after: Vec<(&String, &Bytes)> = queries[mark..].iter().zip(bodies[mark..].iter()).collect();
    let stay_off: Vec<&Bytes> = after
        .iter()
        .filter(|(q, _)| q.contains("`stay_off`"))
        .map(|(_, b)| *b)
        .collect();
    assert_eq!(
        stay_off.len(),
        3,
        "stay_off доставляется 3 одиночными INSERT"
    );
    let mut stay_bodies: Vec<String> = stay_off
        .iter()
        .map(|b| String::from_utf8(b.to_vec()).unwrap())
        .collect();
    stay_bodies.sort();
    assert_eq!(stay_bodies, ["(20)", "(21)", "(22)"]);

    let dyn_on: Vec<&Bytes> = after
        .iter()
        .filter(|(q, _)| q.contains("`dyn_on`"))
        .map(|(_, b)| *b)
        .collect();
    assert_eq!(dyn_on.len(), 1, "dyn_on склеил (10),(11) в 1 merged INSERT");
    assert_eq!(dyn_on[0].as_ref(), b"(10),(11)");
}
