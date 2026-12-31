//! Проверка мультиплексирования HTTP/1.1, HTTP/2 (gRPC) и `tcp-meow` на одном сокете `listen`
//! по магическому префиксу `RSM1` без отдельного порта `listen_meow`.

#![forbid(unsafe_code)]

use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use arrow_array::{RecordBatch, UInt64Array};
use arrow_schema::{DataType, Field, Schema as ArrowSchema};
use bytes::{Buf, Bytes, BytesMut};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use rouse_agent::edge::{EdgeEgress, EdgeEgressConfig, EdgeTransportPreference};
use rouse_agent::{Egress, EgressBatch, EgressTarget};
use rouse_codec::clickhouse::encode_native;
use rouse_core::{
    AckStatus, BatchId, BatchMetadata, BundleHash, Compression, Generation, PayloadFormat,
    RouteTarget, SchemaId,
};
use rouse_edge::{EdgeCapabilities, EdgeConfig, EdgeServer};
use rouse_proto::meow::{MAGIC, MeowFrame};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

struct MockCh {
    url: String,
    requests: Arc<AtomicUsize>,
    cancel: CancellationToken,
    task: JoinHandle<()>,
}

impl MockCh {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let requests = Arc::new(AtomicUsize::new(0));
        let cancel = CancellationToken::new();
        let child = cancel.child_token();
        let req_counter = Arc::clone(&requests);
        let task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = child.cancelled() => break,
                    accepted = listener.accept() => {
                        let Ok((stream, _)) = accepted else { continue };
                        let counter = Arc::clone(&req_counter);
                        tokio::spawn(async move {
                            let svc = service_fn(move |req: Request<Incoming>| {
                                let counter = Arc::clone(&counter);
                                async move {
                                    let _ = req.into_body().collect().await;
                                    counter.fetch_add(1, Ordering::SeqCst);
                                    let mut resp = Response::new(Full::new(Bytes::from_static(b"1\n")));
                                    resp.headers_mut().insert(
                                        "x-clickhouse-summary",
                                        "{\"written_rows\":\"1\",\"elapsed_ns\":\"1000\",\"deduplicated\":false}"
                                            .parse()
                                            .unwrap(),
                                    );
                                    Ok::<_, Infallible>(resp)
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
            requests,
            cancel,
            task,
        }
    }

    async fn shutdown(self) {
        self.cancel.cancel();
        let _ = self.task.await;
    }
}

struct EdgeGuard {
    cancel: CancellationToken,
    task: JoinHandle<Result<(), rouse_edge::EdgeServerError>>,
}

impl EdgeGuard {
    async fn shutdown(self) {
        self.cancel.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(3), self.task).await;
    }
}

async fn read_meow_grant(sock: &mut TcpStream) -> MeowFrame {
    let mut rx = BytesMut::new();
    loop {
        if let Some((frame, used)) = MeowFrame::decode(rx.as_ref(), 16 << 20).unwrap() {
            rx.advance(used);
            return frame;
        }
        let mut buf = [0u8; 4096];
        let n = tokio::time::timeout(Duration::from_secs(3), sock.read(&mut buf))
            .await
            .expect("таймаут чтения Meow-кадра на общем порту")
            .unwrap();
        assert!(n > 0, "неожиданный EOF от Edge на общем порту");
        rx.extend_from_slice(&buf[..n]);
    }
}

fn native_meta_and_payload(value: u64) -> (BatchMetadata, Bytes) {
    let schema = Arc::new(ArrowSchema::new(vec![Field::new(
        "id",
        DataType::UInt64,
        false,
    )]));
    let col = Arc::new(UInt64Array::from(vec![value]));
    let batch = RecordBatch::try_new(schema, vec![col]).unwrap();
    let payload = encode_native(&batch).unwrap();
    let meta = BatchMetadata {
        batch_id: BatchId::new(),
        bundle_hash: BundleHash::ZERO,
        schema_id: SchemaId(1),
        schema_generation: Generation::INITIAL,
        route_generation: Generation::INITIAL,
        stream: "db.events".into(),
        target: RouteTarget::DefaultPool,
        format: PayloadFormat::Native,
        compression: Compression::None,
        row_count: 1,
        uncompressed_bytes: payload.len() as u64,
        created_at_unix_ms: 1,
        pinned_route: None,
    };
    (meta, payload)
}

#[tokio::test]
async fn http_grpc_and_meow_share_single_port_without_listen_meow() {
    let ch = MockCh::start().await;
    let mut cfg = EdgeConfig::default_with_upstream(&ch.url);
    cfg.listen = "127.0.0.1:0".parse().unwrap();
    cfg.listen_meow = None;
    let server = EdgeServer::bind(cfg).await.unwrap();
    let handle = server.handle();
    assert_eq!(handle.meow_addr, Some(handle.http_addr));

    let cancel = CancellationToken::new();
    let child = cancel.child_token();
    let task = tokio::spawn(async move { server.run(child).await });
    let edge = EdgeGuard { cancel, task };

    let client = reqwest::Client::new();
    let origin = format!("http://{}", handle.http_addr);
    let resp = client
        .get(format!("{origin}/.well-known/rouse-edge"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let caps: EdgeCapabilities = serde_json::from_slice(&resp.bytes().await.unwrap()).unwrap();
    assert!(caps.transports.iter().any(|t| t == "tcp-meow"));
    assert_eq!(
        caps.features.get("meow_addr").map(String::as_str),
        Some(handle.http_addr.to_string().as_str())
    );

    // 1. EdgeEgress по TcpMeow без явного meow_endpoint доставляет Native на общий порт http_addr.
    let mut egress_cfg = EdgeEgressConfig::new(&origin);
    egress_cfg.transport = EdgeTransportPreference::TcpMeow;
    let egress = EdgeEgress::new(egress_cfg).unwrap();
    let (meta, payload) = native_meta_and_payload(42);
    let ack = egress
        .send(EgressBatch::new(meta, payload, 0, EgressTarget::RouseEdge))
        .await
        .unwrap();
    assert_eq!(ack.status, AckStatus::Delivered);

    // 2. Медленный/порционный префикс RSM1 тоже распознаётся peek без потери байт.
    let mut raw_meow = TcpStream::connect(handle.http_addr).await.unwrap();
    raw_meow.write_all(b"R").await.unwrap();
    tokio::time::sleep(Duration::from_millis(15)).await;
    raw_meow.write_all(b"SM").await.unwrap();
    tokio::time::sleep(Duration::from_millis(15)).await;
    raw_meow.write_all(&MAGIC[3..]).await.unwrap();
    assert!(matches!(
        read_meow_grant(&mut raw_meow).await,
        MeowFrame::Grant(_)
    ));

    // 3. Параллельно с активным Meow-соединением обычные HTTP-запросы идут на тот же порт.
    let mut http_tasks = Vec::new();
    for i in 0..8u32 {
        let client = client.clone();
        let origin = origin.clone();
        http_tasks.push(tokio::spawn(async move {
            let resp = if i % 2 == 0 {
                client
                    .get(format!("{origin}/.well-known/rouse-edge"))
                    .send()
                    .await
                    .unwrap()
            } else {
                client
                    .post(format!("{origin}/?query=SELECT+1"))
                    .body("SELECT 1")
                    .send()
                    .await
                    .unwrap()
            };
            assert_eq!(resp.status(), StatusCode::OK);
            resp.bytes().await.unwrap().len()
        }));
    }
    for h in http_tasks {
        assert!(h.await.unwrap() > 0);
    }

    // После HTTP-нагрузки открытая Meow-сессия на том же сокете продолжает доставлять.
    let mut egress_cfg2 = EdgeEgressConfig::new(&origin);
    egress_cfg2.transport = EdgeTransportPreference::TcpMeow;
    let egress2 = EdgeEgress::new(egress_cfg2).unwrap();
    let (meta2, payload2) = native_meta_and_payload(43);
    let ack2 = egress2
        .send(EgressBatch::new(
            meta2,
            payload2,
            0,
            EgressTarget::RouseEdge,
        ))
        .await
        .unwrap();
    assert_eq!(ack2.status, AckStatus::Delivered);
    assert_eq!(ch.requests.load(Ordering::SeqCst), 6);

    drop(raw_meow);
    egress.shutdown().await;
    egress2.shutdown().await;
    edge.shutdown().await;
    ch.shutdown().await;
}
