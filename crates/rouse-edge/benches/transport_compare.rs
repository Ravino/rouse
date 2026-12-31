//! Сравнительный бенчмарк M10: `grpc-http2` vs `tcp-meow` при одинаковых payload и кредитах.
//!
//! Запуск: `cargo bench -p rouse-edge --bench transport_compare -- --sample-size 15 --warm-up-time 0.3 --measurement-time 1 --noplot`
//!
//! Измеряет на прогретых соединениях:
//! - throughput (батчей/с, MiB/с) через Criterion;
//! - wire-overhead на кадр (байты TCP c2s + s2c сверх полезной нагрузки) через прозрачный прокси;
//! - аллокации на кадр (глобальный counting allocator);
//! - p50/p95/p99 латентности ACK (одиночный батч на прогретом соединении);
//! - TCP HOL blocking (латентность 4 KiB вслед за 4 MiB);
//! - стоимость handshake + первого ACK на холодном соединении.

// В бенчмарке допускается `unsafe` только в `CountingAlloc` для подсчёта аллокаций на кадр;
// весь продуктовый код крейтов Rouse остаётся под `#![forbid(unsafe_code)]`.
#![allow(unsafe_code)]

use std::alloc::{GlobalAlloc, Layout, System};
use std::convert::Infallible;
use std::hint::black_box;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use http_body_util::Full;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use rouse_core::{
    AckStatus, BatchId, BatchMetadata, BundleHash, Compression, CreditGrant, DeliveryAck,
    Generation, PayloadFormat, RouteTarget, SchemaId,
};
use rouse_edge::{EdgeConfig, EdgeServer};
use rouse_proto::meow::{MAGIC, MeowFrame};
use rouse_proto::v1;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

const CREDITS: u32 = 64;
const PIPELINE: usize = 64;

static ALLOC_COUNT: AtomicU64 = AtomicU64::new(0);

struct CountingAlloc;

// SAFETY: `CountingAlloc` только инкрементирует атомарный счётчик и делегирует
// выделение/освобождение/перевыделение системному аллокатору `System` без изменения layout.
unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
        // SAFETY: делегируем системному аллокатору с тем же layout.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: делегируем системному аллокатору.
        unsafe { System.dealloc(ptr, layout) };
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
        // SAFETY: делегируем системному аллокатору.
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static GLOBAL_ALLOC: CountingAlloc = CountingAlloc;

fn sample_meta(rows: u64) -> BatchMetadata {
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
        row_count: rows,
        uncompressed_bytes: rows * 16,
        created_at_unix_ms: 1,
        pinned_route: None,
    }
}

struct CountingProxy {
    addr: SocketAddr,
    c2s: Arc<AtomicU64>,
    s2c: Arc<AtomicU64>,
    cancel: CancellationToken,
}

impl CountingProxy {
    async fn start(target: SocketAddr) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let c2s = Arc::new(AtomicU64::new(0));
        let s2c = Arc::new(AtomicU64::new(0));
        let cancel = CancellationToken::new();
        let child = cancel.child_token();
        let (c2s_task, s2c_task) = (Arc::clone(&c2s), Arc::clone(&s2c));
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = child.cancelled() => break,
                    accepted = listener.accept() => {
                        let Ok((mut client, _)) = accepted else { continue };
                        let Ok(mut upstream) = TcpStream::connect(target).await else { continue };
                        let _ = client.set_nodelay(true);
                        let _ = upstream.set_nodelay(true);
                        let c = Arc::clone(&c2s_task);
                        let s = Arc::clone(&s2c_task);
                        tokio::spawn(async move {
                            let (mut cr, mut cw) = client.split();
                            let (mut ur, mut uw) = upstream.split();
                            let fwd = async move {
                                let mut buf = [0u8; 64 * 1024];
                                loop {
                                    let n = match cr.read(&mut buf).await { Ok(0) | Err(_) => break, Ok(n) => n };
                                    c.fetch_add(n as u64, Ordering::Relaxed);
                                    if uw.write_all(&buf[..n]).await.is_err() { break; }
                                }
                                let _ = uw.shutdown().await;
                            };
                            let rev = async move {
                                let mut buf = [0u8; 64 * 1024];
                                loop {
                                    let n = match ur.read(&mut buf).await { Ok(0) | Err(_) => break, Ok(n) => n };
                                    s.fetch_add(n as u64, Ordering::Relaxed);
                                    if cw.write_all(&buf[..n]).await.is_err() { break; }
                                }
                                let _ = cw.shutdown().await;
                            };
                            tokio::join!(fwd, rev);
                        });
                    }
                }
            }
        });
        Self {
            addr,
            c2s,
            s2c,
            cancel,
        }
    }

    fn snapshot(&self) -> (u64, u64) {
        (
            self.c2s.load(Ordering::Relaxed),
            self.s2c.load(Ordering::Relaxed),
        )
    }

    fn reset(&self) {
        self.c2s.store(0, Ordering::Relaxed);
        self.s2c.store(0, Ordering::Relaxed);
    }
}

impl Drop for CountingProxy {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

enum BenchClient {
    Grpc {
        _channel: tonic::transport::Channel,
        out_tx: mpsc::Sender<v1::StreamRequest>,
        incoming: Box<tonic::Streaming<v1::StreamResponse>>,
    },
    Meow {
        out_tx: mpsc::Sender<MeowFrame>,
        resp_rx: mpsc::Receiver<MeowFrame>,
        _tasks: (JoinHandle<()>, JoinHandle<()>),
    },
}

impl BenchClient {
    async fn connect_grpc(addr: SocketAddr) -> Self {
        let channel = tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        let mut client = v1::rouse_edge_client::RouseEdgeClient::new(channel.clone());
        let (out_tx, out_rx) = mpsc::channel(256);
        let incoming = client
            .stream(tokio_stream::wrappers::ReceiverStream::new(out_rx))
            .await
            .unwrap()
            .into_inner();
        let mut this = Self::Grpc {
            _channel: channel,
            out_tx,
            incoming: Box::new(incoming),
        };
        let _ = this.recv_grant().await;
        this
    }

    async fn connect_meow(addr: SocketAddr) -> Self {
        let mut sock = TcpStream::connect(addr).await.unwrap();
        let _ = sock.set_nodelay(true);
        sock.write_all(&MAGIC).await.unwrap();
        let (mut rd, mut wr) = sock.into_split();
        let (tx_out, mut rx_out) = mpsc::channel::<MeowFrame>(256);
        let (tx_in, rx_in) = mpsc::channel::<MeowFrame>(256);
        let writer = tokio::spawn(async move {
            let mut buf = BytesMut::new();
            let mut scratch = Vec::new();
            while let Some(frame) = rx_out.recv().await {
                frame.encode_with_scratch(&mut buf, &mut scratch).unwrap();
                if wr.write_all(&buf).await.is_err() {
                    break;
                }
                buf.clear();
            }
        });
        let reader = tokio::spawn(async move {
            let mut buf = BytesMut::with_capacity(64 * 1024);
            let mut tmp = [0u8; 64 * 1024];
            loop {
                let n = match rd.read(&mut tmp).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => n,
                };
                buf.extend_from_slice(&tmp[..n]);
                while let Ok(Some((frame, used))) = MeowFrame::decode(&buf, 64 << 20) {
                    let _ = buf.split_to(used);
                    if tx_in.send(frame).await.is_err() {
                        return;
                    }
                }
            }
        });
        let mut this = Self::Meow {
            out_tx: tx_out,
            resp_rx: rx_in,
            _tasks: (writer, reader),
        };
        let _ = this.recv_grant().await;
        this
    }

    async fn recv_grant(&mut self) -> CreditGrant {
        match self {
            Self::Grpc { incoming, .. } => {
                let frame = incoming.message().await.unwrap().unwrap();
                match frame.body.unwrap() {
                    v1::stream_response::Body::Grant(g) => CreditGrant {
                        max_in_flight_batches: g.max_in_flight_batches,
                        max_in_flight_bytes: g.max_in_flight_bytes,
                        sequence: g.sequence,
                    },
                    _ => panic!("ожидался Grant"),
                }
            }
            Self::Meow { resp_rx, .. } => match resp_rx.recv().await.unwrap() {
                MeowFrame::Grant(g) => g,
                _ => panic!("ожидался Grant"),
            },
        }
    }

    async fn send_batch(&mut self, sequence: u64, payload: Bytes) {
        let metadata = sample_meta(100);
        let sql_query = format!(
            "INSERT INTO {} SETTINGS insert_deduplication_token = '{}' FORMAT RowBinary",
            metadata.stream,
            metadata.batch_id.dedup_token()
        );
        match self {
            Self::Grpc { out_tx, .. } => {
                out_tx
                    .send(v1::StreamRequest {
                        body: Some(v1::stream_request::Body::Batch(v1::BatchFrame {
                            metadata: Some((&metadata).into()),
                            payload: payload.to_vec(),
                            sequence,
                            traceparent: String::new(),
                            tracestate: String::new(),
                            sql_query: sql_query.clone(),
                            query_params: Vec::new(),
                        })),
                    })
                    .await
                    .unwrap();
            }
            Self::Meow { out_tx, .. } => {
                out_tx
                    .send(MeowFrame::Batch {
                        sequence,
                        metadata,
                        payload,
                        sql_query,
                        query_params: Vec::new(),
                    })
                    .await
                    .unwrap();
            }
        }
    }

    async fn recv_ack(&mut self) -> (u64, DeliveryAck) {
        match self {
            Self::Grpc { incoming, .. } => {
                let frame = incoming.message().await.unwrap().unwrap();
                match frame.body.unwrap() {
                    v1::stream_response::Body::Ack(a) => {
                        let sa = rouse_proto::StreamDeliveryAck::try_from(a).unwrap();
                        (sa.sequence, sa.ack)
                    }
                    _ => panic!("ожидался Ack"),
                }
            }
            Self::Meow { resp_rx, .. } => match resp_rx.recv().await.unwrap() {
                MeowFrame::Ack { sequence, ack } => (sequence, ack),
                _ => panic!("ожидался Ack"),
            },
        }
    }

    async fn recv_ack_for(&mut self, expected_sequence: u64) -> DeliveryAck {
        loop {
            let (seq, ack) = self.recv_ack().await;
            if seq == expected_sequence {
                return ack;
            }
        }
    }

    async fn run_pipeline(&mut self, count: usize, payload_size: usize) {
        let payload = Bytes::from(vec![7u8; payload_size]);
        let mut acked = 0usize;
        for base in (0..count).step_by(CREDITS as usize) {
            let window = (count - base).min(CREDITS as usize);
            for i in 0..window {
                self.send_batch((base + i + 1) as u64, payload.clone())
                    .await;
            }
            for _ in 0..window {
                let (_, ack) = self.recv_ack().await;
                assert_eq!(
                    ack.status,
                    AckStatus::Delivered,
                    "unexpected ack: status={:?} http={:?} ch={:?} msg={}",
                    ack.status,
                    ack.http_status,
                    ack.clickhouse_code,
                    ack.message
                );
                acked += 1;
            }
        }
        assert_eq!(acked, count);
    }

    async fn run_single_rtt(&mut self, sequence: &mut u64, payload: Bytes) -> Duration {
        let start = Instant::now();
        *sequence += 1;
        self.send_batch(*sequence, payload).await;
        let ack = self.recv_ack_for(*sequence).await;
        assert_eq!(ack.status, AckStatus::Delivered);
        start.elapsed()
    }
}

fn percentile(sorted: &[Duration], p: f64) -> Duration {
    if sorted.is_empty() {
        return Duration::ZERO;
    }
    let idx = ((sorted.len() as f64 * p).ceil() as usize)
        .saturating_sub(1)
        .min(sorted.len() - 1);
    sorted[idx]
}

struct TransportSummary {
    name: &'static str,
    size: usize,
    bytes_per_frame: f64,
    allocs_per_frame: f64,
    batches_per_sec: f64,
    mib_per_sec: f64,
    p50_us: u64,
    p95_us: u64,
    p99_us: u64,
    hol_4kib_after_4mib_us: u64,
    handshake_ms: f64,
}

fn bench_throughput(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let ch_listener = rt.block_on(TcpListener::bind("127.0.0.1:0")).unwrap();
    let ch_addr = ch_listener.local_addr().unwrap();
    let _ch_cancel = CancellationToken::new();
    rt.spawn(async move {
        loop {
            let Ok((stream, _)) = ch_listener.accept().await else {
                continue;
            };
            tokio::spawn(async move {
                let svc = service_fn(|req: Request<hyper::body::Incoming>| async {
                    let _body = http_body_util::BodyExt::collect(req.into_body()).await;
                    let mut resp = Response::new(Full::new(Bytes::new()));
                    resp.headers_mut().insert(
                        "x-clickhouse-summary",
                        "{\"written_rows\":\"100\",\"elapsed_ns\":\"1000\"}"
                            .parse()
                            .unwrap(),
                    );
                    Ok::<_, Infallible>(resp)
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), svc)
                    .await;
            });
        }
    });

    let mut cfg = EdgeConfig::default_with_upstream(format!("http://{ch_addr}"));
    cfg.listen = "127.0.0.1:0".parse().unwrap();
    cfg.listen_meow = Some("127.0.0.1:0".parse().unwrap());
    cfg.max_concurrent_requests = CREDITS as usize;
    cfg.max_in_flight_batches = CREDITS;
    cfg.max_in_flight_bytes = 256 << 20;
    cfg.max_batch_bytes = 8 << 20;
    let server = rt.block_on(EdgeServer::bind(cfg)).unwrap();
    let handle = server.handle();
    let edge_cancel = CancellationToken::new();
    let child = edge_cancel.child_token();
    rt.spawn(async move { server.run(child).await });

    let grpc_proxy = rt.block_on(CountingProxy::start(handle.http_addr));
    let meow_proxy = rt.block_on(CountingProxy::start(handle.meow_addr.unwrap()));

    let mut group = c.benchmark_group("throughput");
    for (transport, proxy) in [("grpc-http2", &grpc_proxy), ("tcp-meow", &meow_proxy)] {
        for size in [4 * 1024usize, 64 * 1024, 1024 * 1024] {
            let mut client = rt.block_on(async {
                if transport == "grpc-http2" {
                    BenchClient::connect_grpc(proxy.addr).await
                } else {
                    BenchClient::connect_meow(proxy.addr).await
                }
            });
            group.throughput(Throughput::Elements(PIPELINE as u64));
            group.throughput(Throughput::Bytes((PIPELINE * size) as u64));
            group.bench_function(format!("{transport}/{size}B"), |b| {
                b.iter(|| rt.block_on(client.run_pipeline(PIPELINE, black_box(size))))
            });
        }
    }
    group.finish();

    // Дополнительные метрики: wire-overhead, allocations, RTT, HOL и handshake.
    let mut summaries = Vec::new();
    for (name, proxy) in [("grpc-http2", &grpc_proxy), ("tcp-meow", &meow_proxy)] {
        for size in [4 * 1024usize, 64 * 1024, 1024 * 1024] {
            let mut client = rt.block_on(async {
                if name == "grpc-http2" {
                    BenchClient::connect_grpc(proxy.addr).await
                } else {
                    BenchClient::connect_meow(proxy.addr).await
                }
            });
            // Прогрев.
            rt.block_on(client.run_pipeline(PIPELINE, size));
            proxy.reset();
            ALLOC_COUNT.store(0, Ordering::Relaxed);
            let start = Instant::now();
            rt.block_on(client.run_pipeline(PIPELINE, size));
            let elapsed = start.elapsed().as_secs_f64();
            let allocs = ALLOC_COUNT.load(Ordering::Relaxed);
            let (c2s, s2c) = proxy.snapshot();
            let payload_total = (PIPELINE * size) as u64;
            let batches_per_sec = PIPELINE as f64 / elapsed;
            let mib_per_sec = (payload_total as f64 / (1024.0 * 1024.0)) / elapsed;

            let mut seq = 1000u64;
            let payload = Bytes::from(vec![1u8; size]);
            let mut rtts = Vec::new();
            for _ in 0..100 {
                rtts.push(rt.block_on(client.run_single_rtt(&mut seq, payload.clone())));
            }
            rtts.sort();

            let big = Bytes::from(vec![3u8; 4 * 1024 * 1024]);
            seq += 1;
            let big_seq = seq;
            rt.block_on(client.send_batch(big_seq, big));
            seq += 1;
            let small_seq = seq;
            let hol = rt.block_on(async {
                let start = Instant::now();
                client
                    .send_batch(small_seq, Bytes::from(vec![1u8; 4096]))
                    .await;
                let ack = client.recv_ack_for(small_seq).await;
                assert_eq!(ack.status, AckStatus::Delivered);
                start.elapsed()
            });

            summaries.push(TransportSummary {
                name,
                size,
                bytes_per_frame: (c2s + s2c).saturating_sub(payload_total) as f64 / PIPELINE as f64,
                allocs_per_frame: allocs as f64 / PIPELINE as f64,
                batches_per_sec,
                mib_per_sec,
                p50_us: percentile(&rtts, 0.50).as_micros() as u64,
                p95_us: percentile(&rtts, 0.95).as_micros() as u64,
                p99_us: percentile(&rtts, 0.99).as_micros() as u64,
                hol_4kib_after_4mib_us: hol.as_micros() as u64,
                handshake_ms: 0.0,
            });
        }
    }

    // Стоимость холодного подключения + первый ACK.
    let mut handshakes: std::collections::BTreeMap<&str, Vec<f64>> = Default::default();
    for name in ["grpc-http2", "tcp-meow"] {
        let proxy = if name == "grpc-http2" {
            &grpc_proxy
        } else {
            &meow_proxy
        };
        for _ in 0..20 {
            let start = Instant::now();
            let mut client = rt.block_on(async {
                if name == "grpc-http2" {
                    BenchClient::connect_grpc(proxy.addr).await
                } else {
                    BenchClient::connect_meow(proxy.addr).await
                }
            });
            rt.block_on(client.run_single_rtt(&mut 0, Bytes::from(vec![1u8; 4096])));
            handshakes
                .entry(name)
                .or_default()
                .push(start.elapsed().as_secs_f64() * 1000.0);
        }
    }
    for s in &mut summaries {
        let vals = &handshakes[s.name];
        s.handshake_ms = vals.iter().sum::<f64>() / vals.len() as f64;
    }

    println!("\n=== M10 Transport Comparison (loopback, credits={CREDITS}) ===");
    println!(
        "| Transport | Payload | Wire overhead (B/frame) | Allocs/frame | Throughput (batch/s) | Throughput (MiB/s) | ACK p50 (us) | p95 (us) | p99 (us) | HOL 4K after 4M (us) | Handshake+ACK (ms) |"
    );
    println!("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|");
    let mut json = String::from("[\n");
    for (i, s) in summaries.iter().enumerate() {
        println!(
            "| {} | {} | {:.1} | {:.1} | {:.0} | {:.1} | {} | {} | {} | {} | {:.2} |",
            s.name,
            if s.size >= 1024 * 1024 {
                "1 MiB".to_owned()
            } else {
                format!("{} KiB", s.size / 1024)
            },
            s.bytes_per_frame,
            s.allocs_per_frame,
            s.batches_per_sec,
            s.mib_per_sec,
            s.p50_us,
            s.p95_us,
            s.p99_us,
            s.hol_4kib_after_4mib_us,
            s.handshake_ms
        );
        if i > 0 {
            json.push_str(",\n");
        }
        json.push_str(&format!(
            "  {{\"transport\":\"{}\",\"payload_bytes\":{},\"wire_overhead_per_frame\":{:.2},\"allocs_per_frame\":{:.2},\"batches_per_sec\":{:.1},\"mib_per_sec\":{:.2},\"p50_us\":{},\"p95_us\":{},\"p99_us\":{},\"hol_4kib_after_4mib_us\":{},\"handshake_ms\":{:.3}}}",
            s.name, s.size, s.bytes_per_frame, s.allocs_per_frame, s.batches_per_sec, s.mib_per_sec, s.p50_us, s.p95_us, s.p99_us, s.hol_4kib_after_4mib_us, s.handshake_ms
        ));
    }
    json.push_str("\n]\n");
    let out_dir = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"));
    let _ = std::fs::create_dir_all(out_dir);
    let _ = std::fs::write(out_dir.join("m10_bench_results.json"), json);

    edge_cancel.cancel();
}

criterion_group!(benches, bench_throughput);
criterion_main!(benches);
