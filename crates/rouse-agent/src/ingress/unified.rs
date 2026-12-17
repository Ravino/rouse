//! Единый TCP-диспетчер `listen_unified`: HTTP/1.1 и gRPC (HTTP/2 prior knowledge)
//! на одном порту без дополнительного прокси.
//!
//! Классификация протокола выполняется по первым байтам (`peek` без извлечения): только
//! 24-байтный preface HTTP/2 prior knowledge направляется в tonic gRPC. Клиентские
//! `Upgrade: h2c` намеренно не согласовываются и обслуживаются как обычный HTTP/1.1.

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, mpsc};
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use super::{IngressCore, grpc, http};

/// Префикс HTTP/2 prior knowledge (RFC 9113, раздел 3.5).
const HTTP2_PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
/// Общий таймаут распознавания протокола, чтобы «молчащий» клиент не удерживал задачу вечно.
const PREFACE_TIMEOUT: Duration = Duration::from_secs(10);
/// Пауза перед повторным `peek` при частичном совпадении preface: поскольку `peek` не извлекает
/// байты, сокет остаётся готовым к чтению и немедленный повторный вызов дал бы busy-loop на CPU.
const PARTIAL_PREFACE_DELAY: Duration = Duration::from_millis(2);
/// Ёмкость очереди уже классифицированных gRPC-соединений перед передачей в tonic.
const GRPC_PENDING_CAPACITY: usize = 128;
/// Пауза перед повторным `accept` после временной ошибки сокета (например, `EMFILE`/`ECONNABORTED`),
/// чтобы не падать целиком и не создавать busy-loop при исчерпании файловых дескрипторов.
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(50);
/// Минимальный лимит одновременных соединений единого входа.
const MIN_UNIFIED_CONNECTIONS: usize = 256;
/// Коэффициент запаса лимита соединений относительно `max_in_flight_requests`: на один слот
/// запроса может приходиться несколько keep-alive соединений и молчащих клиентов до preface.
const CONNECTIONS_PER_IN_FLIGHT: usize = 8;

/// Запускает единый TCP-диспетчер и вложенный tonic gRPC-сервер до отмены `cancel`.
///
/// Одновременно обслуживается не более `8 * max_in_flight_requests` (минимум 256) соединений;
/// соединения сверх лимита немедленно закрываются до создания задачи. Ошибки `accept`
/// логируются с backoff и не останавливают слушатель.
pub(super) async fn serve_unified(
    listener: TcpListener,
    core: IngressCore,
    cancel: CancellationToken,
) -> Result<(), io::Error> {
    let max_connections = core
        .max_in_flight_requests()
        .saturating_mul(CONNECTIONS_PER_IN_FLIGHT)
        .max(MIN_UNIFIED_CONNECTIONS);
    serve_unified_with_limit(listener, core, cancel, max_connections).await
}

async fn serve_unified_with_limit(
    listener: TcpListener,
    core: IngressCore,
    cancel: CancellationToken,
    max_connections: usize,
) -> Result<(), io::Error> {
    let local_addr = listener.local_addr()?;
    let tracker = TaskTracker::new();
    let (grpc_tx, grpc_rx) = mpsc::channel::<io::Result<TcpStream>>(GRPC_PENDING_CAPACITY);
    let conn_sem = Arc::new(Semaphore::new(max_connections.max(1)));

    let grpc_core = core.clone();
    let grpc_cancel = cancel.child_token();
    tracker.spawn(async move {
        let max_decoding_bytes =
            grpc::max_grpc_decoding_bytes(grpc_core.config_max_ingress_bytes());
        if let Err(err) = grpc::serve_grpc_with_incoming(
            grpc_core,
            max_decoding_bytes,
            ReceiverStream::new(grpc_rx),
            grpc_cancel,
        )
        .await
        {
            tracing::error!(error = %err, "gRPC сервер unified ingress завершился с ошибкой");
        }
    });

    tracing::info!(listen = %local_addr, max_connections, "unified TCP ingress (HTTP/1.1 + gRPC) запущен");
    let mut tasks = tokio::task::JoinSet::new();
    loop {
        tokio::select! {
            _ = cancel.cancelled() => break,
            accept = listener.accept() => {
                let (stream, peer) = match accept {
                    Ok(conn) => conn,
                    Err(err) => {
                        tracing::warn!(error = %err, "ошибка accept unified ingress, повтор после backoff");
                        tokio::select! {
                            _ = cancel.cancelled() => break,
                            _ = tokio::time::sleep(ACCEPT_ERROR_BACKOFF) => continue,
                        }
                    }
                };
                // Семафор соединений (не request_sem) удерживается до конца dispatch, чтобы
                // keep-alive соединения не блокировали чужие запросы, а молчащие клиенты
                // не плодили задачи и не исчерпывали FD/память.
                let Ok(permit) = Arc::clone(&conn_sem).try_acquire_owned() else {
                    tracing::debug!(%peer, "превышен лимит соединений unified ingress, соединение закрыто");
                    drop(stream);
                    continue;
                };
                let conn_core = core.clone();
                let conn_grpc_tx = grpc_tx.clone();
                let conn_cancel = cancel.child_token();
                tasks.spawn(async move {
                    let _permit = permit;
                    dispatch(stream, peer, conn_core, conn_grpc_tx, conn_cancel).await;
                });
            }
            Some(res) = tasks.join_next(), if !tasks.is_empty() => {
                if let Err(err) = res {
                    tracing::debug!(error = %err, "задача unified-соединения завершилась с ошибкой");
                }
            }
        }
    }

    // Сначала закрываем корневой отправитель и ждём задачи классификации, чтобы освободить
    // их клоны `grpc_tx`: после этого ReceiverStream получит EOF, и tonic начнёт graceful shutdown.
    drop(grpc_tx);
    while tasks.join_next().await.is_some() {}
    tracker.close();
    tracker.wait().await;
    Ok(())
}

async fn dispatch(
    stream: TcpStream,
    peer: SocketAddr,
    core: IngressCore,
    grpc_tx: mpsc::Sender<io::Result<TcpStream>>,
    cancel: CancellationToken,
) {
    let is_grpc = tokio::select! {
        _ = cancel.cancelled() => return,
        result = tokio::time::timeout(PREFACE_TIMEOUT, peek_is_http2(&stream)) => match result {
            Ok(Ok(is_grpc)) => is_grpc,
            Ok(Err(err)) => {
                tracing::debug!(%peer, error = %err, "ошибка чтения префикса unified ingress");
                return;
            }
            Err(_) => {
                tracing::debug!(%peer, "таймаут ожидания первых байт unified ingress");
                return;
            }
        },
    };

    if is_grpc {
        tokio::select! {
            _ = cancel.cancelled() => {}
            sent = grpc_tx.send(Ok(stream)) => {
                if sent.is_err() {
                    tracing::debug!(%peer, "gRPC сервер unified ingress уже остановлен");
                }
            }
        }
    } else {
        http::serve_http_connection(stream, peer, core, cancel).await;
    }
}

/// Заглядывает в начало потока без извлечения байт и определяет HTTP/2 prior knowledge.
///
/// Если клиент успел прислать лишь часть префикса, совпадающую с началом `PRI * HTTP/2.0...`,
/// продолжает ожидание следующих байт под общим таймаутом вызывающей стороны.
async fn peek_is_http2(stream: &TcpStream) -> io::Result<bool> {
    let mut buf = [0u8; HTTP2_PREFACE.len()];
    loop {
        let n = stream.peek(&mut buf).await?;
        if n == 0 {
            return Ok(false);
        }
        let prefix = &buf[..n];
        if prefix == HTTP2_PREFACE {
            return Ok(true);
        }
        if n < HTTP2_PREFACE.len() && HTTP2_PREFACE.starts_with(prefix) {
            tokio::time::sleep(PARTIAL_PREFACE_DELAY).await;
            continue;
        }
        return Ok(false);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rouse_core::SnapshotStore;
    use rouse_store::{WalConfig, WalOutbox};
    use tempfile::TempDir;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;
    use crate::config::IngressConfig;
    use crate::ingress::IngressMetrics;

    async fn classify_bytes(chunks: &[&[u8]]) -> bool {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let writer = tokio::spawn({
            let chunks: Vec<Vec<u8>> = chunks.iter().map(|c| c.to_vec()).collect();
            async move {
                let mut client = TcpStream::connect(addr).await.unwrap();
                for chunk in chunks {
                    client.write_all(&chunk).await.unwrap();
                    tokio::task::yield_now().await;
                }
            }
        });
        let (server, _) = listener.accept().await.unwrap();
        let is_grpc = peek_is_http2(&server).await.unwrap();
        writer.await.unwrap();
        is_grpc
    }

    #[tokio::test]
    async fn classifies_full_and_fragmented_preface() {
        assert!(classify_bytes(&[HTTP2_PREFACE]).await);
        assert!(classify_bytes(&[b"PRI * ", b"HTTP/2.0\r\n\r\n", b"SM\r\n\r\n"]).await);
        assert!(classify_bytes(&[b"P", b"R", b"I * HTTP/2.0\r\n\r\nSM\r\n\r\n"]).await);
    }

    #[tokio::test]
    async fn classifies_http1_and_garbage_as_http1() {
        assert!(!classify_bytes(&[b"POST /v1/batches HTTP/1.1\r\nhost: localhost\r\n\r\n"]).await);
        assert!(!classify_bytes(&[b"PRI ", b"POST"]).await);
        assert!(!classify_bytes(&[b"\x00\xff\x13garbage"]).await);
        assert!(!classify_bytes(&[b""]).await);
    }

    #[tokio::test]
    async fn silent_client_times_out_without_blocking_listener() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut client = TcpStream::connect(addr).await.unwrap();
        client.write_all(b"PRI * ").await.unwrap();
        let (server, _) = listener.accept().await.unwrap();
        let started = std::time::Instant::now();
        let result = tokio::time::timeout(Duration::from_millis(50), peek_is_http2(&server)).await;
        assert!(result.is_err());
        assert!(started.elapsed() >= Duration::from_millis(50));
    }

    #[tokio::test]
    async fn connection_limit_rejects_excess_sockets_and_keeps_listener_alive() {
        let dir = TempDir::new().unwrap();
        let wal = WalOutbox::open(WalConfig {
            dir: dir.path().to_owned(),
            max_wal_bytes: 4 << 20,
            max_frame_bytes: 4 << 20,
            max_segment_bytes: 64 << 20,
            ..WalConfig::default()
        })
        .await
        .unwrap();
        let core = IngressCore::new(
            wal.clone(),
            Arc::new(SnapshotStore::default()),
            IngressConfig::default(),
            Arc::new(IngressMetrics::default()),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let cancel = CancellationToken::new();
        let server_cancel = cancel.child_token();
        let server = tokio::spawn(serve_unified_with_limit(listener, core, server_cancel, 8));

        // Занимаем весь лимит соединений молчащими клиентами.
        let mut active = Vec::new();
        for _ in 0..8 {
            active.push(TcpStream::connect(addr).await.unwrap());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;

        // Соединения сверх лимита принимаются из backlog и немедленно закрываются без задач.
        for _ in 0..32 {
            let mut excess = TcpStream::connect(addr).await.unwrap();
            let mut buf = [0u8; 1];
            let n = tokio::time::timeout(Duration::from_secs(1), excess.read(&mut buf))
                .await
                .expect(
                    "лишнее соединение должно закрываться сразу, а не висеть до preface-таймаута",
                )
                .unwrap();
            assert_eq!(n, 0, "ожидался немедленный EOF для соединения сверх лимита");
        }

        // После освобождения слотов слушатель жив и снова обслуживает HTTP/1.1.
        drop(active);
        tokio::time::sleep(Duration::from_millis(50)).await;
        let mut client = TcpStream::connect(addr).await.unwrap();
        client
            .write_all(
                b"POST /v1/batches HTTP/1.1\r\nhost: localhost\r\nx-rouse-table: db.events\r\ncontent-length: 0\r\n\r\n",
            )
            .await
            .unwrap();
        let mut resp = [0u8; 128];
        let n = tokio::time::timeout(Duration::from_secs(2), client.read(&mut resp))
            .await
            .expect("слушатель не отвечает после всплеска лишних соединений")
            .unwrap();
        assert!(n > 0);
        assert!(resp[..n].starts_with(b"HTTP/1.1 "));

        cancel.cancel();
        tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .expect("сервер завис при остановке")
            .unwrap()
            .unwrap();
        wal.shutdown().await.unwrap();
    }
}
