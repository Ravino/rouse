//! Серверная реализация постоянного TCP-транспорта `tcp-meow`.
//!
//! Одно соединение мультиплексирует множество батчей по `sequence`/`batch_id`.
//! Чтение кадров, выполнение запросов к ClickHouse и запись ACK/кредитов полностью
//! асинхронны: ответы и кредиты не ждут обработки предыдущего кадра (нет HOL на уровне
//! протокола, кроме естественного порядка байт в одном TCP-соединении).

use std::sync::Arc;

use bytes::BytesMut;
use rouse_core::CreditGrant;
use rouse_proto::meow::{LENGTH_PREFIX_SIZE, MAGIC, MeowFrame, TAG_BATCH};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{OwnedSemaphorePermit, mpsc};
use tokio_util::sync::CancellationToken;
use tracing::debug;

use crate::session::{SessionLimits, run_stream_session_with_telemetry};
use crate::telemetry::{BackpressureReason, Direction, Telemetry, Transport};
use crate::{EdgeError, EdgeRequest, EdgeResponse, EdgeStream, UpstreamClient};

const CHANNEL_CAPACITY: usize = 256;
/// Потолок служебных кадров (`Cancel`, `Heartbeat`, `Credits`), не участвующих
/// в байтовом бюджете payload: `Cancel` обязан проходить даже при полностью
/// занятом бюджете stalled-батчами.
const MAX_CONTROL_FRAME_BODY_LEN: usize = 64 * 1024;
/// Размер стекового scratch-буфера для дренирования тела батча при занятом бюджете.
const DRAIN_BUF_SIZE: usize = 16 * 1024;

enum QueuedMeowItem {
    Request(Result<EdgeRequest, EdgeError>),
    /// Общий бюджет занят: тело кадра уже дренировано из сокета без копирования
    /// payload, клиенту нужно отправить retryable `CreditExhausted`.
    ByteBudgetExhausted {
        sequence: u64,
    },
}

/// Серверный [`EdgeStream`] поверх TCP-соединения `tcp-meow`.
pub struct TcpMeowStream {
    req_rx: mpsc::Receiver<QueuedMeowItem>,
    resp_tx: mpsc::Sender<MeowFrame>,
    telemetry: Telemetry,
}

impl TcpMeowStream {
    async fn grant(&mut self, grant: CreditGrant) -> Result<(), EdgeError> {
        self.resp_tx
            .send(MeowFrame::Grant(grant))
            .await
            .map_err(|_| EdgeError::Closed("tcp-meow writer closed".into()))
    }
}

impl EdgeStream for TcpMeowStream {
    async fn grant_credits(&mut self, credits: CreditGrant) -> Result<(), EdgeError> {
        self.grant(credits).await
    }

    async fn recv_request(&mut self) -> Result<Option<EdgeRequest>, EdgeError> {
        loop {
            match self.req_rx.recv().await {
                None => return Ok(None),
                Some(QueuedMeowItem::Request(request)) => return request.map(Some),
                Some(QueuedMeowItem::ByteBudgetExhausted { sequence }) => {
                    self.telemetry
                        .inc_backpressure(Transport::Meow, BackpressureReason::BufferBytes);
                    self.resp_tx
                        .send(MeowFrame::StreamError {
                            sequence,
                            code: "CreditExhausted".into(),
                            retryable: true,
                            message: "глобальный байтовый бюджет Edge занят".into(),
                        })
                        .await
                        .map_err(|_| EdgeError::Closed("tcp-meow writer closed".into()))?;
                }
            }
        }
    }

    async fn send_response(&mut self, response: EdgeResponse) -> Result<(), EdgeError> {
        let frame = match response {
            EdgeResponse::Ack { sequence, ack } => MeowFrame::Ack { sequence, ack },
            EdgeResponse::Credits(grant) => MeowFrame::Grant(grant),
            EdgeResponse::StreamError {
                sequence,
                code,
                retryable,
                message,
            } => MeowFrame::StreamError {
                sequence,
                code: code.to_owned(),
                retryable,
                message,
            },
        };
        self.resp_tx
            .send(frame)
            .await
            .map_err(|_| EdgeError::Closed("tcp-meow writer closed".into()))
    }
}

/// Обрабатывает одно входящее TCP/TLS-соединение `tcp-meow` до отключения клиента или shutdown.
pub async fn serve_meow_connection<S>(
    io: S,
    upstream: Arc<UpstreamClient>,
    limits: SessionLimits,
    server_cancel: CancellationToken,
) -> Result<(), EdgeError>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    serve_meow_connection_with_telemetry(io, upstream, limits, server_cancel, Telemetry::new())
        .await
}

/// Обрабатывает входящее Meow-соединение с общим реестром метрик процесса.
pub async fn serve_meow_connection_with_telemetry<S>(
    io: S,
    upstream: Arc<UpstreamClient>,
    limits: SessionLimits,
    server_cancel: CancellationToken,
    telemetry: Telemetry,
) -> Result<(), EdgeError>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (mut reader, mut writer) = tokio::io::split(io);
    let mut magic = [0u8; 4];
    tokio::select! {
        _ = server_cancel.cancelled() => return Ok(()),
        res = reader.read_exact(&mut magic) => {
            res.map_err(|e| EdgeError::Closed(format!("magic read: {e}")))?;
        }
    }
    if magic != MAGIC {
        return Err(EdgeError::InvalidFrame(
            "неверный магический префикс tcp-meow".into(),
        ));
    }

    let max_queued_bytes = limits.max_in_flight_bytes.clamp(1 << 20, 256 << 20) as usize;
    let queue_capacity =
        (max_queued_bytes / limits.max_batch_bytes.max(1)).clamp(8, CHANNEL_CAPACITY);
    let (req_tx, req_rx) = mpsc::channel::<QueuedMeowItem>(queue_capacity);
    let (resp_tx, mut resp_rx) = mpsc::channel::<MeowFrame>(CHANNEL_CAPACITY);
    let max_body_len = limits.max_batch_bytes.saturating_add(1 << 20);
    // Общий для всех Meow-соединений и upstream-запросов байтовый бюджет
    // (`EdgeConfig.max_buffer_bytes`): пермит на весь кадр захватывается ДО чтения
    // тела батча и копирования payload и передаётся в сессию до upstream admission.
    let transport_budget = upstream.bytes_budget();
    let total_budget = upstream.max_buffer_bytes();

    let reader_cancel = server_cancel.child_token();
    let reader_telemetry = telemetry.clone();
    let reader_task = tokio::spawn(async move {
        loop {
            let mut len_buf = [0u8; LENGTH_PREFIX_SIZE];
            tokio::select! {
                _ = reader_cancel.cancelled() => break,
                res = reader.read_exact(&mut len_buf) => {
                    match res {
                        Ok(_) => {}
                        Err(err) if err.kind() == std::io::ErrorKind::UnexpectedEof => break,
                        Err(err) => {
                            let _ = req_tx.send(QueuedMeowItem::Request(Err(EdgeError::Closed(err.to_string())))).await;
                            break;
                        }
                    }
                }
            }
            let body_len =
                u32::from_le_bytes([len_buf[0], len_buf[1], len_buf[2], len_buf[3]]) as usize;
            if body_len < 1 || body_len > max_body_len {
                let _ = req_tx
                    .send(QueuedMeowItem::Request(Err(EdgeError::InvalidFrame(
                        format!("недопустимая длина кадра tcp-meow: {body_len}"),
                    ))))
                    .await;
                return;
            }
            let mut tag_buf = [0u8; 1];
            tokio::select! {
                _ = reader_cancel.cancelled() => return,
                res = reader.read_exact(&mut tag_buf) => {
                    if let Err(err) = res {
                        let _ = req_tx.send(QueuedMeowItem::Request(Err(EdgeError::Closed(err.to_string())))).await;
                        return;
                    }
                }
            }
            let tag = tag_buf[0];
            let frame_len = LENGTH_PREFIX_SIZE + body_len;
            // Резервируем общий байтовый бюджет до выделения буфера тела и копирования
            // payload. Захват неблокирующий: иначе stalled-батч на этом же соединении
            // навсегда заблокировал бы ordered reader перед следующим `Cancel`/EOF.
            // Служебные кадры (`Cancel`) имеют отдельный потолок и бюджет не занимают.
            let transport_permit: Option<OwnedSemaphorePermit> = if tag == TAG_BATCH {
                if frame_len > max_queued_bytes || frame_len > total_budget {
                    let limit = max_queued_bytes.min(total_budget);
                    let _ = req_tx
                        .send(QueuedMeowItem::Request(Err(EdgeError::BatchTooLarge {
                            actual: frame_len,
                            limit,
                        })))
                        .await;
                    return;
                }
                match Arc::clone(&transport_budget).try_acquire_many_owned(frame_len as u32) {
                    Ok(permit) => Some(permit),
                    Err(_) => {
                        // Тело кадра (`sequence` + metadata + payload) дренируется
                        // фиксированным стековым буфером без аллокации под payload.
                        if body_len < 1 + 8 {
                            let _ = req_tx
                                .send(QueuedMeowItem::Request(Err(EdgeError::InvalidFrame(
                                    "усечённый кадр батча tcp-meow".into(),
                                ))))
                                .await;
                            return;
                        }
                        let mut drain = [0u8; DRAIN_BUF_SIZE];
                        let mut remaining = body_len - 1;
                        let mut sequence = None;
                        while remaining > 0 {
                            let want = remaining.min(drain.len());
                            tokio::select! {
                                _ = reader_cancel.cancelled() => return,
                                res = reader.read_exact(&mut drain[..want]) => {
                                    if let Err(err) = res {
                                        let _ = req_tx.send(QueuedMeowItem::Request(Err(EdgeError::Closed(err.to_string())))).await;
                                        return;
                                    }
                                }
                            }
                            if sequence.is_none() {
                                sequence = Some(u64::from_le_bytes([
                                    drain[0], drain[1], drain[2], drain[3], drain[4], drain[5],
                                    drain[6], drain[7],
                                ]));
                            }
                            remaining -= want;
                        }
                        reader_telemetry.add_bytes(
                            Transport::Meow,
                            Direction::Rx,
                            frame_len as u64,
                        );
                        let Some(sequence) = sequence else {
                            return;
                        };
                        tokio::select! {
                            _ = reader_cancel.cancelled() => return,
                            res = req_tx.send(QueuedMeowItem::ByteBudgetExhausted { sequence }) => {
                                if res.is_err() {
                                    return;
                                }
                            }
                        }
                        continue;
                    }
                }
            } else {
                if body_len > MAX_CONTROL_FRAME_BODY_LEN {
                    let _ = req_tx
                        .send(QueuedMeowItem::Request(Err(EdgeError::InvalidFrame(
                            format!("служебный кадр tcp-meow превысил лимит: {body_len}"),
                        ))))
                        .await;
                    return;
                }
                None
            };

            let mut raw = Vec::with_capacity(frame_len);
            raw.extend_from_slice(&len_buf);
            raw.extend_from_slice(&tag_buf);
            raw.resize(frame_len, 0);
            tokio::select! {
                _ = reader_cancel.cancelled() => return,
                res = reader.read_exact(&mut raw[LENGTH_PREFIX_SIZE + 1..]) => {
                    if let Err(err) = res {
                        let _ = req_tx.send(QueuedMeowItem::Request(Err(EdgeError::Closed(err.to_string())))).await;
                        return;
                    }
                }
            }
            reader_telemetry.add_bytes(Transport::Meow, Direction::Rx, frame_len as u64);
            match MeowFrame::decode(&raw, max_body_len) {
                Ok(Some((frame, _))) => {
                    if let Some(request) = frame_to_request(frame, transport_permit) {
                        reader_telemetry.inc_message(Transport::Meow, Direction::Rx);
                        let queued = QueuedMeowItem::Request(Ok(request));
                        tokio::select! {
                            _ = reader_cancel.cancelled() => return,
                            res = req_tx.send(queued) => {
                                if res.is_err() {
                                    return;
                                }
                            }
                        }
                    }
                }
                Ok(None) => return,
                Err(err) => {
                    let _ = req_tx
                        .send(QueuedMeowItem::Request(Err(EdgeError::InvalidFrame(
                            err.to_string(),
                        ))))
                        .await;
                    return;
                }
            }
        }
    });

    let writer_cancel = server_cancel.child_token();
    let writer_telemetry = telemetry.clone();
    let writer_task = tokio::spawn(async move {
        let mut out = BytesMut::with_capacity(64 * 1024);
        let mut meta_scratch = Vec::with_capacity(256);
        loop {
            tokio::select! {
                _ = writer_cancel.cancelled() => break,
                frame = resp_rx.recv() => {
                    let Some(frame) = frame else { break };
                    let frame_bytes = (LENGTH_PREFIX_SIZE + frame.body_len()) as u64;
                    if let Err(err) = frame.encode_with_scratch(&mut out, &mut meta_scratch) {
                        debug!(error = %err, "ошибка кодирования кадра tcp-meow");
                        break;
                    }
                    writer_telemetry.add_bytes(Transport::Meow, Direction::Tx, frame_bytes);
                    writer_telemetry.inc_message(Transport::Meow, Direction::Tx);
                    if out.len() >= (256 << 10) {
                        if writer.write_all(&out).await.is_err() {
                            break;
                        }
                        out.clear();
                    }
                    while out.is_empty() {
                        match resp_rx.try_recv() {
                            Ok(next) => {
                                let next_bytes = (LENGTH_PREFIX_SIZE + next.body_len()) as u64;
                                if next.encode_with_scratch(&mut out, &mut meta_scratch).is_err() {
                                    break;
                                }
                                writer_telemetry.add_bytes(Transport::Meow, Direction::Tx, next_bytes);
                                writer_telemetry.inc_message(Transport::Meow, Direction::Tx);
                            }
                            Err(_) => break,
                        }
                    }
                    if !out.is_empty() {
                        if writer.write_all(&out).await.is_err() {
                            break;
                        }
                        out.clear();
                    }
                }
            }
        }
        let _ = writer.shutdown().await;
    });

    let stream = TcpMeowStream {
        req_rx,
        resp_tx,
        telemetry: telemetry.clone(),
    };
    let session_res = run_stream_session_with_telemetry(
        stream,
        upstream,
        limits,
        server_cancel,
        Transport::Meow,
        telemetry,
    )
    .await;
    reader_task.abort();
    writer_task.abort();
    let _ = reader_task.await;
    let _ = writer_task.await;
    session_res
}

fn frame_to_request(
    frame: MeowFrame,
    transport_permit: Option<OwnedSemaphorePermit>,
) -> Option<EdgeRequest> {
    match frame {
        MeowFrame::Batch {
            sequence,
            metadata,
            payload,
            sql_query,
            query_params,
        } => Some(EdgeRequest::Batch {
            metadata: Box::new(metadata),
            payload,
            sql_query,
            query_params,
            sequence,
            transport_permit,
            #[cfg(feature = "otel")]
            trace_context: None,
        }),
        MeowFrame::Cancel {
            batch_id,
            sequence,
            query_id,
        } => Some(EdgeRequest::Cancel {
            batch_id,
            sequence,
            query_id,
        }),
        MeowFrame::Heartbeat { .. } => Some(EdgeRequest::Heartbeat),
        MeowFrame::Credits(_)
        | MeowFrame::Ack { .. }
        | MeowFrame::Grant(_)
        | MeowFrame::StreamError { .. } => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rouse_proto::meow::MAGIC;
    use std::time::Duration;
    use tokio::net::{TcpListener, TcpStream};

    #[tokio::test]
    async fn handshake_rejects_bad_magic() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut cfg = crate::EdgeConfig::default_with_upstream("http://127.0.0.1:1");
        cfg.upstream_timeout_secs = 1;
        let upstream = UpstreamClient::new(&cfg).unwrap();
        let server = tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            serve_meow_connection(
                sock,
                upstream,
                SessionLimits {
                    max_in_flight_batches: 4,
                    max_in_flight_bytes: 4096,
                    max_batch_bytes: 4096,
                },
                CancellationToken::new(),
            )
            .await
        });
        let mut client = TcpStream::connect(addr).await.unwrap();
        client.write_all(b"HTTP").await.unwrap();
        let res = server.await.unwrap();
        assert!(matches!(res, Err(EdgeError::InvalidFrame(_))));
    }

    #[tokio::test]
    async fn rejects_oversized_length_prefix_without_oom() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let cfg = crate::EdgeConfig::default_with_upstream("http://127.0.0.1:1");
        let upstream = UpstreamClient::new(&cfg).unwrap();
        let server = tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            serve_meow_connection(
                sock,
                upstream,
                SessionLimits {
                    max_in_flight_batches: 4,
                    max_in_flight_bytes: 4096,
                    max_batch_bytes: 4096,
                },
                CancellationToken::new(),
            )
            .await
        });
        let mut client = TcpStream::connect(addr).await.unwrap();
        let mut buf = BytesMut::new();
        buf.extend_from_slice(&MAGIC);
        buf.extend_from_slice(&(u32::MAX).to_le_bytes());
        client.write_all(&buf).await.unwrap();
        let res = tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(res, Err(EdgeError::InvalidFrame(_))));
    }
}
