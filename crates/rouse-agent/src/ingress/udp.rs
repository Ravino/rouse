//! UDP push ingress: ограничение размера датаграммы, best-effort по умолчанию и опциональный ACK
//! строго после durable записи в WAL.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::SystemTime;

use bytes::Bytes;
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use rouse_core::{
    BatchId, BatchMetadata, BundleHash, Compression, Generation, PayloadFormat, SchemaId,
};

use crate::config::UdpIngressConfig;

use rouse_telemetry::{OtelSpan, OtelSpanKind, otel_span};

use super::normalize::PushInputFormat;
use super::{
    IngestError, IngressCore, ingest_error_type, parse_target_and_columns, record_decode_format,
    record_receive_batch, start_decode_span,
};

const ENVELOPE_MAGIC: &[u8; 3] = b"RU1";
const ACK_MAGIC: &[u8; 4] = b"RUA1";
const UDP_QUEUE_CAPACITY: usize = 1024;
const UDP_WORKERS: usize = 32;

/// Счётчики UDP ingress.
#[derive(Debug, Default)]
pub struct UdpIngressStats {
    pub received_total: AtomicU64,
    pub dropped_oversized_total: AtomicU64,
    pub dropped_queue_full_total: AtomicU64,
    pub invalid_total: AtomicU64,
    pub ack_sent_total: AtomicU64,
}

/// Формат датаграммы:
/// - конверт `RU1`: `b"RU1" + stream_len(u16 LE) + stream + flags(u8) + [batch_id(16B)] + payload`;
/// - либо произвольные байты с потоком `default_stream` из конфигурации.
///
/// Датаграммы складываются в bounded-очередь и обрабатываются фиксированным пулом воркеров
/// (без `tokio::spawn` на каждый пакет). При отмене очередь закрывается и дочитывается.
pub(super) async fn serve_udp(
    config: UdpIngressConfig,
    core: IngressCore,
    stats: Arc<UdpIngressStats>,
    tracker: TaskTracker,
    cancel: CancellationToken,
) -> Result<(), std::io::Error> {
    let socket = UdpSocket::bind(config.listen).await?;
    serve_udp_on_socket(socket, config, core, stats, tracker, cancel).await
}

/// Запускает UDP ingress поверх уже открытого сокета (используется единым портом `listen_unified`).
pub(super) async fn serve_udp_on_socket(
    socket: UdpSocket,
    config: UdpIngressConfig,
    core: IngressCore,
    stats: Arc<UdpIngressStats>,
    tracker: TaskTracker,
    cancel: CancellationToken,
) -> Result<(), std::io::Error> {
    let socket = Arc::new(socket);
    let (tx, rx) =
        mpsc::channel::<(ParsedDatagram, std::net::SocketAddr, OtelSpan)>(UDP_QUEUE_CAPACITY);
    let rx = Arc::new(tokio::sync::Mutex::new(rx));
    for _ in 0..UDP_WORKERS {
        let rx = Arc::clone(&rx);
        let core = core.clone();
        let stats = Arc::clone(&stats);
        let socket = Arc::clone(&socket);
        let cfg = config.clone();
        let worker_cancel = cancel.child_token();
        tracker.spawn(async move {
            loop {
                let item = tokio::select! {
                    // При отмене дочитываем уже принятые элементы из очереди.
                    _ = worker_cancel.cancelled() => rx.try_lock().ok().and_then(|mut g| g.try_recv().ok()),
                    item = async { rx.lock().await.recv().await } => item,
                };
                let Some((parsed, peer, receive)) = item else { break };
                handle_datagram(&core, &stats, &socket, &cfg, parsed, peer, receive).await;
            }
        });
    }

    let mut buf = vec![0u8; config.max_datagram_bytes.saturating_add(1)];
    loop {
        tokio::select! {
            _ = cancel.cancelled() => break,
            res = socket.recv_from(&mut buf) => {
                let (len, peer) = res?;
                if len > config.max_datagram_bytes {
                    stats.dropped_oversized_total.fetch_add(1, Ordering::Relaxed);
                    tracing::debug!(%peer, len, limit = config.max_datagram_bytes, "UDP датаграмма превысила лимит MTU и отброшена");
                    continue;
                }
                stats.received_total.fetch_add(1, Ordering::Relaxed);
                // UDP-формат не содержит W3C-полей: каждая датаграмма образует новый root.
                let receive = otel_span!(
                    OtelSpanKind::Internal,
                    "rouse.ingress.receive",
                    None::<&rouse_core::TraceContext>
                );
                receive.set_str("rouse.transport", "udp");
                let decode = start_decode_span(&receive);
                let parsed = match parse_datagram(&buf[..len], &config.default_stream) {
                    Ok(parsed) => {
                        record_decode_format(&decode, &parsed.metadata);
                        record_receive_batch(&receive, &parsed.metadata, parsed.payload.len());
                        parsed
                    }
                    Err(()) => {
                        decode.set_error("invalid_envelope");
                        receive.set_error("invalid_envelope");
                        stats.invalid_total.fetch_add(1, Ordering::Relaxed);
                        tracing::debug!(%peer, "некорректный конверт UDP датаграммы");
                        continue;
                    }
                };
                if let Err(tokio::sync::mpsc::error::TrySendError::Full((_, _, receive))) =
                    tx.try_send((parsed, peer, receive))
                {
                    receive.set_error("queue_full");
                    stats.dropped_queue_full_total.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
    }
    drop(tx);
    Ok(())
}

/// Обрабатывает одну датаграмму: пишет в WAL и отправляет ACK строго после WAL ACK.
async fn handle_datagram(
    core: &IngressCore,
    stats: &Arc<UdpIngressStats>,
    socket: &Arc<UdpSocket>,
    cfg: &UdpIngressConfig,
    parsed: ParsedDatagram,
    peer: std::net::SocketAddr,
    receive: OtelSpan,
) {
    let batch_id = parsed.metadata.batch_id;
    let outcome = match core
        .normalize_push(
            PushInputFormat::RawLines,
            parsed.columns,
            parsed.metadata,
            parsed.payload,
        )
        .await
    {
        Ok(normalized) => {
            core.submit_with_trace(
                normalized.metadata,
                normalized.payload,
                Some(&receive),
                normalized.columns,
                normalized.body_kind,
            )
            .await
        }
        Err(err) => {
            // Ошибка нормализации — до WAL: success ACK не отправляем никогда.
            if matches!(
                err,
                IngestError::Invalid(_)
                    | IngestError::UnsupportedMedia(_)
                    | IngestError::Unprocessable(_)
            ) {
                stats.invalid_total.fetch_add(1, Ordering::Relaxed);
            }
            Err(err)
        }
    };
    if let Err(err) = &outcome {
        receive.set_error(ingest_error_type(err));
    }
    let ack = match outcome {
        Ok(ack) => UdpAck {
            batch_id: ack.batch_id,
            status: if ack.deduplicated { 2 } else { 1 },
            sequence: ack.sequence,
        },
        Err(IngestError::Backpressure { .. }) => UdpAck {
            batch_id,
            status: 3,
            sequence: 0,
        },
        Err(
            IngestError::Invalid(_)
            | IngestError::UnsupportedMedia(_)
            | IngestError::Unprocessable(_),
        ) => UdpAck {
            batch_id,
            status: 4,
            sequence: 0,
        },
        Err(IngestError::Unavailable | IngestError::Internal(_)) => UdpAck {
            batch_id,
            status: 5,
            sequence: 0,
        },
    };
    if cfg.udp_ack && socket.send_to(&encode_ack(&ack), peer).await.is_ok() {
        stats.ack_sent_total.fetch_add(1, Ordering::Relaxed);
    }
}

struct ParsedDatagram {
    metadata: BatchMetadata,
    payload: Bytes,
    columns: Option<Vec<String>>,
}

struct UdpAck {
    batch_id: BatchId,
    status: u8,
    sequence: u64,
}

fn encode_ack(ack: &UdpAck) -> [u8; 29] {
    let mut out = [0u8; 29];
    out[0..4].copy_from_slice(ACK_MAGIC);
    out[4..20].copy_from_slice(ack.batch_id.as_bytes());
    out[20] = ack.status;
    out[21..29].copy_from_slice(&ack.sequence.to_le_bytes());
    out
}

fn parse_datagram(data: &[u8], default_stream: &str) -> Result<ParsedDatagram, ()> {
    if data.is_empty() {
        return Err(());
    }
    let (stream, target, columns, batch_id, payload) = if data.starts_with(ENVELOPE_MAGIC) {
        if data.len() < 6 {
            return Err(());
        }
        let stream_len = u16::from_le_bytes([data[3], data[4]]) as usize;
        let stream_end = 5usize.checked_add(stream_len).ok_or(())?;
        if data.len() < stream_end + 1 {
            return Err(());
        }
        let stream_str = std::str::from_utf8(&data[5..stream_end]).map_err(|_| ())?;
        let flags = data[stream_end];
        let mut pos = stream_end + 1;
        let batch_id = if flags & 1 != 0 {
            let id_bytes = data.get(pos..pos + 16).ok_or(())?;
            pos += 16;
            BatchId::from_slice(id_bytes).map_err(|_| ())?
        } else {
            BatchId::new()
        };
        let (stream, target, columns) =
            parse_target_and_columns(stream_str, None, None).map_err(|_| ())?;
        (
            stream,
            target,
            columns,
            batch_id,
            Bytes::copy_from_slice(&data[pos..]),
        )
    } else {
        let (stream, target, columns) =
            parse_target_and_columns(default_stream, None, None).map_err(|_| ())?;
        (
            stream,
            target,
            columns,
            BatchId::new(),
            Bytes::copy_from_slice(data),
        )
    };

    if payload.is_empty() {
        return Err(());
    }
    Ok(ParsedDatagram {
        metadata: BatchMetadata {
            batch_id,
            bundle_hash: BundleHash::ZERO,
            schema_id: SchemaId(0),
            schema_generation: Generation::INITIAL,
            route_generation: Generation::INITIAL,
            stream,
            target,
            format: PayloadFormat::RawBytes,
            compression: Compression::None,
            row_count: 0,
            uncompressed_bytes: payload.len() as u64,
            created_at_unix_ms: SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX)),
            pinned_route: None,
        },
        payload,
        columns,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn envelope_with_batch_id_and_oversized_rejection() {
        let id = BatchId::new();
        let mut raw = Vec::new();
        raw.extend_from_slice(ENVELOPE_MAGIC);
        raw.extend_from_slice(&(b"db.t@2".len() as u16).to_le_bytes());
        raw.extend_from_slice(b"db.t@2");
        raw.push(1);
        raw.extend_from_slice(id.as_bytes());
        raw.extend_from_slice(b"payload");
        let parsed = parse_datagram(&raw, "db.default").unwrap();
        assert_eq!(parsed.metadata.batch_id, id);
        assert_eq!(parsed.metadata.stream, "db.t");
        assert_eq!(parsed.metadata.target, rouse_core::RouteTarget::Shard(2));
        assert_eq!(parsed.columns, None);
        let mut with_cols = Vec::new();
        with_cols.extend_from_slice(ENVELOPE_MAGIC);
        with_cols.extend_from_slice(&(11u16).to_le_bytes());
        with_cols.extend_from_slice(b"db.t(A,B)@3");
        with_cols.push(0);
        with_cols.extend_from_slice(b"1,2\n");
        let parsed_cols = parse_datagram(&with_cols, "db.default").unwrap();
        assert_eq!(parsed_cols.metadata.stream, "db.t");
        assert_eq!(
            parsed_cols.metadata.target,
            rouse_core::RouteTarget::Shard(3)
        );
        assert_eq!(
            parsed_cols.columns,
            Some(vec!["A".to_owned(), "B".to_owned()])
        );
        assert_eq!(parsed.payload, Bytes::from_static(b"payload"));
        assert!(parse_datagram(&[], "db.default").is_err());
        assert!(parse_datagram(b"RU1\x05\x00ab", "db.default").is_err());
    }
}
