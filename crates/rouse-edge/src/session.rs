//! Транспортно-нейтральный движок сессии `RouseStream`.
//!
//! Реализует прикладные кредиты (по количеству и байтам), дедупликацию повторов в рамках
//! сессии, отправку батчей в ClickHouse с ограничением параллелизма, `DeliveryAck` строго
//! после ответа ClickHouse, отмену через `Cancel`/`KILL QUERY` и очистку при разрыве стрима.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::Instant;

use rouse_core::{AckStatus, BatchId, CreditGrant, DeliveryAck};
use rouse_telemetry::{OtelSpanKind, otel_span};
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

use crate::telemetry::{
    BackpressureReason, DurationOperation, StreamTransport, Telemetry, Transport,
};
use crate::{EdgeError, EdgeRequest, EdgeResponse, EdgeStream, UpstreamClient};

const MAX_COMPLETED_CACHE: usize = 4096;
/// Максимум подписчиков на один выполняющийся батч (защита от флуда дубликатами).
const MAX_BATCH_SUBSCRIBERS: usize = 128;
/// Максимум одновременно отслеживаемых `sequence` в сессии (включая дубликаты).
const MAX_TRACKED_SEQUENCES: usize = 16_384;

/// Уникальный идентификатор процесса/запуска для формирования `query_id`, чтобы повтор
/// батча после рестарта Edge никогда не совпал по `query_id` с запросом до рестарта.
fn session_nonce() -> u64 {
    static NONCE: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    let process_nonce = *NONCE.get_or_init(|| {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos() as u64);
        now ^ (u64::from(std::process::id()) << 32)
    });
    static CONNECTION_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let conn = CONNECTION_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    process_nonce.wrapping_add(conn)
}

/// Лимиты одной сессии RouseStream.
#[derive(Debug, Clone, Copy)]
pub struct SessionLimits {
    /// Максимум одновременно неподтверждённых батчей.
    pub max_in_flight_batches: u32,
    /// Максимум байт payload неподтверждённых батчей.
    pub max_in_flight_bytes: u64,
    /// Максимальный размер одного батча.
    pub max_batch_bytes: usize,
}

impl SessionLimits {
    fn initial_grant(self) -> CreditGrant {
        CreditGrant {
            max_in_flight_batches: self.max_in_flight_batches,
            max_in_flight_bytes: self.max_in_flight_bytes,
            sequence: 1,
        }
    }
}

enum BatchState {
    InFlight {
        bytes: usize,
        subscribers: Vec<u64>,
        started_at: Instant,
    },
    Done(DeliveryAck),
}

struct ActiveRequest {
    query_id: String,
    cancel: CancellationToken,
}

struct SessionState {
    limits: SessionLimits,
    used_batches: u32,
    used_bytes: u64,
    batches: HashMap<BatchId, BatchState>,
    order: VecDeque<BatchId>,
    active: HashMap<BatchId, ActiveRequest>,
    by_sequence: HashMap<u64, BatchId>,
}

impl SessionState {
    fn new(limits: SessionLimits) -> Self {
        Self {
            limits,
            used_batches: 0,
            used_bytes: 0,
            batches: HashMap::new(),
            order: VecDeque::new(),
            active: HashMap::new(),
            by_sequence: HashMap::new(),
        }
    }

    fn can_fit(&self, payload_bytes: usize) -> bool {
        self.used_batches < self.limits.max_in_flight_batches
            && self.used_bytes.saturating_add(payload_bytes as u64)
                <= self.limits.max_in_flight_bytes
    }

    fn finish(&mut self, batch_id: BatchId, ack: &DeliveryAck) -> Vec<u64> {
        let Some(state) = self.batches.get_mut(&batch_id) else {
            return Vec::new();
        };
        let BatchState::InFlight {
            bytes, subscribers, ..
        } = state
        else {
            return Vec::new();
        };
        self.used_batches = self.used_batches.saturating_sub(1);
        self.used_bytes = self.used_bytes.saturating_sub(*bytes as u64);
        let seqs = std::mem::take(subscribers);
        for seq in &seqs {
            self.by_sequence.remove(seq);
        }
        match ack.status {
            AckStatus::Delivered | AckStatus::Permanent => {
                *state = BatchState::Done(ack.clone());
                self.order.push_back(batch_id);
                while self.order.len() > MAX_COMPLETED_CACHE {
                    if let Some(old) = self.order.pop_front()
                        && matches!(self.batches.get(&old), Some(BatchState::Done(_)))
                    {
                        self.batches.remove(&old);
                    }
                }
            }
            AckStatus::Retryable | AckStatus::Cancelled => {
                // Временные/отменённые результаты не блокируют повторную отправку того же
                // batch_id внутри этой же сессии (с новым per-attempt query_id).
                self.batches.remove(&batch_id);
            }
        }
        seqs
    }

    /// Отменяет только активный запрос этой сессии, сопоставленный по `sequence` или `batch_id`.
    fn cancel_request(&mut self, batch_id: BatchId, sequence: u64) -> bool {
        let target_id = if sequence != 0 {
            // Ненулевой sequence обязан существовать в этой сессии: иначе задержанная
            // отмена старой попытки могла бы убить новый запрос с тем же batch_id.
            let Some(id) = self.by_sequence.get(&sequence).copied() else {
                return false;
            };
            id
        } else {
            batch_id
        };
        if let Some(active) = self.active.get(&target_id) {
            active.cancel.cancel();
            return true;
        }
        false
    }

    fn cancel_all(&mut self) -> Vec<String> {
        self.by_sequence.clear();
        self.active
            .drain()
            .map(|(_, req)| {
                req.cancel.cancel();
                req.query_id
            })
            .collect()
    }
}

/// Запускает обработку сессии `RouseStream` до закрытия транспорта или отмены сервера.
///
/// При разрыве соединения все незавершённые запросы к ClickHouse отменяются, а на upstream
/// отправляется `KILL QUERY ... ASYNC` по каждому известному `query_id`.
pub async fn run_stream_session<S: EdgeStream>(
    stream: S,
    upstream: Arc<UpstreamClient>,
    limits: SessionLimits,
    server_cancel: CancellationToken,
) -> Result<(), EdgeError> {
    run_stream_session_with_telemetry(
        stream,
        upstream,
        limits,
        server_cancel,
        Transport::Grpc,
        Telemetry::new(),
    )
    .await
}

/// Запускает сессию `RouseStream` с явным транспортом и реестром метрик процесса.
pub async fn run_stream_session_with_telemetry<S: EdgeStream>(
    mut stream: S,
    upstream: Arc<UpstreamClient>,
    limits: SessionLimits,
    server_cancel: CancellationToken,
    transport: Transport,
    telemetry: Telemetry,
) -> Result<(), EdgeError> {
    let _stream_guard = StreamTransport::from_transport(transport)
        .map(|stream_transport| telemetry.track_stream(stream_transport));
    let mut state = SessionState::new(limits);
    let (done_tx, mut done_rx) = mpsc::channel::<(BatchId, DeliveryAck)>(256);
    let mut tasks: JoinSet<()> = JoinSet::new();

    stream.grant_credits(limits.initial_grant()).await?;

    let result = 'session: loop {
        tokio::select! {
            _ = server_cancel.cancelled() => {
                break Ok(());
            }
            req = stream.recv_request() => {
                match req {
                    Ok(Some(request)) => {
                        match request {
                            EdgeRequest::Batch {
                                metadata,
                                payload,
                                sql_query,
                                query_params,
                                sequence,
                                transport_permit,
                                #[cfg(feature = "otel")]
                                trace_context,
                            } => {
                                if payload.len() > limits.max_batch_bytes {
                                    break Err(EdgeError::BatchTooLarge {
                                        actual: payload.len(),
                                        limit: limits.max_batch_bytes,
                                    });
                                }
                                #[cfg(not(feature = "otel"))]
                                let trace_context: Option<rouse_core::TraceContext> = None;
                                let batch_span = otel_span!(OtelSpanKind::Server, "rouse.edge.batch", trace_context.as_ref());
                                batch_span.set_str("rouse.transport", transport.as_str());
                                if batch_span.is_active() {
                                    batch_span.set_string("rouse.batch_id", metadata.batch_id.to_string());
                                }
                                batch_span.set_u64("rouse.sequence", sequence);
                                batch_span.set_u64("rouse.payload_bytes", payload.len() as u64);
                                batch_span.set_u64("rouse.row_count", metadata.row_count);

                                let batch_id = metadata.batch_id;
                                match state.batches.get_mut(&batch_id) {
                                    Some(BatchState::Done(ack)) => {
                                        batch_span.set_bool("rouse.deduplicated", true);
                                        // Повтор уже окончательно обработанного батча в сессии:
                                        // подтверждаем из кэша без повторного запроса в ClickHouse.
                                        if let Err(err) = stream.send_response(EdgeResponse::Ack {
                                            sequence,
                                            ack: ack.clone(),
                                        }).await {
                                            break Err(err);
                                        }
                                    }
                                    Some(BatchState::InFlight { .. }) => {
                                        batch_span.set_bool("rouse.deduplicated", true);
                                        // Повтор уже выполняющегося батча подписывается на готовый ACK;
                                        // кредиты и байты для него уже зарезервированы первым кадром.
                                        // Число подписчиков ограничено, чтобы флуд дубликатами не раздувал память.
                                        if state.by_sequence.len() >= MAX_TRACKED_SEQUENCES {
                                            telemetry.inc_backpressure(transport, BackpressureReason::Credits);
                                            if let Err(err) = send_credit_exhausted(&mut stream, sequence).await {
                                                break Err(err);
                                            }
                                            continue;
                                        }
                                        if let Some(BatchState::InFlight { subscribers, .. }) = state.batches.get_mut(&batch_id) {
                                            if subscribers.len() >= MAX_BATCH_SUBSCRIBERS {
                                                telemetry.inc_backpressure(transport, BackpressureReason::Credits);
                                                if let Err(err) = send_credit_exhausted(&mut stream, sequence).await {
                                                    break Err(err);
                                                }
                                                continue;
                                            }
                                            subscribers.push(sequence);
                                            state.by_sequence.insert(sequence, batch_id);
                                        }
                                    }
                                    None => {
                                        if !state.can_fit(payload.len()) {
                                            telemetry.inc_backpressure(transport, BackpressureReason::Credits);
                                            if let Err(err) = send_credit_exhausted(&mut stream, sequence).await {
                                                break Err(err);
                                            }
                                            continue;
                                        }
                                        let cancel = server_cancel.child_token();
                                        // Немедленный глобальный byte admission без ожидания в actor-цикле:
                                        // при занятом бюджете payload дропается сразу, а сессия продолжает
                                        // читать Cancel/EOF и обрабатывать завершившиеся запросы. Для tcp-meow
                                        // пермит общего бюджета уже захвачен транспортом до декодирования кадра.
                                        let byte_permit = match transport_permit {
                                            Some(permit) => Some(permit),
                                            None => match upstream.try_reserve_bytes(payload.len()) {
                                                Ok(permit) => Some(permit),
                                                Err(_) => {
                                                    telemetry.inc_backpressure(transport, BackpressureReason::BufferBytes);
                                                    if let Err(err) = send_credit_exhausted(&mut stream, sequence).await {
                                                        break Err(err);
                                                    }
                                                    continue;
                                                }
                                            },
                                        };
                                        let query_id = format!(
                                            "rouse-edge-{:x}-{}-{}",
                                            session_nonce(),
                                            metadata.batch_id.dedup_token(),
                                            sequence
                                        );
                                        state.used_batches += 1;
                                        state.used_bytes += payload.len() as u64;
                                        state.batches.insert(batch_id, BatchState::InFlight {
                                            bytes: payload.len(),
                                            subscribers: vec![sequence],
                                            started_at: Instant::now(),
                                        });
                                        state.by_sequence.insert(sequence, batch_id);
                                        state.active.insert(batch_id, ActiveRequest {
                                            query_id: query_id.clone(),
                                            cancel: cancel.clone(),
                                        });
                                        let up = Arc::clone(&upstream);
                                        let tx = done_tx.clone();
                                        let batch_parent = batch_span.context();
                                        tasks.spawn(batch_span.instrument(async move {
                                            let stream_query = crate::upstream::StreamQuery {
                                                metadata,
                                                payload,
                                                sql_query,
                                                query_params,
                                            };
                                            let ack = up.execute_stream_query(stream_query, &query_id, byte_permit, cancel, batch_parent.as_ref()).await;
                                            let _ = tx.send((batch_id, ack)).await;
                                        }));
                                    }
                                }
                            }
                            EdgeRequest::Cancel { batch_id, sequence, query_id: _ } => {
                                state.cancel_request(batch_id, sequence);
                            }
                            EdgeRequest::Heartbeat => {
                                // Отвечаем актуальным грантом: помогает агенту синхронизировать
                                // окно без дополнительных round trips в steady state.
                                if let Err(err) = stream.grant_credits(CreditGrant {
                                    sequence: 1,
                                    ..limits.initial_grant()
                                }).await {
                                    break Err(err);
                                }
                            }
                        }
                    }
                    Ok(None) => break Ok(()),
                    Err(err) => break Err(err),
                }
            }
            completed = done_rx.recv(), if !state.active.is_empty() => {
                let Some((batch_id, ack)) = completed else { continue };
                state.active.remove(&batch_id);
                let started_at = match state.batches.get(&batch_id) {
                    Some(BatchState::InFlight { started_at, .. }) => Some(*started_at),
                    _ => None,
                };
                let subscribers = state.finish(batch_id, &ack);
                if !subscribers.is_empty()
                    && let Some(started_at) = started_at
                {
                    telemetry.observe_duration(
                        transport,
                        DurationOperation::StreamBatch,
                        started_at.elapsed(),
                    );
                }
                for sequence in subscribers {
                    if let Err(err) = stream.send_response(EdgeResponse::Ack {
                        sequence,
                        ack: ack.clone(),
                    }).await {
                        break 'session Err(err);
                    }
                }
            }
        }
    };

    // При любом завершении (разрыв клиента, ошибка транспорта, shutdown сервера)
    // отменяем все активные запросы; детерминированно шлём KILL QUERY на upstream
    // и даём задачам корректно завершиться по сигналу отмены перед принудительным abort.
    let query_ids = state.cancel_all();
    for query_id in &query_ids {
        upstream.spawn_kill_query(query_id.clone());
    }
    if !query_ids.is_empty() {
        let drain = async { while tasks.join_next().await.is_some() {} };
        if tokio::time::timeout(std::time::Duration::from_secs(2), drain)
            .await
            .is_err()
        {
            tasks.abort_all();
        }
    } else {
        tasks.abort_all();
    }
    while tasks.join_next().await.is_some() {}
    if !query_ids.is_empty() {
        debug!(
            count = query_ids.len(),
            "отмена активных запросов при завершении сессии"
        );
    }
    if let Err(err) = &result {
        warn!(error = %err, "сессия RouseStream завершена с ошибкой");
    }
    result
}

async fn send_credit_exhausted<S: EdgeStream>(
    stream: &mut S,
    sequence: u64,
) -> Result<(), EdgeError> {
    stream
        .send_response(EdgeResponse::StreamError {
            sequence,
            code: "CreditExhausted",
            retryable: true,
            message: "in-flight batches or bytes limit exceeded".to_owned(),
        })
        .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use rouse_core::{
        BatchMetadata, BundleHash, Compression, Generation, PayloadFormat, RouteTarget, SchemaId,
    };
    use std::sync::Mutex;
    use tokio::sync::Notify;

    struct MockStream {
        requests: VecDeque<Result<Option<EdgeRequest>, EdgeError>>,
        responses: Arc<Mutex<Vec<EdgeResponse>>>,
        grants: Arc<Mutex<Vec<CreditGrant>>>,
        wait_notify: Option<Arc<Notify>>,
    }

    impl EdgeStream for MockStream {
        async fn grant_credits(&mut self, credits: CreditGrant) -> Result<(), EdgeError> {
            self.grants.lock().unwrap().push(credits);
            Ok(())
        }

        async fn recv_request(&mut self) -> Result<Option<EdgeRequest>, EdgeError> {
            if let Some(item) = self.requests.pop_front() {
                return item;
            }
            if let Some(notify) = &self.wait_notify {
                notify.notified().await;
            }
            Ok(None)
        }

        async fn send_response(&mut self, response: EdgeResponse) -> Result<(), EdgeError> {
            self.responses.lock().unwrap().push(response);
            Ok(())
        }
    }

    fn sample_meta() -> BatchMetadata {
        BatchMetadata {
            batch_id: BatchId::new(),
            bundle_hash: BundleHash::ZERO,
            schema_id: SchemaId(1),
            schema_generation: Generation::INITIAL,
            route_generation: Generation::INITIAL,
            stream: "db.t".into(),
            target: RouteTarget::DefaultPool,
            format: PayloadFormat::RowBinary,
            compression: Compression::None,
            row_count: 1,
            uncompressed_bytes: 4,
            created_at_unix_ms: 1,
            pinned_route: None,
        }
    }

    #[tokio::test]
    async fn credit_exhaustion_returns_retryable_stream_error() {
        let mut cfg = crate::EdgeConfig::default_with_upstream("http://127.0.0.1:1");
        cfg.upstream_timeout_secs = 1;
        let upstream = UpstreamClient::new(&cfg).unwrap();
        let responses = Arc::new(Mutex::new(Vec::new()));
        let stream = MockStream {
            requests: VecDeque::from([
                Ok(Some(EdgeRequest::Batch {
                    metadata: Box::new(sample_meta()),
                    payload: Bytes::from_static(b"1234"),
                    sql_query: "INSERT INTO db.t FORMAT RowBinary".into(),
                    query_params: Vec::new(),
                    sequence: 1,
                    transport_permit: None,
                    #[cfg(feature = "otel")]
                    trace_context: None,
                })),
                Ok(Some(EdgeRequest::Batch {
                    metadata: Box::new(sample_meta()),
                    payload: Bytes::from_static(b"1234"),
                    sql_query: "INSERT INTO db.t FORMAT RowBinary".into(),
                    query_params: Vec::new(),
                    sequence: 2,
                    transport_permit: None,
                    #[cfg(feature = "otel")]
                    trace_context: None,
                })),
                Ok(None),
            ]),
            responses: Arc::clone(&responses),
            grants: Arc::new(Mutex::new(Vec::new())),
            wait_notify: None,
        };
        let res = run_stream_session(
            stream,
            upstream,
            SessionLimits {
                max_in_flight_batches: 1,
                max_in_flight_bytes: 1024,
                max_batch_bytes: 1024,
            },
            CancellationToken::new(),
        )
        .await;
        assert!(res.is_ok());
        let out = responses.lock().unwrap();
        assert!(out.iter().any(|r| matches!(
            r,
            EdgeResponse::StreamError {
                sequence: 2,
                code: "CreditExhausted",
                retryable: true,
                ..
            }
        )));
    }
}
