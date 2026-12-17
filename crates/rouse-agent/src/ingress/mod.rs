//! Reliable push ingress Rouse Agent (HTTP/gRPC/UDP) поверх локального WAL [`WalOutbox`].
//!
//! Клиент получает подтверждение (`202 Accepted`, gRPC `PushBatchResponse` или UDP ACK)
//! **строго после** durable ACK из [`Outbox`]. При переполнении WAL возвращается retryable
//! backpressure (HTTP 429 + `Retry-After`, gRPC `RESOURCE_EXHAUSTED`). Повтор по `BatchId`
//! идемпотентен и не создаёт вторую запись в журнале.
//!
//! Помимо отдельных `listen_grpc` и `[ingress.udp]`, поддерживается единый слушатель
//! `ingress.listen_unified`: на одном `SocketAddr` поднимаются UDP-сокет (с ACK после WAL)
//! и TCP-диспетчер, который по preface HTTP/2 направляет соединение в tonic gRPC,
//! а иначе — в HTTP/1.1 обработчик.

mod grpc;
mod http;
mod udp;
mod unified;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use thiserror::Error;
use tokio::net::TcpListener;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use rouse_core::{
    BatchId, BatchMetadata, PayloadFormat, RouteTarget, RuntimeSnapshot, SnapshotStore,
};
use rouse_store::{Durability, NewOutboxEntry, Outbox, OutboxError, TableQuota, WalOutbox};
use rouse_telemetry::{OtelSpan, OtelSpanKind, otel_span};

use crate::config::{AgentConfig, IngressConfig};

pub use grpc::IngestGrpcService;
pub use udp::UdpIngressStats;

/// Низкокардинальные счётчики ingress (без `batch_id`/`agent_id` в качестве labels).
#[derive(Debug, Default)]
pub struct IngressMetrics {
    pub accepted_total: AtomicU64,
    pub deduplicated_total: AtomicU64,
    pub rejected_total: AtomicU64,
    pub backpressure_total: AtomicU64,
    telemetry: std::sync::OnceLock<crate::telemetry::Telemetry>,
}

impl IngressMetrics {
    /// Привязывает общий Prometheus-реестр к счётчикам ingress.
    pub fn attach_telemetry(&self, telemetry: crate::telemetry::Telemetry) {
        let _ = self.telemetry.set(telemetry);
    }

    /// Возвращает привязанный реестр метрик, если он задан.
    pub fn telemetry(&self) -> Option<crate::telemetry::Telemetry> {
        self.telemetry.get().cloned()
    }
}

/// Итог успешного приёма батча.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IngestAck {
    pub batch_id: BatchId,
    pub sequence: u64,
    pub frame_bytes: u64,
    /// `true`, если батч с таким `BatchId` уже был записан ранее.
    pub deduplicated: bool,
}

/// Ошибки ingress, отображаемые в протокольные статусы на границе.
#[derive(Debug, Error)]
pub enum IngestError {
    /// Невалидный запрос (заголовки, схема, маршрут, слишком большой батч).
    #[error("некорректный запрос: {0}")]
    Invalid(String),
    /// Неподдерживаемое сжатие или формат.
    #[error("неподдерживаемый формат или сжатие: {0}")]
    UnsupportedMedia(String),
    /// Переполнение WAL: клиент должен повторить позже.
    #[error("перегрузка WAL, повтор через {retry_after:?}")]
    Backpressure { retry_after: Duration },
    /// Outbox остановлен или временно недоступен.
    #[error("WAL временно недоступен")]
    Unavailable,
    /// Внутренняя ошибка записи.
    #[error("ошибка записи в WAL: {0}")]
    Internal(String),
}

/// Разделяемое ядро push ingress для HTTP, gRPC и UDP обработчиков.
#[derive(Clone)]
pub struct IngressCore {
    outbox: WalOutbox,
    snapshot_store: Arc<SnapshotStore>,
    config: IngressConfig,
    metrics: Arc<IngressMetrics>,
    /// Ограничение числа одновременно обрабатываемых запросов до чтения тела.
    request_sem: Arc<Semaphore>,
    /// Общий бюджет памяти на буферы входящих тел в байтах.
    body_bytes_sem: Arc<Semaphore>,
}

impl IngressCore {
    /// Создаёт ядро ingress поверх открытого [`WalOutbox`].
    pub fn new(
        outbox: WalOutbox,
        snapshot_store: Arc<SnapshotStore>,
        config: IngressConfig,
        metrics: Arc<IngressMetrics>,
    ) -> Self {
        let request_sem = Arc::new(Semaphore::new(config.max_in_flight_requests.max(1)));
        let body_permits = usize::try_from(config.max_in_flight_body_bytes.min(1 << 30))
            .unwrap_or(usize::MAX)
            .max(1);
        Self {
            outbox,
            snapshot_store,
            config,
            metrics,
            request_sem,
            body_bytes_sem: Arc::new(Semaphore::new(body_permits)),
        }
    }

    fn backpressure(&self) -> IngestError {
        IngestError::Backpressure {
            retry_after: Duration::from_secs(self.config.retry_after_secs.max(1)),
        }
    }

    /// Неблокирующе захватывает слот обработки запроса (до чтения тела в HTTP/gRPC/UDP).
    pub(crate) fn try_acquire_slot(&self) -> Result<OwnedSemaphorePermit, IngestError> {
        self.request_sem
            .clone()
            .try_acquire_owned()
            .map_err(|_| self.backpressure())
    }

    /// Резервирует байты буфера входящего тела в общем бюджете памяти.
    pub(crate) fn try_acquire_body_bytes(
        &self,
        bytes: usize,
    ) -> Result<OwnedSemaphorePermit, IngestError> {
        let count = u32::try_from(bytes).map_err(|_| self.backpressure())?;
        self.body_bytes_sem
            .clone()
            .try_acquire_many_owned(count)
            .map_err(|_| self.backpressure())
    }

    /// Принимает батч в WAL и возвращает ACK только после обеспечения выбранной долговечности.
    pub async fn submit(
        &self,
        metadata: BatchMetadata,
        payload: Bytes,
    ) -> Result<IngestAck, IngestError> {
        let slot = self.try_acquire_slot()?;
        self.submit_with_slot(slot, metadata, payload).await
    }

    /// Принимает батч, маршрутизируя и заполняя метаданные WAL из переданного снапшота.
    ///
    /// Нужен pull-источникам (Kafka), которые декодируют порцию по реестру, скомпилированному
    /// из конкретного `RuntimeSnapshot`: повторное чтение активного поколения на записи в WAL
    /// создавало бы TOCTOU-гонку и смешивало payload старой схемы с метаданными новой.
    pub async fn submit_with_snapshot(
        &self,
        snapshot: &RuntimeSnapshot,
        metadata: BatchMetadata,
        payload: Bytes,
    ) -> Result<IngestAck, IngestError> {
        let slot = self.try_acquire_slot()?;
        self.submit_with_slot_and_snapshot(slot, Some(snapshot), metadata, payload, None)
            .await
    }

    /// Принимает батч с родительским спаном `rouse.ingress.receive` (для UDP worker'ов).
    pub(crate) async fn submit_with_trace(
        &self,
        metadata: BatchMetadata,
        payload: Bytes,
        receive: Option<&OtelSpan>,
    ) -> Result<IngestAck, IngestError> {
        let slot = self.try_acquire_slot()?;
        self.submit_with_slot_and_trace(slot, metadata, payload, receive)
            .await
    }

    /// Принимает батч из pull-источника по переданному снапшоту с родительским спаном
    /// обработки порции (например, `rouse.kafka.process`), чтобы `rouse.wal.append`
    /// внутри `WalOutbox` продолжил тот же trace.
    #[cfg(feature = "kafka")]
    pub(crate) async fn submit_with_snapshot_and_trace(
        &self,
        snapshot: &RuntimeSnapshot,
        metadata: BatchMetadata,
        payload: Bytes,
        parent: Option<&OtelSpan>,
    ) -> Result<IngestAck, IngestError> {
        let slot = self.try_acquire_slot()?;
        self.submit_with_slot_and_snapshot(slot, Some(snapshot), metadata, payload, parent)
            .await
    }

    /// Принимает батч при уже захваченном слоте конкурентности.
    pub(crate) async fn submit_with_slot(
        &self,
        slot: OwnedSemaphorePermit,
        metadata: BatchMetadata,
        payload: Bytes,
    ) -> Result<IngestAck, IngestError> {
        self.submit_with_slot_and_snapshot(slot, None, metadata, payload, None)
            .await
    }

    /// Принимает батч с родительским спаном `rouse.ingress.receive` транспорта.
    pub(crate) async fn submit_with_slot_and_trace(
        &self,
        slot: OwnedSemaphorePermit,
        metadata: BatchMetadata,
        payload: Bytes,
        receive: Option<&OtelSpan>,
    ) -> Result<IngestAck, IngestError> {
        self.submit_with_slot_and_snapshot(slot, None, metadata, payload, receive)
            .await
    }

    /// Родительский спан записи в WAL: `rouse.ingress.receive` у push-транспортов
    /// или `rouse.kafka.process` у pull-источника. Канонический спан `rouse.wal.append`
    /// создаётся внутри [`WalOutbox::append`] и сохраняет свой контекст в WAL v2.
    async fn submit_with_slot_and_snapshot(
        &self,
        _slot: OwnedSemaphorePermit,
        snapshot: Option<&RuntimeSnapshot>,
        mut metadata: BatchMetadata,
        payload: Bytes,
        receive: Option<&OtelSpan>,
    ) -> Result<IngestAck, IngestError> {
        let started = std::time::Instant::now();
        let telemetry = self.metrics.telemetry();
        if payload.is_empty() {
            self.metrics.rejected_total.fetch_add(1, Ordering::Relaxed);
            if let Some(t) = &telemetry {
                t.inc_ingress_rejected();
            }
            return Err(IngestError::Invalid("пустой payload батча".to_owned()));
        }
        if payload.len() as u64 > self.config.max_ingress_bytes {
            self.metrics.rejected_total.fetch_add(1, Ordering::Relaxed);
            if let Some(t) = &telemetry {
                t.inc_ingress_rejected();
            }
            return Err(IngestError::Invalid(format!(
                "размер батча {} превысил лимит {}",
                payload.len(),
                self.config.max_ingress_bytes
            )));
        }
        if metadata.stream.is_empty() {
            self.metrics.rejected_total.fetch_add(1, Ordering::Relaxed);
            if let Some(t) = &telemetry {
                t.inc_ingress_rejected();
            }
            return Err(IngestError::Invalid("не указан поток stream".to_owned()));
        }
        if metadata.batch_id == BatchId::from_bytes([0u8; 16]) {
            metadata.batch_id = BatchId::new();
            if let Some(receive) = receive
                && receive.is_active()
            {
                receive.set_string("rouse.batch_id", metadata.batch_id.to_string());
            }
        }

        let loaded;
        let snapshot = match snapshot {
            Some(snapshot) => snapshot,
            None => {
                loaded = self.snapshot_store.load();
                &loaded
            }
        };
        let mut table_quota = TableQuota::default();
        if !snapshot.routes.streams.is_empty() {
            #[cfg(feature = "clickhouse")]
            {
                // На admission сразу фиксируем выбранный пул, бакет и конфигурацию реплик в WAL:
                // retry после любого числа reload и рестарта процесса не пересчитывает маршрут.
                let pinned =
                    crate::router::resolve_pinned_route(&snapshot.routes, &metadata, &payload)
                        .map_err(|err| {
                            self.metrics.rejected_total.fetch_add(1, Ordering::Relaxed);
                            if let Some(t) = &telemetry {
                                t.inc_ingress_rejected();
                            }
                            IngestError::Invalid(format!("маршрут отклонён: {err}"))
                        })?;
                metadata.pinned_route = Some(pinned);
            }
            #[cfg(not(feature = "clickhouse"))]
            {
                let pool = snapshot
                    .routes
                    .resolve_admission(&metadata.stream, metadata.target)
                    .map_err(|e| {
                        self.metrics.rejected_total.fetch_add(1, Ordering::Relaxed);
                        if let Some(t) = &telemetry {
                            t.inc_ingress_rejected();
                        }
                        IngestError::Invalid(format!("маршрут отклонён: {e}"))
                    })?;
                let pool_id = match metadata.target {
                    RouteTarget::DefaultPool => snapshot.routes.streams[&metadata.stream]
                        .default_pool
                        .clone(),
                    RouteTarget::Shard(shard) => {
                        snapshot.routes.streams[&metadata.stream].shards[&shard].clone()
                    }
                };
                metadata.pinned_route = Some(rouse_core::PinnedRoute {
                    pool_id,
                    bucket: None,
                    pool: pool.clone(),
                });
            }
            // Квоты читаются из того же `RouteSnapshot`, что и `pinned_route`: маршрут и лимит
            // применяются атомарно для поколения бандла и подхватываются при hot-reload.
            if let Ok((stream_name, _)) =
                crate::router::normalize_stream_target(&metadata.stream, metadata.target)
                && let Some(route) = snapshot.routes.streams.get(stream_name)
            {
                table_quota = TableQuota {
                    max_outbox_bytes: route.max_outbox_bytes,
                    max_pending_batches: route.max_pending_batches,
                };
            }
            metadata.bundle_hash = snapshot.bundle_hash;
            metadata.route_generation = snapshot.routes.generation;
            metadata.schema_generation = snapshot.schemas.generation;
        }
        if metadata.uncompressed_bytes == 0 {
            metadata.uncompressed_bytes = payload.len() as u64;
        }

        #[cfg(feature = "otel")]
        let receive_parent = receive.and_then(OtelSpan::context);
        let entry = NewOutboxEntry {
            metadata,
            payload,
            durability: self.config.durability,
            table_quota,
            #[cfg(feature = "otel")]
            trace_context: receive_parent,
        };
        match self.outbox.append(entry).await {
            Ok(ack) => {
                self.metrics.accepted_total.fetch_add(1, Ordering::Relaxed);
                if let Some(t) = &telemetry {
                    t.inc_ingress_accepted();
                    t.observe_ingress_ack(started.elapsed());
                }
                Ok(IngestAck {
                    batch_id: ack.batch_id,
                    sequence: ack.sequence,
                    frame_bytes: ack.frame_bytes,
                    deduplicated: false,
                })
            }
            Err(OutboxError::DuplicateBatch(batch_id)) => {
                if let Some(existing) = self.outbox.lookup_batch(batch_id).await {
                    self.metrics
                        .deduplicated_total
                        .fetch_add(1, Ordering::Relaxed);
                    if let Some(t) = &telemetry {
                        t.inc_ingress_deduplicated();
                        t.observe_ingress_ack(started.elapsed());
                    }
                    Ok(IngestAck {
                        batch_id,
                        sequence: existing.sequence,
                        frame_bytes: existing.frame_bytes,
                        deduplicated: true,
                    })
                } else {
                    if let Some(receive) = receive {
                        receive.set_error("wal_unavailable");
                    }
                    Err(IngestError::Unavailable)
                }
            }
            Err(OutboxError::StorageFull { .. }) => {
                self.metrics
                    .backpressure_total
                    .fetch_add(1, Ordering::Relaxed);
                if let Some(t) = &telemetry {
                    t.inc_ingress_backpressure();
                }
                Err(IngestError::Backpressure {
                    retry_after: Duration::from_secs(self.config.retry_after_secs.max(1)),
                })
            }
            Err(OutboxError::Stopped) => Err(IngestError::Unavailable),
            Err(err) => {
                self.metrics.rejected_total.fetch_add(1, Ordering::Relaxed);
                if let Some(t) = &telemetry {
                    t.inc_ingress_rejected();
                }
                Err(IngestError::Internal(err.to_string()))
            }
        }
    }

    /// Текущие метрики для диагностики и тестов.
    pub fn metrics(&self) -> Arc<IngressMetrics> {
        Arc::clone(&self.metrics)
    }

    /// Возвращает ссылку на WAL.
    pub fn outbox(&self) -> &WalOutbox {
        &self.outbox
    }

    /// Максимальный размер входящего батча в байтах.
    pub fn config_max_ingress_bytes(&self) -> u64 {
        self.config.max_ingress_bytes
    }

    /// Максимальное число одновременно обрабатываемых запросов.
    pub(crate) fn max_in_flight_requests(&self) -> usize {
        self.config.max_in_flight_requests.max(1)
    }

    /// Режим долговечности ingress.
    pub fn durability(&self) -> Durability {
        self.config.durability
    }
}

/// Запущенный набор push ingress серверов.
pub struct IngressServers {
    pub core: IngressCore,
    pub udp_stats: Arc<UdpIngressStats>,
    tracker: TaskTracker,
    cancel: CancellationToken,
}

impl IngressServers {
    /// Запускает HTTP-сервер на переданном слушателе и опциональные gRPC/UDP серверы.
    pub async fn start(
        http_listener: TcpListener,
        config: &AgentConfig,
        snapshot_store: Arc<SnapshotStore>,
        outbox: WalOutbox,
        metrics: Arc<IngressMetrics>,
        cancel: CancellationToken,
    ) -> Result<Self, std::io::Error> {
        Self::start_with_telemetry(
            http_listener,
            config,
            snapshot_store,
            outbox,
            metrics,
            None,
            cancel,
        )
        .await
    }

    /// Запускает push ingress серверы с общим Prometheus-реестром (`GET /metrics` на HTTP).
    pub async fn start_with_telemetry(
        http_listener: TcpListener,
        config: &AgentConfig,
        snapshot_store: Arc<SnapshotStore>,
        outbox: WalOutbox,
        metrics: Arc<IngressMetrics>,
        telemetry: Option<crate::telemetry::Telemetry>,
        cancel: CancellationToken,
    ) -> Result<Self, std::io::Error> {
        if let Some(telemetry) = telemetry {
            metrics.attach_telemetry(telemetry);
        }
        config
            .ingress
            .validate(config.listen_http)
            .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidInput, err))?;
        let core = IngressCore::new(outbox, snapshot_store, config.ingress.clone(), metrics);
        let tracker = TaskTracker::new();
        let udp_stats = Arc::new(UdpIngressStats::default());

        // Все fallible bind выполняются до первого spawn: при ошибке открытия сокета
        // не должно оставаться фоновых задач без handle для shutdown.
        let unified_sockets = if let Some(unified_addr) = config.ingress.listen_unified {
            let tcp = TcpListener::bind(unified_addr).await?;
            let udp = tokio::net::UdpSocket::bind(unified_addr).await?;
            Some((tcp, udp))
        } else {
            None
        };
        let grpc_listener = if let Some(grpc_addr) = config.ingress.listen_grpc {
            Some(TcpListener::bind(grpc_addr).await?)
        } else {
            None
        };

        let http_core = core.clone();
        let http_cancel = cancel.child_token();
        tracker.spawn(async move {
            if let Err(err) = http::serve_http(http_listener, http_core, http_cancel).await {
                tracing::error!(error = %err, "HTTP ingress завершился с ошибкой");
            }
        });

        if let (Some(unified_addr), Some((unified_listener, unified_udp))) =
            (config.ingress.listen_unified, unified_sockets)
        {
            let unified_core = core.clone();
            let unified_cancel = cancel.child_token();
            tracker.spawn(async move {
                tracing::info!(listen = %unified_addr, "unified ingress (HTTP/1.1 + gRPC + UDP) запущен");
                if let Err(err) =
                    unified::serve_unified(unified_listener, unified_core, unified_cancel).await
                {
                    tracing::error!(error = %err, "unified ingress завершился с ошибкой");
                }
            });

            let udp_core = core.clone();
            let udp_cancel = cancel.child_token();
            let stats = Arc::clone(&udp_stats);
            let udp_tracker = tracker.clone();
            let udp_cfg = crate::config::UdpIngressConfig {
                listen: unified_addr,
                max_datagram_bytes: crate::config::default_udp_max_datagram_bytes(),
                default_stream: crate::config::default_udp_stream(),
                // На едином порту нет отдельной секции [ingress.udp]: подтверждение WAL включено.
                udp_ack: true,
            };
            tracker.spawn(async move {
                if let Err(err) = udp::serve_udp_on_socket(
                    unified_udp,
                    udp_cfg,
                    udp_core,
                    stats,
                    udp_tracker,
                    udp_cancel,
                )
                .await
                {
                    tracing::error!(error = %err, "unified UDP ingress завершился с ошибкой");
                }
            });
        }

        if let (Some(grpc_addr), Some(listener)) = (config.ingress.listen_grpc, grpc_listener) {
            let grpc_core = core.clone();
            let grpc_cancel = cancel.child_token();
            let max_decoding_bytes =
                grpc::max_grpc_decoding_bytes(config.ingress.max_ingress_bytes);
            tracker.spawn(async move {
                tracing::info!(listen = %grpc_addr, "gRPC ingress запущен");
                let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
                if let Err(err) = grpc::serve_grpc_with_incoming(
                    grpc_core,
                    max_decoding_bytes,
                    incoming,
                    grpc_cancel,
                )
                .await
                {
                    tracing::error!(error = %err, "gRPC ingress завершился с ошибкой");
                }
            });
        }

        if let Some(udp_cfg) = config.ingress.udp.clone() {
            let udp_core = core.clone();
            let udp_cancel = cancel.child_token();
            let stats = Arc::clone(&udp_stats);
            let udp_tracker = tracker.clone();
            tracker.spawn(async move {
                if let Err(err) =
                    udp::serve_udp(udp_cfg, udp_core, stats, udp_tracker, udp_cancel).await
                {
                    tracing::error!(error = %err, "UDP ingress завершился с ошибкой");
                }
            });
        }

        Ok(Self {
            core,
            udp_stats,
            tracker,
            cancel,
        })
    }

    /// Останавливает приём новых запросов и дожидается завершения in-flight обработчиков.
    pub async fn shutdown(self) {
        self.cancel.cancel();
        self.tracker.close();
        self.tracker.wait().await;
    }
}

/// Разбирает цель маршрута из имени потока `db.table@N` и/или явного номера шарда.
pub fn parse_route_target(
    stream: &str,
    explicit_shard: Option<u32>,
) -> Result<(String, RouteTarget), IngestError> {
    if let Some((base, suffix)) = stream.rsplit_once('@') {
        if base.is_empty() || suffix.is_empty() || !suffix.bytes().all(|b| b.is_ascii_digit()) {
            return Err(IngestError::Invalid(format!(
                "некорректный шард в потоке {stream:?}"
            )));
        }
        let shard: u32 = suffix
            .parse()
            .map_err(|_| IngestError::Invalid(format!("шард вне диапазона u32 в {stream:?}")))?;
        if let Some(other) = explicit_shard
            && other != shard
        {
            return Err(IngestError::Invalid(
                "конфликт шарда в имени потока и заголовке".to_owned(),
            ));
        }
        return Ok((base.to_owned(), RouteTarget::Shard(shard)));
    }
    let target = explicit_shard.map_or(RouteTarget::DefaultPool, RouteTarget::Shard);
    Ok((stream.to_owned(), target))
}

/// Возвращает режим долговечности по умолчанию для конфигурации.
pub const fn default_durability() -> Durability {
    Durability::GroupSync
}

/// Создаёт спан `rouse.ingress.decode` как дочерний к `rouse.ingress.receive`.
pub(crate) fn start_decode_span(receive: &OtelSpan) -> OtelSpan {
    let parent = receive.context();
    otel_span!(
        OtelSpanKind::Internal,
        "rouse.ingress.decode",
        parent.as_ref()
    )
}

/// Записывает общие атрибуты принятого батча на `rouse.ingress.receive`.
pub(crate) fn record_receive_batch(
    receive: &OtelSpan,
    metadata: &BatchMetadata,
    payload_bytes: usize,
) {
    if !receive.is_active() {
        return;
    }
    receive.set_str("rouse.stream", &metadata.stream);
    receive.set_string("rouse.batch_id", metadata.batch_id.to_string());
    receive.set_u64("rouse.payload_bytes", payload_bytes as u64);
    receive.set_u64("rouse.row_count", metadata.row_count);
}

/// Записывает формат и схему декодированного payload на `rouse.ingress.decode`.
pub(crate) fn record_decode_format(decode: &OtelSpan, metadata: &BatchMetadata) {
    decode.set_str("rouse.format", payload_format_name(metadata.format));
    decode.set_u64("rouse.schema_id", metadata.schema_id.0);
}

/// Стабильное имя формата payload без аллокации.
pub(crate) const fn payload_format_name(format: PayloadFormat) -> &'static str {
    match format {
        PayloadFormat::Native => "native",
        PayloadFormat::RowBinary => "row_binary",
        PayloadFormat::JsonEachRow => "json_each_row",
        PayloadFormat::RawBytes => "raw",
        PayloadFormat::ArrowIpc => "arrow_ipc",
    }
}

/// Стабильный класс ошибки ingress для span status без текста ошибки.
pub(crate) const fn ingest_error_type(err: &IngestError) -> &'static str {
    match err {
        IngestError::Invalid(_) => "invalid_request",
        IngestError::UnsupportedMedia(_) => "unsupported_media",
        IngestError::Backpressure { .. } => "backpressure",
        IngestError::Unavailable => "wal_unavailable",
        IngestError::Internal(_) => "wal_internal",
    }
}
