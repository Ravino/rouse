//! Reliable push ingress Rouse Agent (HTTP/gRPC/UDP) поверх локального WAL [`rouse_store::WalOutbox`].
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
//!
//! При `routes.<stream>.schema_validation = false` (дефолт) push-форматы `RowBinary`,
//! `JSONEachRow`, `Values` и `ArrowIpc` идут сырым passthrough без декодирования в Arrow;
//! `Native` — всегда passthrough. UDP-датаграммы используют внутренний формат `RawLines`,
//! поэтому при `schema_validation = false` на маршруте отклоняются до WAL с диагностикой
//! `unsupported_raw_body` (для UDP `RawLines` задавайте `schema_validation = true` и шаблон).

mod grpc;
mod http;
mod normalize;
mod outbox_router;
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
    BatchId, BatchMetadata, Compression, PayloadFormat, RouteDurability, RouteTarget,
    RuntimeSnapshot, SnapshotStore,
};
use rouse_store::{BodyKind, Durability, NewOutboxEntry, Outbox, OutboxError, TableQuota};
use rouse_telemetry::{OtelSpan, OtelSpanKind, otel_span};

use crate::config::{AgentConfig, IngressConfig};

pub use grpc::IngestGrpcService;
pub use normalize::PushNormalizer;
pub(crate) use normalize::{NormalizedPush, PushInputFormat, trim_ndjson_chunk, trim_values_chunk};
pub use outbox_router::OutboxRouter;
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
    /// Схема или маппинг отклонены (mapping отсутствует, несовместим или не прошёл валидацию).
    #[error("схема/маппинг отклонены: {0}")]
    Unprocessable(String),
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
    outbox: OutboxRouter,
    normalizer: PushNormalizer,
    snapshot_store: Arc<SnapshotStore>,
    config: IngressConfig,
    metrics: Arc<IngressMetrics>,
    /// Ограничение числа одновременно обрабатываемых запросов до чтения тела.
    request_sem: Arc<Semaphore>,
    /// Общий бюджет памяти на буферы входящих тел в байтах.
    body_bytes_sem: Arc<Semaphore>,
}

impl IngressCore {
    /// Создаёт ядро ingress поверх открытого [`rouse_store::WalOutbox`].
    pub fn new(
        outbox: impl Into<OutboxRouter>,
        snapshot_store: Arc<SnapshotStore>,
        config: IngressConfig,
        metrics: Arc<IngressMetrics>,
    ) -> Self {
        let outbox = outbox.into();
        let normalizer = outbox.normalizer();
        let request_sem = Arc::new(Semaphore::new(config.max_in_flight_requests.max(1)));
        let body_permits = usize::try_from(config.max_in_flight_body_bytes.min(1 << 30))
            .unwrap_or(usize::MAX)
            .max(1);
        Self {
            outbox,
            normalizer,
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
        self.submit_with_slot_and_snapshot(
            slot,
            Some(snapshot),
            metadata,
            payload,
            None,
            Vec::new(),
            BodyKind::default(),
        )
        .await
    }

    /// Принимает батч с родительским спаном `rouse.ingress.receive` (для UDP worker'ов).
    pub(crate) async fn submit_with_trace(
        &self,
        metadata: BatchMetadata,
        payload: Bytes,
        receive: Option<&OtelSpan>,
        columns: Vec<String>,
        body_kind: BodyKind,
    ) -> Result<IngestAck, IngestError> {
        let slot = self.try_acquire_slot()?;
        self.submit_with_slot_and_trace(slot, metadata, payload, receive, columns, body_kind)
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
        self.submit_with_slot_and_snapshot(
            slot,
            Some(snapshot),
            metadata,
            payload,
            parent,
            Vec::new(),
            BodyKind::default(),
        )
        .await
    }

    /// Принимает батч при уже захваченном слоте конкурентности.
    pub(crate) async fn submit_with_slot(
        &self,
        slot: OwnedSemaphorePermit,
        metadata: BatchMetadata,
        payload: Bytes,
    ) -> Result<IngestAck, IngestError> {
        self.submit_with_slot_and_snapshot(
            slot,
            None,
            metadata,
            payload,
            None,
            Vec::new(),
            BodyKind::default(),
        )
        .await
    }

    /// Принимает батч с родительским спаном `rouse.ingress.receive` транспорта.
    pub(crate) async fn submit_with_slot_and_trace(
        &self,
        slot: OwnedSemaphorePermit,
        metadata: BatchMetadata,
        payload: Bytes,
        receive: Option<&OtelSpan>,
        columns: Vec<String>,
        body_kind: BodyKind,
    ) -> Result<IngestAck, IngestError> {
        self.submit_with_slot_and_snapshot(
            slot, None, metadata, payload, receive, columns, body_kind,
        )
        .await
    }

    /// Родительский спан записи в WAL: `rouse.ingress.receive` у push-транспортов
    /// или `rouse.kafka.process` у pull-источника. Канонический спан `rouse.wal.append`
    /// создаётся внутри [`WalOutbox::append`] и сохраняет свой контекст в WAL v2.
    #[allow(clippy::too_many_arguments)]
    async fn submit_with_slot_and_snapshot(
        &self,
        _slot: OwnedSemaphorePermit,
        snapshot: Option<&RuntimeSnapshot>,
        mut metadata: BatchMetadata,
        payload: Bytes,
        receive: Option<&OtelSpan>,
        columns: Vec<String>,
        body_kind: BodyKind,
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
        let mut durability = self.config.durability;
        // Маршрут разрешается безусловно по живому снапшоту: нет потока/шарда в `routes` —
        // отказ клиенту до WAL, без fallback на пустой конфиг или дефолтный пул.
        #[cfg(feature = "clickhouse")]
        {
            // На admission сразу фиксируем выбранный пул, бакет и конфигурацию реплик в WAL:
            // retry после любого числа reload и рестарта процесса не пересчитывает маршрут.
            let pinned = crate::router::resolve_pinned_route(&snapshot.routes, &metadata, &payload)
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
        if let Ok(stream_name) = normalize_quota_stream(&metadata.stream, metadata.target)
            && let Some(route) = snapshot.routes.streams.get(stream_name)
        {
            table_quota = TableQuota {
                max_outbox_bytes: route.max_outbox_bytes,
                max_pending_batches: route.max_pending_batches,
            };
            durability = effective_durability(route.durability, self.config.durability);
        }
        metadata.bundle_hash = snapshot.bundle_hash;
        metadata.route_generation = snapshot.routes.generation;
        metadata.schema_generation = snapshot.schemas.generation;
        if metadata.uncompressed_bytes == 0 {
            metadata.uncompressed_bytes = payload.len() as u64;
        }
        if body_kind != BodyKind::Standard {
            metadata.compression = Compression::None;
        }

        #[cfg(feature = "otel")]
        let receive_parent = receive.and_then(OtelSpan::context);
        let entry = NewOutboxEntry {
            metadata,
            payload,
            durability,
            table_quota,
            #[cfg(feature = "otel")]
            trace_context: receive_parent,
            columns,
            body_kind,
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

    /// Возвращает ссылку на роутер Outbox (точку записи admission).
    pub fn outbox(&self) -> &OutboxRouter {
        &self.outbox
    }

    /// Секунды `Retry-After` для ответов `503 Unavailable` (по умолчанию >= 1).
    #[allow(dead_code)] // Вызывается в http.rs задачей A.
    pub(crate) fn retry_after_secs(&self) -> u64 {
        self.config.retry_after_secs.max(1)
    }

    /// Нормализует push-тело в канонический формат до `submit*` (загружает текущий снапшот сам).
    ///
    /// Вызывается только транспортными обработчиками push (`http.rs`, `grpc.rs`, `udp.rs`).
    /// Методы `submit*` нормализацию не выполняют, чтобы Kafka pull не нормализовался дважды.
    #[allow(dead_code)] // Вызывается транспортами задачи A.
    pub(crate) async fn normalize_push(
        &self,
        input: PushInputFormat,
        columns: Option<Vec<String>>,
        metadata: BatchMetadata,
        payload: Bytes,
    ) -> Result<NormalizedPush, IngestError> {
        let snapshot = self.snapshot_store.load();
        self.normalizer
            .normalize(&snapshot, input, columns, metadata, payload, &self.config)
            .await
    }

    /// Переопределяет push-нормализатор ядра.
    #[allow(dead_code)]
    pub(crate) fn with_normalizer(mut self, normalizer: PushNormalizer) -> Self {
        self.normalizer = normalizer;
        self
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
        outbox: impl Into<OutboxRouter>,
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
        outbox: impl Into<OutboxRouter>,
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

/// Разбирает цель маршрута с шардом и списком колонок в Go-совместимом формате.
///
/// Поддерживаются `db.t@3(A,B)`, `db.t(A,B)@3`, `db.t(A,B)` и `db.t@3`, а также отдельный
/// `explicit_columns` (заголовок `X-Rouse-Columns` / `x-rouse-columns`). Если списки колонок
/// заданы и в скобках, и явно, они обязаны совпадать поэлементно. Возвращает
/// `(base_table, target, columns)`, где `base_table` очищена от `@N` и скобок.
pub fn parse_target_and_columns(
    raw_target: &str,
    explicit_shard: Option<u32>,
    explicit_columns: Option<&str>,
) -> Result<(String, RouteTarget, Option<Vec<String>>), IngestError> {
    let s = raw_target.trim();
    if s.is_empty() {
        return Err(IngestError::Invalid(
            "цель маршрута не должна быть пустой".to_owned(),
        ));
    }

    let (name_part, cols_from_parens) = if s.contains('(') || s.contains(')') {
        let open = s.find('(');
        let close = open.and_then(|idx| s[idx + 1..].find(')').map(|rel| idx + 1 + rel));
        let (Some(open), Some(close)) = (open, close) else {
            return Err(IngestError::Invalid(
                "некорректный список колонок в цели".to_owned(),
            ));
        };
        let tail = &s[close + 1..];
        let valid_tail = tail.is_empty()
            || tail.strip_prefix('@').is_some_and(|digits| {
                !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit())
            });
        if s.matches('(').count() != 1
            || s.matches(')').count() != 1
            || s[..open].contains(')')
            || !valid_tail
        {
            return Err(IngestError::Invalid(
                "некорректный список колонок в цели".to_owned(),
            ));
        }
        let cols_str = &s[open + 1..close];
        let parsed = parse_column_list(cols_str)?;
        (format!("{}{}", &s[..open], tail), Some(parsed))
    } else {
        (s.to_owned(), None)
    };

    let explicit_cols = explicit_columns.map(parse_column_list).transpose()?;
    let columns = match (cols_from_parens, explicit_cols) {
        (Some(from_parens), Some(explicit)) => {
            if from_parens != explicit {
                return Err(IngestError::Invalid("конфликт списка колонок".to_owned()));
            }
            Some(from_parens)
        }
        (Some(cols), None) | (None, Some(cols)) => Some(cols),
        (None, None) => None,
    };

    let (base_table, target) = parse_route_target(&name_part, explicit_shard)?;
    if base_table.is_empty()
        || base_table.contains('(')
        || base_table.contains(')')
        || base_table.contains('@')
        || base_table.contains('\0')
        || base_table.contains('\r')
        || base_table.contains('\n')
    {
        return Err(IngestError::Invalid(format!(
            "некорректное имя таблицы {base_table:?}"
        )));
    }
    Ok((base_table, target, columns))
}

/// Проверяет одиночные имена колонок и длину списка по правилам SQL-списка ClickHouse.
/// Возвращает `Err` с описанием без SQL-запроса (используется и ingress, и `ch_http`).
pub(crate) fn validate_column_names(cols: &[String]) -> Result<(), String> {
    if cols.len() > 1024 {
        return Err(format!(
            "слишком много колонок в списке: {} (максимум 1024)",
            cols.len()
        ));
    }
    for col in cols {
        if col.is_empty() || col.contains(['\0', ',', '\r', '\n']) || col.trim() != col {
            return Err(format!("недопустимое имя колонки {col:?}"));
        }
    }
    Ok(())
}

fn parse_column_list(raw: &str) -> Result<Vec<String>, IngestError> {
    if raw.trim().is_empty() {
        return Err(IngestError::Invalid(
            "список колонок не должен быть пустым".to_owned(),
        ));
    }
    let mut cols = Vec::new();
    let mut seen = std::collections::BTreeSet::new();
    for part in raw.split(',') {
        let name = part.trim();
        if name.is_empty()
            || name.contains('\0')
            || name.contains('\r')
            || name.contains('\n')
            || name.contains(',')
        {
            return Err(IngestError::Invalid(format!(
                "некорректное имя колонки {name:?}"
            )));
        }
        if !seen.insert(name.to_owned()) {
            return Err(IngestError::Invalid(format!(
                "дубликат колонки {name:?} в списке"
            )));
        }
        cols.push(name.to_owned());
    }
    if cols.is_empty() {
        return Err(IngestError::Invalid(
            "список колонок не должен быть пустым".to_owned(),
        ));
    }
    validate_column_names(&cols).map_err(IngestError::Invalid)?;
    Ok(cols)
}

fn normalize_quota_stream(stream: &str, target: RouteTarget) -> Result<&str, ()> {
    #[cfg(feature = "clickhouse")]
    {
        crate::router::normalize_stream_target(stream, target)
            .map(|(base, _)| base)
            .map_err(|_| ())
    }
    #[cfg(not(feature = "clickhouse"))]
    {
        if let Some((base, suffix)) = stream.rsplit_once('@')
            && target == RouteTarget::DefaultPool
            && !base.is_empty()
            && !suffix.is_empty()
            && suffix.bytes().all(|b| b.is_ascii_digit())
        {
            return Ok(base);
        }
        Ok(stream)
    }
}

/// Возвращает режим долговечности по умолчанию для конфигурации.
pub const fn default_durability() -> Durability {
    Durability::GroupSync
}

/// Эффективная долговечность записи: override маршрута (`Some`) либо глобальный дефолт.
///
/// `RouteDurability` и `Durability` — одноимённые режимы в разных крейтах (`rouse-core` не зависит
/// от `rouse-store`); строки сериализации совпадают побайтово.
pub(crate) fn effective_durability(
    route_d: Option<RouteDurability>,
    default_d: Durability,
) -> Durability {
    match route_d {
        Some(RouteDurability::GroupSync) => Durability::GroupSync,
        Some(RouteDurability::Relaxed) => Durability::Relaxed,
        None => default_d,
    }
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
        IngestError::Unprocessable(_) => "unprocessable_schema",
        IngestError::UnsupportedMedia(_) => "unsupported_media",
        IngestError::Backpressure { .. } => "backpressure",
        IngestError::Unavailable => "wal_unavailable",
        IngestError::Internal(_) => "wal_internal",
    }
}

#[cfg(test)]
mod target_tests {
    use super::*;

    #[test]
    fn parses_supported_target_combinations() {
        let cases = [
            ("db.t@3(A,B)", Some(3), vec!["A", "B"]),
            ("db.t(A,B)@3", Some(3), vec!["A", "B"]),
            (" db.t@3(A, B) ", Some(3), vec!["A", "B"]),
        ];
        for (raw, shard, cols) in cases {
            let (base, target, parsed_cols) = parse_target_and_columns(raw, None, None).unwrap();
            assert_eq!(base, "db.t");
            assert_eq!(target, RouteTarget::Shard(3));
            assert_eq!(parsed_cols.unwrap(), cols);
            assert_eq!(shard, Some(3));
        }

        let (base, target, cols) = parse_target_and_columns("db.t@3", None, None).unwrap();
        assert_eq!(base, "db.t");
        assert_eq!(target, RouteTarget::Shard(3));
        assert_eq!(cols, None);

        let (base, target, cols) = parse_target_and_columns("db.t(A,B)", None, None).unwrap();
        assert_eq!(base, "db.t");
        assert_eq!(target, RouteTarget::DefaultPool);
        assert_eq!(cols.unwrap(), vec!["A", "B"]);

        let (base, target, cols) = parse_target_and_columns("db.t", Some(5), None).unwrap();
        assert_eq!(base, "db.t");
        assert_eq!(target, RouteTarget::Shard(5));
        assert_eq!(cols, None);

        let (_, _, cols) = parse_target_and_columns("db.t(A,B)", Some(2), Some(" A , B ")).unwrap();
        assert_eq!(cols.unwrap(), vec!["A", "B"]);
    }

    #[test]
    fn rejects_conflicts_duplicates_and_bad_syntax() {
        let bad: &[(&str, Option<u32>, Option<&str>)] = &[
            ("db.t@3", Some(4), None),
            ("db.t(A,B)@3", Some(1), None),
            ("db.t(A,B)", None, Some("B,A")),
            ("db.t", None, Some("A,A")),
            ("db.t", None, Some("")),
            ("db.t", None, Some("   ")),
            ("db.t()", None, None),
            ("db.t(A,)", None, None),
            ("db.t(A,,B)", None, None),
            ("db.t(A,A)", None, None),
            ("db.t(A)(B)", None, None),
            ("db.t(A)x", None, None),
            ("db.t@x(A)", None, None),
            ("db.t(A", None, None),
            ("db.t)A(", None, None),
            ("db@x@1", None, None),
            ("@1(A)", None, None),
            ("", None, None),
            ("  ", None, None),
        ];
        for (raw, shard, cols) in bad {
            assert!(
                parse_target_and_columns(raw, *shard, *cols).is_err(),
                "ожидалась ошибка для ({raw:?}, {shard:?}, {cols:?})"
            );
        }
    }
}

#[cfg(test)]
mod durability_tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use rouse_core::{
        BundleHash, Generation, PoolConfig, ReplicaConfig, RouteSnapshot, SchemaId, SchemaSnapshot,
        ShardPolicy, StorageBackend, StreamRoute,
    };
    use rouse_store::{WalConfig, WalOutbox};
    use rouse_telemetry::MetricsCollector;

    use super::*;

    fn route_with(durability: Option<RouteDurability>) -> StreamRoute {
        let mut pools = BTreeMap::new();
        pools.insert(
            "default".to_owned(),
            PoolConfig {
                replicas: vec![ReplicaConfig {
                    endpoint: "http://127.0.0.1:8123".to_owned(),
                    weight: 10,
                }],
                compression: Compression::None,
                max_in_flight: 4,
            },
        );
        StreamRoute {
            default_pool: "default".to_owned(),
            policy: ShardPolicy::Explicit,
            shards: BTreeMap::new(),
            pools,
            max_outbox_bytes: None,
            max_pending_batches: None,
            storage: StorageBackend::Disk,
            push_schema: None,
            schema_validation: false,
            batching: None,
            durability,
        }
    }

    fn snapshot_with(
        generation: Generation,
        events: Option<RouteDurability>,
        audit: Option<RouteDurability>,
    ) -> RuntimeSnapshot {
        let mut streams = BTreeMap::new();
        streams.insert("db.events".to_owned(), route_with(events));
        streams.insert("db.audit".to_owned(), route_with(audit));
        RuntimeSnapshot {
            generation,
            bundle_hash: BundleHash::ZERO,
            routes: RouteSnapshot {
                generation,
                streams,
            },
            schemas: SchemaSnapshot {
                generation,
                schemas: BTreeMap::new(),
            },
            transforms: Vec::new(),
            created_at_unix_ms: 0,
        }
    }

    fn metadata_for(stream: &str) -> BatchMetadata {
        BatchMetadata {
            batch_id: BatchId::new(),
            bundle_hash: BundleHash::ZERO,
            schema_id: SchemaId(1),
            schema_generation: Generation::INITIAL,
            route_generation: Generation::INITIAL,
            stream: stream.to_owned(),
            target: RouteTarget::DefaultPool,
            format: PayloadFormat::RawBytes,
            compression: Compression::None,
            row_count: 1,
            uncompressed_bytes: 0,
            created_at_unix_ms: 1,
            pinned_route: None,
        }
    }

    fn segment_sync_count(wal: &WalOutbox) -> u64 {
        let mut out = String::new();
        wal.metrics().collect(&mut out);
        out.lines()
            .find_map(|line| {
                line.strip_prefix("rouse_wal_fdatasync_duration_seconds_count{file=\"segment\"} ")
            })
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(0)
    }

    async fn segment_syncs_for_submit(core: &IngressCore, wal: &WalOutbox, stream: &str) -> u64 {
        let before = segment_sync_count(wal);
        core.submit(metadata_for(stream), Bytes::from_static(b"payload"))
            .await
            .unwrap();
        segment_sync_count(wal) - before
    }

    /// Клиент шлёт таблицу НЕ из маршрутов конфига (`routes.streams` непуст): отказ сразу на admission
    /// до WAL — ничего не записано в Outbox, `rejected_total` и `rouse_ingress_rejected_total` выросли.
    #[tokio::test]
    async fn unknown_stream_rejected_on_admission_before_wal() {
        use std::sync::atomic::Ordering;
        let dir = tempfile::tempdir().unwrap();
        let wal = WalOutbox::open(WalConfig::new(dir.path(), 64 << 20))
            .await
            .unwrap();
        let router = OutboxRouter::from_disk(wal.clone());
        let store = Arc::new(SnapshotStore::new(snapshot_with(
            Generation::INITIAL,
            None,
            None,
        )));
        let metrics = Arc::new(IngressMetrics::default());
        let telemetry = crate::telemetry::Telemetry::new();
        metrics.attach_telemetry(telemetry.clone());
        let core = IngressCore::new(
            router,
            store,
            IngressConfig {
                durability: Durability::Relaxed,
                ..IngressConfig::default()
            },
            metrics.clone(),
        );
        let err = core
            .submit(
                metadata_for("db.not_in_routes"),
                Bytes::from_static(b"(1,'x')"),
            )
            .await
            .expect_err("неизвестный маршрут должен быть отклонён до WAL");
        assert!(
            matches!(err, IngestError::Invalid(ref m) if m.contains("маршрут отклонён")),
            "ожидался Invalid('маршрут отклонён ...'), получено {err:?}"
        );
        assert_eq!(metrics.rejected_total.load(Ordering::Relaxed), 1);
        assert_eq!(metrics.accepted_total.load(Ordering::Relaxed), 0);
        let prom = telemetry.render_prometheus();
        assert!(
            prom.lines()
                .any(|l| l.starts_with("rouse_ingress_rejected_total ") && l.ends_with(" 1")),
            "ожидался rouse_ingress_rejected_total 1 в метриках"
        );
        let cp = wal.checkpoint().await.unwrap();
        assert_eq!(cp.pending_count, 0, "в Outbox ничего не записано");
        assert!(
            wal.read(
                rouse_store::OutboxCursor::default(),
                rouse_store::ReadLimits {
                    max_entries: 10,
                    max_bytes: 1 << 20,
                },
            )
            .await
            .unwrap()
            .is_empty()
        );
        wal.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn route_durability_overrides_global_and_hot_reloads() {
        let dir = tempfile::tempdir().unwrap();
        let mut wal_cfg = WalConfig::new(dir.path(), 64 << 20);
        // Выключаем фоновый таймер, чтобы точно считать fdatasync только от самих записей.
        wal_cfg.relaxed_sync_interval = Duration::ZERO;
        let wal = WalOutbox::open(wal_cfg).await.unwrap();
        let router = OutboxRouter::from_disk(wal.clone());

        let store = Arc::new(SnapshotStore::new(snapshot_with(
            Generation::INITIAL,
            Some(RouteDurability::Relaxed),
            None,
        )));

        let global_sync = IngressCore::new(
            router.clone(),
            Arc::clone(&store),
            IngressConfig {
                durability: Durability::GroupSync,
                ..IngressConfig::default()
            },
            Arc::new(IngressMetrics::default()),
        );
        let global_relaxed = IngressCore::new(
            router,
            Arc::clone(&store),
            IngressConfig {
                durability: Durability::Relaxed,
                ..IngressConfig::default()
            },
            Arc::new(IngressMetrics::default()),
        );

        // При глобальном GroupSync override Relaxed снимает ожидание fdatasync, а None наследует GroupSync.
        assert_eq!(
            segment_syncs_for_submit(&global_sync, &wal, "db.events").await,
            0
        );
        assert_eq!(
            segment_syncs_for_submit(&global_sync, &wal, "db.audit").await,
            1
        );
        // При глобальном Relaxed маршрут без override наследует Relaxed.
        assert_eq!(
            segment_syncs_for_submit(&global_relaxed, &wal, "db.audit").await,
            0
        );
        // Публичный глобальный геттер сигнатуры и значения не меняет.
        assert_eq!(global_sync.durability(), Durability::GroupSync);

        // Hot reload: меняем только `route.durability` новым снимком без пересоздания ядра/WAL.
        let next_gen = Generation::INITIAL.next();
        store
            .activate(
                None,
                snapshot_with(
                    next_gen,
                    Some(RouteDurability::GroupSync),
                    Some(RouteDurability::Relaxed),
                ),
            )
            .unwrap();

        assert_eq!(
            segment_syncs_for_submit(&global_sync, &wal, "db.events").await,
            1
        );
        assert_eq!(
            segment_syncs_for_submit(&global_relaxed, &wal, "db.events").await,
            1
        );
        assert_eq!(
            segment_syncs_for_submit(&global_relaxed, &wal, "db.audit").await,
            0
        );

        wal.shutdown().await.unwrap();
    }

    fn empty_routes_snapshot(generation: Generation) -> RuntimeSnapshot {
        let mut snap = snapshot_with(generation, None, None);
        snap.routes.streams.clear();
        snap
    }

    #[tokio::test]
    async fn empty_routes_from_start_rejects_admission_with_zero_pending() {
        use std::sync::atomic::Ordering;
        let dir = tempfile::tempdir().unwrap();
        let wal = WalOutbox::open(WalConfig::new(dir.path(), 64 << 20))
            .await
            .unwrap();
        let store = Arc::new(SnapshotStore::new(empty_routes_snapshot(
            Generation::INITIAL,
        )));
        assert!(store.load().routes.streams.is_empty());
        let metrics = Arc::new(IngressMetrics::default());
        let core = IngressCore::new(
            OutboxRouter::from_disk(wal.clone()),
            store,
            IngressConfig::default(),
            metrics.clone(),
        );
        let err = core
            .submit(metadata_for("db.events"), Bytes::from_static(b"payload"))
            .await
            .expect_err("при пустых routes admission обязан вернуть Invalid, а не 202");
        assert!(
            matches!(err, IngestError::Invalid(ref m) if m.contains("маршрут отклонён")),
            "получено {err:?}"
        );
        assert_eq!(metrics.rejected_total.load(Ordering::Relaxed), 1);
        assert_eq!(metrics.accepted_total.load(Ordering::Relaxed), 0);
        assert_eq!(wal.checkpoint().await.unwrap().pending_count, 0);
        assert!(
            wal.read(
                rouse_store::OutboxCursor::default(),
                rouse_store::ReadLimits {
                    max_entries: 10,
                    max_bytes: 1 << 20,
                },
            )
            .await
            .unwrap()
            .is_empty()
        );
        wal.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn empty_live_routes_reject_admission_even_with_old_pinned_route() {
        use std::sync::atomic::Ordering;
        let dir = tempfile::tempdir().unwrap();
        let wal = WalOutbox::open(WalConfig::new(dir.path(), 64 << 20))
            .await
            .unwrap();
        let store = Arc::new(SnapshotStore::new(snapshot_with(
            Generation::INITIAL,
            None,
            None,
        )));
        let metrics = Arc::new(IngressMetrics::default());
        let telemetry = crate::telemetry::Telemetry::new();
        metrics.attach_telemetry(telemetry.clone());
        let core = IngressCore::new(
            OutboxRouter::from_disk(wal.clone()),
            Arc::clone(&store),
            IngressConfig {
                durability: Durability::Relaxed,
                ..IngressConfig::default()
            },
            metrics.clone(),
        );

        // Пока маршрут в живом конфиге есть — кадр принимается и получает pinned_route.
        let accepted = core
            .submit(metadata_for("db.events"), Bytes::from_static(b"ok-1"))
            .await
            .expect("живой маршрут должен принимать пакет");
        assert_eq!(wal.checkpoint().await.unwrap().pending_count, 1);

        // Маршрут удалили из живого конфига (streams пуст) — даже старый pinned_route не спасает.
        store
            .activate(None, empty_routes_snapshot(Generation::INITIAL.next()))
            .unwrap();
        let mut stale_meta = metadata_for("db.events");
        stale_meta.pinned_route = accepted_pinned_route(&wal, accepted.batch_id).await;
        assert!(stale_meta.pinned_route.is_some());
        let err = core
            .submit(stale_meta, Bytes::from_static(b"must-drop"))
            .await
            .expect_err("пустой живой routes обязан отклонять admission");
        assert!(
            matches!(err, IngestError::Invalid(ref m) if m.contains("маршрут отклонён")),
            "ожидался Invalid('маршрут отклонён ...'), получено {err:?}"
        );
        assert_eq!(metrics.rejected_total.load(Ordering::Relaxed), 1);
        assert_eq!(metrics.accepted_total.load(Ordering::Relaxed), 1);
        assert_eq!(
            wal.checkpoint().await.unwrap().pending_count,
            1,
            "отклонённый пакет не должен попадать в Outbox/WAL"
        );
        assert_eq!(
            wal.read(
                rouse_store::OutboxCursor::default(),
                rouse_store::ReadLimits {
                    max_entries: 10,
                    max_bytes: 1 << 20,
                }
            )
            .await
            .unwrap()
            .len(),
            1
        );

        // С самого старта пустой живой конфиг (без первичного маршрута) — тоже отказ и 0 записей.
        store
            .activate(None, empty_routes_snapshot(Generation(10)))
            .unwrap();
        let err = core
            .submit(
                metadata_for("db.events"),
                Bytes::from_static(b"must-drop-2"),
            )
            .await
            .expect_err("при изначально пустом routes пакет не принимается");
        assert!(matches!(err, IngestError::Invalid(_)));
        assert_eq!(metrics.rejected_total.load(Ordering::Relaxed), 2);
        assert!(
            telemetry
                .render_prometheus()
                .lines()
                .any(|l| l.starts_with("rouse_ingress_rejected_total ") && l.ends_with(" 2"))
        );
        assert_eq!(wal.checkpoint().await.unwrap().pending_count, 1);
        wal.shutdown().await.unwrap();
    }

    async fn accepted_pinned_route(
        wal: &WalOutbox,
        batch_id: BatchId,
    ) -> Option<rouse_core::PinnedRoute> {
        let entries = wal
            .read(
                rouse_store::OutboxCursor::default(),
                rouse_store::ReadLimits {
                    max_entries: 10,
                    max_bytes: 1 << 20,
                },
            )
            .await
            .ok()?;
        entries
            .into_iter()
            .find(|e| e.metadata.batch_id == batch_id)
            .and_then(|e| e.metadata.pinned_route)
    }

    #[tokio::test]
    async fn unknown_shard_on_live_route_rejected_before_wal() {
        use std::sync::atomic::Ordering;
        let dir = tempfile::tempdir().unwrap();
        let wal = WalOutbox::open(WalConfig::new(dir.path(), 64 << 20))
            .await
            .unwrap();
        let mut snap = snapshot_with(Generation::INITIAL, None, None);
        if let Some(route) = snap.routes.streams.get_mut("db.events") {
            route.shards.insert(1, "default".to_owned());
        }
        let store = Arc::new(SnapshotStore::new(snap));
        let metrics = Arc::new(IngressMetrics::default());
        let core = IngressCore::new(
            OutboxRouter::from_disk(wal.clone()),
            store,
            IngressConfig::default(),
            metrics.clone(),
        );

        let mut explicit_shard = metadata_for("db.events");
        explicit_shard.target = RouteTarget::Shard(99);
        for meta in [explicit_shard, metadata_for("db.events@99")] {
            let err = core
                .submit(meta, Bytes::from_static(b"shard-data"))
                .await
                .expect_err("неизвестный шард должен отклоняться до WAL");
            assert!(
                matches!(err, IngestError::Invalid(ref m) if m.contains("маршрут отклонён")),
                "ожидался Invalid маршрут отклонён, получено {err:?}"
            );
        }
        assert_eq!(metrics.rejected_total.load(Ordering::Relaxed), 2);
        assert_eq!(wal.checkpoint().await.unwrap().pending_count, 0);

        // Валидный шард 1 по-прежнему принимается.
        let mut valid_shard = metadata_for("db.events");
        valid_shard.target = RouteTarget::Shard(1);
        let ok = core
            .submit(valid_shard, Bytes::from_static(b"shard-1"))
            .await
            .expect("известный шард принимается");
        assert!(ok.sequence >= 1);
        assert_eq!(wal.checkpoint().await.unwrap().pending_count, 1);
        wal.shutdown().await.unwrap();
    }
}
