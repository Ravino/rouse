//! Клиент Rouse Edge: обнаружение `GET /.well-known/rouse-edge` с кэшированием,
//! постоянный bidirectional стрим (gRPC/HTTP2 или `tcp-meow`) с прикладными кредитами,
//! автоматический повтор неподтверждённых батчей после реконнекта и fallback на прямой HTTP.

use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use rouse_codec::clickhouse::compress_body;
use rouse_core::{AckStatus, BatchId, CreditGrant, DeliveryAck, TraceContext};
use rouse_proto::meow::{MAGIC, MeowFrame};
use rouse_proto::v1;
use rouse_telemetry::{OtelSpan, OtelSpanKind, otel_span};
use rustls_pki_types::pem::PemObject;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{Mutex, mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio_rustls::TlsConnector;
use tokio_util::sync::CancellationToken;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint};
use tracing::{debug, info, warn};

use crate::ch_http::{ClickHouseHttpConfig, ClickHouseHttpEgress};
use crate::egress::{Egress, EgressBatch, EgressError, EgressTarget};

const CAPABILITIES_PATH: &str = "/.well-known/rouse-edge";
const STREAM_QUEUE: usize = 512;

/// Предпочтительный транспорт Agent ↔ Edge.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum EdgeTransportPreference {
    /// Автоматически выбрать по лестнице `Meow` → `gRPC` → `HTTP` (с cooldown проблемных ступеней).
    Auto,
    /// Предпочесть bidirectional gRPC поверх HTTP/2, при недоступности — HTTP (никогда не `tcp-meow`).
    #[serde(alias = "grpc")]
    GrpcHttp2,
    /// Предпочесть постоянный бинарный TCP `tcp-meow` (опционально TLS), при недоступности — HTTP (никогда не gRPC).
    #[serde(alias = "meow")]
    TcpMeow,
}

/// Конкретный выбранный транспорт.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EdgeTransport {
    /// Bidirectional gRPC поверх HTTP/2.
    GrpcHttp2,
    /// Постоянный бинарный TCP `tcp-meow`.
    TcpMeow,
}

/// Настройки клиентского TLS для подключения к Edge.
#[derive(Debug, Clone, Default)]
pub struct EdgeClientTlsConfig {
    /// Путь к PEM CA-сертификату для проверки сервера.
    pub ca_cert_path: Option<PathBuf>,
    /// Ожидаемое DNS-имя сервера в сертификате (если отличается от хоста URL).
    pub server_name: Option<String>,
}

/// Конфигурация [`EdgeEgress`].
#[derive(Debug, Clone)]
pub struct EdgeEgressConfig {
    /// Базовый URL Edge (например, `http://127.0.0.1:13381` или `https://edge:13381`).
    pub origin: String,
    /// Предпочтительный транспорт.
    pub transport: EdgeTransportPreference,
    /// Явный адрес `host:port` для `tcp-meow` (если не задан — берётся из `meow_addr` или общий порт `origin`).
    pub meow_endpoint: Option<String>,
    /// Опциональный fallback на прямой ClickHouse HTTP при длительной недоступности Edge.
    pub fallback: Option<ClickHouseHttpConfig>,
    /// Таймаут проверки `GET /.well-known/rouse-edge`.
    pub discovery_timeout: Duration,
    /// Время жизни положительного результата обнаружения.
    pub positive_ttl: Duration,
    /// Время жизни отрицательного результата (обычный ClickHouse или Edge недоступен).
    pub negative_ttl: Duration,
    /// Таймаут установления соединения.
    pub connect_timeout: Duration,
    /// Начальная задержка reconnect.
    pub reconnect_min: Duration,
    /// Максимальная задержка reconnect.
    pub reconnect_max: Duration,
    /// Число подряд идущих сбоев подключения до перехода на direct HTTP fallback.
    pub failures_before_fallback: u32,
    /// Время удержания fallback-режима перед повторной проверкой Edge.
    pub fallback_cooldown: Duration,
    /// Cooldown транспорта после ошибки подключения/handshake, чтобы не перебирать мёртвый
    /// Meow/gRPC на каждом батче. По окончании cooldown лестница пробуется снова с верхней ступени.
    pub transport_cooldown: Duration,
    /// Клиентский TLS.
    pub tls: Option<EdgeClientTlsConfig>,
}

impl EdgeEgressConfig {
    /// Создаёт конфигурацию с безопасными значениями по умолчанию.
    pub fn new(origin: impl Into<String>) -> Self {
        Self {
            origin: origin.into(),
            transport: EdgeTransportPreference::Auto,
            meow_endpoint: None,
            fallback: None,
            discovery_timeout: Duration::from_millis(1000),
            positive_ttl: Duration::from_secs(60),
            negative_ttl: Duration::from_secs(15),
            connect_timeout: Duration::from_secs(3),
            reconnect_min: Duration::from_millis(50),
            reconnect_max: Duration::from_secs(5),
            failures_before_fallback: 3,
            fallback_cooldown: Duration::from_secs(30),
            transport_cooldown: Duration::from_secs(15),
            tls: None,
        }
    }
}

/// Кэширующий клиент обнаружения возможностей Rouse Edge.
pub struct EdgeDiscovery {
    client: reqwest::Client,
    timeout: Duration,
    positive_ttl: Duration,
    negative_ttl: Duration,
    cache: Mutex<HashMap<String, CacheEntry>>,
    probe_lock: Mutex<()>,
}

struct CacheEntry {
    checked_at: Instant,
    capabilities: Option<Arc<EdgeCapabilitiesInfo>>,
}

/// Краткая информация о возможностях обнаруженного Edge.
#[derive(Debug, Clone)]
pub struct EdgeCapabilitiesInfo {
    /// Поддерживаемые транспорты.
    pub transports: Vec<String>,
    /// Максимальный размер батча.
    pub max_batch_bytes: u64,
    /// Максимум батчей в полёте.
    pub max_in_flight_batches: u32,
    /// Максимум байт в полёте.
    pub max_in_flight_bytes: u64,
    /// Дополнительные параметры (`meow_addr`, `http_addr`, ...).
    pub features: HashMap<String, String>,
}

impl EdgeDiscovery {
    /// Создаёт обнаруживатель с общим HTTP-клиентом (rustls).
    pub fn new(timeout: Duration, positive_ttl: Duration, negative_ttl: Duration) -> Self {
        let client = reqwest::Client::builder()
            .connect_timeout(timeout.min(Duration::from_secs(5)))
            .timeout(timeout)
            .pool_max_idle_per_host(2)
            .build()
            .unwrap_or_default();
        Self {
            client,
            timeout,
            positive_ttl,
            negative_ttl,
            cache: Mutex::new(HashMap::new()),
            probe_lock: Mutex::new(()),
        }
    }

    /// Проверяет origin (с кэшированием) и возвращает возможности Edge или `None`.
    pub async fn discover(&self, origin: &str) -> Option<Arc<EdgeCapabilitiesInfo>> {
        let key = origin.trim_end_matches('/').to_owned();
        // Single-flight: параллельные батчи на холодном кэше делают ровно один discovery GET.
        let _probe_guard = self.probe_lock.lock().await;
        {
            let cache = self.cache.lock().await;
            if let Some(entry) = cache.get(&key) {
                let ttl = if entry.capabilities.is_some() {
                    self.positive_ttl
                } else {
                    self.negative_ttl
                };
                if entry.checked_at.elapsed() < ttl {
                    return entry.capabilities.clone();
                }
            }
        }
        let probed = self.probe_uncached(&key).await;
        let mut cache = self.cache.lock().await;
        cache.insert(
            key,
            CacheEntry {
                checked_at: Instant::now(),
                capabilities: probed.clone(),
            },
        );
        probed
    }

    /// Выполняет прямой HTTP-запрос без обращения к кэшу.
    pub async fn probe_uncached(&self, origin: &str) -> Option<Arc<EdgeCapabilitiesInfo>> {
        let url = format!("{}{CAPABILITIES_PATH}", origin.trim_end_matches('/'));
        let resp = tokio::time::timeout(self.timeout, self.client.get(&url).send())
            .await
            .ok()?
            .ok()?;
        if !resp.status().is_success() {
            return None;
        }
        let body = resp.bytes().await.ok()?;
        #[derive(Deserialize)]
        struct WireCapabilities {
            product: String,
            #[serde(default)]
            stream_versions: Vec<u32>,
            #[serde(default)]
            transports: Vec<String>,
            #[serde(default)]
            max_batch_bytes: u64,
            #[serde(default)]
            max_in_flight_batches: u32,
            #[serde(default)]
            max_in_flight_bytes: u64,
            #[serde(default)]
            features: HashMap<String, String>,
        }
        let wire: WireCapabilities = serde_json::from_slice(&body).ok()?;
        if wire.product != "rouse-edge" || !wire.stream_versions.contains(&1) {
            return None;
        }
        Some(Arc::new(EdgeCapabilitiesInfo {
            transports: wire.transports,
            max_batch_bytes: wire.max_batch_bytes,
            max_in_flight_batches: wire.max_in_flight_batches,
            max_in_flight_bytes: wire.max_in_flight_bytes,
            features: wire.features,
        }))
    }

    /// Инвалидирует кэш origin после протокольной ошибки.
    pub async fn invalidate(&self, origin: &str) {
        let mut cache = self.cache.lock().await;
        cache.remove(origin.trim_end_matches('/'));
    }
}

struct PendingBatch {
    batch: EgressBatch,
    /// Исходный несжатый payload для fallback на прямой HTTP (без двойного сжатия).
    raw_payload: Bytes,
    reply: oneshot::Sender<Result<DeliveryAck, EgressError>>,
}

impl PendingBatch {
    /// Переводит батч на следующую попытку на месте: сохраняет весь `EgressBatch`
    /// (`columns`, `insert_format`, `pin_single_insert_block`, `compression`, `dedup_token`,
    /// `batch_id`, trace context/pool и исходный payload), меняя только `attempt`, `target`
    /// и per-attempt `query_id`.
    fn into_retry(mut self) -> Self {
        self.batch.attempt = self.batch.attempt.saturating_add(1);
        self.batch.target = EgressTarget::RouseEdge;
        let nonce = BatchId::new().dedup_token();
        self.batch.query_id = format!(
            "rouse-{}-{}-{}",
            self.batch.dedup_token,
            self.batch.attempt,
            &nonce[..8]
        );
        self
    }
}

/// Клиент Rouse Edge, реализующий [`Egress`] поверх постоянного стрима с прикладными кредитами.
pub struct EdgeEgress {
    cmd_tx: mpsc::Sender<PendingBatch>,
    discovery: Arc<EdgeDiscovery>,
    origin: String,
    cancel: CancellationToken,
    worker: Mutex<Option<JoinHandle<()>>>,
}

impl std::fmt::Debug for EdgeEgress {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EdgeEgress")
            .field("origin", &self.origin)
            .finish_non_exhaustive()
    }
}

impl EdgeEgress {
    /// Создаёт клиента Edge с фоновым актором соединения.
    pub fn new(config: EdgeEgressConfig) -> Result<Arc<Self>, EgressError> {
        let origin = config.origin.trim_end_matches('/').to_owned();
        let parsed = reqwest::Url::parse(&origin)
            .map_err(|err| EgressError::Config(format!("некорректный origin Edge: {err}")))?;
        if parsed.host_str().is_none() || !matches!(parsed.scheme(), "http" | "https") {
            return Err(EgressError::Config(
                "origin Edge должен быть HTTP/HTTPS URL".into(),
            ));
        }
        let discovery = Arc::new(EdgeDiscovery::new(
            config.discovery_timeout,
            config.positive_ttl,
            config.negative_ttl,
        ));
        let fallback = match &config.fallback {
            Some(fb_cfg) => Some(ClickHouseHttpEgress::new(fb_cfg.clone())?),
            None => None,
        };
        let (cmd_tx, cmd_rx) = mpsc::channel(STREAM_QUEUE);
        let cancel = CancellationToken::new();
        let actor = StreamActor {
            config,
            origin: origin.clone(),
            discovery: Arc::clone(&discovery),
            fallback,
            cmd_rx,
            cancel: cancel.clone(),
        };
        let worker = tokio::spawn(actor.run());
        Ok(Arc::new(Self {
            cmd_tx,
            discovery,
            origin,
            cancel,
            worker: Mutex::new(Some(worker)),
        }))
    }

    /// Принудительно проверяет доступность Edge (прогревает capability-кэш).
    pub async fn discover(&self) -> Option<Arc<EdgeCapabilitiesInfo>> {
        self.discovery.discover(&self.origin).await
    }

    /// Инвалидирует кэш возможностей origin.
    pub async fn invalidate_cache(&self) {
        self.discovery.invalidate(&self.origin).await;
    }

    /// Останавливает фоновый актор и дожидается его завершения.
    pub async fn shutdown(&self) {
        self.cancel.cancel();
        if let Some(handle) = self.worker.lock().await.take() {
            let _ = handle.await;
        }
    }
}

impl Egress for EdgeEgress {
    async fn send(&self, mut batch: EgressBatch) -> Result<DeliveryAck, EgressError> {
        if batch.target != EgressTarget::RouseEdge {
            return Err(EgressError::Config(format!(
                "EdgeEgress ожидает EgressTarget::RouseEdge, получен {:?}",
                batch.target
            )));
        }
        let raw_payload = batch.payload.clone();
        if batch.metadata.compression != rouse_core::Compression::None && !batch.payload.is_empty()
        {
            let mut compressed = BytesMut::with_capacity(batch.payload.len() / 2 + 64);
            compress_body(&batch.payload, batch.metadata.compression, &mut compressed)
                .map_err(|err| EgressError::Config(format!("сжатие payload: {err}")))?;
            batch.payload = compressed.freeze();
        }
        let (reply, rx) = oneshot::channel();
        self.cmd_tx
            .send(PendingBatch {
                batch,
                raw_payload,
                reply,
            })
            .await
            .map_err(|_| EgressError::Cancelled)?;
        rx.await.map_err(|_| EgressError::Cancelled)?
    }
}

impl Drop for EdgeEgress {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

/// Автоматически выбирающий канал доставки: Rouse Edge при наличии capabilities, иначе прямой HTTP.
pub struct AutoEgress {
    edge: Arc<EdgeEgress>,
    direct: ClickHouseHttpEgress,
}

impl AutoEgress {
    /// Создаёт комбинированный канал с общей конфигурацией fallback на `direct`.
    pub fn new(mut config: EdgeEgressConfig) -> Result<Arc<Self>, EgressError> {
        let direct_cfg = config.fallback.clone().ok_or_else(|| {
            EgressError::Config("AutoEgress требует fallback ClickHouseHttpConfig".into())
        })?;
        let direct = ClickHouseHttpEgress::new(direct_cfg.clone())?;
        config.fallback = Some(direct_cfg);
        let edge = EdgeEgress::new(config)?;
        Ok(Arc::new(Self { edge, direct }))
    }

    /// Возвращает клиента Edge.
    pub fn edge(&self) -> &Arc<EdgeEgress> {
        &self.edge
    }
}

impl Egress for AutoEgress {
    async fn send(&self, mut batch: EgressBatch) -> Result<DeliveryAck, EgressError> {
        if stream_supports_batch(&batch) && self.edge.discover().await.is_some() {
            batch.target = EgressTarget::RouseEdge;
            self.edge.send(batch).await
        } else {
            batch.target = EgressTarget::DirectHttp;
            self.direct.send(batch).await
        }
    }
}

/// Пока кадр стрима не несёт `sql_query`/`columns`, старый SQL-билдер Edge безопасно принимает
/// `FORMAT Native` (шапка колонок внутри блока) и `RowBinary` с `insert_format = None`
/// (в т.ч. Arrow→RowBinary из `DeliveryLoop` с полным порядком колонок схемы, как до Блока 2).
/// Сырые `Values`/`RawBytes` и явный `insert_format` с подмножеством колонок или без поддержки
/// в SQL-билдере Edge идут по HTTP с корректным списком колонок и `FORMAT`.
fn stream_supports_batch(batch: &EgressBatch) -> bool {
    if batch.metadata.format == rouse_core::PayloadFormat::RawBytes {
        return false;
    }
    match batch.insert_format {
        Some(crate::egress::InsertFormat::Values)
        | Some(crate::egress::InsertFormat::JsonEachRow) => false,
        Some(crate::egress::InsertFormat::RowBinary) => {
            batch.metadata.format == rouse_core::PayloadFormat::RowBinary && batch.columns.is_none()
        }
        Some(crate::egress::InsertFormat::Native) | None => match batch.metadata.format {
            rouse_core::PayloadFormat::Native | rouse_core::PayloadFormat::RowBinary => true,
            rouse_core::PayloadFormat::JsonEachRow => batch.columns.is_none(),
            rouse_core::PayloadFormat::ArrowIpc => batch.insert_format.is_none(),
            rouse_core::PayloadFormat::RawBytes => false,
        },
    }
}

enum ActiveStream {
    Grpc {
        _channel: Channel,
        out_tx: mpsc::Sender<v1::StreamRequest>,
        incoming: Box<tonic::Streaming<v1::StreamResponse>>,
        /// Отдельный stream-span (не parent батчей), живёт до закрытия соединения.
        _stream_span: OtelSpan,
    },
    Meow {
        out_tx: mpsc::Sender<MeowFrame>,
        resp_rx: mpsc::Receiver<MeowFrame>,
        _reader: JoinHandle<()>,
        _writer: JoinHandle<()>,
    },
}

impl ActiveStream {
    async fn connect(
        config: &EdgeEgressConfig,
        transport: EdgeTransport,
        caps: &EdgeCapabilitiesInfo,
    ) -> Result<(Self, CreditGrant), EgressError> {
        match transport {
            EdgeTransport::GrpcHttp2 => {
                let tls = if config.origin.starts_with("https://") {
                    let mut tls_cfg = ClientTlsConfig::new();
                    if let Some(client_tls) = &config.tls {
                        if let Some(ca) = &client_tls.ca_cert_path {
                            let pem = std::fs::read(ca).map_err(|e| {
                                EgressError::Config(format!("CA {}: {e}", ca.display()))
                            })?;
                            tls_cfg = tls_cfg.ca_certificate(Certificate::from_pem(pem));
                        }
                        if let Some(name) = &client_tls.server_name {
                            tls_cfg = tls_cfg.domain_name(name.clone());
                        }
                    }
                    Some(tls_cfg)
                } else {
                    None
                };
                let mut endpoint = Endpoint::from_shared(config.origin.clone())
                    .map_err(|e| EgressError::Config(format!("gRPC endpoint: {e}")))?
                    .connect_timeout(config.connect_timeout)
                    .timeout(config.connect_timeout)
                    .http2_keep_alive_interval(Duration::from_secs(30))
                    .keep_alive_while_idle(true);
                if let Some(tls_cfg) = tls {
                    endpoint = endpoint
                        .tls_config(tls_cfg)
                        .map_err(|e| EgressError::Config(format!("gRPC TLS: {e}")))?;
                }
                let channel = tokio::time::timeout(config.connect_timeout, endpoint.connect())
                    .await
                    .map_err(|_| EgressError::Transient("gRPC connect timeout".into()))?
                    .map_err(|e| EgressError::Transient(format!("gRPC connect: {e}")))?;
                let mut client = v1::rouse_edge_client::RouseEdgeClient::new(channel.clone());
                let (out_tx, out_rx) = mpsc::channel(STREAM_QUEUE);
                let stream_span = otel_span!(
                    OtelSpanKind::Client,
                    "rouse.edge.stream",
                    None::<&TraceContext>
                );
                stream_span.set_str("rouse.transport", "grpc-http2");
                #[cfg_attr(not(feature = "otel"), allow(unused_mut))]
                let mut request =
                    tonic::Request::new(tokio_stream::wrappers::ReceiverStream::new(out_rx));
                #[cfg(feature = "otel")]
                if let Some(ctx) = stream_span.context() {
                    rouse_telemetry::otel::inject_into_grpc_request(&mut request, &ctx);
                }
                let response = tokio::time::timeout(config.connect_timeout, client.stream(request))
                    .await
                    .map_err(|_| EgressError::Transient("gRPC stream open timeout".into()))?
                    .map_err(|e| EgressError::Transient(format!("gRPC stream open: {e}")))?;
                let mut incoming = response.into_inner();
                let first_message =
                    tokio::time::timeout(config.connect_timeout, incoming.message())
                        .await
                        .map_err(|_| EgressError::Transient("gRPC grant timeout".into()))?;
                let grant = match first_message {
                    Ok(Some(frame)) => match EdgeResponse::try_from(frame) {
                        Ok(EdgeResponse::Credits(grant)) => grant,
                        Ok(_) => {
                            return Err(EgressError::Transient(
                                "ожидался начальный Credits грант".into(),
                            ));
                        }
                        Err(err) => {
                            return Err(EgressError::Transient(format!(
                                "некорректный кадр: {err}"
                            )));
                        }
                    },
                    Ok(None) => {
                        return Err(EgressError::Transient(
                            "стрим закрыт до выдачи кредитов".into(),
                        ));
                    }
                    Err(err) => {
                        return Err(EgressError::Transient(format!("gRPC recv grant: {err}")));
                    }
                };
                Ok((
                    Self::Grpc {
                        _channel: channel,
                        out_tx,
                        incoming: Box::new(incoming),
                        _stream_span: stream_span,
                    },
                    grant,
                ))
            }
            EdgeTransport::TcpMeow => {
                let addr =
                    resolve_meow_addr(&config.origin, config.meow_endpoint.as_deref(), caps)?;
                let host = addr.rsplit_once(':').map_or("localhost", |(h, _)| h);
                let tcp = tokio::time::timeout(config.connect_timeout, TcpStream::connect(&addr))
                    .await
                    .map_err(|_| EgressError::Transient("tcp-meow connect timeout".into()))?
                    .map_err(|e| EgressError::Transient(format!("tcp-meow connect: {e}")))?;
                let _ = tcp.set_nodelay(true);
                let (out_tx, mut resp_rx, reader, writer) = if config.origin.starts_with("https://")
                {
                    let tls_cfg = build_rustls_client_config(config.tls.as_ref())?;
                    let connector = TlsConnector::from(Arc::new(tls_cfg));
                    let server_name = config
                        .tls
                        .as_ref()
                        .and_then(|t| t.server_name.clone())
                        .unwrap_or_else(|| host.to_owned());
                    let dns = rustls::pki_types::ServerName::try_from(server_name)
                        .map_err(|_| EgressError::Config("некорректное DNS-имя для TLS".into()))?;
                    let tls_stream =
                        tokio::time::timeout(config.connect_timeout, connector.connect(dns, tcp))
                            .await
                            .map_err(|_| EgressError::Transient("tcp-meow TLS timeout".into()))?
                            .map_err(|e| EgressError::Transient(format!("tcp-meow TLS: {e}")))?;
                    spawn_meow_io(tls_stream, config.connect_timeout).await?
                } else {
                    spawn_meow_io(tcp, config.connect_timeout).await?
                };
                // Подтверждение handshake — первый кадр `Grant` от сервера. Без него открытый
                // TCP-порт не считается живым Meow-транспортом.
                let first = tokio::time::timeout(config.connect_timeout, resp_rx.recv()).await;
                match first {
                    Ok(Some(MeowFrame::Grant(grant))) => Ok((
                        Self::Meow {
                            out_tx,
                            resp_rx,
                            _reader: reader,
                            _writer: writer,
                        },
                        grant,
                    )),
                    other => {
                        reader.abort();
                        writer.abort();
                        Err(match other {
                            Ok(Some(_)) => EgressError::Transient(
                                "tcp-meow handshake: ожидался начальный Grant".into(),
                            ),
                            Ok(None) => EgressError::Transient(
                                "tcp-meow закрыт до выдачи кредитного гранта".into(),
                            ),
                            Err(_) => EgressError::Transient("tcp-meow grant timeout".into()),
                        })
                    }
                }
            }
        }
    }

    async fn send(
        &mut self,
        sequence: u64,
        batch: &EgressBatch,
        trace_context: Option<&TraceContext>,
    ) -> Result<(), EgressError> {
        match self {
            Self::Grpc { out_tx, .. } => {
                let mut batch_frame = v1::BatchFrame {
                    metadata: Some((&batch.metadata).into()),
                    payload: batch.payload.to_vec(),
                    sequence,
                    traceparent: String::new(),
                    tracestate: String::new(),
                };
                batch_frame.set_trace_context(trace_context);
                let frame = v1::StreamRequest {
                    body: Some(v1::stream_request::Body::Batch(batch_frame)),
                };
                out_tx
                    .send(frame)
                    .await
                    .map_err(|_| EgressError::Transient("gRPC stream closed".into()))
            }
            Self::Meow { out_tx, .. } => out_tx
                .send(MeowFrame::Batch {
                    sequence,
                    metadata: batch.metadata.clone(),
                    payload: batch.payload.clone(),
                })
                .await
                .map_err(|_| EgressError::Transient("tcp-meow stream closed".into())),
        }
    }

    async fn send_cancel(
        &mut self,
        sequence: u64,
        batch_id: BatchId,
        query_id: &str,
    ) -> Result<(), EgressError> {
        match self {
            Self::Grpc { out_tx, .. } => {
                let frame = v1::StreamRequest {
                    body: Some(v1::stream_request::Body::Cancel(v1::Cancel {
                        batch_id: batch_id.as_bytes().to_vec(),
                        query_id: query_id.to_owned(),
                        sequence,
                    })),
                };
                out_tx
                    .send(frame)
                    .await
                    .map_err(|_| EgressError::Transient("gRPC stream closed".into()))
            }
            Self::Meow { out_tx, .. } => out_tx
                .send(MeowFrame::Cancel {
                    batch_id,
                    sequence,
                    query_id: query_id.to_owned(),
                })
                .await
                .map_err(|_| EgressError::Transient("tcp-meow stream closed".into())),
        }
    }

    async fn recv(&mut self) -> Result<EdgeResponse, EgressError> {
        match self {
            Self::Grpc { incoming, .. } => match incoming.message().await {
                Ok(Some(frame)) => EdgeResponse::try_from(frame)
                    .map_err(|e| EgressError::Transient(format!("gRPC decode: {e}"))),
                Ok(None) => Err(EgressError::Transient("gRPC stream EOF".into())),
                Err(err) => Err(EgressError::Transient(format!("gRPC recv: {err}"))),
            },
            Self::Meow { resp_rx, .. } => match resp_rx.recv().await {
                Some(frame) => match frame {
                    MeowFrame::Grant(grant) => Ok(EdgeResponse::Credits(grant)),
                    MeowFrame::Ack { sequence, ack } => Ok(EdgeResponse::Ack { sequence, ack }),
                    MeowFrame::StreamError {
                        sequence,
                        code,
                        retryable,
                        message,
                    } => Ok(EdgeResponse::StreamError {
                        sequence,
                        code,
                        retryable,
                        message,
                    }),
                    _ => Err(EgressError::Transient("неожиданный кадр tcp-meow".into())),
                },
                None => Err(EgressError::Transient("tcp-meow EOF".into())),
            },
        }
    }
}

enum EdgeResponse {
    Ack {
        sequence: u64,
        ack: DeliveryAck,
    },
    Credits(CreditGrant),
    StreamError {
        sequence: u64,
        code: String,
        retryable: bool,
        message: String,
    },
}

impl TryFrom<v1::StreamResponse> for EdgeResponse {
    type Error = rouse_proto::ProtoError;

    fn try_from(frame: v1::StreamResponse) -> Result<Self, Self::Error> {
        use rouse_proto::StreamDeliveryAck;
        let body = frame
            .body
            .ok_or(rouse_proto::ProtoError::MissingField("StreamResponse.body"))?;
        match body {
            v1::stream_response::Body::Ack(ack) => {
                let sa = StreamDeliveryAck::try_from(ack)?;
                Ok(Self::Ack {
                    sequence: sa.sequence,
                    ack: sa.ack,
                })
            }
            v1::stream_response::Body::Grant(grant) => {
                Ok(Self::Credits(CreditGrant::try_from(grant)?))
            }
            v1::stream_response::Body::Error(err) => Ok(Self::StreamError {
                sequence: err.sequence,
                code: err.code,
                retryable: err.retryable,
                message: err.message,
            }),
        }
    }
}

struct StreamActor {
    config: EdgeEgressConfig,
    origin: String,
    discovery: Arc<EdgeDiscovery>,
    fallback: Option<ClickHouseHttpEgress>,
    cmd_rx: mpsc::Receiver<PendingBatch>,
    cancel: CancellationToken,
}

struct InFlight {
    batch: EgressBatch,
    raw_payload: Bytes,
    reply: oneshot::Sender<Result<DeliveryAck, EgressError>>,
    /// Mutable wire-спан текущей физической отправки на Edge; без фичи `otel` — zero-sized no-op.
    attempt_span: OtelSpan,
}

/// Причина завершения активной сессии соединения с Edge.
enum SessionExit {
    /// Штатное завершение (отмена `EdgeEgress` или закрытие канала команд).
    Shutdown,
    /// Разрыв транспорта или ошибка отправки: неподтверждённые батчи возвращены в `pending`.
    Disconnected(EgressError),
}

/// Создаёт новый спан `rouse.ch_insert_attempt` с родителем из неизменяемого delivery-контекста.
///
/// Вызывается только при фактической отправке кадра в активный поток: при внутреннем reconnect
/// получает новый `span_id`, инкрементированный `rouse.attempt` и свежий `query_id`.
fn start_edge_attempt_span(batch: &EgressBatch) -> OtelSpan {
    let span = otel_span!(
        OtelSpanKind::Client,
        "rouse.ch_insert_attempt",
        batch.trace_context()
    );
    if span.is_active() {
        span.set_str("db.system", "clickhouse");
        span.set_str("db.operation.name", "INSERT");
        span.set_str("rouse.target", "edge");
        span.set_u64("rouse.attempt", u64::from(batch.attempt));
        // Фактический `query_id` ClickHouse генерируется на стороне Edge в `execute_insert`.
        span.set_string("rouse.agent_query_id", batch.query_id.clone());
        if let Some(pool) = batch.trace_pool() {
            span.set_str("rouse.pool", pool);
        }
    }
    span
}

impl StreamActor {
    async fn run(mut self) {
        let mut pending: VecDeque<PendingBatch> = VecDeque::new();
        let mut consecutive_failures = 0u32;
        let mut fallback_until: Option<Instant> = None;
        let mut transport_blocked_until: HashMap<EdgeTransport, Instant> = HashMap::new();

        loop {
            if self.cancel.is_cancelled() {
                break;
            }
            let now = Instant::now();
            if let Some(until) = fallback_until {
                if now < until {
                    self.drain_fallback(&mut pending, until - now).await;
                    continue;
                }
                fallback_until = None;
                consecutive_failures = 0;
            }

            // Фоновый актор не подключается к Edge «вхолостую»: пока нет батчей, ждём команду.
            while let Ok(item) = self.cmd_rx.try_recv() {
                pending.push_back(item);
            }
            self.drain_http_only_items(&mut pending).await;
            if pending.is_empty() {
                tokio::select! {
                    _ = self.cancel.cancelled() => break,
                    cmd = self.cmd_rx.recv() => match cmd {
                        Some(item) => {
                            pending.push_back(item);
                            continue;
                        }
                        None => break,
                    }
                }
            }

            let caps = match self.discovery.discover(&self.origin).await {
                Some(caps) => caps,
                None => {
                    // «Не Edge» или discovery не отвечает: никаких попыток Meow/gRPC до конца negative TTL.
                    if self.fallback.is_some() {
                        let wait = self.config.negative_ttl.max(Duration::from_millis(20));
                        self.drain_fallback(&mut pending, wait).await;
                    } else {
                        consecutive_failures = consecutive_failures.saturating_add(1);
                        self.backoff(consecutive_failures).await;
                    }
                    continue;
                }
            };

            let candidates = candidate_transports(
                self.config.transport,
                &caps,
                &transport_blocked_until,
                Instant::now(),
            );
            let mut connected = None;
            for transport in candidates {
                match ActiveStream::connect(&self.config, transport, &caps).await {
                    Ok((stream, grant)) => {
                        connected = Some((transport, stream, grant));
                        break;
                    }
                    Err(err) => {
                        debug!(?transport, error = %err, "не удалось подключиться к Rouse Edge, следующая ступень лестницы");
                        if self.fallback.is_some()
                            || self.config.transport == EdgeTransportPreference::Auto
                        {
                            transport_blocked_until.insert(
                                transport,
                                Instant::now()
                                    + self
                                        .config
                                        .transport_cooldown
                                        .max(Duration::from_millis(10)),
                            );
                        }
                    }
                }
            }

            if let Some((transport, mut stream, grant)) = connected {
                info!(?transport, "установлено постоянное соединение с Rouse Edge");
                consecutive_failures = 0;
                match self.run_session(&mut stream, grant, &mut pending).await {
                    SessionExit::Shutdown => break,
                    SessionExit::Disconnected(disconnect_err) => {
                        warn!(?transport, error = %disconnect_err, count = pending.len(), "соединение с Edge разорвано, неподтверждённые батчи поставлены на повтор");
                        if self.config.transport == EdgeTransportPreference::Auto {
                            // В `auto` разрыв Meow переводит очередь на gRPC (не на параллельную
                            // живую сессию, а после закрытия старой), не штурмуя мёртвый Meow.
                            transport_blocked_until.insert(
                                transport,
                                Instant::now()
                                    + self
                                        .config
                                        .transport_cooldown
                                        .max(Duration::from_millis(10)),
                            );
                        } else {
                            consecutive_failures = consecutive_failures.saturating_add(1);
                            if let Some(until) =
                                self.maybe_enter_fallback(&mut consecutive_failures)
                            {
                                fallback_until = Some(until);
                                continue;
                            }
                            self.backoff(consecutive_failures).await;
                        }
                    }
                }
            } else if self.fallback.is_some() {
                // Нужный транспорт не заявлен в capabilities или все ступени в cooldown: сразу HTTP.
                let wait = cooldown_wait(&transport_blocked_until, self.config.fallback_cooldown);
                self.drain_fallback(&mut pending, wait).await;
            } else {
                consecutive_failures = consecutive_failures.saturating_add(1);
                self.backoff(consecutive_failures).await;
            }
        }

        self.fail_all(&mut pending, EgressError::Cancelled).await;
    }

    /// Обслуживает одну открытую сессию стрима до её разрыва или штатной остановки.
    ///
    /// Любой батч, не получивший ACK (включая батч, для которого сразу вернул ошибку
    /// `stream.send`), возвращается в `pending` через [`PendingBatch::into_retry`].
    async fn run_session(
        &mut self,
        stream: &mut ActiveStream,
        mut grant: CreditGrant,
        pending: &mut VecDeque<PendingBatch>,
    ) -> SessionExit {
        let mut in_flight: HashMap<u64, InFlight> = HashMap::new();
        let mut in_flight_bytes = 0u64;
        let mut next_seq = 1u64;

        let disconnect_err = 'session: loop {
            if self.cancel.is_cancelled() {
                for (_, item) in in_flight {
                    item.attempt_span.set_error("cancelled");
                    let _ = item.reply.send(Err(EgressError::Cancelled));
                }
                return SessionExit::Shutdown;
            }
            // Отправляем столько батчей из очереди, сколько позволяют прикладные кредиты.
            while let Some(front) = pending.front() {
                if !stream_supports_batch(&front.batch) {
                    if let Some(item) = pending.pop_front() {
                        self.send_item_direct(item).await;
                    }
                    continue;
                }
                let size = front.batch.payload.len() as u64;
                if (in_flight.len() as u32) >= grant.max_in_flight_batches
                    || in_flight_bytes.saturating_add(size) > grant.max_in_flight_bytes
                {
                    break;
                }
                let Some(item) = pending.pop_front() else {
                    break;
                };
                let seq = next_seq;
                next_seq = next_seq.wrapping_add(1).max(1);
                let attempt_span = start_edge_attempt_span(&item.batch);
                let trace_context = attempt_span.context();
                let sent = attempt_span
                    .instrument(stream.send(seq, &item.batch, trace_context.as_ref()))
                    .await;
                if let Err(err) = sent {
                    attempt_span.set_error("transport");
                    pending.push_front(item.into_retry());
                    break 'session err;
                }
                in_flight_bytes += size;
                in_flight.insert(
                    seq,
                    InFlight {
                        batch: item.batch,
                        raw_payload: item.raw_payload,
                        reply: item.reply,
                        attempt_span,
                    },
                );
            }

            // Отменяем запросы, вызывающая сторона которых перестала ждать ответ.
            let dropped: Vec<u64> = in_flight
                .iter()
                .filter(|(_, item)| item.reply.is_closed())
                .map(|(seq, _)| *seq)
                .collect();
            for seq in dropped {
                if let Some(item) = in_flight.remove(&seq) {
                    in_flight_bytes =
                        in_flight_bytes.saturating_sub(item.batch.payload.len() as u64);
                    item.attempt_span.set_error("cancelled");
                    let _ = stream
                        .send_cancel(seq, item.batch.metadata.batch_id, &item.batch.query_id)
                        .await;
                }
            }

            tokio::select! {
                _ = self.cancel.cancelled() => {
                    for (_, item) in in_flight {
                        item.attempt_span.set_error("cancelled");
                        let _ = item.reply.send(Err(EgressError::Cancelled));
                    }
                    return SessionExit::Shutdown;
                }
                cmd = self.cmd_rx.recv() => {
                    match cmd {
                        Some(item) => pending.push_back(item),
                        None => return SessionExit::Shutdown,
                    }
                }
                // Периодическая проверка `reply.is_closed()`: отменяем in-flight запросы,
                // даже если по стриму давно не приходило ни ACK, ни новых команд.
                _ = tokio::time::sleep(Duration::from_millis(20)) => {}
                resp = stream.recv() => {
                    match resp {
                        Ok(EdgeResponse::Credits(new_grant)) => {
                            grant = new_grant;
                        }
                        Ok(EdgeResponse::Ack { sequence, ack }) => {
                            if let Some(item) = in_flight.remove(&sequence) {
                                in_flight_bytes = in_flight_bytes.saturating_sub(item.batch.payload.len() as u64);
                                let result = match ack.status {
                                    AckStatus::Delivered | AckStatus::Permanent => Ok(ack),
                                    AckStatus::Retryable => Err(EgressError::Backpressure {
                                        retry_after: Duration::from_millis(100),
                                        reason: ack.message.clone(),
                                    }),
                                    AckStatus::Cancelled => Err(EgressError::Cancelled),
                                };
                                if let Err(err) = &result {
                                    item.attempt_span.set_error(err.error_type());
                                }
                                let _ = item.reply.send(result);
                            }
                        }
                        Ok(EdgeResponse::StreamError { sequence, code, retryable, message }) => {
                            if let Some(item) = in_flight.remove(&sequence) {
                                in_flight_bytes = in_flight_bytes.saturating_sub(item.batch.payload.len() as u64);
                                let err = if retryable && code == "CreditExhausted" {
                                    EgressError::Backpressure {
                                        retry_after: Duration::from_millis(200),
                                        reason: format!("{code}: {message}"),
                                    }
                                } else if retryable {
                                    EgressError::Transient(format!("{code}: {message}"))
                                } else {
                                    EgressError::Permanent { http_status: None, code: None, message }
                                };
                                item.attempt_span.set_error(err.error_type());
                                let _ = item.reply.send(Err(err));
                            }
                        }
                        Err(err) => break err,
                    }
                }
            }
        };

        // Разрыв соединения: все неподтверждённые батчи остаются в WAL агента и повторяются
        // в новой сессии с тем же batch_id/dedup_token, прежним delivery-parent,
        // инкрементированным attempt и новым per-attempt query_id.
        let mut retry_batches: Vec<InFlight> = in_flight.into_values().collect();
        retry_batches.sort_by_key(|item| item.batch.attempt);
        for item in retry_batches.into_iter().rev() {
            item.attempt_span.set_error("transport");
            pending.push_front(
                PendingBatch {
                    batch: item.batch,
                    raw_payload: item.raw_payload,
                    reply: item.reply,
                }
                .into_retry(),
            );
        }
        SessionExit::Disconnected(disconnect_err)
    }

    fn maybe_enter_fallback(&self, failures: &mut u32) -> Option<Instant> {
        if self.fallback.is_some() && *failures >= self.config.failures_before_fallback {
            *failures = 0;
            info!("Rouse Edge недоступен, временный переход на прямой ClickHouse HTTP");
            return Some(Instant::now() + self.config.fallback_cooldown);
        }
        None
    }

    async fn backoff(&self, attempt: u32) {
        let shift = attempt.min(10);
        let base = self
            .config
            .reconnect_min
            .saturating_mul(1u32 << shift)
            .min(self.config.reconnect_max);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0u32, |d| d.subsec_nanos());
        let jitter = 0.5 + f64::from(nanos % 1000) / 2000.0;
        let delay = base.mul_f64(jitter);
        tokio::select! {
            _ = self.cancel.cancelled() => {}
            _ = tokio::time::sleep(delay) => {}
        }
    }

    async fn drain_fallback(&mut self, pending: &mut VecDeque<PendingBatch>, max_wait: Duration) {
        let Some(direct) = &self.fallback else { return };
        let deadline = tokio::time::Instant::now() + max_wait;
        loop {
            while let Ok(item) = self.cmd_rx.try_recv() {
                pending.push_back(item);
            }
            let Some(item) = pending.pop_front() else {
                tokio::select! {
                    _ = self.cancel.cancelled() => return,
                    _ = tokio::time::sleep_until(deadline) => return,
                    cmd = self.cmd_rx.recv() => {
                        match cmd {
                            Some(item) => pending.push_back(item),
                            None => return,
                        }
                    }
                }
                continue;
            };
            let mut direct_batch = item.batch;
            direct_batch.target = EgressTarget::DirectHttp;
            // Fallback получает исходный несжатый payload: `ClickHouseHttpEgress` сожмёт его один раз.
            direct_batch.payload = item.raw_payload;
            match direct.send(direct_batch).await {
                Ok(ack) => {
                    let _ = item.reply.send(Ok(ack));
                }
                Err(err) => {
                    let _ = item.reply.send(Err(err));
                }
            }
        }
    }

    async fn send_item_direct(&self, item: PendingBatch) {
        let Some(direct) = &self.fallback else {
            let _ = item.reply.send(Err(EgressError::Config(
                "формат батча не поддерживается стрим-кадром Edge, а HTTP fallback не настроен"
                    .into(),
            )));
            return;
        };
        let mut direct_batch = item.batch;
        direct_batch.target = EgressTarget::DirectHttp;
        direct_batch.payload = item.raw_payload;
        let result = direct.send(direct_batch).await;
        let _ = item.reply.send(result);
    }

    async fn drain_http_only_items(&self, pending: &mut VecDeque<PendingBatch>) {
        if pending
            .iter()
            .all(|item| stream_supports_batch(&item.batch))
        {
            return;
        }
        let mut kept = VecDeque::with_capacity(pending.len());
        while let Some(item) = pending.pop_front() {
            if stream_supports_batch(&item.batch) {
                kept.push_back(item);
            } else {
                self.send_item_direct(item).await;
            }
        }
        *pending = kept;
    }

    async fn fail_all(&self, pending: &mut VecDeque<PendingBatch>, err: EgressError) {
        while let Some(item) = pending.pop_front() {
            let _ = item.reply.send(Err(match &err {
                EgressError::Config(msg) => EgressError::Config(msg.clone()),
                EgressError::Cancelled => EgressError::Cancelled,
                EgressError::Transient(msg) => EgressError::Transient(msg.clone()),
                other => EgressError::Transient(other.to_string()),
            }));
        }
    }
}

fn candidate_transports(
    pref: EdgeTransportPreference,
    caps: &EdgeCapabilitiesInfo,
    blocked_until: &HashMap<EdgeTransport, Instant>,
    now: Instant,
) -> Vec<EdgeTransport> {
    let has = |name: &str| caps.transports.iter().any(|t| t == name);
    let ready = |t: EdgeTransport| blocked_until.get(&t).is_none_or(|until| *until <= now);
    match pref {
        EdgeTransportPreference::Auto => {
            let mut out = Vec::with_capacity(2);
            if has("tcp-meow") && ready(EdgeTransport::TcpMeow) {
                out.push(EdgeTransport::TcpMeow);
            }
            if has("grpc-http2") && ready(EdgeTransport::GrpcHttp2) {
                out.push(EdgeTransport::GrpcHttp2);
            }
            out
        }
        EdgeTransportPreference::GrpcHttp2 => {
            if has("grpc-http2") && ready(EdgeTransport::GrpcHttp2) {
                vec![EdgeTransport::GrpcHttp2]
            } else {
                Vec::new()
            }
        }
        EdgeTransportPreference::TcpMeow => {
            if has("tcp-meow") && ready(EdgeTransport::TcpMeow) {
                vec![EdgeTransport::TcpMeow]
            } else {
                Vec::new()
            }
        }
    }
}

fn cooldown_wait(
    blocked_until: &HashMap<EdgeTransport, Instant>,
    default_wait: Duration,
) -> Duration {
    let now = Instant::now();
    blocked_until
        .values()
        .filter(|until| **until > now)
        .map(|until| until.saturating_duration_since(now))
        .min()
        .unwrap_or_else(|| default_wait.max(Duration::from_millis(20)))
        .max(Duration::from_millis(10))
}

fn resolve_meow_addr(
    origin: &str,
    explicit: Option<&str>,
    caps: &EdgeCapabilitiesInfo,
) -> Result<String, EgressError> {
    if let Some(addr) = explicit {
        return Ok(addr.to_owned());
    }
    if let Some(addr) = caps.features.get("meow_addr")
        && !addr.starts_with("0.0.0.0")
        && !addr.starts_with("[::]")
    {
        return Ok(addr.clone());
    }
    let url =
        reqwest::Url::parse(origin).map_err(|e| EgressError::Config(format!("origin URL: {e}")))?;
    let host = url
        .host_str()
        .ok_or_else(|| EgressError::Config("нет хоста в origin".into()))?;
    let port = url
        .port()
        .or_else(|| {
            if url.scheme() == "https" {
                Some(443)
            } else {
                Some(80)
            }
        })
        .unwrap_or(80);
    if host.contains(':') && !host.starts_with('[') {
        Ok(format!("[{host}]:{port}"))
    } else {
        Ok(format!("{host}:{port}"))
    }
}

fn build_rustls_client_config(
    tls: Option<&EdgeClientTlsConfig>,
) -> Result<rustls::ClientConfig, EgressError> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let builder = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| EgressError::Config(format!("TLS versions: {e}")))?;
    let mut roots = rustls::RootCertStore::empty();
    if let Some(ca_path) = tls.and_then(|t| t.ca_cert_path.as_ref()) {
        let pem = std::fs::read(ca_path)
            .map_err(|e| EgressError::Config(format!("чтение CA {}: {e}", ca_path.display())))?;
        let certs = rustls_pki_types::CertificateDer::pem_slice_iter(&pem)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| EgressError::Config(format!("PEM CA: {e}")))?;
        for cert in certs {
            roots
                .add(cert)
                .map_err(|e| EgressError::Config(format!("CA cert: {e}")))?;
        }
    } else {
        // При HTTPS без явного CA используем встроенные публичные корни (как reqwest/tonic).
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    }
    Ok(builder.with_root_certificates(roots).with_no_client_auth())
}

async fn spawn_meow_io<S>(
    io: S,
    connect_timeout: Duration,
) -> Result<
    (
        mpsc::Sender<MeowFrame>,
        mpsc::Receiver<MeowFrame>,
        JoinHandle<()>,
        JoinHandle<()>,
    ),
    EgressError,
>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (mut reader, mut writer) = tokio::io::split(io);
    let (out_tx, mut out_rx) = mpsc::channel::<MeowFrame>(STREAM_QUEUE);
    let (resp_tx, resp_rx) = mpsc::channel::<MeowFrame>(STREAM_QUEUE);
    let mut hello = BytesMut::with_capacity(64);
    hello.extend_from_slice(&MAGIC);
    MeowFrame::Heartbeat {
        sequence: 0,
        unix_ms: std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_millis() as u64),
    }
    .encode(&mut hello)
    .map_err(|e| EgressError::Config(format!("hello encode: {e}")))?;
    tokio::time::timeout(connect_timeout, writer.write_all(&hello))
        .await
        .map_err(|_| EgressError::Transient("tcp-meow hello timeout".into()))?
        .map_err(|e| EgressError::Transient(format!("tcp-meow hello write: {e}")))?;

    let reader_task = tokio::spawn(async move {
        let mut buf = BytesMut::with_capacity(64 * 1024);
        let mut chunk = [0u8; 64 * 1024];
        loop {
            match reader.read(&mut chunk).await {
                Ok(0) => break,
                Ok(n) => {
                    buf.extend_from_slice(&chunk[..n]);
                    loop {
                        match MeowFrame::decode(&buf, 128 << 20) {
                            Ok(Some((frame, used))) => {
                                let _ = buf.split_to(used);
                                if resp_tx.send(frame).await.is_err() {
                                    return;
                                }
                            }
                            Ok(None) => break,
                            Err(_) => return,
                        }
                    }
                }
                Err(_) => break,
            }
        }
    });
    let writer_task = tokio::spawn(async move {
        let mut out = BytesMut::with_capacity(64 * 1024);
        let mut scratch = Vec::with_capacity(256);
        while let Some(frame) = out_rx.recv().await {
            if frame.encode_with_scratch(&mut out, &mut scratch).is_err() {
                break;
            }
            if writer.write_all(&out).await.is_err() {
                break;
            }
            out.clear();
        }
        let _ = writer.shutdown().await;
    });
    Ok((out_tx, resp_rx, reader_task, writer_task))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn transport_selection_respects_preference_and_capabilities() {
        let mut caps = EdgeCapabilitiesInfo {
            transports: vec!["grpc-http2".into(), "tcp-meow".into()],
            max_batch_bytes: 1024,
            max_in_flight_batches: 8,
            max_in_flight_bytes: 4096,
            features: HashMap::new(),
        };
        let blocked = HashMap::new();
        let now = Instant::now();
        let pick = |pref, caps: &EdgeCapabilitiesInfo| {
            candidate_transports(pref, caps, &blocked, now)
                .first()
                .copied()
        };
        assert_eq!(
            pick(EdgeTransportPreference::Auto, &caps),
            Some(EdgeTransport::TcpMeow)
        );
        assert_eq!(
            pick(EdgeTransportPreference::GrpcHttp2, &caps),
            Some(EdgeTransport::GrpcHttp2)
        );
        caps.transports.retain(|t| t != "tcp-meow");
        assert_eq!(
            pick(EdgeTransportPreference::Auto, &caps),
            Some(EdgeTransport::GrpcHttp2)
        );
        // Явный `meow` при отсутствии транспорта в caps даёт пустой список кандидатов → HTTP fallback,
        // а НЕ попытку gRPC.
        assert_eq!(pick(EdgeTransportPreference::TcpMeow, &caps), None);
        caps.transports = vec!["tcp-meow".into()];
        assert_eq!(pick(EdgeTransportPreference::GrpcHttp2, &caps), None);

        let mut blocked_meow =
            HashMap::from([(EdgeTransport::TcpMeow, now + Duration::from_secs(5))]);
        assert_eq!(
            candidate_transports(EdgeTransportPreference::Auto, &caps, &blocked_meow, now),
            Vec::<EdgeTransport>::new()
        );
        blocked_meow.insert(EdgeTransport::TcpMeow, now - Duration::from_millis(1));
        assert_eq!(
            candidate_transports(EdgeTransportPreference::Auto, &caps, &blocked_meow, now),
            vec![EdgeTransport::TcpMeow]
        );
    }

    #[test]
    fn transport_preference_serde_aliases_keep_legacy_names() {
        for (raw, expected) in [
            ("\"auto\"", EdgeTransportPreference::Auto),
            ("\"grpc\"", EdgeTransportPreference::GrpcHttp2),
            ("\"grpc-http2\"", EdgeTransportPreference::GrpcHttp2),
            ("\"meow\"", EdgeTransportPreference::TcpMeow),
            ("\"tcp-meow\"", EdgeTransportPreference::TcpMeow),
        ] {
            let parsed: EdgeTransportPreference = serde_json::from_str(raw).unwrap();
            assert_eq!(parsed, expected);
        }
        assert_eq!(
            serde_json::to_string(&EdgeTransportPreference::GrpcHttp2).unwrap(),
            "\"grpc-http2\""
        );
        assert_eq!(
            serde_json::to_string(&EdgeTransportPreference::TcpMeow).unwrap(),
            "\"tcp-meow\""
        );
    }

    #[test]
    fn build_rustls_client_config_reads_pem_ca() {
        let dir = tempfile::tempdir().unwrap();
        let ca_path = dir.path().join("ca.pem");
        let rcgen::CertifiedKey { cert, .. } =
            rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        std::fs::write(&ca_path, cert.pem()).unwrap();

        assert!(
            build_rustls_client_config(Some(&EdgeClientTlsConfig {
                ca_cert_path: Some(ca_path.clone()),
                server_name: None,
            }))
            .is_ok()
        );

        // Пустой PEM не содержит сертификатов: корневой магазин остаётся пустым (как и раньше).
        std::fs::write(&ca_path, b"").unwrap();
        assert!(
            build_rustls_client_config(Some(&EdgeClientTlsConfig {
                ca_cert_path: Some(ca_path.clone()),
                server_name: None,
            }))
            .is_ok()
        );

        // Битый PEM должен вернуть ошибку конфигурации, а не панику.
        std::fs::write(&ca_path, b"-----BEGIN CERTIFICATE-----\nnot-base64\n").unwrap();
        let err = build_rustls_client_config(Some(&EdgeClientTlsConfig {
            ca_cert_path: Some(ca_path),
            server_name: None,
        }))
        .unwrap_err();
        assert!(matches!(err, EgressError::Config(_)));
    }

    #[test]
    fn meow_addr_falls_back_to_origin_port_and_keeps_explicit() {
        let mut caps = EdgeCapabilitiesInfo {
            transports: vec!["tcp-meow".into()],
            max_batch_bytes: 1024,
            max_in_flight_batches: 8,
            max_in_flight_bytes: 4096,
            features: HashMap::new(),
        };
        assert_eq!(
            resolve_meow_addr("http://127.0.0.1:8123", None, &caps).unwrap(),
            "127.0.0.1:8123"
        );
        caps.features
            .insert("meow_addr".to_owned(), "0.0.0.0:9000".to_owned());
        assert_eq!(
            resolve_meow_addr("http://edge:9000", None, &caps).unwrap(),
            "edge:9000"
        );
        assert_eq!(
            resolve_meow_addr("http://edge:9000", Some("edge:9002"), &caps).unwrap(),
            "edge:9002"
        );
        let mut explicit_caps = caps.clone();
        explicit_caps
            .features
            .insert("meow_addr".to_owned(), "edge:9100".to_owned());
        assert_eq!(
            resolve_meow_addr("http://edge:9000", None, &explicit_caps).unwrap(),
            "edge:9100"
        );
    }

    #[cfg(feature = "otel")]
    #[test]
    fn batch_frame_propagates_attempt_context_and_legacy_literals_compile() {
        use opentelemetry::trace::TracerProvider as _;
        use opentelemetry_sdk::trace::{Sampler, SdkTracerProvider};
        use tracing_opentelemetry::OpenTelemetryLayer;
        use tracing_subscriber::layer::SubscriberExt;

        let provider = SdkTracerProvider::builder()
            .with_sampler(Sampler::AlwaysOn)
            .build();
        let subscriber = tracing_subscriber::Registry::default()
            .with(OpenTelemetryLayer::new(provider.tracer("test")));
        tracing::subscriber::with_default(subscriber, || {
            let parent = TraceContext::from_w3c(
                "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
                Some("congo=t61rcWkgMzE"),
            )
            .unwrap();
            let attempt = otel_span!(
                OtelSpanKind::Client,
                "rouse.ch_insert_attempt",
                Some(&parent)
            );
            assert!(attempt.is_active());
            let attempt_ctx = attempt.context().unwrap();
            assert_eq!(attempt_ctx.trace_id(), parent.trace_id());
            assert!(attempt_ctx.is_sampled());

            let mut frame = v1::BatchFrame {
                metadata: None,
                payload: vec![1, 2, 3],
                sequence: 7,
                traceparent: String::new(),
                tracestate: String::new(),
            };
            frame.set_trace_context(Some(&attempt_ctx));
            assert_eq!(frame.trace_context(), Some(attempt_ctx));

            // Литерал без новых полей продолжает компилироваться и даёт пустой контекст.
            let legacy = v1::BatchFrame {
                metadata: None,
                payload: Vec::new(),
                sequence: 0,
                traceparent: String::new(),
                tracestate: String::new(),
            };
            assert_eq!(legacy.trace_context(), None);
        });
    }

    #[cfg(feature = "otel")]
    #[tokio::test]
    async fn failed_send_before_in_flight_requeues_with_fresh_attempt_and_query_id() {
        use opentelemetry::Value;
        use opentelemetry::trace::TracerProvider as _;
        use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider, SpanData};
        use rouse_core::{
            BatchMetadata, BundleHash, Compression, Generation, PayloadFormat, RouteTarget,
            SchemaId,
        };
        use tracing_opentelemetry::OpenTelemetryLayer;
        use tracing_subscriber::layer::SubscriberExt;
        use tracing_subscriber::util::SubscriberInitExt;

        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let subscriber = tracing_subscriber::Registry::default()
            .with(OpenTelemetryLayer::new(provider.tracer("test")));
        let _ = subscriber.try_init();

        let config = EdgeEgressConfig::new("http://127.0.0.1:1");
        let discovery = Arc::new(EdgeDiscovery::new(
            config.discovery_timeout,
            config.positive_ttl,
            config.negative_ttl,
        ));
        let (cmd_tx, cmd_rx) = mpsc::channel(4);
        let cancel = CancellationToken::new();
        let mut actor = StreamActor {
            config,
            origin: "http://127.0.0.1:1".into(),
            discovery,
            fallback: None,
            cmd_rx,
            cancel: cancel.clone(),
        };

        let parent = TraceContext::from_w3c(
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            Some("vendor=retry"),
        )
        .unwrap();
        let meta = BatchMetadata {
            batch_id: BatchId::new(),
            bundle_hash: BundleHash::ZERO,
            schema_id: SchemaId(1),
            schema_generation: Generation::INITIAL,
            route_generation: Generation::INITIAL,
            stream: "db.t".into(),
            target: RouteTarget::DefaultPool,
            format: PayloadFormat::ArrowIpc,
            compression: Compression::None,
            row_count: 2,
            uncompressed_bytes: 16,
            created_at_unix_ms: 1,
            pinned_route: None,
        };
        let batch = EgressBatch::new(
            meta.clone(),
            Bytes::from_static(b"0123456789abcdef"),
            0,
            EgressTarget::RouseEdge,
        )
        .with_trace(Some(parent.clone()), Some("pool-retry".to_owned()));
        let first_query_id = batch.query_id.clone();
        let (reply_tx, reply_rx) = oneshot::channel();
        let mut pending = VecDeque::from([PendingBatch {
            batch,
            raw_payload: Bytes::from_static(b"0123456789abcdef"),
            reply: reply_tx,
        }]);
        let grant = CreditGrant {
            max_in_flight_batches: 4,
            max_in_flight_bytes: 4096,
            sequence: 1,
        };

        // Первая сессия: приёмник канала закрыт до отправки, `stream.send` сразу возвращает ошибку,
        // батч ещё не попал в `in_flight`. Закрытый `resp_tx` завершает сессию после ошибки отправки.
        let (closed_tx, closed_rx) = mpsc::channel::<MeowFrame>(1);
        drop(closed_rx);
        let (first_resp_tx, resp_rx) = mpsc::channel::<MeowFrame>(1);
        drop(first_resp_tx);
        let reader = tokio::spawn(async {});
        let writer = tokio::spawn(async {});
        let mut failed_stream = ActiveStream::Meow {
            out_tx: closed_tx,
            resp_rx,
            _reader: reader,
            _writer: writer,
        };
        let exit = actor
            .run_session(&mut failed_stream, grant, &mut pending)
            .await;
        assert!(matches!(exit, SessionExit::Disconnected(_)));
        assert_eq!(
            pending.len(),
            1,
            "батч возвращён в очередь после ошибки send"
        );
        assert_eq!(pending[0].batch.attempt, 1);
        assert_ne!(pending[0].batch.query_id, first_query_id);
        assert_eq!(pending[0].batch.trace_context(), Some(&parent));
        assert_eq!(pending[0].batch.trace_pool(), Some("pool-retry"));

        // Вторая сессия: повтор уходит на Edge и получает ACK.
        let (out_tx2, mut out_rx2) = mpsc::channel::<MeowFrame>(4);
        let (resp_tx2, resp_rx2) = mpsc::channel::<MeowFrame>(4);
        let meta_for_ack = meta.clone();
        let mock_edge = tokio::spawn(async move {
            let frame = out_rx2.recv().await.expect("BatchFrame на повторе");
            let MeowFrame::Batch { sequence, .. } = frame else {
                panic!("ожидался MeowFrame::Batch");
            };
            let ack = DeliveryAck::delivered(meta_for_ack.batch_id, meta_for_ack.row_count);
            resp_tx2
                .send(MeowFrame::Ack { sequence, ack })
                .await
                .unwrap();
        });
        let mut retry_stream = ActiveStream::Meow {
            out_tx: out_tx2,
            resp_rx: resp_rx2,
            _reader: tokio::spawn(async {}),
            _writer: tokio::spawn(async {}),
        };
        let session2 = tokio::spawn(async move {
            let exit = actor
                .run_session(&mut retry_stream, grant, &mut pending)
                .await;
            (exit, pending)
        });
        let ack = reply_rx.await.unwrap().unwrap();
        assert_eq!(ack.status, AckStatus::Delivered);
        cancel.cancel();
        drop(cmd_tx);
        let (exit, pending) = session2.await.unwrap();
        mock_edge.await.unwrap();
        // Мок закрывает поток после ACK, поэтому сессия завершается по отмене или EOF.
        assert!(matches!(
            exit,
            SessionExit::Shutdown | SessionExit::Disconnected(_)
        ));
        assert!(pending.is_empty());

        fn attr<'a>(span: &'a SpanData, key: &str) -> Option<&'a Value> {
            span.attributes
                .iter()
                .rev()
                .find(|kv| kv.key.as_str() == key)
                .map(|kv| &kv.value)
        }

        let spans = exporter.get_finished_spans().unwrap();
        let attempts: Vec<_> = spans
            .iter()
            .filter(|s| s.name == "rouse.ch_insert_attempt")
            .collect();
        assert_eq!(attempts.len(), 2, "спаны: {attempts:#?}");
        let attempt0 = attempts
            .iter()
            .find(|s| attr(s, "rouse.attempt") == Some(&Value::I64(0)))
            .expect("спан попытки 0");
        let attempt1 = attempts
            .iter()
            .find(|s| attr(s, "rouse.attempt") == Some(&Value::I64(1)))
            .expect("спан попытки 1");
        for attempt in [attempt0, attempt1] {
            assert_eq!(attempt.parent_span_id.to_bytes(), parent.span_id());
            assert_eq!(
                attr(attempt, "rouse.pool"),
                Some(&Value::from("pool-retry"))
            );
        }
        assert_eq!(
            attr(attempt0, "rouse.agent_query_id"),
            Some(&Value::from(first_query_id.clone()))
        );
        assert_ne!(
            attr(attempt1, "rouse.agent_query_id"),
            Some(&Value::from(first_query_id))
        );
        assert_ne!(
            attempt0.span_context.span_id(),
            attempt1.span_context.span_id()
        );
        assert_eq!(
            attr(attempt0, "error.type"),
            Some(&Value::from("transport"))
        );
    }

    fn retry_test_meta(format: rouse_core::PayloadFormat) -> rouse_core::BatchMetadata {
        use rouse_core::{
            BatchMetadata, BundleHash, Compression, Generation, RouteTarget, SchemaId,
        };
        BatchMetadata {
            batch_id: BatchId::new(),
            bundle_hash: BundleHash::ZERO,
            schema_id: SchemaId(1),
            schema_generation: Generation::INITIAL,
            route_generation: Generation::INITIAL,
            stream: "db.events".into(),
            target: RouteTarget::DefaultPool,
            format,
            compression: Compression::Zstd { level: 3 },
            row_count: 2,
            uncompressed_bytes: 64,
            created_at_unix_ms: 7,
            pinned_route: None,
        }
    }

    #[test]
    fn into_retry_preserves_builder_fields_compression_and_trace() {
        use crate::egress::InsertFormat;
        use rouse_core::PayloadFormat;

        let parent = TraceContext::from_w3c(
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            None,
        )
        .unwrap();
        let cols: std::sync::Arc<[String]> = vec!["id".to_owned(), "v".to_owned()].into();
        let batch = EgressBatch::new(
            retry_test_meta(PayloadFormat::RowBinary),
            Bytes::from_static(b"compressed"),
            0,
            EgressTarget::RouseEdge,
        )
        .with_columns(std::sync::Arc::clone(&cols))
        .with_insert_format(InsertFormat::RowBinary)
        .with_pinned_insert_block()
        .with_trace(Some(parent.clone()), Some("pool-a".to_owned()));
        let dedup = batch.dedup_token.clone();
        let query_id = batch.query_id.clone();
        let batch_id = batch.metadata.batch_id;
        let pool_before = batch.trace_pool().map(str::to_owned);
        let (reply, _rx) = oneshot::channel();
        let item = PendingBatch {
            batch,
            raw_payload: Bytes::from_static(b"raw-uncompressed"),
            reply,
        }
        .into_retry();

        assert_eq!(item.batch.attempt, 1);
        assert_ne!(item.batch.query_id, query_id);
        assert_eq!(item.batch.dedup_token, dedup);
        assert_eq!(item.batch.metadata.batch_id, batch_id);
        assert_eq!(item.batch.columns.as_deref(), Some(&*cols));
        assert_eq!(item.batch.insert_format, Some(InsertFormat::RowBinary));
        assert!(item.batch.pin_single_insert_block);
        assert_eq!(item.batch.target, EgressTarget::RouseEdge);
        assert_eq!(item.batch.payload, Bytes::from_static(b"compressed"));
        assert_eq!(item.raw_payload, Bytes::from_static(b"raw-uncompressed"));
        assert_eq!(item.batch.trace_pool(), pool_before.as_deref());
        if cfg!(feature = "otel") {
            assert_eq!(item.batch.trace_context(), Some(&parent));
        }
    }

    #[test]
    fn stream_guard_allows_only_native_or_full_raw_formats() {
        use crate::egress::InsertFormat;
        use rouse_core::PayloadFormat;

        let cols: std::sync::Arc<[String]> = vec!["id".to_owned()].into();
        let make = |fmt: PayloadFormat| {
            EgressBatch::new(
                retry_test_meta(fmt),
                Bytes::from_static(b"x"),
                0,
                EgressTarget::RouseEdge,
            )
        };
        assert!(stream_supports_batch(&make(PayloadFormat::Native)));
        assert!(stream_supports_batch(
            &make(PayloadFormat::Native).with_columns(std::sync::Arc::clone(&cols))
        ));
        assert!(stream_supports_batch(&make(PayloadFormat::RowBinary)));
        assert!(stream_supports_batch(&make(PayloadFormat::JsonEachRow)));
        assert!(stream_supports_batch(
            &make(PayloadFormat::RowBinary).with_columns(std::sync::Arc::clone(&cols))
        ));
        assert!(!stream_supports_batch(
            &make(PayloadFormat::RowBinary)
                .with_columns(std::sync::Arc::clone(&cols))
                .with_insert_format(InsertFormat::RowBinary)
        ));
        assert!(!stream_supports_batch(
            &make(PayloadFormat::JsonEachRow).with_columns(std::sync::Arc::clone(&cols))
        ));
        assert!(!stream_supports_batch(&make(PayloadFormat::RawBytes)));
        assert!(!stream_supports_batch(
            &make(PayloadFormat::Native).with_insert_format(InsertFormat::Values)
        ));
        assert!(stream_supports_batch(&make(PayloadFormat::ArrowIpc)));
    }

    #[tokio::test]
    async fn retried_items_via_http_fallback_keep_sql_columns_format_dedup_and_pin() {
        use crate::egress::InsertFormat;
        use rouse_core::PayloadFormat;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        async fn read_http_request(stream: &mut tokio::net::TcpStream) -> String {
            let mut buf = Vec::with_capacity(1024);
            let mut tmp = [0u8; 1024];
            let header_end = loop {
                if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                    break pos + 4;
                }
                let n = stream.read(&mut tmp).await.unwrap_or(0);
                if n == 0 {
                    return String::new();
                }
                buf.extend_from_slice(&tmp[..n]);
            };
            let head = String::from_utf8_lossy(&buf[..header_end]).into_owned();
            let content_len = head
                .lines()
                .find_map(|l| {
                    let (k, v) = l.split_once(':')?;
                    k.eq_ignore_ascii_case("content-length")
                        .then(|| v.trim().parse::<usize>().ok())?
                })
                .unwrap_or(0);
            let mut remaining = content_len.saturating_sub(buf.len() - header_end);
            while remaining > 0 {
                let n = stream.read(&mut tmp).await.unwrap_or(0);
                if n == 0 {
                    break;
                }
                remaining -= n;
            }
            head.lines().next().unwrap_or_default().to_owned()
        }

        fn decode_component(raw: &str) -> String {
            let bytes = raw.as_bytes();
            let mut out = Vec::with_capacity(bytes.len());
            let mut i = 0;
            while i < bytes.len() {
                if bytes[i] == b'%'
                    && i + 2 < bytes.len()
                    && let Ok(hex) = u8::from_str_radix(&raw[i + 1..i + 3], 16)
                {
                    out.push(hex);
                    i += 3;
                    continue;
                }
                out.push(if bytes[i] == b'+' { b' ' } else { bytes[i] });
                i += 1;
            }
            String::from_utf8_lossy(&out).into_owned()
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let queries = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let queries_srv = Arc::clone(&queries);
        let server =
            tokio::spawn(async move {
                loop {
                    let Ok((mut stream, _)) = listener.accept().await else {
                        break;
                    };
                    let queries = Arc::clone(&queries_srv);
                    tokio::spawn(async move {
                        let line = read_http_request(&mut stream).await;
                        let query =
                            line.split_whitespace()
                                .nth(1)
                                .and_then(|target| {
                                    target.split('?').nth(1)?.split('&').find_map(|kv| {
                                        kv.strip_prefix("query=").map(decode_component)
                                    })
                                })
                                .unwrap_or_default();
                        queries.lock().unwrap().push(query);
                        let _ = stream
                        .write_all(
                            b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nOk",
                        )
                        .await;
                    });
                }
            });

        let config = EdgeEgressConfig::new("http://127.0.0.1:1");
        let mut http_cfg = ClickHouseHttpConfig::new(format!("http://{addr}"), "default", "");
        http_cfg.connect_timeout = Duration::from_secs(2);
        let discovery = Arc::new(EdgeDiscovery::new(
            config.discovery_timeout,
            config.positive_ttl,
            config.negative_ttl,
        ));
        let (cmd_tx, cmd_rx) = mpsc::channel(16);
        drop(cmd_tx);
        let mut actor = StreamActor {
            config,
            origin: "http://127.0.0.1:1".into(),
            discovery,
            fallback: Some(ClickHouseHttpEgress::new(http_cfg).unwrap()),
            cmd_rx,
            cancel: CancellationToken::new(),
        };

        let cases = [
            (
                PayloadFormat::RawBytes,
                InsertFormat::Values,
                b"(1,'a'),(2,'b')".as_slice(),
                "Values",
            ),
            (
                PayloadFormat::RowBinary,
                InsertFormat::RowBinary,
                b"\x01\x00\x00\x00".as_slice(),
                "RowBinary",
            ),
            (
                PayloadFormat::JsonEachRow,
                InsertFormat::JsonEachRow,
                b"{\"id\":1}\n".as_slice(),
                "JSONEachRow",
            ),
        ];
        let mut pending = VecDeque::new();
        let mut receivers = Vec::new();
        let mut expected = Vec::new();
        let cols: std::sync::Arc<[String]> = vec!["id".to_owned(), "v".to_owned()].into();
        for (fmt, insert_fmt, payload, sql_fmt) in cases {
            let batch = EgressBatch::new(
                retry_test_meta(fmt),
                Bytes::from(payload.to_vec()),
                0,
                EgressTarget::RouseEdge,
            )
            .with_columns(std::sync::Arc::clone(&cols))
            .with_insert_format(insert_fmt)
            .with_pinned_insert_block();
            let token = batch.dedup_token.clone();
            let (tx, rx) = oneshot::channel();
            let raw = batch.payload.clone();
            pending.push_back(
                PendingBatch {
                    batch,
                    raw_payload: raw,
                    reply: tx,
                }
                .into_retry(),
            );
            receivers.push(rx);
            expected.push((token, sql_fmt.to_owned()));
        }

        actor
            .drain_fallback(&mut pending, Duration::from_millis(150))
            .await;
        assert!(pending.is_empty(), "все батчи должны уйти в HTTP fallback");
        for rx in receivers {
            let ack = rx
                .await
                .expect("sender жив")
                .expect("HTTP доставка успешна");
            assert_eq!(ack.status, AckStatus::Delivered);
        }
        server.abort();

        let recorded = queries.lock().unwrap();
        assert_eq!(recorded.len(), 3, "SQL: {recorded:?}");
        for ((token, sql_fmt), sql) in expected.iter().zip(recorded.iter()) {
            assert!(
                sql.contains("(`id`,`v`)"),
                "в SQL должен быть список колонок: {sql}"
            );
            assert!(
                sql.contains(&format!("FORMAT {sql_fmt}")),
                "ожидался FORMAT {sql_fmt}: {sql}"
            );
            assert!(
                sql.contains(&format!("insert_deduplication_token = '{token}'")),
                "потерян dedup token: {sql}"
            );
            assert!(
                sql.contains("min_insert_block_size_rows = 1000000000"),
                "потерян пин блока: {sql}"
            );
        }
    }
}
