//! Тонкая граница OpenTelemetry-трассировки поверх `tracing`.
//!
//! Без Cargo-фичи `otel` [`OtelSpan`] — zero-sized no-op, а включённая секция
//! `[otel]` при инициализации возвращает [`OtelConfigError::FeatureDisabled`].
//! С фичей `otel` экспорт идёт по OTLP/gRPC через стандартный `BatchSpanProcessor`
//! с bounded drop-only очередью; graceful shutdown ограничен по времени.

use std::time::Duration;

use rouse_core::TraceContext;

use crate::config::{OtelConfig, OtelConfigError};

#[cfg(feature = "otel")]
use bytes::Bytes;
#[cfg(feature = "otel")]
use http::{HeaderMap, HeaderValue};
#[cfg(feature = "otel")]
use opentelemetry::{
    Context, KeyValue,
    propagation::{Extractor, Injector, TextMapPropagator},
    trace::{
        SpanContext, SpanId, Status, TraceContextExt, TraceFlags, TraceId, TraceState,
        TracerProvider,
    },
};
#[cfg(feature = "otel")]
use opentelemetry_otlp::{SpanExporter, WithExportConfig, WithTonicConfig};
#[cfg(feature = "otel")]
use opentelemetry_sdk::{
    Resource,
    propagation::TraceContextPropagator,
    trace::{BatchConfigBuilder, BatchSpanProcessor, Sampler, SdkTracerProvider, Tracer},
};
#[cfg(feature = "otel")]
use tonic::{
    Request,
    metadata::{KeyRef, MetadataMap, MetadataValue},
    transport::ClientTlsConfig,
};
#[cfg(feature = "otel")]
use tracing::Instrument;
#[cfg(feature = "otel")]
use tracing_opentelemetry::{OpenTelemetryLayer, OpenTelemetrySpanExt};
#[cfg(feature = "otel")]
use tracing_subscriber::{EnvFilter, Registry, fmt, layer::SubscriberExt, util::SubscriberInitExt};

/// Дополнительное время ожидания после истечения `shutdown_timeout` SDK.
#[cfg(feature = "otel")]
const SHUTDOWN_GRACE: Duration = Duration::from_millis(250);

#[cfg(feature = "otel")]
#[doc(hidden)]
pub use tracing as __tracing;

/// Создаёт корневой [`OtelSpan`](crate::OtelSpan) с литеральным именем и статическим callsite.
///
/// Имя передаётся литералом, поскольку `tracing` встраивает его в статический
/// callsite. Span всегда создаётся с `parent: None`; удалённый контекст
/// устанавливается через `set_parent` до входа в span.
///
/// При выключенной фиче `otel` в крейте вызывающего кода возвращает no-op.
#[macro_export]
macro_rules! otel_span {
    ($kind:expr, $name:literal, $parent:expr) => {{
        #[cfg(feature = "otel")]
        {
            let kind = $kind;
            let span = $crate::otel::__tracing::info_span!(
                target: "rouse",
                parent: None,
                $name,
                otel.kind = kind.as_str()
            );
            $crate::OtelSpan::from_tracing_span(span, $parent)
        }
        #[cfg(not(feature = "otel"))]
        {
            let _ = ($kind, $parent);
            $crate::OtelSpan::noop()
        }
    }};
}

/// Вид спана Rouse без протекания OTel-типов в прикладные модули.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OtelSpanKind {
    /// Входящий HTTP/gRPC-запрос или кадр `RouseStream`.
    Server,
    /// Исходящий HTTP/gRPC-запрос (ClickHouse, Edge).
    Client,
    /// Обработка порции сообщений Kafka.
    Consumer,
    /// Внутренняя операция (WAL, декодирование, доставка).
    Internal,
}

impl OtelSpanKind {
    /// Строковое значение поля `otel.kind` для `tracing-opentelemetry`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Server => "server",
            Self::Client => "client",
            Self::Consumer => "consumer",
            Self::Internal => "internal",
        }
    }
}

/// Ошибки инициализации или завершения трассировки.
#[derive(Debug, thiserror::Error)]
pub enum OtelError {
    /// Ошибка конфигурации (включая сборку без фичи `otel`).
    #[error(transparent)]
    Config(#[from] OtelConfigError),
    /// Инициализация включённой трассировки вызвана вне Tokio runtime.
    #[error("для инициализации OTLP/gRPC exporter требуется активный Tokio runtime")]
    MissingTokioRuntime,
    /// Не удалось построить OTLP exporter.
    #[cfg(feature = "otel")]
    #[error("не удалось инициализировать OTLP exporter: {0}")]
    Exporter(#[from] opentelemetry_otlp::ExporterBuildError),
    /// Глобальный `tracing` subscriber уже установлен.
    #[cfg(feature = "otel")]
    #[error("глобальный tracing subscriber уже установлен: {0}")]
    Subscriber(#[from] tracing_subscriber::util::TryInitError),
    /// Не удалось выделить OS-поток для bounded shutdown.
    #[cfg(feature = "otel")]
    #[error("не удалось запустить поток завершения OpenTelemetry: {0}")]
    ShutdownThread(String),
    /// Экспортёры не завершились за отведённый лимит.
    #[error("завершение OpenTelemetry превысило лимит {0:?}")]
    ShutdownTimeout(Duration),
    /// Провайдер вернул ошибку при завершении.
    #[error("ошибка завершения OpenTelemetry: {0}")]
    Shutdown(String),
}

/// Владеет `SdkTracerProvider` и выполняет bounded graceful shutdown.
///
/// Вызов [`OtelGuard::shutdown`] обязателен в штатной последовательности остановки
/// после завершения data plane; простой `drop` не дожидается экспорта очереди.
#[derive(Debug)]
pub struct OtelGuard {
    #[cfg(feature = "otel")]
    provider: Option<SdkTracerProvider>,
    #[cfg(feature = "otel")]
    shutdown_timeout: Duration,
}

impl OtelGuard {
    /// Инициализирует SDK без установки глобального `tracing` subscriber.
    ///
    /// Должен вызываться внутри активного Tokio runtime (канал tonic создаётся
    /// лениво и не выполняет сетевое подключение при старте).
    pub fn init(
        config: Option<&OtelConfig>,
        default_service_name: &str,
    ) -> Result<Self, OtelError> {
        let Some(cfg) = config else {
            return Ok(Self::disabled());
        };
        cfg.validate()?;
        if !cfg.enabled {
            return Ok(Self::disabled());
        }

        #[cfg(not(feature = "otel"))]
        {
            let _ = default_service_name;
            Err(OtelConfigError::FeatureDisabled.into())
        }

        #[cfg(feature = "otel")]
        {
            if tokio::runtime::Handle::try_current().is_err() {
                return Err(OtelError::MissingTokioRuntime);
            }
            let service_name = cfg.effective_service_name(default_service_name);
            let resource = Resource::builder()
                .with_service_name(service_name.to_owned())
                .with_attributes([
                    KeyValue::new("service.version", env!("CARGO_PKG_VERSION")),
                    KeyValue::new("service.namespace", "rouse"),
                ])
                .build();

            let mut builder = SpanExporter::builder()
                .with_tonic()
                .with_endpoint(cfg.endpoint.clone())
                .with_timeout(Duration::from_millis(cfg.export_timeout_ms));
            if cfg.endpoint.starts_with("https://") {
                builder = builder.with_tls_config(ClientTlsConfig::new().with_webpki_roots());
            }
            let exporter = builder.build()?;
            let batch_config = BatchConfigBuilder::default()
                .with_max_queue_size(cfg.max_queue_size)
                .with_max_export_batch_size(cfg.max_export_batch_size)
                .with_scheduled_delay(Duration::from_millis(cfg.scheduled_delay_ms))
                .build();
            let processor = BatchSpanProcessor::builder(exporter)
                .with_batch_config(batch_config)
                .build();
            let provider = SdkTracerProvider::builder()
                .with_span_processor(processor)
                .with_sampler(Sampler::ParentBased(Box::new(Sampler::TraceIdRatioBased(
                    cfg.sample_ratio,
                ))))
                .with_resource(resource)
                .build();

            Ok(Self {
                provider: Some(provider),
                shutdown_timeout: cfg.shutdown_timeout(),
            })
        }
    }

    /// Создаёт выключенный guard (no-op при завершении).
    pub const fn disabled() -> Self {
        Self {
            #[cfg(feature = "otel")]
            provider: None,
            #[cfg(feature = "otel")]
            shutdown_timeout: Duration::from_millis(0),
        }
    }

    /// Признак активного OTel SDK внутри guard.
    pub const fn is_enabled(&self) -> bool {
        #[cfg(feature = "otel")]
        {
            self.provider.is_some()
        }
        #[cfg(not(feature = "otel"))]
        {
            false
        }
    }

    /// Завершает провайдер с ограничением `shutdown_timeout` (+250 мс grace).
    ///
    /// Вызов `shutdown_with_timeout` выполняется на отдельном `std::thread`,
    /// чтобы не блокировать Tokio worker; при таймауте поток отсоединяется,
    /// а ошибка возвращается вызывающему (не меняя exit code data plane).
    pub async fn shutdown(self) -> Result<(), OtelError> {
        #[cfg(not(feature = "otel"))]
        {
            Ok(())
        }

        #[cfg(feature = "otel")]
        {
            let Some(provider) = self.provider else {
                return Ok(());
            };
            let timeout = self.shutdown_timeout;
            let (tx, rx) = tokio::sync::oneshot::channel();
            std::thread::Builder::new()
                .name("rouse-otel-shutdown".to_owned())
                .spawn(move || {
                    let result = provider.shutdown_with_timeout(timeout);
                    let _ = tx.send(result);
                })
                .map_err(|err| OtelError::ShutdownThread(err.to_string()))?;

            match tokio::time::timeout(timeout + SHUTDOWN_GRACE, rx).await {
                Ok(Ok(Ok(()))) => Ok(()),
                Ok(Ok(Err(err))) => Err(OtelError::Shutdown(err.to_string())),
                Ok(Err(_)) => Err(OtelError::Shutdown(
                    "поток завершения завершился без результата".to_owned(),
                )),
                Err(_) => {
                    tracing::warn!(
                        target: "rouse",
                        timeout_ms = timeout.as_millis() as u64,
                        "OpenTelemetry shutdown превысил лимит; поток экспорта отсоединён"
                    );
                    Err(OtelError::ShutdownTimeout(timeout))
                }
            }
        }
    }

    #[cfg(feature = "otel")]
    fn tracer(&self) -> Option<Tracer> {
        self.provider
            .as_ref()
            .map(|provider| provider.tracer("rouse"))
    }
}

/// Настраивает `Registry + EnvFilter + fmt` и (при активной секции `[otel]`)
/// `OpenTelemetryLayer`, устанавливая глобальный `tracing` subscriber.
#[cfg(feature = "otel")]
pub fn init_tracing(
    config: Option<&OtelConfig>,
    default_service_name: &str,
    filter: EnvFilter,
) -> Result<OtelGuard, OtelError> {
    let guard = OtelGuard::init(config, default_service_name)?;
    let otel_layer = guard.tracer().map(OpenTelemetryLayer::new);
    Registry::default()
        .with(filter)
        .with(fmt::layer())
        .with(otel_layer)
        .try_init()?;
    Ok(guard)
}

/// Обёртка над `tracing::Span` с привязкой к W3C-контексту.
///
/// Без фичи `otel` — zero-sized no-op; все методы встраиваются и не аллоцируют.
#[derive(Debug, Clone)]
pub struct OtelSpan {
    #[cfg(feature = "otel")]
    span: Option<tracing::Span>,
}

impl Default for OtelSpan {
    fn default() -> Self {
        Self::noop()
    }
}

impl OtelSpan {
    /// Создаёт пустой no-op span.
    pub const fn noop() -> Self {
        Self {
            #[cfg(feature = "otel")]
            span: None,
        }
    }

    /// Создаёт корневой span INFO-уровня со scope `rouse` через [`crate::otel_span!`].
    ///
    /// Span создаётся с `parent: None`, чтобы батчи внутри долгоживущего
    /// gRPC stream не наследовали ambient stream-span. При наличии `parent`
    /// он устанавливается до начала записи событий через `set_parent`.
    ///
    /// В крейтах-потребителях (Store/Agent/Edge) макрос проверяет их собственную
    /// фичу `otel`, поэтому она должна прокидываться в `rouse-telemetry/otel`.
    #[cfg(feature = "otel")]
    pub fn from_tracing_span(span: tracing::Span, parent: Option<&TraceContext>) -> Self {
        if let Some(parent) = parent
            && let Err(err) = span.set_parent(otel_context_from_trace_context(parent))
        {
            tracing::debug!(target: "rouse", error = %err, "не удалось установить parent span");
        }
        Self { span: Some(span) }
    }

    /// No-op аналог [`OtelSpan::from_tracing_span`] при выключенной фиче `otel`.
    #[cfg(not(feature = "otel"))]
    pub fn from_tracing_span(parent: Option<&TraceContext>) -> Self {
        let _ = parent;
        Self::noop()
    }

    /// Создаёт корневой span `Internal` с явным родителем (без входа в span).
    pub fn internal(parent: Option<&TraceContext>) -> Self {
        crate::otel_span!(OtelSpanKind::Internal, "rouse.internal", parent)
    }

    /// Признак того, что span активен (feature `otel` включена).
    pub const fn is_active(&self) -> bool {
        #[cfg(feature = "otel")]
        {
            self.span.is_some()
        }
        #[cfg(not(feature = "otel"))]
        {
            false
        }
    }

    /// Устанавливает удалённый родительский контекст (до входа в span).
    #[inline]
    pub fn set_parent(&self, parent: &TraceContext) {
        #[cfg(feature = "otel")]
        if let Some(span) = &self.span
            && let Err(err) = span.set_parent(otel_context_from_trace_context(parent))
        {
            tracing::debug!(target: "rouse", error = %err, "не удалось установить parent span");
        }
        #[cfg(not(feature = "otel"))]
        let _ = parent;
    }

    /// Записывает строковый атрибут (аллокация строки только при активной фиче).
    #[inline]
    pub fn set_str(&self, key: &'static str, value: &str) {
        #[cfg(feature = "otel")]
        if let Some(span) = &self.span {
            span.set_attribute(key, value.to_owned());
        }
        #[cfg(not(feature = "otel"))]
        let _ = (key, value);
    }

    /// Записывает строковый атрибут из заранее выделенной строки.
    #[inline]
    pub fn set_string(&self, key: &'static str, value: String) {
        #[cfg(feature = "otel")]
        if let Some(span) = &self.span {
            span.set_attribute(key, value);
        }
        #[cfg(not(feature = "otel"))]
        let _ = (key, value);
    }

    /// Записывает `u64`-атрибут.
    #[inline]
    pub fn set_u64(&self, key: &'static str, value: u64) {
        #[cfg(feature = "otel")]
        if let Some(span) = &self.span {
            span.set_attribute(key, i64::try_from(value).unwrap_or(i64::MAX));
        }
        #[cfg(not(feature = "otel"))]
        let _ = (key, value);
    }

    /// Записывает `i64`-атрибут.
    #[inline]
    pub fn set_i64(&self, key: &'static str, value: i64) {
        #[cfg(feature = "otel")]
        if let Some(span) = &self.span {
            span.set_attribute(key, value);
        }
        #[cfg(not(feature = "otel"))]
        let _ = (key, value);
    }

    /// Записывает булев атрибут.
    #[inline]
    pub fn set_bool(&self, key: &'static str, value: bool) {
        #[cfg(feature = "otel")]
        if let Some(span) = &self.span {
            span.set_attribute(key, value);
        }
        #[cfg(not(feature = "otel"))]
        let _ = (key, value);
    }

    /// Отмечает span ошибкой со стабильным классом `error.type` (без тела ошибки).
    #[inline]
    pub fn set_error(&self, error_type: &'static str) {
        #[cfg(feature = "otel")]
        if let Some(span) = &self.span {
            span.set_attribute("error.type", error_type);
            span.set_status(Status::Error {
                description: error_type.into(),
            });
        }
        #[cfg(not(feature = "otel"))]
        let _ = error_type;
    }

    /// Добавляет событие без атрибутов.
    #[inline]
    pub fn add_event(&self, name: &'static str) {
        #[cfg(feature = "otel")]
        if let Some(span) = &self.span {
            span.add_event(name, Vec::new());
        }
        #[cfg(not(feature = "otel"))]
        let _ = name;
    }

    /// Добавляет ссылку (link) на другой trace-контекст (например, `wal_group_sync`).
    #[inline]
    pub fn add_link(&self, target: &TraceContext) {
        #[cfg(feature = "otel")]
        if let Some(span) = &self.span {
            span.add_link(span_context_from_trace_context(target));
        }
        #[cfg(not(feature = "otel"))]
        let _ = target;
    }

    /// Возвращает нейтральный [`TraceContext`] активного span.
    #[inline]
    pub fn context(&self) -> Option<TraceContext> {
        #[cfg(feature = "otel")]
        {
            self.span
                .as_ref()
                .and_then(|span| trace_context_from_otel_context(&span.context()))
        }
        #[cfg(not(feature = "otel"))]
        None
    }

    /// Входит в синхронный scope span (no-op возвращает `None`).
    #[cfg(feature = "otel")]
    pub fn enter(&self) -> Option<tracing::span::Entered<'_>> {
        self.span.as_ref().map(tracing::Span::enter)
    }

    /// Оборачивает future в `.instrument(...)` при включённой фиче; иначе возвращает как есть.
    #[cfg(feature = "otel")]
    pub fn instrument<F: std::future::Future>(
        &self,
        future: F,
    ) -> tracing::instrument::Instrumented<F> {
        let span = self.span.clone().unwrap_or_else(tracing::Span::none);
        future.instrument(span)
    }

    /// Возвращает future без изменений при выключенной фиче `otel`.
    #[cfg(not(feature = "otel"))]
    #[inline]
    pub fn instrument<F: std::future::Future>(&self, future: F) -> F {
        future
    }

    /// Доступ к исходному `tracing::Span` для композиции существующих слоёв.
    #[cfg(feature = "otel")]
    pub fn as_tracing_span(&self) -> Option<&tracing::Span> {
        self.span.as_ref()
    }
}

/// Конвертирует нейтральный контекст в OTel `SpanContext` (remote = `true`).
#[cfg(feature = "otel")]
pub fn span_context_from_trace_context(context: &TraceContext) -> SpanContext {
    let trace_state = context
        .tracestate()
        .and_then(|state| state.parse::<TraceState>().ok())
        .unwrap_or_default();
    SpanContext::new(
        TraceId::from_bytes(context.trace_id()),
        SpanId::from_bytes(context.span_id()),
        TraceFlags::new(context.trace_flags() & 0x01),
        true,
        trace_state,
    )
}

/// Конвертирует нейтральный контекст в OTel `Context`.
#[cfg(feature = "otel")]
pub fn otel_context_from_trace_context(context: &TraceContext) -> Context {
    Context::current().with_remote_span_context(span_context_from_trace_context(context))
}

/// Восстанавливает нейтральный [`TraceContext`] из OTel `SpanContext`.
#[cfg(feature = "otel")]
pub fn trace_context_from_span_context(span_context: &SpanContext) -> Option<TraceContext> {
    if !span_context.is_valid() {
        return None;
    }
    let tracestate = span_context.trace_state().header();
    TraceContext::new(
        span_context.trace_id().to_bytes(),
        span_context.span_id().to_bytes(),
        span_context.trace_flags().to_u8() & 0x01,
        (!tracestate.is_empty()).then_some(tracestate),
    )
    .ok()
}

/// Извлекает нейтральный [`TraceContext`] из OTel `Context`.
#[cfg(feature = "otel")]
pub fn trace_context_from_otel_context(context: &Context) -> Option<TraceContext> {
    let span = context.span();
    trace_context_from_span_context(span.span_context())
}

#[cfg(feature = "otel")]
fn propagator() -> TraceContextPropagator {
    TraceContextPropagator::new()
}

#[cfg(feature = "otel")]
struct HeaderExtractor<'a>(&'a HeaderMap);

#[cfg(feature = "otel")]
impl Extractor for HeaderExtractor<'_> {
    fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).and_then(|value| value.to_str().ok())
    }

    fn keys(&self) -> Vec<&str> {
        self.0.keys().map(http::HeaderName::as_str).collect()
    }
}

/// Извлекает W3C-контекст из HTTP-заголовков; ошибки разбора дают `None` (новый root).
#[cfg(feature = "otel")]
pub fn extract_from_headers(headers: &HeaderMap) -> Option<TraceContext> {
    trace_context_from_otel_context(&propagator().extract(&HeaderExtractor(headers)))
}

#[cfg(feature = "otel")]
struct HeaderInjector<'a>(&'a mut HeaderMap);

#[cfg(feature = "otel")]
impl Injector for HeaderInjector<'_> {
    fn set(&mut self, key: &str, value: String) {
        if key.eq_ignore_ascii_case("tracestate") && value.is_empty() {
            self.0.remove("tracestate");
            return;
        }
        if let Ok(value) = HeaderValue::from_str(&value)
            && let Ok(name) = http::HeaderName::from_bytes(key.as_bytes())
        {
            self.0.insert(name, value);
        }
    }
}

/// Записывает W3C-контекст в HTTP-заголовки, заменяя прежние `traceparent`/`tracestate`.
#[cfg(feature = "otel")]
pub fn inject_into_headers(headers: &mut HeaderMap, context: &TraceContext) {
    propagator().inject_context(
        &otel_context_from_trace_context(context),
        &mut HeaderInjector(headers),
    );
}

#[cfg(feature = "otel")]
struct MetadataExtractor<'a>(&'a MetadataMap);

#[cfg(feature = "otel")]
impl Extractor for MetadataExtractor<'_> {
    fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).and_then(|value| value.to_str().ok())
    }

    fn keys(&self) -> Vec<&str> {
        self.0
            .keys()
            .map(|key| match key {
                KeyRef::Ascii(ascii) => ascii.as_str(),
                KeyRef::Binary(binary) => binary.as_str(),
            })
            .collect()
    }
}

/// Извлекает W3C-контекст из начальной gRPC metadata.
#[cfg(feature = "otel")]
pub fn extract_from_grpc_metadata(metadata: &MetadataMap) -> Option<TraceContext> {
    trace_context_from_otel_context(&propagator().extract(&MetadataExtractor(metadata)))
}

#[cfg(feature = "otel")]
struct MetadataInjector<'a>(&'a mut MetadataMap);

#[cfg(feature = "otel")]
impl Injector for MetadataInjector<'_> {
    fn set(&mut self, key: &str, value: String) {
        if key.eq_ignore_ascii_case("tracestate") && value.is_empty() {
            self.0.remove("tracestate");
            return;
        }
        if let Ok(value) = MetadataValue::try_from(value)
            && let Ok(name) = tonic::metadata::MetadataKey::from_bytes(key.as_bytes())
        {
            self.0.insert(name, value);
        }
    }
}

/// Записывает W3C-контекст в gRPC metadata (например, при открытии `RouseStream`).
#[cfg(feature = "otel")]
pub fn inject_into_grpc_metadata(metadata: &mut MetadataMap, context: &TraceContext) {
    propagator().inject_context(
        &otel_context_from_trace_context(context),
        &mut MetadataInjector(metadata),
    );
}

/// Записывает W3C-контекст в initial metadata исходящего `tonic::Request`.
#[cfg(feature = "otel")]
pub fn inject_into_grpc_request<T>(request: &mut Request<T>, context: &TraceContext) {
    inject_into_grpc_metadata(request.metadata_mut(), context);
}

#[cfg(feature = "otel")]
struct KafkaExtractor<'a>(&'a [(String, Bytes)]);

#[cfg(feature = "otel")]
impl Extractor for KafkaExtractor<'_> {
    fn get(&self, key: &str) -> Option<&str> {
        self.0
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case(key))
            .and_then(|(_, value)| std::str::from_utf8(value.as_ref()).ok())
    }

    fn keys(&self) -> Vec<&str> {
        self.0.iter().map(|(name, _)| name.as_str()).collect()
    }
}

/// Извлекает W3C-контекст из Kafka record headers (`Vec<(String, Bytes)>`).
#[cfg(feature = "otel")]
pub fn extract_from_kafka_headers(headers: &[(String, Bytes)]) -> Option<TraceContext> {
    trace_context_from_otel_context(&propagator().extract(&KafkaExtractor(headers)))
}

/// Добавляет или заменяет W3C-контекст в Kafka record headers.
#[cfg(feature = "otel")]
pub fn inject_into_kafka_headers(headers: &mut Vec<(String, Bytes)>, context: &TraceContext) {
    headers.retain(|(name, _)| {
        !name.eq_ignore_ascii_case("traceparent") && !name.eq_ignore_ascii_case("tracestate")
    });
    headers.push((
        "traceparent".to_owned(),
        Bytes::from(context.to_traceparent()),
    ));
    if let Some(tracestate) = context.tracestate() {
        headers.push((
            "tracestate".to_owned(),
            Bytes::copy_from_slice(tracestate.as_bytes()),
        ));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const VALID_TRACEPARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

    #[cfg(not(feature = "otel"))]
    #[test]
    fn feature_disabled_returns_explicit_error_and_noop_span() {
        let enabled = OtelConfig::default();
        assert!(matches!(
            OtelGuard::init(Some(&enabled), "rouse-test"),
            Err(OtelError::Config(OtelConfigError::FeatureDisabled))
        ));
        let disabled = OtelConfig {
            enabled: false,
            ..OtelConfig::default()
        };
        let guard = OtelGuard::init(Some(&disabled), "rouse-test").unwrap();
        assert!(!guard.is_enabled());

        let ctx = TraceContext::from_w3c(VALID_TRACEPARENT, None).unwrap();
        let span = crate::otel_span!(OtelSpanKind::Internal, "test.span", Some(&ctx));
        assert!(!span.is_active());
        assert_eq!(span.context(), None);
        span.set_str("key", "value");
        span.set_u64("count", 1);
        span.add_event("event");
        span.add_link(&ctx);
        let future = span.instrument(async { 42 });
        drop(future);
    }

    #[cfg(feature = "otel")]
    mod feature_on {
        use super::*;
        use opentelemetry_sdk::trace::InMemorySpanExporter;

        fn test_provider(ratio: f64) -> (SdkTracerProvider, InMemorySpanExporter) {
            let exporter = InMemorySpanExporter::default();
            let provider = SdkTracerProvider::builder()
                .with_simple_exporter(exporter.clone())
                .with_sampler(Sampler::ParentBased(Box::new(Sampler::TraceIdRatioBased(
                    ratio,
                ))))
                .build();
            (provider, exporter)
        }

        fn with_test_subscriber<F: FnOnce()>(
            ratio: f64,
            f: F,
        ) -> Vec<opentelemetry_sdk::trace::SpanData> {
            let (provider, exporter) = test_provider(ratio);
            let subscriber =
                Registry::default().with(OpenTelemetryLayer::new(provider.tracer("rouse")));
            tracing::subscriber::with_default(subscriber, f);
            let spans = exporter.get_finished_spans().unwrap();
            provider.shutdown().unwrap();
            spans
        }

        #[test]
        fn ratio_zero_drops_root_and_ratio_one_samples_root() {
            let dropped = with_test_subscriber(0.0, || {
                let span = crate::otel_span!(OtelSpanKind::Internal, "root.zero", None);
                let _guard = span.enter();
                span.set_str("rouse.batch_id", "batch-1");
            });
            assert!(dropped.is_empty());

            let sampled = with_test_subscriber(1.0, || {
                let span = crate::otel_span!(OtelSpanKind::Internal, "root.one", None);
                let _guard = span.enter();
                span.set_str("rouse.batch_id", "batch-1");
                span.set_u64("rouse.payload_bytes", 128);
            });
            assert_eq!(sampled.len(), 1);
            assert!(sampled[0].span_context.is_sampled());
            assert_eq!(sampled[0].instrumentation_scope.name(), "rouse");
        }

        #[test]
        fn parent_based_respects_remote_sampled_and_unsampled() {
            let unsampled_hex = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00";
            let unsampled_parent =
                TraceContext::from_w3c(unsampled_hex, Some("vendor=opaque")).unwrap();
            let spans = with_test_subscriber(1.0, || {
                let span =
                    crate::otel_span!(OtelSpanKind::Server, "ingress", Some(&unsampled_parent));
                let _guard = span.enter();
                let ctx = span.context().unwrap();
                assert_eq!(ctx.trace_id(), unsampled_parent.trace_id());
                assert!(!ctx.is_sampled());
            });
            // Unsampled-спаны сохраняют remote parent, но не экспортируются SDK.
            assert!(spans.is_empty());

            let sampled_parent = TraceContext::from_w3c(VALID_TRACEPARENT, None).unwrap();
            let spans = with_test_subscriber(0.0, || {
                let span =
                    crate::otel_span!(OtelSpanKind::Server, "ingress", Some(&sampled_parent));
                let _guard = span.enter();
            });
            assert_eq!(spans.len(), 1);
            assert!(spans[0].span_context.is_sampled());
            assert_eq!(
                spans[0].span_context.trace_id(),
                TraceId::from_bytes(sampled_parent.trace_id())
            );
        }

        #[tokio::test]
        async fn instrument_clears_ambient_parent_while_future_is_stalled() {
            let (provider, exporter) = test_provider(1.0);
            let subscriber =
                Registry::default().with(OpenTelemetryLayer::new(provider.tracer("rouse")));
            // Однопоточный runtime делает проверку детерминированной: если бы future
            // удерживала `Entered` через `.await`, параллельная задача на этом же потоке
            // унаследовала бы родителя ожидающего запроса.
            let _default_guard = tracing::subscriber::set_default(subscriber);

            let (polled_tx, polled_rx) = tokio::sync::oneshot::channel();
            let (resume_tx, resume_rx) = tokio::sync::oneshot::channel();
            let request_span = crate::otel_span!(OtelSpanKind::Server, "test.stalled", None);
            let request_span_id = request_span.context().unwrap().span_id();

            let waiter = tokio::spawn(OtelSpan::instrument(&request_span, async move {
                polled_tx.send(()).unwrap();
                resume_rx.await.unwrap();
                opentelemetry::Context::current()
                    .span()
                    .span_context()
                    .span_id()
                    .to_bytes()
            }));
            polled_rx.await.unwrap();

            // Пока `waiter` приостановлен на `.await`, ambient-контекст потока пуст,
            // а независимый root-span не получает `test.stalled` в качестве родителя.
            let ambient = opentelemetry::Context::current()
                .span()
                .span_context()
                .span_id();
            assert_eq!(ambient, SpanId::INVALID);
            let child = crate::otel_span!(OtelSpanKind::Internal, "test.independent", None);
            assert_ne!(child.context().unwrap().span_id(), request_span_id);
            drop(child);

            resume_tx.send(()).unwrap();
            let resumed_span_id = waiter.await.unwrap();
            assert_eq!(resumed_span_id, request_span_id);
            drop(request_span);
            provider.force_flush().unwrap();

            let spans = exporter.get_finished_spans().unwrap();
            let independent = spans
                .iter()
                .find(|s| s.name == "test.independent")
                .expect("test.independent экспортирован");
            assert_eq!(independent.parent_span_id, SpanId::INVALID);
            let stalled = spans
                .iter()
                .find(|s| s.name == "test.stalled")
                .expect("test.stalled экспортирован");
            assert_eq!(stalled.span_context.span_id().to_bytes(), request_span_id);
        }

        #[test]
        fn span_links_and_error_status_are_exported() {
            let link_ctx = TraceContext::from_w3c(VALID_TRACEPARENT, None).unwrap();
            let spans = with_test_subscriber(1.0, || {
                let span = crate::otel_span!(OtelSpanKind::Internal, "wal_group_sync", None);
                let _guard = span.enter();
                span.add_link(&link_ctx);
                span.add_event("segment_fdatasync");
                span.set_error("io_error");
            });
            assert_eq!(spans.len(), 1);
            assert_eq!(spans[0].links.len(), 1);
            assert_eq!(spans[0].events.len(), 1);
            assert!(matches!(spans[0].status, Status::Error { .. }));
        }

        #[tokio::test]
        async fn unavailable_collector_does_not_block_init_or_shutdown() {
            // Порт 9 (discard) на loopback никем не слушается в тестовом окружении.
            let cfg = OtelConfig {
                endpoint: "http://127.0.0.1:9".to_owned(),
                sample_ratio: 1.0,
                export_timeout_ms: 150,
                shutdown_timeout_ms: 300,
                scheduled_delay_ms: 50,
                ..OtelConfig::default()
            };
            let guard = OtelGuard::init(Some(&cfg), "rouse-test").unwrap();
            assert!(guard.is_enabled());
            let subscriber =
                Registry::default().with(OpenTelemetryLayer::new(guard.tracer().unwrap()));
            tracing::subscriber::with_default(subscriber, || {
                let span = crate::otel_span!(OtelSpanKind::Internal, "test.unavailable", None);
                let _guard = span.enter();
            });
            // Экспорт в фоне не влияет на data plane, shutdown ограничен по времени.
            let _ = guard.shutdown().await;
        }

        #[test]
        fn header_metadata_and_kafka_propagation_roundtrip() {
            let mut state =
                TraceContext::from_w3c(VALID_TRACEPARENT, Some("congo=t61rcWkgMzE")).unwrap();

            let mut headers = HeaderMap::new();
            inject_into_headers(&mut headers, &state);
            assert_eq!(extract_from_headers(&headers), Some(state.clone()));

            headers.insert("traceparent", HeaderValue::from_static("malformed"));
            assert_eq!(extract_from_headers(&headers), None);

            let mut metadata = MetadataMap::new();
            inject_into_grpc_metadata(&mut metadata, &state);
            assert_eq!(extract_from_grpc_metadata(&metadata), Some(state.clone()));

            let mut request = Request::new(());
            inject_into_grpc_request(&mut request, &state);
            assert_eq!(
                extract_from_grpc_metadata(request.metadata()),
                Some(state.clone())
            );

            let mut kafka_headers = vec![("traceparent".into(), Bytes::from_static(b"old"))];
            inject_into_kafka_headers(&mut kafka_headers, &state);
            assert_eq!(
                extract_from_kafka_headers(&kafka_headers),
                Some(state.clone())
            );
            state = TraceContext::from_w3c(VALID_TRACEPARENT, None).unwrap();
            inject_into_kafka_headers(&mut kafka_headers, &state);
            assert_eq!(extract_from_kafka_headers(&kafka_headers), Some(state));
        }

        #[test]
        fn tracestate_is_not_leaked_as_attribute() {
            let parent =
                TraceContext::from_w3c(VALID_TRACEPARENT, Some("congo=secret-value")).unwrap();
            let spans = with_test_subscriber(1.0, || {
                let span = crate::otel_span!(OtelSpanKind::Internal, "child", Some(&parent));
                let _guard = span.enter();
            });
            assert_eq!(spans.len(), 1);
            assert!(
                spans[0]
                    .attributes
                    .iter()
                    .all(|kv| kv.key.as_str() != "tracestate" && kv.key.as_str() != "traceparent")
            );
        }

        #[test]
        fn empty_tracestate_removes_stale_header_on_inject() {
            let ctx = TraceContext::from_w3c(VALID_TRACEPARENT, None).unwrap();
            let mut headers = HeaderMap::new();
            headers.insert("tracestate", HeaderValue::from_static("stale=1"));
            inject_into_headers(&mut headers, &ctx);
            assert!(!headers.contains_key("tracestate"));
            assert_eq!(extract_from_headers(&headers), Some(ctx));

            let mut metadata = MetadataMap::new();
            metadata.insert("tracestate", MetadataValue::from_static("stale=1"));
            inject_into_grpc_metadata(
                &mut metadata,
                &TraceContext::from_w3c(VALID_TRACEPARENT, None).unwrap(),
            );
            assert!(!metadata.contains_key("tracestate"));
        }
    }
}
