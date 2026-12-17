//! OpenTelemetry-трассировка Kafka pull-конвейера (WP4): `rouse.kafka.process`,
//! `rouse.kafka.decode` и `rouse.kafka.commit`.
//!
//! При выключенной Cargo-фиче `otel` функции возвращают no-op спаны и пустые
//! коллекции без аллокаций. В атрибуты никогда не попадают ключи сообщений,
//! payload, произвольные Kafka-заголовки и W3C-поля `traceparent`/`tracestate`.

use rouse_core::TraceContext;
use rouse_telemetry::{OtelSpan, OtelSpanKind, otel_span};

use crate::kafka::KafkaRecord;

/// Максимальное число links на один спан (совпадает с `max_links_per_span` OTel SDK).
#[cfg(feature = "otel")]
pub(crate) const MAX_TRACE_LINKS: usize = 128;

/// Контексты обработанных batch/record-спанов порции для связывания `rouse.kafka.commit`.
#[derive(Debug, Default)]
pub(crate) struct KafkaCommitLinks {
    #[cfg(feature = "otel")]
    contexts: Vec<TraceContext>,
    #[cfg(feature = "otel")]
    dropped: u64,
}

impl KafkaCommitLinks {
    /// Регистрирует контекст спана с дедупликацией и ограничением [`MAX_TRACE_LINKS`].
    pub(crate) fn push(&mut self, context: Option<&TraceContext>) {
        #[cfg(feature = "otel")]
        if let Some(context) = context {
            if self.contexts.iter().any(|seen| seen == context) {
                return;
            }
            if self.contexts.len() < MAX_TRACE_LINKS {
                self.contexts.push(context.clone());
            } else {
                self.dropped = self.dropped.saturating_add(1);
            }
        }
        #[cfg(not(feature = "otel"))]
        let _ = context;
    }
}

/// Извлекает W3C-контекст одной записи из её Kafka-заголовков.
pub(crate) fn extract_record_context(record: &KafkaRecord) -> Option<TraceContext> {
    #[cfg(feature = "otel")]
    {
        rouse_telemetry::otel::extract_from_kafka_headers(&record.headers)
    }
    #[cfg(not(feature = "otel"))]
    {
        let _ = record;
        None
    }
}

/// Извлекает W3C-контексты записей порции (без фичи `otel` возвращает пустой вектор).
pub(crate) fn extract_record_contexts(records: &[KafkaRecord]) -> Vec<Option<TraceContext>> {
    #[cfg(feature = "otel")]
    {
        records.iter().map(extract_record_context).collect()
    }
    #[cfg(not(feature = "otel"))]
    {
        let _ = records;
        Vec::new()
    }
}

/// Создаёт `rouse.kafka.process` (Consumer) для непустой порции записей.
///
/// Ровно один уникальный родительский контекст становится parent спана; при нескольких
/// разных контекстах создаётся новый root со ссылками на каждый (не более
/// [`MAX_TRACE_LINKS`], избыток учитывается в `rouse.trace_links_dropped`). Порция без
/// валидных `traceparent` получает новый root без ссылок.
pub(crate) fn start_process_span(
    records: &[KafkaRecord],
    record_contexts: &[Option<TraceContext>],
) -> OtelSpan {
    #[cfg(feature = "otel")]
    let mut unique_parents: Vec<&TraceContext> = Vec::new();
    #[cfg(feature = "otel")]
    for context in record_contexts.iter().flatten() {
        if !unique_parents.contains(&context) {
            unique_parents.push(context);
        }
    }
    #[cfg(not(feature = "otel"))]
    let _ = record_contexts;

    let parent: Option<&TraceContext> = {
        #[cfg(feature = "otel")]
        {
            (unique_parents.len() == 1).then(|| unique_parents[0])
        }
        #[cfg(not(feature = "otel"))]
        {
            None
        }
    };
    let span = otel_span!(OtelSpanKind::Consumer, "rouse.kafka.process", parent);
    if span.is_active() {
        span.set_str("messaging.system.name", "kafka");
        span.set_str("messaging.operation.name", "process");
        span.set_str("messaging.operation.type", "process");
        span.set_u64("messaging.batch.message_count", records.len() as u64);
        #[cfg(feature = "otel")]
        {
            set_shared_partition_attrs(&span, records);
            if unique_parents.len() > 1 {
                let mut dropped = 0u64;
                for (idx, context) in unique_parents.iter().enumerate() {
                    if idx < MAX_TRACE_LINKS {
                        span.add_link(context);
                    } else {
                        dropped = dropped.saturating_add(1);
                    }
                }
                if dropped > 0 {
                    span.set_u64("rouse.trace_links_dropped", dropped);
                }
            }
        }
    }
    span
}

/// Создаёт `rouse.kafka.decode` (Internal) для записи: родитель — контекст записи
/// или `rouse.kafka.process`, если у записи нет валидного W3C-контекста.
pub(crate) fn start_decode_span(
    record: &KafkaRecord,
    record_context: Option<&TraceContext>,
    process_span: &OtelSpan,
    commit_links: &mut KafkaCommitLinks,
) -> OtelSpan {
    #[cfg(feature = "otel")]
    let process_context = process_span.context();
    #[cfg(not(feature = "otel"))]
    let _ = process_span;
    let parent: Option<&TraceContext> = record_context.or({
        #[cfg(feature = "otel")]
        {
            process_context.as_ref()
        }
        #[cfg(not(feature = "otel"))]
        {
            None
        }
    });
    let span = otel_span!(OtelSpanKind::Internal, "rouse.kafka.decode", parent);
    if span.is_active() {
        span.set_str("messaging.system.name", "kafka");
        span.set_str("messaging.destination.name", &record.partition.topic);
        span.set_i64(
            "messaging.kafka.partition",
            i64::from(record.partition.partition),
        );
        span.set_i64("messaging.kafka.offset", record.offset.0);
        commit_links.push(span.context().as_ref());
    }
    span
}

/// Создаёт `rouse.kafka.commit` (Client, операция `settle`) после успешного commit offsets.
///
/// Спан связывается ссылками с обработанными batch/record-спанами и не влияет на результат
/// или повторы commit: вызывается строго после успешного ответа источника.
pub(crate) fn finish_commit_span(records: &[KafkaRecord], commit_links: &KafkaCommitLinks) {
    let span: OtelSpan = otel_span!(
        OtelSpanKind::Client,
        "rouse.kafka.commit",
        None::<&TraceContext>
    );
    if span.is_active() {
        span.set_str("messaging.system.name", "kafka");
        span.set_str("messaging.operation.name", "settle");
        span.set_str("messaging.operation.type", "settle");
        span.set_u64("messaging.batch.message_count", records.len() as u64);
        #[cfg(feature = "otel")]
        {
            set_shared_partition_attrs(&span, records);
            for context in &commit_links.contexts {
                span.add_link(context);
            }
            if commit_links.dropped > 0 {
                span.set_u64("rouse.trace_links_dropped", commit_links.dropped);
            }
        }
        #[cfg(not(feature = "otel"))]
        let _ = commit_links;
    }
}

/// Записывает `messaging.destination.name` и `messaging.kafka.partition`, только если
/// топик и партиция едины для всей порции.
#[cfg(feature = "otel")]
fn set_shared_partition_attrs(span: &OtelSpan, records: &[KafkaRecord]) {
    let Some(first) = records.first() else {
        return;
    };
    if records
        .iter()
        .all(|record| record.partition.topic == first.partition.topic)
    {
        span.set_str("messaging.destination.name", &first.partition.topic);
    }
    if records
        .iter()
        .all(|record| record.partition == first.partition)
    {
        span.set_i64(
            "messaging.kafka.partition",
            i64::from(first.partition.partition),
        );
    }
}
