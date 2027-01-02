//! Внутрикадровый разрез тела одного исходного кадра по строкам при `Code 252`
//! (`Too many partitions for single INSERT block`), когда даже один кадр превышает
//! серверный лимит партиций на один INSERT-блок.
//!
//! Семантика надёжности (at-least-once, без потерь и без преждевременного DLQ):
//! - разрез идёт **по телу одного исходного кадра `entry`** (его подготовленный `prepared.body`,
//!   а не общий склеенный `payload` группы) и только для форматов с реальными границами строк
//!   (`FORMAT Values` кортежи, `JSONEachRow` строки, декодированный `Arrow RecordBatch`,
//!   многоблочный `Native` по границам блоков). Нерезаемые/однострочные тела возвращают `None`,
//!   и вызывающий применяет прежний путь для нерезаемого лимита партиций блока (`complete_dlq`);
//! - цель размера — `<= N` строк на кусок, где `N` парсится из текста ошибки CH (`max(1, N)`,
//!   при отсутствии числа или `0` — запасной `100`): интервалы строк `[start, end)` длиннее `N`
//!   делятся пополам без HTTP-отправки заведомо непроходного куска, интервалы `<= N` доставляются
//!   штатно (обычные транспортные ретраи внутри куска через `retry_or_stop`);
//! - обход интервалов — **итеративный LIFO-стек** без вложенных `tokio::spawn`: стек `O(log rows)`,
//!   глубина деления `ceil(log2(rows))`, общий бюджет шагов конечен
//!   (`4 * (rows / N + 1) + 64`); интервал длины 1 строки **никогда** не делится, и кусок `<= N`
//!   строк при повторном Code 252 делиться дальше не может (ограниченный ретрай, затем `Pending`);
//! - исходный кадр в WAL/Outbox подтверждается (`mark_delivered`) **только один раз и только после
//!   полного покрытия** всех его строковых кусков; успешно доставленные в этом прогоне куски повторно
//!   не отправляются (стек удаляет их, ретраятся только недоставленные попытки текущего куска);
//! - если задача прервана/бюджет или ретраи исчерпаны до полного покрытия — исходный кадр остаётся
//!   неподтверждённым в Outbox (`Pending`) и будет перечитан/повторён обычным механизмом WAL reread:
//!   при падении процесса посередине возможны только at-least-once дубли уже вставленного окна,
//!   но **никогда не потеря** ещё не вставленных строк;
//! - каждый срез `[start, end)` получает детерминированный дочерний `batch_id` от
//!   `(batch_id исходного кадра, start, end)` → свой уникальный `insert_deduplication_token`
//!   (срезы не дедуплицируют друг друга в CH), а повтор того же среза сохраняет тот же токен
//!   и получает новый `query_id` на попытку через `EgressBatch::new`.

use super::*;
use crate::egress::{is_non_partition_code_252, is_partition_block_252_message};
use arrow_array::RecordBatch;
use rouse_codec::native_scan::{
    NativeColumnInput, NativeDataRef, NativeScanResult, build_native_block,
};

/// Домен детерминированного `batch_id` среза строк одного исходного кадра (не пересекается с coalesce/split).
const ROW_SLICE_TOKEN_DOMAIN: &[u8] = b"rouse-code252-row-slice-v1\0";

/// Запасной лимит партиций ClickHouse по умолчанию, если число в тексте ошибки не распарсилось.
const DEFAULT_MAX_PARTITIONS: u64 = 100;

/// Максимальное число попыток одного куска `<= N` строк при повторном Code 252 (защита от аномалии).
const MAX_LEAF_252_ATTEMPTS: u32 = 3;

/// Извлекает лимит `N` партиций из текста ошибки CH вида
/// `Too many partitions for single INSERT block (more than 100). The limit is controlled by ...`.
///
/// Поддерживает также форму `more than (100)`; возвращает `None`, если сообщение относится
/// к `Too many parts` (в т.ч. с подстрокой `more than` внутри), числа после `more than` нет
/// или оно не помещается в `u64`. Значение `0` возвращается как `Some(0)` (нормализуется вызывающим).
pub(super) fn parse_max_partitions_from_err(message: &str) -> Option<u64> {
    if message.contains("Too many parts") {
        return None;
    }
    const KEY: &str = "more than";
    let mut search_from = 0usize;
    while let Some(pos) = message[search_from..].find(KEY) {
        let abs = search_from + pos + KEY.len();
        let rest = &message.as_bytes()[abs..];
        let mut off = 0usize;
        while rest.get(off).is_some_and(u8::is_ascii_whitespace) {
            off += 1;
        }
        if rest.get(off) == Some(&b'(') {
            off += 1;
            while rest.get(off).is_some_and(u8::is_ascii_whitespace) {
                off += 1;
            }
        }
        let digits = &rest[off..];
        let len = digits.iter().take_while(|b| b.is_ascii_digit()).count();
        if len > 0
            && let Ok(text) = std::str::from_utf8(&digits[..len])
            && let Ok(n) = text.parse::<u64>()
        {
            return Some(n);
        }
        search_from = abs;
    }
    None
}

/// Эффективное целевое число строк на кусок: `max(1, N)` либо запасные `100` (`None` или `0`).
pub(super) fn partition_row_target(message: &str) -> usize {
    let n = match parse_max_partitions_from_err(message) {
        Some(0) | None => DEFAULT_MAX_PARTITIONS,
        Some(n) => n,
    };
    usize::try_from(n).unwrap_or(usize::MAX).max(1)
}

fn row_slice_batch_id(source_id: BatchId, start: usize, end: usize) -> BatchId {
    let mut material = Vec::with_capacity(ROW_SLICE_TOKEN_DOMAIN.len() + 16 + 16);
    material.extend_from_slice(ROW_SLICE_TOKEN_DOMAIN);
    material.extend_from_slice(source_id.as_bytes());
    material.extend_from_slice(&(start as u64).to_le_bytes());
    material.extend_from_slice(&(end as u64).to_le_bytes());
    BatchId::from_dedup_key(&material)
}

/// Байтовые диапазоны внешних кортежей `(...)` в теле `FORMAT Values` вне строковых литералов.
/// При незакрытых скобках/кавычках возвращает пустой вектор (тело признаётся нерезаемым).
fn values_row_spans(body: &[u8]) -> Vec<(usize, usize)> {
    let mut spans = Vec::new();
    let mut depth = 0usize;
    let mut tuple_start = 0usize;
    let mut quote: Option<u8> = None;
    let mut escaped = false;
    let mut i = 0usize;
    while i < body.len() {
        let b = body[i];
        if let Some(q) = quote {
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == q {
                if body.get(i + 1) == Some(&q) {
                    // Удвоенная кавычка внутри литерала (`''` или `""`).
                    i += 2;
                    continue;
                }
                quote = None;
            }
            i += 1;
            continue;
        }
        match b {
            b'\'' | b'"' => quote = Some(b),
            b'(' => {
                if depth == 0 {
                    tuple_start = i;
                }
                depth += 1;
            }
            b')' => {
                if depth == 0 {
                    return Vec::new();
                }
                depth -= 1;
                if depth == 0 {
                    spans.push((tuple_start, i + 1));
                }
            }
            _ => {}
        }
        i += 1;
    }
    if quote.is_some() || depth != 0 || escaped {
        return Vec::new();
    }
    spans
}

/// Диапазоны непустых NDJSON-строк `JSONEachRow` (сырой `\n` внутри валидной JSON-строки запрещён).
fn ndjson_row_spans(body: &[u8]) -> Vec<(usize, usize)> {
    let mut spans = Vec::new();
    let mut pos = 0usize;
    for line in body.split(|b| *b == b'\n') {
        let mut s = 0usize;
        let mut e = line.len();
        while s < e && line[s].is_ascii_whitespace() {
            s += 1;
        }
        while e > s && line[e - 1].is_ascii_whitespace() {
            e -= 1;
        }
        if s < e {
            spans.push((pos + s, pos + e));
        }
        pos += line.len() + 1;
    }
    spans
}

enum RowSliceSource {
    Spans {
        body: Bytes,
        spans: Vec<(usize, usize)>,
    },
    Arrow {
        batch: RecordBatch,
        target_format: PayloadFormat,
    },
    NativeBlocks {
        body: Bytes,
        headers: Vec<Bytes>,
        scan: NativeScanResult,
        block_starts: Vec<usize>,
    },
}

impl RowSliceSource {
    fn build(
        entry: &OutboxEntry,
        root_body: &Bytes,
        base_metadata: &BatchMetadata,
        insert_format: Option<InsertFormat>,
    ) -> Option<Self> {
        if insert_format == Some(InsertFormat::Values) || entry.body_kind.is_values_tuples() {
            let spans = values_row_spans(root_body);
            if spans.len() < 2 {
                return None;
            }
            return Some(Self::Spans {
                body: root_body.clone(),
                spans,
            });
        }
        if insert_format == Some(InsertFormat::JsonEachRow)
            || base_metadata.format == PayloadFormat::JsonEachRow
        {
            let spans = ndjson_row_spans(root_body);
            if spans.len() < 2 {
                return None;
            }
            return Some(Self::Spans {
                body: root_body.clone(),
                spans,
            });
        }
        if entry.metadata.format == PayloadFormat::ArrowIpc && insert_format.is_none() {
            let batch = decode_arrow_ipc(&entry.payload).ok()?;
            if batch.num_rows() < 2 {
                return None;
            }
            return Some(Self::Arrow {
                batch,
                target_format: base_metadata.format,
            });
        }
        if base_metadata.format == PayloadFormat::Native
            && entry.metadata.format == PayloadFormat::Native
            && insert_format.is_none()
        {
            let scan = scan_native(root_body).ok()?;
            if scan.blocks.len() < 2 || scan.blocks.iter().any(|b| b.num_rows == 0) {
                return None;
            }
            let mut block_starts = Vec::with_capacity(scan.blocks.len() + 1);
            block_starts.push(0usize);
            for blk in &scan.blocks {
                let next = block_starts.last().copied().unwrap_or(0)
                    + usize::try_from(blk.num_rows).ok()?;
                block_starts.push(next);
            }
            if *block_starts.last()? < 2 {
                return None;
            }
            let headers: Vec<Bytes> = scan.blocks[0]
                .columns
                .iter()
                .map(|c| root_body.slice(c.header.clone()))
                .collect();
            return Some(Self::NativeBlocks {
                body: root_body.clone(),
                headers,
                scan,
                block_starts,
            });
        }
        None
    }

    fn total_rows(&self) -> usize {
        match self {
            Self::Spans { spans, .. } => spans.len(),
            Self::Arrow { batch, .. } => batch.num_rows(),
            Self::NativeBlocks { block_starts, .. } => block_starts.last().copied().unwrap_or(0),
        }
    }

    /// Точка деления интервала `[start, end)` строго внутри него (или `None`, если деление
    /// в геометрии данного формата невозможно, например внутри одного неразделимого Native-блока).
    fn split_point(&self, start: usize, end: usize) -> Option<usize> {
        if end.saturating_sub(start) < 2 {
            return None;
        }
        let mid = start + (end - start) / 2;
        match self {
            Self::Spans { .. } | Self::Arrow { .. } => Some(mid),
            Self::NativeBlocks { block_starts, .. } => {
                let lo = block_starts.partition_point(|&b| b <= start);
                let hi = block_starts.partition_point(|&b| b < end);
                if lo >= hi {
                    return None;
                }
                let best = block_starts[lo..hi]
                    .iter()
                    .min_by_key(|&&b| b.abs_diff(mid))
                    .copied()?;
                if best > start && best < end {
                    Some(best)
                } else {
                    None
                }
            }
        }
    }

    fn slice_body(&self, start: usize, end: usize) -> Option<(Bytes, u64)> {
        if start >= end {
            return None;
        }
        match self {
            Self::Spans { body, spans } => {
                let &(s, _) = spans.get(start)?;
                let &(_, e) = spans.get(end - 1)?;
                if s >= e || e > body.len() {
                    return None;
                }
                Some((body.slice(s..e), (end - start) as u64))
            }
            Self::Arrow {
                batch,
                target_format,
            } => {
                if end > batch.num_rows() {
                    return None;
                }
                let sliced = batch.slice(start, end - start);
                let encoded =
                    encode_clickhouse_batch(&sliced, *target_format, Compression::None).ok()?;
                Some((encoded.body, encoded.rows))
            }
            Self::NativeBlocks {
                body,
                headers,
                scan,
                block_starts,
            } => {
                let b0 = block_starts.binary_search(&start).ok()?;
                let b1 = block_starts.binary_search(&end).ok()?;
                if b0 >= b1 {
                    return None;
                }
                let mut inputs = Vec::with_capacity(headers.len());
                for (c, header) in headers.iter().enumerate() {
                    let mut segments = Vec::with_capacity(b1 - b0);
                    for blk in &scan.blocks[b0..b1] {
                        let col = blk.columns.get(c)?;
                        segments.push(NativeDataRef {
                            buf: body.as_ref(),
                            span: &col.span,
                        });
                    }
                    inputs.push(NativeColumnInput {
                        header: header.as_ref(),
                        segments,
                    });
                }
                let num_rows = (end - start) as u64;
                build_native_block(num_rows, &inputs)
                    .ok()
                    .map(|built| (built, num_rows))
            }
        }
    }
}

pub(super) struct RowSplitContext<'a> {
    pub entry: &'a OutboxEntry,
    pub root_body: &'a Bytes,
    pub base_metadata: &'a BatchMetadata,
    pub columns: &'a Option<Arc<[String]>>,
    pub insert_format: Option<InsertFormat>,
    pub router: Option<&'a Arc<crate::router::Router>>,
    pub route: Option<&'a crate::router::RouteHandle>,
    pub delivery: &'a OtelSpan,
    pub err_text: &'a str,
}

enum SliceStep {
    Delivered,
    Cancelled,
    RetryExhausted {
        retry_after: Option<Duration>,
    },
    DropMissing(ValueDropReason, Option<u32>),
    ParseFail(Option<u32>),
    Permanent {
        http_status: Option<u16>,
        code: Option<u32>,
        message: String,
    },
    Config(String),
}

#[allow(clippy::too_many_arguments)]
async fn send_row_slice<E: Egress + ?Sized>(
    egress: &E,
    ctx: &RowSplitContext<'_>,
    batch_id: BatchId,
    body: Bytes,
    row_count: u64,
    config: &DeliveryConfig,
    cancel: &CancellationToken,
    observers: DeliveryObservers<'_>,
) -> SliceStep {
    let telemetry = observers.telemetry;
    let delivery_ctx = ctx.delivery.context();
    #[cfg(not(feature = "otel"))]
    let _ = &delivery_ctx;
    let mut attempt = 0u32;
    loop {
        if cancel.is_cancelled() {
            return SliceStep::Cancelled;
        }
        let mut metadata = ctx.base_metadata.clone();
        metadata.batch_id = batch_id;
        metadata.row_count = row_count;
        metadata.uncompressed_bytes = body.len() as u64;

        let mut batch = EgressBatch::new(metadata, body.clone(), attempt, EgressTarget::DirectHttp)
            .with_pinned_insert_block();
        if let Some(cols) = &ctx.columns {
            batch = batch.with_columns(cols.clone());
        }
        if let Some(format) = ctx.insert_format {
            batch = batch.with_insert_format(format);
        }
        batch = batch.with_values_interpret_expressions(
            ctx.entry.body_kind == BodyKind::ValuesTuplesInterpret,
        );
        #[cfg(feature = "otel")]
        let batch = batch.with_trace(delivery_ctx.clone(), ctx.route.map(|r| r.pool_id.clone()));

        let attempt_started = std::time::Instant::now();
        let send_result = match (ctx.router, ctx.route) {
            (Some(router), Some(route)) => router.send(route, batch).await,
            _ => egress.send(batch).await,
        };
        if let Some(t) = telemetry {
            t.observe_delivery_attempt(attempt_started.elapsed());
        }

        // Эффективные флаги читаются из живого RouteSnapshot на каждой попытке каждого среза,
        // чтобы маршрутный override drop_missing_* и его hot-reload действовали и внутри 252-разреза.
        let (drop_missing_table, drop_missing_column) = super::effective_drop_flags(
            ctx.router,
            ctx.route
                .map_or(ctx.base_metadata.stream.as_str(), |r| r.stream.as_str()),
            ctx.base_metadata.target,
            config.drop_missing_table,
            config.drop_missing_column,
        );
        let retry_kind: Option<(Option<Duration>, ChErrorClass, &'static str, bool)> =
            match send_result {
                Ok(ack) => match ack.status {
                    AckStatus::Delivered => return SliceStep::Delivered,
                    AckStatus::Cancelled => return SliceStep::Cancelled,
                    AckStatus::Permanent | AckStatus::Retryable => {
                        if let Some(reason) = missing_drop_reason(
                            ack.clickhouse_code,
                            drop_missing_table,
                            drop_missing_column,
                        ) {
                            return SliceStep::DropMissing(reason, ack.clickhouse_code);
                        }
                        if is_value_parse_failure(ack.clickhouse_code, &ack.message) {
                            return SliceStep::ParseFail(ack.clickhouse_code);
                        }
                        if ack.clickhouse_code == Some(252)
                            && is_partition_block_252_message(&ack.message)
                        {
                            Some((
                                None,
                                ChErrorClass::Backpressure,
                                "too_many_partitions_block",
                                true,
                            ))
                        } else if is_non_partition_code_252(ack.clickhouse_code, &ack.message) {
                            Some((
                                None,
                                ChErrorClass::Backpressure,
                                "too_many_parts_backpressure",
                                false,
                            ))
                        } else if ack.status == AckStatus::Retryable
                            || is_deferred_retry_ch_error(ack.clickhouse_code, &ack.message)
                        {
                            Some((None, ChErrorClass::Transient, "retryable_ack", false))
                        } else {
                            return SliceStep::Permanent {
                                http_status: ack.http_status,
                                code: ack.clickhouse_code,
                                message: ack.message,
                            };
                        }
                    }
                },
                Err(EgressError::Cancelled) => return SliceStep::Cancelled,
                Err(EgressError::Config(msg)) => return SliceStep::Config(msg),
                Err(err) if err.is_too_many_partitions_block() => Some((
                    None,
                    ChErrorClass::Backpressure,
                    "too_many_partitions_block",
                    true,
                )),
                Err(EgressError::Backpressure { retry_after, .. }) => Some((
                    Some(retry_after),
                    ChErrorClass::Backpressure,
                    "backpressure",
                    false,
                )),
                Err(EgressError::Transient(_)) => {
                    Some((None, ChErrorClass::Transient, "transient", false))
                }
                Err(EgressError::Permanent {
                    http_status,
                    code,
                    message,
                }) => {
                    if let Some(reason) =
                        missing_drop_reason(code, drop_missing_table, drop_missing_column)
                    {
                        return SliceStep::DropMissing(reason, code);
                    }
                    if is_value_parse_failure(code, &message) {
                        return SliceStep::ParseFail(code);
                    }
                    if is_non_partition_code_252(code, &message) {
                        Some((
                            None,
                            ChErrorClass::Backpressure,
                            "too_many_parts_backpressure",
                            false,
                        ))
                    } else if is_deferred_retry_ch_error(code, &message) {
                        Some((None, ChErrorClass::Transient, "deferred_retry", false))
                    } else {
                        return SliceStep::Permanent {
                            http_status,
                            code,
                            message,
                        };
                    }
                }
            };

        let Some((retry_after, class, error_type, is_252)) = retry_kind else {
            return SliceStep::Cancelled;
        };
        if let Some(t) = telemetry {
            t.inc_delivery_ch_error(class);
        }
        if is_252 && attempt.saturating_add(1) >= MAX_LEAF_252_ATTEMPTS {
            // Кусок уже `<= N` строк (либо неразделимый блок): дальше не делим, отдаём Pending.
            return SliceStep::RetryExhausted { retry_after };
        }
        match retry_or_stop(
            attempt,
            config,
            cancel,
            observers,
            retry_after,
            ctx.delivery,
            error_type,
        )
        .await
        {
            RetryDecision::Continue => {}
            RetryDecision::Cancelled => return SliceStep::Cancelled,
            RetryDecision::Exhausted => {
                return SliceStep::RetryExhausted { retry_after };
            }
        }
        attempt = attempt.saturating_add(1);
    }
}

/// Пытается доставить одиночный кадр разрезом тела по строкам (см. rustdoc модуля).
///
/// Возвращает `None`, если тело/формат не поддерживает срез строк (включая `< 2` строк) и
/// исходный кадр в Outbox не изменялся — вызывающий обязан выполнить прежний путь (`complete_dlq`).
/// Возвращает `Some(EntryCompletion)` для любого обработанного исхода; при частичном покрытии
/// кадр НЕ подтверждается в Outbox и НЕ уходит в DLQ по Code 252, а возвращается `Pending`.
#[allow(clippy::too_many_arguments)]
pub(super) async fn run_row_split_252<O: Outbox + ?Sized, E: Egress + ?Sized>(
    outbox: &O,
    egress: &E,
    ctx: RowSplitContext<'_>,
    config: &DeliveryConfig,
    cancel: &CancellationToken,
    observers: DeliveryObservers<'_>,
) -> Option<EntryCompletion> {
    let source = RowSliceSource::build(
        ctx.entry,
        ctx.root_body,
        ctx.base_metadata,
        ctx.insert_format,
    )?;
    let total_rows = source.total_rows();
    let target_rows = partition_row_target(ctx.err_text);
    let batch_id = ctx.entry.metadata.batch_id;
    let mut budget = 4usize
        .saturating_mul(total_rows / target_rows + 1)
        .saturating_add(64);
    let mut stack: Vec<(usize, usize)> = Vec::with_capacity(64);
    stack.push((0, total_rows));
    let mut covered_rows = 0usize;
    let mut delivered_leaves = 0usize;

    while let Some((start, end)) = stack.pop() {
        if cancel.is_cancelled() {
            return Some(EntryCompletion::Cancelled);
        }
        if budget == 0 {
            tracing::warn!(
                batch_id = %batch_id,
                total_rows,
                covered_rows,
                target_rows,
                "Code 252 row split: исчерпан бюджет шагов, кадр остаётся Pending без DLQ"
            );
            return Some(EntryCompletion::Pending { retry_after: None });
        }
        budget -= 1;

        if end - start > target_rows
            && let Some(mid) = source.split_point(start, end)
        {
            // Сначала левая половина: кладём правую в стек первой (детерминированный LIFO-порядок).
            stack.push((mid, end));
            stack.push((start, mid));
            continue;
        }

        let Some((body, row_count)) = source.slice_body(start, end) else {
            tracing::warn!(
                batch_id = %batch_id,
                start,
                end,
                "Code 252 row split: не удалось собрать срез куска, кадр остаётся Pending"
            );
            return Some(EntryCompletion::Pending { retry_after: None });
        };
        let slice_id = row_slice_batch_id(batch_id, start, end);
        let step = send_row_slice(
            egress, &ctx, slice_id, body, row_count, config, cancel, observers,
        )
        .await;
        match step {
            SliceStep::Delivered => {
                covered_rows += end - start;
                delivered_leaves += 1;
            }
            SliceStep::Cancelled => return Some(EntryCompletion::Cancelled),
            SliceStep::RetryExhausted { retry_after } => {
                return Some(EntryCompletion::Pending { retry_after });
            }
            SliceStep::DropMissing(reason, code) => {
                ctx.delivery.set_error("missing_schema_drop_row_slice");
                if let Some(t) = observers.telemetry {
                    t.inc_delivery_ch_error(ChErrorClass::Permanent);
                }
                return Some(
                    drop_single_value_entry(
                        outbox, ctx.entry, code, reason, config, cancel, observers,
                    )
                    .await,
                );
            }
            SliceStep::ParseFail(code) => {
                ctx.delivery.set_error("value_parse_row_slice");
                if let Some(t) = observers.telemetry {
                    t.inc_delivery_ch_error(ChErrorClass::Permanent);
                }
                return Some(
                    drop_single_value_entry(
                        outbox,
                        ctx.entry,
                        code,
                        ValueDropReason::from_ch_code(code),
                        config,
                        cancel,
                        observers,
                    )
                    .await,
                );
            }
            SliceStep::Permanent {
                http_status,
                code,
                message,
            } => {
                ctx.delivery.set_error("permanent_row_slice");
                if let Some(t) = observers.telemetry {
                    t.inc_delivery_ch_error(ChErrorClass::Permanent);
                }
                return Some(
                    complete_dlq(
                        outbox,
                        batch_id,
                        DlqReason::clickhouse_permanent(http_status, code, message),
                        config,
                        cancel,
                        observers,
                    )
                    .await,
                );
            }
            SliceStep::Config(message) => {
                ctx.delivery.set_error("config");
                return Some(
                    complete_dlq(
                        outbox,
                        batch_id,
                        DlqReason {
                            category: "egress_config".to_owned(),
                            http_status: None,
                            clickhouse_code: None,
                            message,
                        },
                        config,
                        cancel,
                        observers,
                    )
                    .await,
                );
            }
        }
    }

    if covered_rows != total_rows {
        return Some(EntryCompletion::Pending { retry_after: None });
    }
    // Полное покрытие достигнуто: подтверждаем ТОЛЬКО исходный кадр ровно один раз.
    // Сбой WAL-записи повторяет только `mark_delivered`, никогда INSERT подкусков.
    let completion = loop {
        match complete_delivered(outbox, batch_id, config, cancel, observers).await {
            EntryCompletion::OutboxRetry => continue,
            other => break other,
        }
    };
    tracing::info!(
        batch_id = %batch_id,
        total_rows,
        target_rows,
        slices_delivered = delivered_leaves,
        "Code 252 single frame row split delivered all rows"
    );
    Some(completion)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_max_partitions_extracts_limit_and_handles_garbage() {
        assert_eq!(
            parse_max_partitions_from_err(
                "Code: 252. DB::Exception: Too many partitions for single INSERT block (more than 100). The limit is controlled by 'max_partitions_per_insert_block' setting."
            ),
            Some(100)
        );
        assert_eq!(
            parse_max_partitions_from_err(
                "Too many partitions for single INSERT block (more than 7). The limit is ..."
            ),
            Some(7)
        );
        assert_eq!(
            parse_max_partitions_from_err("more than (12) rows"),
            Some(12)
        );
        assert_eq!(parse_max_partitions_from_err("more than 0"), Some(0));
        assert_eq!(
            parse_max_partitions_from_err("Too many partitions for single INSERT block"),
            None
        );
        assert_eq!(parse_max_partitions_from_err("more than abc"), None);
        assert_eq!(parse_max_partitions_from_err(""), None);
        assert_eq!(partition_row_target("мусор без числа"), 100);
        assert_eq!(partition_row_target("more than 0"), 100);
        assert_eq!(partition_row_target("(more than 1)"), 1);
        assert_eq!(partition_row_target("(more than 7)"), 7);

        for parts_msg in [
            "Code: 252. DB::Exception: Too many parts (100006) in all partitions in total in table 'm_db.t_part252'",
            "Code: 252. DB::Exception: Too many parts (300). Merges are processing significantly slower than inserts",
            "Code: 252. DB::Exception: Too many parts: more than 250 parts in one partition",
        ] {
            assert_eq!(parse_max_partitions_from_err(parts_msg), None);
            assert_eq!(
                partition_row_target(parts_msg),
                DEFAULT_MAX_PARTITIONS as usize
            );
        }
    }

    #[test]
    #[allow(clippy::byte_char_slices)] // явный массив байт гарантирует пару 0x5C 0x5C перед кавычкой
    fn values_spans_ignore_commas_parens_quotes_and_escapes() {
        let body = b"  (1,'a,b'),(2,'it\\'s (ok)'), (3, 'double''(q)'), (4, 5);  ";
        let body = crate::ingress::trim_values_chunk(body);
        let spans = values_row_spans(body);
        assert_eq!(spans.len(), 4);
        assert_eq!(&body[spans[0].0..spans[0].1], b"(1,'a,b')");
        assert_eq!(&body[spans[1].0..spans[1].1], b"(2,'it\\'s (ok)')");
        assert_eq!(&body[spans[3].0..spans[3].1], b"(4, 5)");
        assert!(values_row_spans(b"(1,2),(3,4").is_empty());

        // Парность бэкслешей: два '\' перед '\' — второй экранирует первый, а закрывающая ' закрывает строку.
        let tuple1: &[u8] = &[
            b'(', b'\'', b'a', b'\\', b'\\', b'\'', b',', b' ', b'2', b')',
        ];
        let mut pair_body = tuple1.to_vec();
        pair_body.extend_from_slice(b", ('next', 3)");
        let pair_spans = values_row_spans(&pair_body);
        assert_eq!(
            pair_spans.len(),
            2,
            "пара \\\\ перед кавычкой не уводит кавычку в escape"
        );
        assert_eq!(&pair_body[pair_spans[0].0..pair_spans[0].1], tuple1);
        assert_eq!(&pair_body[pair_spans[1].0..pair_spans[1].1], b"('next', 3)");

        // Вложенные кортежи внутри массивов: режутся только кортежи глубины 1, массивы не разрываются.
        let nested = b"( [(1,2),(3,4)], 'x' ), ( [(5,6)], 'y' )";
        let nested_spans = values_row_spans(nested);
        assert_eq!(nested_spans.len(), 2);
        assert_eq!(
            &nested[nested_spans[0].0..nested_spans[0].1],
            b"( [(1,2),(3,4)], 'x' )"
        );
        assert_eq!(
            &nested[nested_spans[1].0..nested_spans[1].1],
            b"( [(5,6)], 'y' )"
        );
    }

    #[test]
    fn ndjson_spans_collect_nonempty_lines() {
        let spans = ndjson_row_spans(b"{\"a\":1}\n\n  {\"b\":\"x\\ny\"}\r\n{\"c\":3}\n");
        assert_eq!(spans.len(), 3);
    }

    #[test]
    fn row_slice_batch_ids_are_unique_per_slice_and_stable() {
        let src = BatchId::new();
        let a = row_slice_batch_id(src, 0, 100);
        let b = row_slice_batch_id(src, 100, 200);
        let a2 = row_slice_batch_id(src, 0, 100);
        assert_ne!(a, b);
        assert_eq!(a, a2);
        assert_ne!(a.dedup_token(), b.dedup_token());
        assert_eq!(a.dedup_token(), a2.dedup_token());
    }
}
