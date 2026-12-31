//! Структурный сканер границ ClickHouse `FORMAT Native` и колоночная сборка блоков.
//!
//! Модуль читает только заголовки блоков (`varint num_columns`, `varint num_rows`,
//! `string name`, `string type`) и байтовую раскладку типов (`Layout`), не декодируя значения
//! и не выделяя память под строки/элементы. Результат сканирования — диапазоны срезов данных
//! и дерево спанов (`NativeValueSpan`) для сборки одного большого Native-блока с одной шапкой.
//!
//! Подтверждённая на живом ClickHouse 26.12.11.7 раскладка:
//! - колонки в блоке идут как `name + type + данные_этой_колонки` (шапка не отделена от данных);
//! - `Nullable(T)` = `rows` байт null-map + вложенные `rows` значений `T` (включая NULL-слоты);
//! - `Array(T)` = `rows` оффсетов `u64 LE` (кумулятивных, не varint!) + `M` значений `T`;
//! - `DateTime` занимает 4 байта (`UInt32`), `DateTime64` — 8 байт независимо от precision;
//! - `Float16` в CH 26.12 отсутствует (есть `BFloat16` ширины 2 байта).

use std::ops::Range;

use bytes::{Bytes, BytesMut};

/// Максимальное число колонок в одном Native-блоке при сканировании.
pub const MAX_NATIVE_COLUMNS: usize = 4096;
/// Максимальная глубина вложенности `Nullable`/`Array` в типе колонки.
pub const MAX_TYPE_DEPTH: usize = 32;

/// Ограниченное множество причин отбрасывания Native-пакета (`label` метрики `reason`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NativeRejectReason {
    /// Буфер оборвался раньше конца блока/колонки или размер поля не влезает в остаток буфера.
    Truncated,
    /// Повреждённый varint (>10 байт, переполнение или длина >5 байт), нарушен порядок оффсетов.
    BadVarint,
    /// Неполный/мусорный остаток байтов после уже корректно прочитанного блока.
    TrailingBytes,
    /// Тип колонки не поддерживается байтовым сканером (`Tuple`, `Map`, `LowCardinality` и т.д.).
    UnsupportedType,
}

impl NativeRejectReason {
    /// Все допустимые значения лейбла `reason` в порядке индексации.
    pub const ALL: [Self; 4] = [
        Self::Truncated,
        Self::BadVarint,
        Self::TrailingBytes,
        Self::UnsupportedType,
    ];

    /// Значение лейбла `reason` в Prometheus и диагностике.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Truncated => "truncated",
            Self::BadVarint => "bad_varint",
            Self::TrailingBytes => "trailing_bytes",
            Self::UnsupportedType => "unsupported_type",
        }
    }

    /// Индекс `0..4` для массивов счётчиков/окон логов.
    pub const fn index(self) -> usize {
        match self {
            Self::Truncated => 0,
            Self::BadVarint => 1,
            Self::TrailingBytes => 2,
            Self::UnsupportedType => 3,
        }
    }
}

/// Ошибка сканирования Native-пакета (безопасна для логов: без сырых байтов пакета).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("native scan {reason:?} at byte {offset}: {detail}", reason = .reason.as_str())]
pub struct NativeScanError {
    pub reason: NativeRejectReason,
    pub offset: usize,
    pub detail: String,
}

impl NativeScanError {
    fn new(reason: NativeRejectReason, offset: usize, detail: impl Into<String>) -> Self {
        let detail: String = detail.into().chars().take(64).collect();
        Self {
            reason,
            offset,
            detail,
        }
    }
}

/// Решение по склейке для структурно валидного пакета.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NativeDisposition {
    /// `nc >= 1` и все блоки пакета имеют один и тот же набор пар `(name, type_verbatim)` без дублей имён.
    Coalesce,
    /// Структурно корректный пакет с `nc=0` или разными наборами колонок в блоках — только одиночный Direct.
    Direct,
}

/// Диапазоны одной колонки в исходном пакете (сортировано по `(name, ch_type)` внутри блока).
#[derive(Debug, Clone)]
pub struct NativeColumnSpan {
    /// Байты имени колонки без varint длины.
    pub name: Range<usize>,
    /// Байты строки типа verbatim без varint длины.
    pub ch_type: Range<usize>,
    /// Полный заголовок `varint(name_len) + name + varint(type_len) + type` verbatim.
    pub header: Range<usize>,
    /// Дерево спанов данных колонки (null-map/offsets/вложенные значения).
    pub span: NativeValueSpan,
}

impl NativeColumnSpan {
    /// Полный диапазон байтов данных колонки в исходном буфере.
    pub fn data_range(&self) -> Range<usize> {
        self.span.range.clone()
    }
}

/// Спан одного уровня данных колонки для рекурсивной поколончатой сборки.
#[derive(Debug, Clone)]
pub struct NativeValueSpan {
    /// Весь непрерывный срез данных этого узла в исходном пакете.
    pub range: Range<usize>,
    pub kind: NativeSpanKind,
}

#[derive(Debug, Clone)]
pub enum NativeSpanKind {
    /// `Fixed(w)` или `String`: значения идут сплошным потоком без общего префикса — склеиваются memcpy.
    Flat,
    /// `Nullable`: сплошной null-map на `rows` значений, затем вложенный спан тех же `rows` значений.
    Nullable {
        null_map: Range<usize>,
        inner: Box<NativeValueSpan>,
    },
    /// `Array`: `rows` оффсетов `u64 LE` (при склейке сдвигаются на кумулятивный `shift`), затем `elements` значений `T`.
    Array {
        offsets: Range<usize>,
        inner: Box<NativeValueSpan>,
        elements: u64,
    },
}

impl NativeSpanKind {
    fn tag(&self) -> u8 {
        match self {
            Self::Flat => 0,
            Self::Nullable { .. } => 1,
            Self::Array { .. } => 2,
        }
    }
}

/// Блок Native внутри пакета (пакет может содержать несколько подряд идущих блоков).
#[derive(Debug, Clone)]
pub struct NativeBlockSpan {
    pub num_rows: u64,
    /// Колонки в каноническом порядке (лексикографически по байтам `name`, затем `type_verbatim`).
    pub columns: Vec<NativeColumnSpan>,
}

/// Результат сканирования всего пакета до конца буфера.
#[derive(Debug, Clone)]
pub struct NativeScanResult {
    pub blocks: Vec<NativeBlockSpan>,
    pub total_rows: u64,
    pub disposition: NativeDisposition,
}

struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }

    fn read_varint(&mut self, max_bytes: usize) -> Result<u64, NativeRejectReason> {
        let mut result: u64 = 0;
        for i in 0..max_bytes {
            let byte = *self
                .buf
                .get(self.pos)
                .ok_or(NativeRejectReason::Truncated)?;
            self.pos += 1;
            if max_bytes == 10 && i == 9 && (byte & 0x80 != 0 || byte > 1) {
                return Err(NativeRejectReason::BadVarint);
            }
            result |= u64::from(byte & 0x7f) << (7 * i);
            if byte & 0x80 == 0 {
                return Ok(result);
            }
        }
        Err(NativeRejectReason::BadVarint)
    }

    /// Пропускает `len_u64` байт с проверкой `len <= remaining` ДО сдвига курсора.
    fn take(&mut self, len_u64: u64) -> Result<Range<usize>, NativeRejectReason> {
        let start = self.pos;
        if len_u64 > self.remaining() as u64 {
            return Err(NativeRejectReason::Truncated);
        }
        let len = usize::try_from(len_u64).map_err(|_| NativeRejectReason::Truncated)?;
        self.pos += len;
        Ok(start..self.pos)
    }
}

#[derive(Debug, Clone)]
enum Layout {
    Fixed(usize),
    String,
    Nullable(Box<Layout>),
    Array(Box<Layout>),
}

fn parse_u32(arg: &str) -> Option<u32> {
    arg.trim_ascii().parse::<u32>().ok()
}

fn is_quoted_tz(arg: &str) -> bool {
    let b = arg.as_bytes();
    b.len() >= 2 && b.first() == Some(&b'\'') && b.last() == Some(&b'\'')
}

fn sanitize_type_detail(raw: &str) -> String {
    let cleaned: String = raw
        .chars()
        .filter(|c| {
            c.is_ascii_alphanumeric() || matches!(c, '_' | '(' | ')' | ',' | ' ' | '=' | '\'')
        })
        .take(64)
        .collect();
    if cleaned.trim().is_empty() {
        "unknown_type".to_owned()
    } else {
        cleaned
    }
}

/// Парсит внешние скобки `(...)` и режет аргументы верхнего уровня по запятой вне кавычек/скобок.
/// Итеративный (без рекурсии по глубине скобок) — безопасен на глубоко вложенных скобках.
fn split_outer_args(rest: &str) -> Result<Vec<&str>, ()> {
    let b = rest.as_bytes();
    if b.first() != Some(&b'(') || b.len() < 2 {
        return Err(());
    }
    let inner = &rest[1..rest.len() - 1];
    if inner.trim_ascii().is_empty() {
        // Проверим, что это действительно `()` без вложенных закрывающих раньше времени.
        let mut depth = 0usize;
        for &ch in &b[..rest.len() - 1] {
            if ch == b'(' {
                depth += 1;
            } else if ch == b')' {
                depth = depth.checked_sub(1).ok_or(())?;
            }
        }
        return if depth == 0 { Ok(Vec::new()) } else { Err(()) };
    }

    let mut args: Vec<&str> = Vec::new();
    let mut paren_depth: usize = 0;
    let mut in_quote = false;
    let mut escaped = false;
    let mut arg_start = 1usize;

    for (idx, &byte) in b.iter().enumerate() {
        if escaped {
            escaped = false;
            continue;
        }
        if in_quote && byte == b'\\' {
            escaped = true;
            continue;
        }
        if byte == b'\'' {
            in_quote = !in_quote;
            continue;
        }
        if in_quote {
            continue;
        }
        match byte {
            b'(' => paren_depth = paren_depth.checked_add(1).ok_or(())?,
            b')' => {
                paren_depth = paren_depth.checked_sub(1).ok_or(())?;
                if paren_depth == 0 {
                    if idx != b.len() - 1 {
                        return Err(());
                    }
                    args.push(rest[arg_start..idx].trim_ascii());
                    arg_start = idx + 1;
                }
            }
            b',' if paren_depth == 1 => {
                args.push(rest[arg_start..idx].trim_ascii());
                arg_start = idx + 1;
            }
            _ => {}
        }
    }
    if in_quote || escaped || paren_depth != 0 {
        return Err(());
    }
    Ok(args)
}

/// Структурный парсер строки типа в байтовый `Layout` (только раскладка, без значений).
fn parse_layout(type_str: &str, depth: usize) -> Result<Layout, ()> {
    if depth > MAX_TYPE_DEPTH {
        return Err(());
    }
    let s = type_str.trim_ascii();
    let b = s.as_bytes();
    let Some(&first) = b.first() else {
        return Err(());
    };
    if !(first.is_ascii_alphabetic() || first == b'_') {
        return Err(());
    }
    let mut id_end = 1usize;
    while id_end < b.len() && (b[id_end].is_ascii_alphanumeric() || b[id_end] == b'_') {
        id_end += 1;
    }
    let ident = &s[..id_end];
    let rest = s[id_end..].trim_ascii();
    let args_vec = if rest.is_empty() {
        None
    } else {
        Some(split_outer_args(rest)?)
    };
    let empty_args: [&str; 0] = [];
    let a: &[&str] = args_vec.as_deref().unwrap_or(&empty_args);

    let fixed_no_args = match ident {
        "Int8" | "UInt8" | "Bool" | "Boolean" => Some(1),
        "Int16" | "UInt16" | "BFloat16" | "Date" => Some(2),
        "Int32" | "UInt32" | "Float32" | "IPv4" | "Date32" | "Time" => Some(4),
        "Int64" | "UInt64" | "Float64" => Some(8),
        "Int128" | "UInt128" | "UUID" | "IPv6" => Some(16),
        "Int256" | "UInt256" => Some(32),
        "Nothing" => Some(0),
        _ => None,
    };
    if let Some(w) = fixed_no_args {
        return if a.is_empty() {
            Ok(Layout::Fixed(w))
        } else {
            Err(())
        };
    }

    match ident {
        "String" if a.is_empty() => Ok(Layout::String),
        "Enum8" => Ok(Layout::Fixed(1)),
        "Enum16" => Ok(Layout::Fixed(2)),
        "DateTime" if a.is_empty() || (a.len() == 1 && is_quoted_tz(a[0])) => Ok(Layout::Fixed(4)),
        "DateTime64"
            if (a.len() == 1 || a.len() == 2)
                && parse_u32(a[0]).is_some_and(|p| p <= 9)
                && (a.len() == 1 || is_quoted_tz(a[1])) =>
        {
            Ok(Layout::Fixed(8))
        }
        "Time64" if a.len() == 1 && parse_u32(a[0]).is_some_and(|p| p <= 9) => Ok(Layout::Fixed(8)),
        "Decimal" if a.len() == 2 => {
            let p = parse_u32(a[0]).ok_or(())?;
            let s = parse_u32(a[1]).ok_or(())?;
            if p < 1 || s > p {
                return Err(());
            }
            match p {
                1..=9 => Ok(Layout::Fixed(4)),
                10..=18 => Ok(Layout::Fixed(8)),
                19..=38 => Ok(Layout::Fixed(16)),
                39..=76 => Ok(Layout::Fixed(32)),
                _ => Err(()),
            }
        }
        "Decimal32" if a.len() == 1 && parse_u32(a[0]).is_some() => Ok(Layout::Fixed(4)),
        "Decimal64" if a.len() == 1 && parse_u32(a[0]).is_some() => Ok(Layout::Fixed(8)),
        "Decimal128" if a.len() == 1 && parse_u32(a[0]).is_some() => Ok(Layout::Fixed(16)),
        "Decimal256" if a.len() == 1 && parse_u32(a[0]).is_some() => Ok(Layout::Fixed(32)),
        "FixedString" if a.len() == 1 => {
            let n: usize = a[0]
                .trim_ascii()
                .parse::<u64>()
                .map_err(|_| ())?
                .try_into()
                .map_err(|_| ())?;
            Ok(Layout::Fixed(n))
        }
        "Nullable" if a.len() == 1 => {
            Ok(Layout::Nullable(Box::new(parse_layout(a[0], depth + 1)?)))
        }
        "Array" if a.len() == 1 => Ok(Layout::Array(Box::new(parse_layout(a[0], depth + 1)?))),
        _ => Err(()),
    }
}

fn scan_values(
    r: &mut Reader<'_>,
    rows: u64,
    layout: &Layout,
) -> Result<NativeValueSpan, NativeRejectReason> {
    let start = r.pos;
    match layout {
        Layout::Fixed(w) => {
            let w_u64 = u64::try_from(*w).map_err(|_| NativeRejectReason::Truncated)?;
            let byte_len = rows
                .checked_mul(w_u64)
                .ok_or(NativeRejectReason::Truncated)?;
            r.take(byte_len)?;
            Ok(NativeValueSpan {
                range: start..r.pos,
                kind: NativeSpanKind::Flat,
            })
        }
        Layout::String => {
            // У каждой строки есть хотя бы 1 байт varint длины — это ограничивает число итераций.
            if rows > r.remaining() as u64 {
                return Err(NativeRejectReason::Truncated);
            }
            for _ in 0..rows {
                let len = r.read_varint(5)?;
                r.take(len)?;
            }
            Ok(NativeValueSpan {
                range: start..r.pos,
                kind: NativeSpanKind::Flat,
            })
        }
        Layout::Nullable(inner) => {
            let nm_end = r
                .pos
                .checked_add(usize::try_from(rows).map_err(|_| NativeRejectReason::Truncated)?)
                .ok_or(NativeRejectReason::Truncated)?;
            if nm_end > r.buf.len() {
                return Err(NativeRejectReason::Truncated);
            }
            r.pos = nm_end;
            let null_map = start..nm_end;
            let inner_span = scan_values(r, rows, inner)?;
            Ok(NativeValueSpan {
                range: start..r.pos,
                kind: NativeSpanKind::Nullable {
                    null_map,
                    inner: Box::new(inner_span),
                },
            })
        }
        Layout::Array(inner) => {
            let off_len = rows.checked_mul(8).ok_or(NativeRejectReason::Truncated)?;
            r.take(off_len)?;
            let offsets = start..r.pos;
            let mut prev: u64 = 0;
            for i in 0..rows {
                let pos = start + (i as usize) * 8;
                let raw = r
                    .buf
                    .get(pos..pos + 8)
                    .ok_or(NativeRejectReason::Truncated)?;
                let arr: [u8; 8] = raw.try_into().map_err(|_| NativeRejectReason::Truncated)?;
                let off = u64::from_le_bytes(arr);
                if i > 0 && off < prev {
                    return Err(NativeRejectReason::BadVarint);
                }
                prev = off;
            }
            let elements = prev;
            let inner_span = scan_values(r, elements, inner)?;
            Ok(NativeValueSpan {
                range: start..r.pos,
                kind: NativeSpanKind::Array {
                    offsets,
                    inner: Box::new(inner_span),
                    elements,
                },
            })
        }
    }
}

fn has_duplicate_names(buf: &[u8], columns: &[NativeColumnSpan]) -> bool {
    columns.windows(2).any(|w| {
        matches!(
            (buf.get(w[0].name.clone()), buf.get(w[1].name.clone())),
            (Some(a), Some(b)) if a == b
        )
    })
}

fn same_column_set(buf: &[u8], a: &[NativeColumnSpan], b: &[NativeColumnSpan]) -> bool {
    a.len() == b.len()
        && a.iter().zip(b.iter()).all(|(x, y)| {
            buf.get(x.name.clone()) == buf.get(y.name.clone())
                && buf.get(x.ch_type.clone()) == buf.get(y.ch_type.clone())
        })
}

fn map_hdr_reason(reason: NativeRejectReason, is_trailing: bool) -> NativeRejectReason {
    if is_trailing && matches!(reason, NativeRejectReason::Truncated) {
        NativeRejectReason::TrailingBytes
    } else {
        reason
    }
}

/// Сканирует пакет целиком (1 или несколько подряд идущих Native-блоков) до `buf.len()`.
///
/// Без паник и `unwrap` на входных байтах: все арифметические операции `checked_*`, срезы через `get`,
/// длины проверяются относительно `remaining()` до сдвига курсора, глубина типов ограничена `MAX_TYPE_DEPTH`.
pub fn scan_native(buf: &[u8]) -> Result<NativeScanResult, NativeScanError> {
    if buf.is_empty() {
        return Err(NativeScanError::new(
            NativeRejectReason::Truncated,
            0,
            "empty native packet",
        ));
    }
    let mut r = Reader { buf, pos: 0 };
    let mut blocks: Vec<NativeBlockSpan> = Vec::new();
    let mut total_rows: u64 = 0;

    while r.pos < buf.len() {
        let block_start = r.pos;
        let is_trailing = !blocks.is_empty();
        let nc_u64 = r.read_varint(10).map_err(|e| {
            let reason = map_hdr_reason(e, is_trailing);
            NativeScanError::new(reason, block_start, "bad num_columns varint")
        })?;
        if nc_u64 > MAX_NATIVE_COLUMNS as u64 || nc_u64 > r.remaining() as u64 {
            let reason = map_hdr_reason(NativeRejectReason::Truncated, is_trailing);
            return Err(NativeScanError::new(
                reason,
                block_start,
                "num_columns exceeds limit or remaining bytes",
            ));
        }
        let nc = usize::try_from(nc_u64)
            .map_err(|_| NativeScanError::new(NativeRejectReason::Truncated, block_start, "nc"))?;
        let nr = r.read_varint(10).map_err(|e| {
            let reason = map_hdr_reason(e, is_trailing);
            NativeScanError::new(reason, block_start, "bad num_rows varint")
        })?;

        let mut columns: Vec<NativeColumnSpan> = Vec::with_capacity(nc.min(64));
        for _ in 0..nc {
            let col_hdr_start = r.pos;
            let name_len = r
                .read_varint(5)
                .map_err(|e| NativeScanError::new(e, r.pos, "bad column name length varint"))?;
            let name = r.take(name_len).map_err(|e| {
                NativeScanError::new(e, col_hdr_start, "column name exceeds buffer")
            })?;
            let type_len = r
                .read_varint(5)
                .map_err(|e| NativeScanError::new(e, r.pos, "bad column type length varint"))?;
            let ch_type = r
                .take(type_len)
                .map_err(|e| NativeScanError::new(e, r.pos, "column type exceeds buffer"))?;
            let header = col_hdr_start..r.pos;
            let type_bytes = buf.get(ch_type.clone()).unwrap_or(&[]);
            let type_str = std::str::from_utf8(type_bytes).map_err(|_| {
                NativeScanError::new(
                    NativeRejectReason::UnsupportedType,
                    col_hdr_start,
                    "type header is not valid UTF-8",
                )
            })?;
            let layout = parse_layout(type_str, 0).map_err(|()| {
                NativeScanError::new(
                    NativeRejectReason::UnsupportedType,
                    col_hdr_start,
                    format!("unsupported type: {}", sanitize_type_detail(type_str)),
                )
            })?;
            let span = scan_values(&mut r, nr, &layout).map_err(|e| {
                NativeScanError::new(
                    e,
                    r.pos,
                    format!(
                        "column data does not fit: {}",
                        sanitize_type_detail(type_str)
                    ),
                )
            })?;
            columns.push(NativeColumnSpan {
                name,
                ch_type,
                header,
                span,
            });
        }

        columns.sort_by(|a, b| {
            let an = buf.get(a.name.clone()).unwrap_or(&[]);
            let bn = buf.get(b.name.clone()).unwrap_or(&[]);
            let at = buf.get(a.ch_type.clone()).unwrap_or(&[]);
            let bt = buf.get(b.ch_type.clone()).unwrap_or(&[]);
            an.cmp(bn).then_with(|| at.cmp(bt))
        });
        total_rows = total_rows.checked_add(nr).ok_or_else(|| {
            NativeScanError::new(
                NativeRejectReason::BadVarint,
                block_start,
                "total rows overflow",
            )
        })?;
        blocks.push(NativeBlockSpan {
            num_rows: nr,
            columns,
        });
    }

    let mut disposition = NativeDisposition::Coalesce;
    if let Some(first) = blocks.first() {
        if first.columns.is_empty() || has_duplicate_names(buf, &first.columns) {
            disposition = NativeDisposition::Direct;
        } else {
            for block in &blocks[1..] {
                if block.columns.is_empty()
                    || has_duplicate_names(buf, &block.columns)
                    || !same_column_set(buf, &first.columns, &block.columns)
                {
                    disposition = NativeDisposition::Direct;
                    break;
                }
            }
        }
    } else {
        disposition = NativeDisposition::Direct;
    }

    Ok(NativeScanResult {
        blocks,
        total_rows,
        disposition,
    })
}

/// Ссылка на сегмент данных одной колонки внутри исходного пакета.
#[derive(Clone, Copy, Debug)]
pub struct NativeDataRef<'a> {
    pub buf: &'a [u8],
    pub span: &'a NativeValueSpan,
}

/// Колонка для сборки большого блока: один заголовок verbatim и сегменты всех участников по порядку.
#[derive(Debug)]
pub struct NativeColumnInput<'a> {
    pub header: &'a [u8],
    pub segments: Vec<NativeDataRef<'a>>,
}

/// Ошибка сборки Native-блока из проверенных спанов (возвращается вместо паники).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum NativeBuildError {
    #[error("native build: переполнение размера/строк/оффсетов")]
    Overflow,
    #[error("native build: несовпадение layout сегментов одной колонки")]
    LayoutMismatch,
    #[error("native build: спан за пределами исходного буфера")]
    OutOfBounds,
}

fn slice_of<'a>(buf: &'a [u8], range: &Range<usize>) -> Result<&'a [u8], NativeBuildError> {
    buf.get(range.clone()).ok_or(NativeBuildError::OutOfBounds)
}

fn put_varint(out: &mut BytesMut, mut v: u64) {
    loop {
        let byte = (v & 0x7f) as u8;
        v >>= 7;
        if v == 0 {
            out.extend_from_slice(&[byte]);
            return;
        }
        out.extend_from_slice(&[byte | 0x80]);
    }
}

fn varint_len(mut v: u64) -> usize {
    let mut len = 1;
    while v >= 0x80 {
        v >>= 7;
        len += 1;
    }
    len
}

fn write_value_spans(
    out: &mut BytesMut,
    items: &[NativeDataRef<'_>],
) -> Result<(), NativeBuildError> {
    let Some(first) = items.first() else {
        return Ok(());
    };
    if items
        .iter()
        .any(|i| i.span.kind.tag() != first.span.kind.tag())
    {
        return Err(NativeBuildError::LayoutMismatch);
    }
    match &first.span.kind {
        NativeSpanKind::Flat => {
            for item in items {
                if !matches!(item.span.kind, NativeSpanKind::Flat) {
                    return Err(NativeBuildError::LayoutMismatch);
                }
                out.extend_from_slice(slice_of(item.buf, &item.span.range)?);
            }
            Ok(())
        }
        NativeSpanKind::Nullable { .. } => {
            let mut inner_items: Vec<NativeDataRef<'_>> = Vec::with_capacity(items.len());
            for item in items {
                match &item.span.kind {
                    NativeSpanKind::Nullable { null_map, inner } => {
                        out.extend_from_slice(slice_of(item.buf, null_map)?);
                        inner_items.push(NativeDataRef {
                            buf: item.buf,
                            span: inner.as_ref(),
                        });
                    }
                    _ => return Err(NativeBuildError::LayoutMismatch),
                }
            }
            write_value_spans(out, &inner_items)
        }
        NativeSpanKind::Array { .. } => {
            let mut shift: u64 = 0;
            let mut inner_items: Vec<NativeDataRef<'_>> = Vec::with_capacity(items.len());
            for item in items {
                match &item.span.kind {
                    NativeSpanKind::Array {
                        offsets,
                        inner,
                        elements,
                    } => {
                        let raw_offs = slice_of(item.buf, offsets)?;
                        let chunks = raw_offs.as_chunks::<8>().0;
                        for chunk in chunks {
                            let off = u64::from_le_bytes(*chunk)
                                .checked_add(shift)
                                .ok_or(NativeBuildError::Overflow)?;
                            out.extend_from_slice(&off.to_le_bytes());
                        }
                        shift = shift
                            .checked_add(*elements)
                            .ok_or(NativeBuildError::Overflow)?;
                        inner_items.push(NativeDataRef {
                            buf: item.buf,
                            span: inner.as_ref(),
                        });
                    }
                    _ => return Err(NativeBuildError::LayoutMismatch),
                }
            }
            write_value_spans(out, &inner_items)
        }
    }
}

/// Собирает один Native-блок с одной шапкой:
/// `varint(nc) + varint(num_rows)` + для каждой колонки в `columns` (уже в выходном каноническом порядке)
/// её `header` verbatim + колоночно склеенные данные всех сегментов (null-map'ы вместе, значения `Nullable`
/// по layout'у, оффсеты `Array` со сдвигом на кумулятивную сумму элементов, плоские данные через memcpy).
pub fn build_native_block(
    num_rows: u64,
    columns: &[NativeColumnInput<'_>],
) -> Result<Bytes, NativeBuildError> {
    let nc = u64::try_from(columns.len()).map_err(|_| NativeBuildError::Overflow)?;
    let mut total = varint_len(nc)
        .checked_add(varint_len(num_rows))
        .ok_or(NativeBuildError::Overflow)?;
    for col in columns {
        total = total
            .checked_add(col.header.len())
            .ok_or(NativeBuildError::Overflow)?;
        for seg in &col.segments {
            total = total
                .checked_add(seg.span.range.len())
                .ok_or(NativeBuildError::Overflow)?;
        }
    }
    let mut out = BytesMut::with_capacity(total);
    put_varint(&mut out, nc);
    put_varint(&mut out, num_rows);
    for col in columns {
        out.extend_from_slice(col.header);
        write_value_spans(&mut out, &col.segments)?;
    }
    Ok(out.freeze())
}

#[cfg(test)]
mod tests;
