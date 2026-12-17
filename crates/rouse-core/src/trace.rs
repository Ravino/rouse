//! Нейтральный W3C Trace Context без зависимости от OpenTelemetry SDK.
//!
//! Используется для персистентности контекста в WAL и переноса между процессами
//! (`RouseStream`, HTTP/gRPC metadata, Kafka headers). Содержимое `tracestate`
//! намеренно не выводится в `Debug`, чтобы исключить утечку вендорных данных в логи.

use core::fmt;
use thiserror::Error;

/// Максимальная длина `tracestate` в байтах по W3C Trace Context.
pub const MAX_TRACESTATE_BYTES: usize = 4096;

/// Длина канонической строки `traceparent` (`00-<32 hex>-<16 hex>-<2 hex>`).
pub const TRACEPARENT_LEN: usize = 55;

const HEX_DIGITS: &[u8; 16] = b"0123456789abcdef";

/// Ошибка разбора или валидации [`TraceContext`].
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum TraceContextError {
    /// Идентификатор trace состоит из одних нулей.
    #[error("trace_id не должен быть нулевым")]
    ZeroTraceId,
    /// Идентификатор span состоит из одних нулей.
    #[error("span_id не должен быть нулевым")]
    ZeroSpanId,
    /// Строка `traceparent` не соответствует W3C-формату.
    #[error("некорректный формат W3C traceparent")]
    InvalidTraceparent,
    /// Зарезервированная или неподдерживаемая версия `traceparent` (`0xff`).
    #[error("некорректная версия W3C traceparent: {0:#04x}")]
    InvalidTraceparentVersion(u8),
    /// Некорректное значение `tracestate` (для `from_w3c` отбрасывается мягко).
    #[error("некорректный W3C tracestate: {0}")]
    InvalidTracestate(&'static str),
}

/// Нейтральный контекст распределённой трассировки W3C.
///
/// Поля приватны, чтобы гарантировать ненулевые идентификаторы и корректный `tracestate`.
#[derive(Clone, PartialEq, Eq)]
pub struct TraceContext {
    trace_id: [u8; 16],
    span_id: [u8; 8],
    trace_flags: u8,
    tracestate: Option<String>,
}

impl TraceContext {
    /// Создаёт контекст с явными идентификаторами и флагами.
    ///
    /// Возвращает ошибку для all-zero `trace_id`/`span_id`, пустого `tracestate`,
    /// `tracestate` длиннее 4096 байт, с управляющими символами, не-ASCII байтами
    /// или ведущими/завершающими пробелами.
    pub fn new(
        trace_id: [u8; 16],
        span_id: [u8; 8],
        trace_flags: u8,
        tracestate: Option<String>,
    ) -> Result<Self, TraceContextError> {
        if trace_id.iter().all(|byte| *byte == 0) {
            return Err(TraceContextError::ZeroTraceId);
        }
        if span_id.iter().all(|byte| *byte == 0) {
            return Err(TraceContextError::ZeroSpanId);
        }
        if let Some(state) = tracestate.as_deref() {
            validate_tracestate(state)?;
        }
        Ok(Self {
            trace_id,
            span_id,
            trace_flags,
            tracestate,
        })
    }

    /// Разбирает заголовки W3C `traceparent` и `tracestate`.
    ///
    /// Некорректный `traceparent` возвращает ошибку (вызывающая сторона обязана
    /// отбросить и `tracestate`, создав новый root). Некорректный, пустой или
    /// oversized `tracestate` мягко отбрасывается без потери валидного `traceparent`.
    pub fn from_w3c(
        traceparent: &str,
        tracestate: Option<&str>,
    ) -> Result<Self, TraceContextError> {
        let (trace_id, span_id, trace_flags) = parse_traceparent(traceparent)?;
        let tracestate = tracestate
            .filter(|state| !state.is_empty())
            .and_then(|state| validate_tracestate(state).ok().map(|()| state.to_owned()));
        Ok(Self {
            trace_id,
            span_id,
            trace_flags,
            tracestate,
        })
    }

    /// Идентификатор trace (16 байт, big-endian).
    pub const fn trace_id(&self) -> [u8; 16] {
        self.trace_id
    }

    /// Идентификатор родительского span (8 байт, big-endian).
    pub const fn span_id(&self) -> [u8; 8] {
        self.span_id
    }

    /// Битовые флаги W3C (`bit 0` — sampled).
    pub const fn trace_flags(&self) -> u8 {
        self.trace_flags
    }

    /// Опциональное значение `tracestate`. Не логировать и не передавать в атрибуты.
    pub fn tracestate(&self) -> Option<&str> {
        self.tracestate.as_deref()
    }

    /// Признак сэмплирования (`trace_flags & 0x01 != 0`).
    pub const fn is_sampled(&self) -> bool {
        self.trace_flags & 0x01 != 0
    }

    /// Форматирует канонический W3C `traceparent` в нижнем регистре.
    pub fn to_traceparent(&self) -> String {
        let mut out = String::with_capacity(TRACEPARENT_LEN);
        out.push_str("00-");
        push_hex(&mut out, &self.trace_id);
        out.push('-');
        push_hex(&mut out, &self.span_id);
        out.push('-');
        push_hex(&mut out, &[self.trace_flags]);
        out
    }
}

impl fmt::Debug for TraceContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TraceContext")
            .field(
                "trace_id",
                &format_args!("{:032x}", u128::from_be_bytes(self.trace_id)),
            )
            .field(
                "span_id",
                &format_args!("{:016x}", u64::from_be_bytes(self.span_id)),
            )
            .field("trace_flags", &self.trace_flags)
            .field("has_tracestate", &self.tracestate.is_some())
            .finish()
    }
}

fn push_hex(out: &mut String, bytes: &[u8]) {
    for &byte in bytes {
        out.push(HEX_DIGITS[(byte >> 4) as usize] as char);
        out.push(HEX_DIGITS[(byte & 0x0f) as usize] as char);
    }
}

fn validate_tracestate(state: &str) -> Result<(), TraceContextError> {
    if state.is_empty() {
        return Err(TraceContextError::InvalidTracestate("пустое значение"));
    }
    if state.len() > MAX_TRACESTATE_BYTES {
        return Err(TraceContextError::InvalidTracestate(
            "длина превышает 4096 байт",
        ));
    }
    let bytes = state.as_bytes();
    if matches!(bytes.first(), Some(b' ' | b'\t')) || matches!(bytes.last(), Some(b' ' | b'\t')) {
        return Err(TraceContextError::InvalidTracestate(
            "ведущие или завершающие пробелы",
        ));
    }
    if !bytes.iter().all(|&b| (0x20..=0x7e).contains(&b)) {
        return Err(TraceContextError::InvalidTracestate(
            "управляющие символы или не-ASCII",
        ));
    }
    Ok(())
}

fn parse_traceparent(value: &str) -> Result<([u8; 16], [u8; 8], u8), TraceContextError> {
    let value = value.trim_matches(|ch: char| ch.is_ascii_whitespace());
    let mut parts = value.split('-');
    let version = parts
        .next()
        .ok_or(TraceContextError::InvalidTraceparent)
        .and_then(parse_version)?;
    let trace_hex = parts.next().ok_or(TraceContextError::InvalidTraceparent)?;
    let span_hex = parts.next().ok_or(TraceContextError::InvalidTraceparent)?;
    let flags_hex = parts.next().ok_or(TraceContextError::InvalidTraceparent)?;
    // Для версии 00 ровно 4 поля; будущие версии (>00) могут добавлять поля.
    if version == 0 && parts.next().is_some() {
        return Err(TraceContextError::InvalidTraceparent);
    }

    let mut trace_id = [0u8; 16];
    let mut span_id = [0u8; 8];
    decode_lower_hex(trace_hex, &mut trace_id)?;
    decode_lower_hex(span_hex, &mut span_id)?;
    let mut flags_buf = [0u8; 1];
    decode_lower_hex(flags_hex, &mut flags_buf)?;

    if trace_id.iter().all(|byte| *byte == 0) {
        return Err(TraceContextError::ZeroTraceId);
    }
    if span_id.iter().all(|byte| *byte == 0) {
        return Err(TraceContextError::ZeroSpanId);
    }
    // По W3C неизвестные биты флагов не переносятся между системами.
    Ok((trace_id, span_id, flags_buf[0] & 0x01))
}

fn parse_version(value: &str) -> Result<u8, TraceContextError> {
    if value.len() != 2 {
        return Err(TraceContextError::InvalidTraceparent);
    }
    let mut buf = [0u8; 1];
    decode_lower_hex(value, &mut buf)?;
    if buf[0] == 0xff {
        return Err(TraceContextError::InvalidTraceparentVersion(0xff));
    }
    Ok(buf[0])
}

fn decode_lower_hex(value: &str, out: &mut [u8]) -> Result<(), TraceContextError> {
    if value.len() != out.len() * 2 || !value.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(TraceContextError::InvalidTraceparent);
    }
    if value.bytes().any(|b| b.is_ascii_uppercase()) {
        return Err(TraceContextError::InvalidTraceparent);
    }
    for (idx, [hi, lo]) in value.as_bytes().as_chunks::<2>().0.iter().enumerate() {
        let hi = hex_value(*hi).ok_or(TraceContextError::InvalidTraceparent)?;
        let lo = hex_value(*lo).ok_or(TraceContextError::InvalidTraceparent)?;
        out[idx] = (hi << 4) | lo;
    }
    Ok(())
}

const fn hex_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const VALID_TRACEPARENT: &str = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";

    #[test]
    fn w3c_spec_example_roundtrip_with_tracestate() {
        let ctx = TraceContext::from_w3c(VALID_TRACEPARENT, Some("congo=t61rcWkgMzE"))
            .expect("валидный W3C контекст");
        assert!(ctx.is_sampled());
        assert_eq!(ctx.trace_flags(), 1);
        assert_eq!(
            ctx.trace_id(),
            [
                0x0a, 0xf7, 0x65, 0x19, 0x16, 0xcd, 0x43, 0xdd, 0x84, 0x48, 0xeb, 0x21, 0x1c, 0x80,
                0x31, 0x9c,
            ]
        );
        assert_eq!(
            ctx.span_id(),
            [0xb7, 0xad, 0x6b, 0x71, 0x69, 0x20, 0x33, 0x31]
        );
        assert_eq!(ctx.tracestate(), Some("congo=t61rcWkgMzE"));
        assert_eq!(ctx.to_traceparent(), VALID_TRACEPARENT);
        assert_eq!(ctx.to_traceparent().len(), TRACEPARENT_LEN);
    }

    #[test]
    fn sampled_and_unsampled_flags_are_preserved() {
        let sampled = TraceContext::from_w3c(VALID_TRACEPARENT, None).unwrap();
        assert!(sampled.is_sampled());

        let unsampled_hex = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00";
        let unsampled = TraceContext::from_w3c(unsampled_hex, Some("vendor=abc")).unwrap();
        assert!(!unsampled.is_sampled());
        assert_eq!(unsampled.to_traceparent(), unsampled_hex);
        assert_eq!(unsampled.tracestate(), Some("vendor=abc"));
    }

    #[test]
    fn unknown_flag_bits_are_masked_on_parse() {
        let ctx = TraceContext::from_w3c(
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-03",
            None,
        )
        .unwrap();
        assert_eq!(ctx.trace_flags(), 1);
        assert!(ctx.is_sampled());
    }

    #[test]
    fn rejects_zero_ids_and_malformed_traceparent() {
        let zero_trace = "00-00000000000000000000000000000000-b7ad6b7169203331-01";
        let zero_span = "00-0af7651916cd43dd8448eb211c80319c-0000000000000000-01";
        assert_eq!(
            TraceContext::from_w3c(zero_trace, Some("congo=abc")),
            Err(TraceContextError::ZeroTraceId)
        );
        assert_eq!(
            TraceContext::from_w3c(zero_span, Some("congo=abc")),
            Err(TraceContextError::ZeroSpanId)
        );

        for bad in [
            "",
            "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331",
            "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01-extra",
            "ff-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
            "00-0AF7651916CD43DD8448EB211C80319C-b7ad6b7169203331-01",
            "00-0af7651916cd43dd8448eb211c80319c-B7AD6B7169203331-01",
            "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-0G",
            "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-1",
            "0-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
        ] {
            assert!(TraceContext::from_w3c(bad, None).is_err(), "{bad}");
        }

        assert_eq!(
            TraceContext::new([0; 16], [1; 8], 1, None),
            Err(TraceContextError::ZeroTraceId)
        );
        assert_eq!(
            TraceContext::new([1; 16], [0; 8], 1, None),
            Err(TraceContextError::ZeroSpanId)
        );
    }

    #[test]
    fn future_version_allows_extra_fields() {
        let ctx = TraceContext::from_w3c(
            "01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-future",
            None,
        )
        .unwrap();
        assert_eq!(
            ctx.to_traceparent(),
            VALID_TRACEPARENT.replace(
                "0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331",
                "4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7"
            )
        );
    }

    #[test]
    fn invalid_or_oversized_tracestate_does_not_break_valid_traceparent() {
        let oversized = "a".repeat(MAX_TRACESTATE_BYTES + 1);
        for bad_state in [
            "",
            " ",
            " leading=space",
            "trailing=space ",
            "bad=\u{7f}",
            "bad=\u{1f}",
            "не-ascii=1",
            oversized.as_str(),
        ] {
            let ctx = TraceContext::from_w3c(VALID_TRACEPARENT, Some(bad_state))
                .expect("traceparent остаётся валидным");
            assert_eq!(ctx.tracestate(), None, "{bad_state:?}");
            assert_eq!(ctx.to_traceparent(), VALID_TRACEPARENT);
        }

        assert!(TraceContext::new([1; 16], [2; 8], 1, Some(String::new())).is_err());
        assert!(TraceContext::new([1; 16], [2; 8], 1, Some(oversized)).is_err());
        assert!(
            TraceContext::new(
                [1; 16],
                [2; 8],
                1,
                Some(format!("k={}", "v".repeat(MAX_TRACESTATE_BYTES - 2)))
            )
            .is_ok()
        );
    }

    #[test]
    fn debug_never_exposes_tracestate_payload() {
        let ctx = TraceContext::from_w3c(VALID_TRACEPARENT, Some("secret-vendor=opaque")).unwrap();
        let rendered = format!("{ctx:?}");
        assert!(!rendered.contains("secret-vendor"));
        assert!(!rendered.contains("opaque"));
        assert!(rendered.contains("has_tracestate: true"));
    }
}
