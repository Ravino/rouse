//! Вспомогательные функции связи OpenTelemetry-спанов с ClickHouse `log_comment`.
//!
//! Для sampled-спанов в HTTP-запрос к ClickHouse добавляются токены
//! `rouse_trace=<32 lowercase hex>;rouse_span=<16 lowercase hex>`. Для generic
//! reverse-proxy существующий клиентский `log_comment` сохраняется, если итоговая
//! длина не превышает [`MAX_LOG_COMMENT_BYTES`].

use std::fmt::Write as _;

use rouse_core::TraceContext;
use rouse_telemetry::OtelSpan;

/// Максимальная длина значения `log_comment` в байтах для generic HTTP proxy.
pub(crate) const MAX_LOG_COMMENT_BYTES: usize = 1024;

/// Возвращает контекст спана только если он активен и сэмплирован.
///
/// Unsampled-спаны не экспортируются SDK, поэтому добавлять для них `log_comment`
/// в `system.query_log` бессмысленно.
pub(crate) fn sampled_context(span: &OtelSpan) -> Option<TraceContext> {
    span.context().filter(TraceContext::is_sampled)
}

/// Форматирует токены `rouse_trace=<32 hex>;rouse_span=<16 hex>` строго в нижнем регистре.
pub(crate) fn correlation_tokens(context: &TraceContext) -> String {
    let mut out = String::with_capacity(72);
    let _ = write!(
        out,
        "rouse_trace={:032x};rouse_span={:016x}",
        u128::from_be_bytes(context.trace_id()),
        u64::from_be_bytes(context.span_id())
    );
    out
}

/// Результат объединения клиентского `log_comment` с токенами Rouse.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum LogCommentMerge {
    /// Итоговое значение помещается в лимит и передаётся в ClickHouse.
    Merged(String),
    /// Итог превысил бы лимит: клиентское значение остаётся нетронутым.
    QueryIdOnly,
}

/// Дописывает токены Rouse через `;` к существующему `log_comment`, если итог <= 1024 байт.
pub(crate) fn merge_log_comment(existing: Option<&str>, tokens: &str) -> LogCommentMerge {
    match existing {
        None | Some("") => LogCommentMerge::Merged(tokens.to_owned()),
        Some(existing) => {
            let mut merged = String::with_capacity(existing.len() + 1 + tokens.len());
            merged.push_str(existing);
            merged.push(';');
            merged.push_str(tokens);
            if merged.len() <= MAX_LOG_COMMENT_BYTES {
                LogCommentMerge::Merged(merged)
            } else {
                LogCommentMerge::QueryIdOnly
            }
        }
    }
}

/// Заменяет (или добавляет) query-параметр `key`, не перекодируя остальные параметры URL.
///
/// Все прежние вхождения `key` удаляются, а новое значение добавляется в конец,
/// чтобы исключить неоднозначность при повторяющихся ключах.
pub(crate) fn replace_query_param(query: Option<&str>, key: &str, value: &str) -> String {
    let prefix = format!("{key}=");
    let mut out = String::new();
    if let Some(query) = query {
        for pair in query.split('&') {
            if pair.is_empty() || pair == key || pair.starts_with(&prefix) {
                continue;
            }
            if !out.is_empty() {
                out.push('&');
            }
            out.push_str(pair);
        }
    }
    if !out.is_empty() {
        out.push('&');
    }
    out.push_str(&prefix);
    push_form_urlencoded(&mut out, value);
    out
}

fn push_form_urlencoded(out: &mut String, value: &str) {
    for &byte in value.as_bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'*' => {
                out.push(char::from(byte));
            }
            b' ' => out.push('+'),
            _ => {
                let _ = write!(out, "%{byte:02X}");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_context() -> TraceContext {
        TraceContext::from_w3c(
            "00-0AF7651916CD43DD8448EB211C80319C-B7AD6B7169203331-01"
                .to_ascii_lowercase()
                .as_str(),
            None,
        )
        .unwrap()
    }

    #[test]
    fn correlation_tokens_are_exact_lowercase_hex() {
        let ctx = TraceContext::new(
            [
                0x0a, 0xf7, 0x65, 0x19, 0x16, 0xcd, 0x43, 0xdd, 0x84, 0x48, 0xeb, 0x21, 0x1c, 0x80,
                0x31, 0x9c,
            ],
            [0xb7, 0xad, 0x6b, 0x71, 0x69, 0x20, 0x33, 0x31],
            1,
            None,
        )
        .unwrap();
        assert_eq!(
            correlation_tokens(&ctx),
            "rouse_trace=0af7651916cd43dd8448eb211c80319c;rouse_span=b7ad6b7169203331"
        );
        assert_eq!(
            correlation_tokens(&sample_context()),
            correlation_tokens(&ctx)
        );
    }

    #[test]
    fn merge_respects_1024_byte_boundary_without_truncating_client_value() {
        let tokens = "rouse_trace=0af7651916cd43dd8448eb211c80319c;rouse_span=b7ad6b7169203331";
        assert_eq!(tokens.len(), 72);
        let fitting_prefix = "x".repeat(MAX_LOG_COMMENT_BYTES - tokens.len() - 1);
        let expected = format!("{fitting_prefix};{tokens}");
        assert_eq!(
            merge_log_comment(Some(&fitting_prefix), tokens),
            LogCommentMerge::Merged(expected)
        );

        let too_long_prefix = "x".repeat(MAX_LOG_COMMENT_BYTES - tokens.len());
        assert_eq!(
            merge_log_comment(Some(&too_long_prefix), tokens),
            LogCommentMerge::QueryIdOnly
        );
        assert_eq!(
            merge_log_comment(None, tokens),
            LogCommentMerge::Merged(tokens.to_owned())
        );
    }

    #[test]
    fn replace_query_param_preserves_other_raw_pairs_and_encodes_value() {
        let tokens = "rouse_trace=0af7651916cd43dd8448eb211c80319c;rouse_span=b7ad6b7169203331";
        let merged = format!("client value;{tokens}");
        let query = replace_query_param(
            Some("query=SELECT+%27a%3Bb%27&log_comment=old&query_id=q1&log_comment=stale"),
            "log_comment",
            &merged,
        );
        assert_eq!(
            query,
            "query=SELECT+%27a%3Bb%27&query_id=q1&log_comment=client+value%3Brouse_trace%3D0af7651916cd43dd8448eb211c80319c%3Brouse_span%3Db7ad6b7169203331"
        );
        assert_eq!(
            replace_query_param(None, "log_comment", tokens),
            "log_comment=rouse_trace%3D0af7651916cd43dd8448eb211c80319c%3Brouse_span%3Db7ad6b7169203331"
        );
    }
}
