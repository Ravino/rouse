//! Разбор и нормализация типов ClickHouse из маппинга колонок.
//!
//! Поддерживаются целочисленные и вещественные типы, `String`, `FixedString(N)`,
//! `Boolean`, `Date32`, `DateTime64(P[, 'TZ'])`, `Decimal128(S)` / `Decimal(P, S)`,
//! а также обёртки `Nullable(T)`, `LowCardinality(T)` и `Array(T)`.

use std::fmt;

use crate::error::CodecError;

/// Ключ метаданных Arrow-поля, в котором сохраняется исходный тип ClickHouse.
///
/// Позволяет восстановить точный тип (`LowCardinality(String)`, `DateTime64(3, 'UTC')`)
/// при чтении Arrow IPC из WAL без обращения к schema registry.
pub const CH_TYPE_METADATA_KEY: &str = "rouse:ch_type";

/// Представление типа ClickHouse.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChType {
    /// Беззнаковое 8-битное целое.
    UInt8,
    /// Беззнаковое 16-битное целое.
    UInt16,
    /// Беззнаковое 32-битное целое.
    UInt32,
    /// Беззнаковое 64-битное целое.
    UInt64,
    /// Знаковое 8-битное целое.
    Int8,
    /// Знаковое 16-битное целое.
    Int16,
    /// Знаковое 32-битное целое.
    Int32,
    /// Знаковое 64-битное целое.
    Int64,
    /// 32-битное число с плавающей точкой.
    Float32,
    /// 64-битное число с плавающей точкой.
    Float64,
    /// Логический тип (`Bool` / `Boolean`).
    Boolean,
    /// Строка переменной длины.
    String,
    /// Строка фиксированной длины `N` байт.
    FixedString(usize),
    /// Календарная дата (дни с 1970-01-01).
    Date32,
    /// Дата/время с фиксированной точностью `0..=9` и опциональной таймзоной.
    DateTime64 {
        /// Число знаков после запятой (`0..=9`).
        precision: u8,
        /// Имя таймзоны (например, `UTC`).
        timezone: Option<String>,
    },
    /// Десятичное число фиксированной точности (`1..=38` знаков, `0..=precision` после запятой).
    Decimal128 {
        /// Общее число значащих цифр (`1..=38`).
        precision: u8,
        /// Масштаб (`0..=precision`).
        scale: u8,
    },
    /// Nullable-обёртка.
    Nullable(Box<ChType>),
    /// Словарь низкой кардинальности.
    LowCardinality(Box<ChType>),
    /// Массив значений.
    Array(Box<ChType>),
}

impl ChType {
    /// Разбирает строковое представление типа ClickHouse.
    pub fn parse(input: &str) -> Result<Self, CodecError> {
        let mut parser = Parser {
            src: input.as_bytes(),
            pos: 0,
        };
        let ty = parser.parse_type(0)?;
        parser.skip_ws();
        if parser.pos != parser.src.len() {
            return Err(parser.error("неожиданный хвост в типе ClickHouse"));
        }
        Ok(ty)
    }

    /// Возвращает `true`, если тип допускает `NULL` (с учётом `Nullable` и `LowCardinality(Nullable(_))`).
    pub fn is_nullable(&self) -> bool {
        match self {
            Self::Nullable(_) => true,
            Self::LowCardinality(inner) => inner.is_nullable(),
            _ => false,
        }
    }

    /// Возвращает базовый тип без внешней обёртки `Nullable`.
    pub fn remove_nullable(&self) -> &Self {
        match self {
            Self::Nullable(inner) => inner.remove_nullable(),
            other => other,
        }
    }

    /// Возвращает базовый тип без `Nullable` и `LowCardinality`.
    pub fn leaf_type(&self) -> &Self {
        match self {
            Self::Nullable(inner) | Self::LowCardinality(inner) => inner.leaf_type(),
            other => other,
        }
    }
}

impl fmt::Display for ChType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UInt8 => f.write_str("UInt8"),
            Self::UInt16 => f.write_str("UInt16"),
            Self::UInt32 => f.write_str("UInt32"),
            Self::UInt64 => f.write_str("UInt64"),
            Self::Int8 => f.write_str("Int8"),
            Self::Int16 => f.write_str("Int16"),
            Self::Int32 => f.write_str("Int32"),
            Self::Int64 => f.write_str("Int64"),
            Self::Float32 => f.write_str("Float32"),
            Self::Float64 => f.write_str("Float64"),
            Self::Boolean => f.write_str("Bool"),
            Self::String => f.write_str("String"),
            Self::FixedString(n) => write!(f, "FixedString({n})"),
            Self::Date32 => f.write_str("Date32"),
            Self::DateTime64 {
                precision,
                timezone,
            } => {
                if let Some(tz) = timezone {
                    write!(f, "DateTime64({precision}, '{}')", tz.replace('\'', "\\'"))
                } else {
                    write!(f, "DateTime64({precision})")
                }
            }
            Self::Decimal128 { precision, scale } => write!(f, "Decimal({precision}, {scale})"),
            Self::Nullable(inner) => write!(f, "Nullable({inner})"),
            Self::LowCardinality(inner) => write!(f, "LowCardinality({inner})"),
            Self::Array(inner) => write!(f, "Array({inner})"),
        }
    }
}

struct Parser<'a> {
    src: &'a [u8],
    pos: usize,
}

impl<'a> Parser<'a> {
    fn error(&self, msg: &str) -> CodecError {
        CodecError::CompileSchema {
            id: rouse_core::SchemaId(0),
            reason: format!("некорректный тип ClickHouse на позиции {}: {msg}", self.pos),
        }
    }

    fn skip_ws(&mut self) {
        while self.pos < self.src.len() && self.src[self.pos].is_ascii_whitespace() {
            self.pos += 1;
        }
    }

    fn eat_char(&mut self, ch: u8) -> bool {
        self.skip_ws();
        if self.pos < self.src.len() && self.src[self.pos] == ch {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn expect_char(&mut self, ch: u8) -> Result<(), CodecError> {
        if self.eat_char(ch) {
            Ok(())
        } else {
            Err(self.error(&format!("ожидался символ {:?}", char::from(ch))))
        }
    }

    fn parse_ident(&mut self) -> Result<&'a str, CodecError> {
        self.skip_ws();
        let start = self.pos;
        while self.pos < self.src.len()
            && (self.src[self.pos].is_ascii_alphanumeric() || self.src[self.pos] == b'_')
        {
            self.pos += 1;
        }
        if start == self.pos {
            return Err(self.error("ожидалось имя типа"));
        }
        std::str::from_utf8(&self.src[start..self.pos])
            .map_err(|_| self.error("имя типа не является UTF-8"))
    }

    fn parse_u32(&mut self) -> Result<u32, CodecError> {
        self.skip_ws();
        let start = self.pos;
        while self.pos < self.src.len() && self.src[self.pos].is_ascii_digit() {
            self.pos += 1;
        }
        if start == self.pos {
            return Err(self.error("ожидалось неотрицательное число"));
        }
        let text = std::str::from_utf8(&self.src[start..self.pos])
            .map_err(|_| self.error("некорректное число"))?;
        text.parse::<u32>()
            .map_err(|_| self.error("число превысило u32"))
    }

    fn parse_quoted(&mut self) -> Result<String, CodecError> {
        self.expect_char(b'\'')?;
        let mut out = String::new();
        while self.pos < self.src.len() {
            let b = self.src[self.pos];
            self.pos += 1;
            match b {
                b'\'' => return Ok(out),
                b'\\' if self.pos < self.src.len() => {
                    let next = self.src[self.pos];
                    self.pos += 1;
                    out.push(char::from(next));
                }
                _ => out.push(char::from(b)),
            }
        }
        Err(self.error("незакрытая строка в таймзоне"))
    }

    fn parse_type(&mut self, depth: usize) -> Result<ChType, CodecError> {
        if depth > 32 {
            return Err(self.error("слишком глубокая вложенность типов"));
        }
        let name = self.parse_ident()?;
        match name {
            "UInt8" => Ok(ChType::UInt8),
            "UInt16" => Ok(ChType::UInt16),
            "UInt32" => Ok(ChType::UInt32),
            "UInt64" => Ok(ChType::UInt64),
            "Int8" => Ok(ChType::Int8),
            "Int16" => Ok(ChType::Int16),
            "Int32" => Ok(ChType::Int32),
            "Int64" => Ok(ChType::Int64),
            "Float32" => Ok(ChType::Float32),
            "Float64" => Ok(ChType::Float64),
            "Bool" | "Boolean" => Ok(ChType::Boolean),
            "String" => Ok(ChType::String),
            "Date32" => Ok(ChType::Date32),
            "FixedString" => {
                self.expect_char(b'(')?;
                let n = self.parse_u32()?;
                self.expect_char(b')')?;
                if n == 0 {
                    return Err(self.error("FixedString(0) не поддерживается"));
                }
                Ok(ChType::FixedString(usize::try_from(n).map_err(|_| {
                    self.error("размер FixedString превысил usize")
                })?))
            }
            "DateTime64" => {
                self.expect_char(b'(')?;
                let precision = self.parse_u32()?;
                if precision > 9 {
                    return Err(self.error("точность DateTime64 должна быть в диапазоне 0..=9"));
                }
                let precision = u8::try_from(precision).map_err(|_| self.error("precision > 9"))?;
                let timezone = if self.eat_char(b',') {
                    Some(self.parse_quoted()?)
                } else {
                    None
                };
                self.expect_char(b')')?;
                Ok(ChType::DateTime64 {
                    precision,
                    timezone,
                })
            }
            "Decimal128" | "Decimal" => {
                self.expect_char(b'(')?;
                let first = self.parse_u32()?;
                let (precision, scale) = if name == "Decimal128" {
                    self.expect_char(b')')?;
                    if first > 38 {
                        return Err(self.error("масштаб Decimal128 должен быть в диапазоне 0..=38"));
                    }
                    let scale = u8::try_from(first).map_err(|_| self.error("scale > u8"))?;
                    (38u8, scale)
                } else {
                    self.expect_char(b',')?;
                    let scale = self.parse_u32()?;
                    self.expect_char(b')')?;
                    if !(1..=38).contains(&first) || scale > first {
                        return Err(self.error("Decimal(P, S) требует 1 <= P <= 38 и 0 <= S <= P"));
                    }
                    (first as u8, scale as u8)
                };
                Ok(ChType::Decimal128 { precision, scale })
            }
            "Nullable" => {
                self.expect_char(b'(')?;
                let inner = self.parse_type(depth + 1)?;
                self.expect_char(b')')?;
                if inner.is_nullable() {
                    return Err(self.error("вложенный Nullable(Nullable(T)) запрещён в ClickHouse"));
                }
                Ok(ChType::Nullable(Box::new(inner)))
            }
            "LowCardinality" => {
                self.expect_char(b'(')?;
                let inner = self.parse_type(depth + 1)?;
                self.expect_char(b')')?;
                Ok(ChType::LowCardinality(Box::new(inner)))
            }
            "Array" => {
                self.expect_char(b'(')?;
                let inner = self.parse_type(depth + 1)?;
                self.expect_char(b')')?;
                Ok(ChType::Array(Box::new(inner)))
            }
            other => Err(self.error(&format!("неподдерживаемый тип {other:?}"))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_and_normalizes_clickhouse_types() {
        assert_eq!(ChType::parse("UInt64").unwrap(), ChType::UInt64);
        assert_eq!(
            ChType::parse("LowCardinality( String )")
                .unwrap()
                .to_string(),
            "LowCardinality(String)"
        );
        assert_eq!(
            ChType::parse("Nullable(DateTime64(3, 'UTC'))")
                .unwrap()
                .to_string(),
            "Nullable(DateTime64(3, 'UTC'))"
        );
        assert_eq!(
            ChType::parse("Decimal128(2)").unwrap(),
            ChType::Decimal128 {
                precision: 38,
                scale: 2
            }
        );
        assert_eq!(
            ChType::parse("Decimal128(0)").unwrap(),
            ChType::Decimal128 {
                precision: 38,
                scale: 0
            }
        );
        assert_eq!(
            ChType::parse("Array(Nullable(Int32))").unwrap().to_string(),
            "Array(Nullable(Int32))"
        );
        assert!(ChType::is_nullable(
            &ChType::parse("Nullable(UInt8)").unwrap()
        ));
        assert!(ChType::is_nullable(
            &ChType::parse("LowCardinality(Nullable(String))").unwrap()
        ));
    }

    #[test]
    fn rejects_invalid_types() {
        for bad in [
            "",
            "UInt128",
            "FixedString(0)",
            "DateTime64(10)",
            "Decimal(0, 0)",
            "Decimal(39, 0)",
            "Decimal(10, 11)",
            "Decimal128(39)",
            "Nullable(Nullable(UInt8))",
            "Array(UInt8",
            "Int64 extra",
        ] {
            assert!(ChType::parse(bad).is_err(), "ожидалась ошибка для {bad:?}");
        }
    }
}
