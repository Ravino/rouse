//! Построчный декодер сырого текста (`raw` / `raw_lines`) в канонический Arrow `RecordBatch`.
//!
//! Разбор — простой позиционный split по `delimiter` без RFC4180-кавычек. Порядок значений
//! в строке = порядок `definition.columns`; `source_paths` — параллельный список исходных путей
//! той же длины (передаётся вызывающим кодом для явного согласования списка колонок).

use std::collections::HashSet;

use arrow_array::{ArrayRef, RecordBatch};

use crate::arrow::{ColumnBuilder, ScalarValue, arrow_schema_for};
use crate::ch_type::ChType;
use crate::error::CodecError;
use rouse_core::SchemaDefinition;

/// Декодирует текстовые строки в Arrow `RecordBatch` по маппингу `definition`.
///
/// Порядок значений в каждой непустой строке = порядок `definition.columns` (параллельно
/// `source_paths`, длина которого обязана совпадать). Значения `trim()`'ятся (включая `String`);
/// `\N` даёт `NULL` только для nullable-полей (`nullable` в маппинге или `Nullable(...)` в типе),
/// для не-nullable колонки `\N` — ошибка [`CodecError::Validation`]. Пустые строки (после `trim`)
/// пропускаются. CSV-кавычки и экранирование разделителя не поддерживаются.
pub fn decode_raw_lines_arrow(
    definition: &SchemaDefinition,
    source_paths: &[String],
    delimiter: char,
    payload: &[u8],
) -> Result<RecordBatch, CodecError> {
    if definition.columns.is_empty() || definition.columns.len() != source_paths.len() {
        return Err(CodecError::Validation(format!(
            "число колонок raw ({}) должно быть >= 1 и равняться числу source_paths ({})",
            definition.columns.len(),
            source_paths.len()
        )));
    }
    if delimiter == '\0' || delimiter == '\r' || delimiter == '\n' {
        return Err(CodecError::Validation(
            "недопустимый разделитель raw-строки".to_owned(),
        ));
    }
    let text = std::str::from_utf8(payload)
        .map_err(|_| CodecError::Decode("raw payload не является валидным UTF-8".to_owned()))?;
    let schema = arrow_schema_for(definition)?;

    let mut names = HashSet::with_capacity(definition.columns.len());
    let mut builders = Vec::with_capacity(definition.columns.len());
    let mut ch_types = Vec::with_capacity(definition.columns.len());
    for col in &definition.columns {
        if !names.insert(col.ch_column.as_str()) {
            return Err(CodecError::Validation(format!(
                "дублирующаяся колонка {:?} в raw маппинге",
                col.ch_column
            )));
        }
        let ch_type = ChType::parse(&col.ch_type)?;
        builders.push(ColumnBuilder::new(&ch_type)?);
        ch_types.push(ch_type);
    }

    for (line_no, raw_line) in text.lines().enumerate() {
        let line = raw_line.strip_suffix('\r').unwrap_or(raw_line);
        if line.trim().is_empty() {
            continue;
        }
        let parts: Vec<&str> = line.split(delimiter).collect();
        if parts.len() != definition.columns.len() {
            return Err(CodecError::Validation(format!(
                "строка {}: число полей {} не совпадает с числом колонок {}",
                line_no + 1,
                parts.len(),
                definition.columns.len()
            )));
        }
        for (idx, ((part, col), ch_type)) in parts
            .iter()
            .zip(definition.columns.iter())
            .zip(ch_types.iter())
            .enumerate()
        {
            let trimmed = part.trim();
            let is_nullable = col.nullable || ch_type.is_nullable();
            let value = raw_scalar(trimmed, ch_type, is_nullable).map_err(|err| match err {
                CodecError::Validation(msg) => CodecError::Validation(format!(
                    "строка {}, колонка {:?}: {msg}",
                    line_no + 1,
                    col.ch_column
                )),
                other => other,
            })?;
            builders[idx].push(value)?;
        }
    }

    let columns: Vec<ArrayRef> = builders
        .into_iter()
        .zip(schema.fields())
        .map(|(builder, field)| builder.finish(field))
        .collect::<Result<_, _>>()?;
    RecordBatch::try_new(schema, columns).map_err(|err| CodecError::Decode(err.to_string()))
}

fn raw_scalar<'a>(
    text: &'a str,
    ch_type: &ChType,
    is_nullable: bool,
) -> Result<ScalarValue<'a>, CodecError> {
    if text == "\\N" {
        if is_nullable {
            return Ok(ScalarValue::Null);
        }
        return Err(CodecError::Validation(
            "\\N (NULL) недопустим для не-nullable колонки".to_owned(),
        ));
    }
    match ch_type.leaf_type() {
        ChType::Boolean => {
            let lower = text.to_ascii_lowercase();
            match lower.as_str() {
                "true" | "1" => Ok(ScalarValue::Bool(true)),
                "false" | "0" => Ok(ScalarValue::Bool(false)),
                _ => Err(CodecError::Validation(format!(
                    "не удалось разобрать {text:?} как Boolean"
                ))),
            }
        }
        ChType::Array(_) => Err(CodecError::Validation(
            "колонки Array не поддерживаются в raw-формате".to_owned(),
        )),
        _ => Ok(ScalarValue::Str(text)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{
        Array, BooleanArray, Decimal128Array, Float64Array, Int64Array, StringArray, UInt32Array,
    };
    use rouse_core::{ColumnMapping, Generation, SchemaFormat, SchemaId};

    fn mapping(source: &str, target: &str, ty: &str, nullable: bool) -> ColumnMapping {
        ColumnMapping {
            source_path: source.to_owned(),
            ch_column: target.to_owned(),
            ch_type: ty.to_owned(),
            nullable,
        }
    }

    fn definition(cols: Vec<ColumnMapping>) -> SchemaDefinition {
        SchemaDefinition {
            id: SchemaId(1),
            generation: Generation::INITIAL,
            format: SchemaFormat::JsonSchema,
            subject: "raw-test".to_owned(),
            version: 1,
            definition: "{}".to_owned(),
            columns: cols,
        }
    }

    #[test]
    fn decodes_all_scalar_types_and_nullable() {
        let def = definition(vec![
            mapping("id", "id", "UInt32", false),
            mapping("cnt", "cnt", "Int64", false),
            mapping("rate", "rate", "Float64", false),
            mapping("ok", "ok", "Boolean", false),
            mapping("name", "name", "String", false),
            mapping("price", "price", "Decimal(9,2)", false),
            mapping("opt", "opt", "Nullable(Int32)", true),
        ]);
        let paths: Vec<String> = def.columns.iter().map(|c| c.source_path.clone()).collect();
        let input = b" 42 , -7 , 3.5 , true , hello world , 12.34 , 99\r\n\n100, 8, 1.25, 0, x, 0.50, \\N\n";
        let batch = decode_raw_lines_arrow(&def, &paths, ',', input).unwrap();
        assert_eq!(batch.num_rows(), 2);
        assert_eq!(batch.num_columns(), 7);
        assert_eq!(
            batch
                .column(0)
                .as_any()
                .downcast_ref::<UInt32Array>()
                .unwrap()
                .value(0),
            42
        );
        assert_eq!(
            batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(1),
            8
        );
        assert_eq!(
            batch
                .column(2)
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .value(0),
            3.5
        );
        let bools = batch
            .column(3)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        assert!(bools.value(0));
        assert!(!bools.value(1));
        assert_eq!(
            batch
                .column(4)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "hello world"
        );
        assert_eq!(
            batch
                .column(5)
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .unwrap()
                .value(0),
            1234
        );
        let opt = batch
            .column(6)
            .as_any()
            .downcast_ref::<arrow_array::Int32Array>()
            .unwrap();
        assert_eq!(opt.value(0), 99);
        assert!(opt.is_null(1));
    }

    #[test]
    fn rejects_non_nullable_null_and_field_count_mismatch() {
        let def = definition(vec![
            mapping("a", "A", "Int64", false),
            mapping("b", "B", "String", true),
        ]);
        let paths: Vec<String> = def.columns.iter().map(|c| c.source_path.clone()).collect();
        let batch = decode_raw_lines_arrow(&def, &paths, ',', b"1,\\N\n").unwrap();
        assert!(batch.column(1).is_null(0));
        assert!(matches!(
            decode_raw_lines_arrow(&def, &paths, ',', b"\\N,ok\n"),
            Err(CodecError::Validation(_))
        ));
        assert!(matches!(
            decode_raw_lines_arrow(&def, &paths, ',', b"1\n"),
            Err(CodecError::Validation(_))
        ));
        assert!(matches!(
            decode_raw_lines_arrow(&def, &paths[..1], ',', b"1,2\n"),
            Err(CodecError::Validation(_))
        ));
    }

    #[test]
    fn column_order_follows_definition_columns() {
        let def = definition(vec![
            mapping("b", "B", "String", false),
            mapping("a", "A", "UInt64", false),
        ]);
        let paths: Vec<String> = def.columns.iter().map(|c| c.source_path.clone()).collect();
        let batch = decode_raw_lines_arrow(&def, &paths, ',', b" left , 77\n").unwrap();
        assert_eq!(batch.schema().field(0).name(), "B");
        assert_eq!(batch.schema().field(1).name(), "A");
        assert_eq!(
            batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "left"
        );
    }
}
