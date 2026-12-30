//! Тесты push-декодеров `rouse-codec`: RowBinary и JSON с `client_columns`.

#![cfg(all(feature = "arrow", feature = "schemas"))]

use arrow_array::{Array, Int64Array, StringArray, UInt32Array};
use rouse_codec::arrow::arrow_schema_for;
use rouse_codec::{CodecError, JsonCompiledSchema, decode_rowbinary};
use rouse_core::{ColumnMapping, Generation, SchemaDefinition, SchemaFormat, SchemaId};

fn mapping(source: &str, target: &str, ty: &str, nullable: bool) -> ColumnMapping {
    ColumnMapping {
        source_path: source.to_owned(),
        ch_column: target.to_owned(),
        ch_type: ty.to_owned(),
        nullable,
    }
}

fn json_def(cols: Vec<ColumnMapping>) -> SchemaDefinition {
    SchemaDefinition {
        id: SchemaId(7),
        generation: Generation::INITIAL,
        format: SchemaFormat::JsonSchema,
        subject: "push-json".to_owned(),
        version: 1,
        definition: r#"{"type":"object"}"#.to_owned(),
        columns: cols,
    }
}

#[test]
fn json_named_with_client_columns_checks_presence_and_reorders() {
    let def = json_def(vec![
        mapping("id", "id", "UInt32", false),
        mapping("user.name", "name", "String", false),
        mapping("opt", "opt", "Nullable(String)", true),
    ]);
    let schema = JsonCompiledSchema::from_definition(&def).unwrap();
    // Клиентский порядок отличается от порядка mapping; ordered_def сохраняет порядок клиента.
    let ordered = json_def(vec![def.columns[1].clone(), def.columns[0].clone()]);
    let cols = vec!["name".to_owned(), "id".to_owned()];
    let batch = schema
        .decode_arrow_with_columns(
            &ordered,
            Some(&cols),
            br#"{"id": 5, "user": {"name": "bob"}, "extra": 1}"#
                .to_vec()
                .as_slice(),
        )
        .unwrap();
    assert_eq!(batch.num_rows(), 1);
    assert_eq!(batch.schema().field(0).name(), "name");
    assert_eq!(batch.schema().field(1).name(), "id");
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "bob"
    );

    // Отсутствие ключа даже для Nullable колонки -> missing_column (Decode -> 400).
    let cols_all = vec!["id".to_owned(), "name".to_owned(), "opt".to_owned()];
    let err = schema
        .decode_arrow_with_columns(&def, Some(&cols_all), br#"{"id":1,"user":{"name":"a"}}"#)
        .unwrap_err();
    assert!(matches!(err, CodecError::Decode(ref m) if m.starts_with("missing_column:")));

    // Явный null для не-nullable -> 400-класс ошибки (Decode с null_value).
    let err = schema
        .decode_arrow_with_columns(
            &def,
            Some(&cols_all),
            br#"{"id":null,"user":{"name":"a"},"opt":null}"#,
        )
        .unwrap_err();
    assert!(matches!(err, CodecError::Decode(ref m) if m.starts_with("null_value:")));

    // Явный null для Nullable колонки допустим.
    let ok = schema
        .decode_arrow_with_columns(
            &def,
            Some(&cols_all),
            br#"{"id":1,"user":{"name":"a"},"opt":null}"#,
        )
        .unwrap();
    assert!(ok.column(2).is_null(0));
}

#[test]
fn json_positional_arrays_follow_client_order() {
    // mapping в шаблоне идёт (id, name), клиент прислал колонки (name, id) и массивы ["x", 10].
    let def = json_def(vec![
        mapping("id", "id", "UInt32", false),
        mapping("name", "name", "String", false),
    ]);
    let ordered = json_def(vec![def.columns[1].clone(), def.columns[0].clone()]);
    let cols = vec!["name".to_owned(), "id".to_owned()];
    let schema = JsonCompiledSchema::from_definition(&def).unwrap();
    let batch = schema
        .decode_arrow_with_columns(&ordered, Some(&cols), br#"[["x", 10], ["y", 20]]"#)
        .unwrap();
    assert_eq!(batch.num_rows(), 2);
    assert_eq!(batch.schema().field(0).name(), "name");
    assert_eq!(batch.schema().field(1).name(), "id");
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(1),
        "y"
    );
    assert_eq!(
        batch
            .column(1)
            .as_any()
            .downcast_ref::<UInt32Array>()
            .unwrap()
            .value(0),
        10
    );

    // Без client_columns позиционные массивы запрещены (400 columns_required).
    let err = schema
        .decode_arrow_with_columns(&def, None, br#"[["x", 10]]"#)
        .unwrap_err();
    assert!(matches!(err, CodecError::Decode(ref m) if m.starts_with("columns_required:")));

    // Неверная длина массива -> columns_mismatch.
    let err = schema
        .decode_arrow_with_columns(&ordered, Some(&cols), br#"[["x"]]"#)
        .unwrap_err();
    assert!(matches!(err, CodecError::Decode(ref m) if m.starts_with("columns_mismatch:")));
}

#[test]
fn rowbinary_decodes_nullable_and_low_cardinality_and_arrays() {
    let def = json_def(vec![
        mapping("a", "A", "Int64", false),
        mapping("b", "B", "Nullable(UInt32)", true),
        mapping("c", "C", "LowCardinality(String)", false),
    ]);
    let schema = arrow_schema_for(&def).unwrap();
    let mut bytes = Vec::new();
    // строка 1: a = -3, b = null, c = "hi"
    bytes.extend_from_slice(&(-3i64).to_le_bytes());
    bytes.push(1);
    bytes.extend_from_slice(&[2, b'h', b'i']);
    // строка 2: a = 7, b = Some(9), c = "yo"
    bytes.extend_from_slice(&7i64.to_le_bytes());
    bytes.push(0);
    bytes.extend_from_slice(&9u32.to_le_bytes());
    bytes.extend_from_slice(&[2, b'y', b'o']);
    let batch = decode_rowbinary(&bytes, &schema).unwrap();
    assert_eq!(batch.num_rows(), 2);
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        -3
    );
    assert!(batch.column(1).is_null(0));
    assert_eq!(
        batch
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(1),
        "yo"
    );
}

#[cfg(feature = "clickhouse")]
mod roundtrip_props {
    use super::*;
    use proptest::prelude::*;
    use rouse_codec::clickhouse::encode_rowbinary;

    proptest! {
        #[test]
        fn rowbinary_roundtrip_random_rows(
            vals in proptest::collection::vec((any::<i64>(), any::<Option<u32>>()), 0..40)
        ) {
            let def = json_def(vec![
                mapping("i", "i", "Int64", false),
                mapping("n", "n", "Nullable(UInt32)", true),
            ]);
            let schema = arrow_schema_for(&def).unwrap();
            let mut raw = Vec::new();
            for (i, n) in &vals {
                raw.extend_from_slice(&i.to_le_bytes());
                match n {
                    Some(v) => { raw.push(0); raw.extend_from_slice(&v.to_le_bytes()); }
                    None => raw.push(1),
                }
            }
            let batch = decode_rowbinary(&raw, &schema).unwrap();
            prop_assert_eq!(batch.num_rows(), vals.len());

            let encoded = encode_rowbinary(&batch).unwrap();
            let again = decode_rowbinary(&encoded, &schema).unwrap();
            for (idx, (i, n)) in vals.iter().enumerate() {
                prop_assert_eq!(
                    again.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(idx),
                    *i
                );
                match n {
                    Some(v) => prop_assert_eq!(
                        again.column(1).as_any().downcast_ref::<UInt32Array>().unwrap().value(idx),
                        *v
                    ),
                    None => prop_assert!(again.column(1).is_null(idx)),
                }
            }
        }
    }
}
