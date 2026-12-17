use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::error::SnapshotError;
use crate::id::{Generation, SchemaId};

/// Неизменяемый снимок скомпилированных схем на поколение.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemaSnapshot {
    /// Поколение схем.
    pub generation: Generation,
    /// Схемы по идентификатору.
    pub schemas: BTreeMap<SchemaId, SchemaDefinition>,
}

impl SchemaSnapshot {
    /// Проверяет схемы и возвращает определение по ID.
    pub fn get(&self, id: SchemaId) -> Result<&SchemaDefinition, SnapshotError> {
        self.schemas
            .get(&id)
            .ok_or(SnapshotError::UnknownSchema(id))
    }

    /// Валидирует ключи карты схем и маппинг колонок всех схем.
    pub fn validate(&self) -> Result<(), SnapshotError> {
        for (key, schema) in &self.schemas {
            if *key != schema.id {
                return Err(SnapshotError::SchemaIdMismatch {
                    key: *key,
                    definition: schema.id,
                });
            }
            schema.validate()?;
        }
        Ok(())
    }
}

/// Версионированное определение схемы, скомпилированное при prepare.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemaDefinition {
    /// Идентификатор схемы.
    pub id: SchemaId,
    /// Поколение внутри схемы.
    pub generation: Generation,
    /// Формат определения.
    pub format: SchemaFormat,
    /// Subject / имя схемы в registry или локальном конфиге.
    pub subject: String,
    /// Версия subject.
    pub version: u32,
    /// Каноническое текстовое или дескрипторное определение схемы.
    pub definition: String,
    /// Маппинг полей источника в колонки ClickHouse.
    pub columns: Vec<ColumnMapping>,
}

impl SchemaDefinition {
    /// Проверяет непустое определение и уникальность целевых колонок.
    pub fn validate(&self) -> Result<(), SnapshotError> {
        if self.definition.trim().is_empty() || self.columns.is_empty() {
            return Err(SnapshotError::Canonicalize(format!(
                "схема {:?} должна содержать определение и хотя бы одну колонку",
                self.subject
            )));
        }
        let mut names = std::collections::BTreeSet::new();
        for col in &self.columns {
            if col.source_path.is_empty()
                || col.ch_column.is_empty()
                || !names.insert(&col.ch_column)
            {
                return Err(SnapshotError::Canonicalize(format!(
                    "некорректный или повторяющийся маппинг колонки {:?} в схеме {:?}",
                    col.ch_column, self.subject
                )));
            }
        }
        Ok(())
    }
}

/// Поддерживаемые форматы схем.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SchemaFormat {
    /// Protocol Buffers.
    Protobuf,
    /// Apache Avro.
    Avro,
    /// JSON Schema.
    JsonSchema,
}

/// Отображение поля входного формата в типизированную колонку ClickHouse.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnMapping {
    /// Путь к полю в источнике (например, `user.id`).
    pub source_path: String,
    /// Имя колонки в ClickHouse.
    pub ch_column: String,
    /// Целевой тип ClickHouse (например, `UInt64`, `LowCardinality(String)`).
    pub ch_type: String,
    /// Допустимость `NULL`.
    pub nullable: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schema_rejects_duplicate_clickhouse_columns() {
        let schema = SchemaDefinition {
            id: SchemaId(1),
            generation: Generation::INITIAL,
            format: SchemaFormat::JsonSchema,
            subject: "events".to_owned(),
            version: 1,
            definition: "{}".to_owned(),
            columns: vec![
                ColumnMapping {
                    source_path: "a".to_owned(),
                    ch_column: "id".to_owned(),
                    ch_type: "UInt64".to_owned(),
                    nullable: false,
                },
                ColumnMapping {
                    source_path: "b".to_owned(),
                    ch_column: "id".to_owned(),
                    ch_type: "String".to_owned(),
                    nullable: true,
                },
            ],
        };
        assert!(schema.validate().is_err());
    }
}
