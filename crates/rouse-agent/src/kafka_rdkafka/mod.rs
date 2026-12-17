//! Приватная реализация [`KafkaSource`](crate::kafka::KafkaSource) на `rdkafka` (M12).

mod actor;
mod backend;
mod config;
#[cfg(all(feature = "arrow", feature = "schemas"))]
mod dedup;
#[cfg(all(feature = "arrow", feature = "schemas"))]
mod pipeline;
#[cfg(all(feature = "arrow", feature = "schemas"))]
pub(crate) mod schema_registry;
#[cfg(all(feature = "arrow", feature = "schemas"))]
mod trace;

pub use actor::RdkafkaKafkaSource;
pub use config::{
    KafkaAutoOffsetReset, KafkaBatchLimits, KafkaLagLimits, KafkaRdkafkaConfig, KafkaSaslMechanism,
    KafkaSchemaRegistryBasicAuth, KafkaSchemaRegistryConfig, KafkaSchemaWireFormat,
    KafkaSecurityConfig, KafkaSubjectNameStrategy,
};
#[cfg(all(feature = "arrow", feature = "schemas"))]
pub use pipeline::{
    ArrowIpcRecordDecoder, KafkaPullConfig, KafkaPullEngine, KafkaPullStats, KafkaRecordDecoder,
    KafkaSchemaRegistryRuntime,
};
#[cfg(all(feature = "arrow", feature = "schemas"))]
pub use schema_registry::{
    HttpSchemaRegistry, RegistryErrorKind, RegistryLookupKind, RegistrySchema,
    RegistrySchemaReference, SchemaRegistry, SchemaRegistryError,
};
