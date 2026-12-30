//! Приватная реализация [`KafkaSource`](crate::kafka::KafkaSource) на `rdkafka` (M12).

mod actor;
mod backend;
mod config;
#[cfg(all(feature = "arrow", feature = "schemas"))]
mod dedup;
#[cfg(all(feature = "arrow", feature = "schemas"))]
mod pipeline;
#[cfg(all(feature = "arrow", feature = "schemas"))]
mod trace;

pub use actor::RdkafkaKafkaSource;
pub use config::{
    KafkaAutoOffsetReset, KafkaBatchLimits, KafkaLagLimits, KafkaRdkafkaConfig, KafkaSaslMechanism,
    KafkaSecurityConfig,
};
#[cfg(all(feature = "arrow", feature = "schemas"))]
pub use pipeline::{
    ArrowIpcRecordDecoder, KafkaPullConfig, KafkaPullEngine, KafkaPullStats, KafkaRecordDecoder,
    KafkaSchemaRegistryRuntime,
};
