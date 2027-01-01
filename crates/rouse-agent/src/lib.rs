//! Rouse Agent 2.0: приём записей, локальный Outbox до ACK и асинхронная доставка.
//!
//! Публичные контракты M7:
//! - [`Egress`] — отправка неизменяемого батча напрямую в ClickHouse HTTP или через Rouse Edge;
//! - [`ConfigSource`] / [`LocalConfigSource`] — локальный TOML/YAML по умолчанию с атомарным
//!   переключением [`RuntimeSnapshot`] и fencing;
//! - [`BundleFetcher`] — опциональный fetch content-addressed бандла по доверенному BLAKE3;
//! - `KafkaSource` (фича `kafka`) — изолированный pull-контракт без типов `rdkafka` наружу.

#![forbid(unsafe_code)]

#[cfg(feature = "clickhouse")]
pub mod ch_http;
mod config;
#[cfg(feature = "control-http")]
pub use control::HttpTransportConfig;
#[cfg(feature = "control-nats")]
pub use control::NatsControlConfig;
pub mod control;
#[cfg(feature = "clickhouse")]
pub mod delivery;
#[cfg(feature = "clickhouse")]
pub mod edge;
mod egress;
#[cfg(feature = "kafka")]
pub mod kafka;
#[cfg(feature = "kafka")]
mod kafka_rdkafka;
#[cfg(feature = "p2p")]
pub mod p2p;
#[cfg(all(feature = "arrow", feature = "schemas"))]
pub mod schema_registry;
#[cfg(any(feature = "kafka", all(feature = "arrow", feature = "schemas")))]
mod sr_config;
#[cfg(all(feature = "arrow", feature = "schemas"))]
pub(crate) mod sr_decoder;
pub mod telemetry;

#[cfg(all(feature = "arrow", feature = "schemas"))]
pub use schema_registry::{
    HttpSchemaRegistry, RegistryErrorKind, RegistryLookupKind, RegistrySchema,
    RegistrySchemaReference, SchemaRegistry, SchemaRegistryError,
};
#[cfg(any(feature = "kafka", all(feature = "arrow", feature = "schemas")))]
pub use sr_config::{
    KafkaSchemaRegistryBasicAuth, KafkaSchemaRegistryConfig, KafkaSchemaWireFormat,
    KafkaSubjectNameStrategy,
};

#[cfg(all(feature = "kafka", feature = "arrow", feature = "schemas"))]
pub use kafka_rdkafka::{
    ArrowIpcRecordDecoder, KafkaPullConfig, KafkaPullEngine, KafkaPullStats, KafkaRecordDecoder,
    KafkaSchemaRegistryRuntime,
};
#[cfg(feature = "kafka")]
pub use kafka_rdkafka::{
    KafkaAutoOffsetReset, KafkaBatchLimits, KafkaLagLimits, KafkaRdkafkaConfig, KafkaSaslMechanism,
    KafkaSecurityConfig, RdkafkaKafkaSource,
};
#[cfg(feature = "clickhouse")]
pub mod router;

#[cfg(feature = "clickhouse")]
pub use ch_http::{ClickHouseHttpConfig, ClickHouseHttpEgress, ClickHouseSummary};
pub use config::{
    AgentConfig, BatchingConfig, BundleFetcher, ClickHouseSectionConfig, ConfigCheckReport,
    ConfigError, ConfigFormat, ConfigIssue, ConfigSource, ConfigSourceMode, ConfigWatch,
    ControlConfig, EdgeTransportPreference, IngressConfig, KafkaAutoOffsetResetConfig,
    KafkaBatchLimitsConfig, KafkaLagLimitsConfig, KafkaPullEntryConfig, KafkaPullFormatConfig,
    KafkaSaslMechanismConfig, KafkaSchemaRegistryBasicAuthDto, KafkaSchemaRegistryConfigDto,
    KafkaSchemaWireFormatConfig, KafkaSecurityConfigDto, KafkaSubjectNameStrategyConfig,
    LintReport, LocalConfigSource, MemoryStoreConfig, P2pSectionConfig, StaticConfigSource,
    UdpIngressConfig, bootstrap_paths_for_config, default_listen_http, default_outbox_dir,
    lint_agent_config, lint_config_text, local_route_context_from_config, quarantine_config_file,
    resolve_fallback_paths, validate_otel_config, validate_startup_sections, verify_bundle_bytes,
};
#[cfg(feature = "clickhouse")]
pub use delivery::{DeliveryConfig, DeliveryLoop, DeliveryStats, run_memory_dlq_drainer};
#[cfg(feature = "clickhouse")]
pub use edge::{
    AutoEgress, EdgeCapabilitiesInfo, EdgeClientTlsConfig, EdgeDiscovery, EdgeEgress,
    EdgeEgressConfig, EdgeTransport,
};
pub use egress::{Egress, EgressBatch, EgressError, EgressTarget, InsertFormat};
pub mod ingress;
#[cfg(feature = "clickhouse")]
pub use router::{
    CircuitBreakerConfig, CircuitState, DynEgress, NodeMetricsSnapshot, PoolMetricsSnapshot,
    ReplicaClientConfig, ReplicaClientFactory, RouteHandle, Router, RouterConfig, RouterEgress,
    RouterError, RouterMetricsSnapshot, WeightHysteresis, extract_arrow_shard_key,
    extract_ipc_shard_key, resolve_pinned_route,
};
