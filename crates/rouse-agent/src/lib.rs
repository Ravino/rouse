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
pub mod telemetry;

#[cfg(all(feature = "kafka", feature = "arrow", feature = "schemas"))]
pub use kafka_rdkafka::{
    ArrowIpcRecordDecoder, HttpSchemaRegistry, KafkaPullConfig, KafkaPullEngine, KafkaPullStats,
    KafkaRecordDecoder, KafkaSchemaRegistryRuntime, RegistryErrorKind, RegistryLookupKind,
    RegistrySchema, RegistrySchemaReference, SchemaRegistry, SchemaRegistryError,
};
#[cfg(feature = "kafka")]
pub use kafka_rdkafka::{
    KafkaAutoOffsetReset, KafkaBatchLimits, KafkaLagLimits, KafkaRdkafkaConfig, KafkaSaslMechanism,
    KafkaSchemaRegistryBasicAuth, KafkaSchemaRegistryConfig, KafkaSchemaWireFormat,
    KafkaSecurityConfig, KafkaSubjectNameStrategy, RdkafkaKafkaSource,
};
#[cfg(feature = "clickhouse")]
pub mod router;

#[cfg(feature = "clickhouse")]
pub use ch_http::{ClickHouseHttpConfig, ClickHouseHttpEgress, ClickHouseSummary};
pub use config::{
    AgentConfig, BundleFetcher, ConfigError, ConfigFormat, ConfigSource, ConfigWatch,
    ControlConfig, IngressConfig, KafkaAutoOffsetResetConfig, KafkaBatchLimitsConfig,
    KafkaLagLimitsConfig, KafkaPullEntryConfig, KafkaSaslMechanismConfig,
    KafkaSchemaRegistryBasicAuthDto, KafkaSchemaRegistryConfigDto, KafkaSchemaWireFormatConfig,
    KafkaSecurityConfigDto, KafkaSubjectNameStrategyConfig, LocalConfigSource, P2pSectionConfig,
    StaticConfigSource, UdpIngressConfig, validate_otel_config, verify_bundle_bytes,
};
#[cfg(feature = "clickhouse")]
pub use delivery::{DeliveryConfig, DeliveryLoop, DeliveryStats};
#[cfg(feature = "clickhouse")]
pub use edge::{
    AutoEgress, EdgeCapabilitiesInfo, EdgeClientTlsConfig, EdgeDiscovery, EdgeEgress,
    EdgeEgressConfig, EdgeTransport, EdgeTransportPreference,
};
pub use egress::{Egress, EgressBatch, EgressError, EgressTarget};
pub mod ingress;
#[cfg(feature = "clickhouse")]
pub use router::{
    CircuitBreakerConfig, CircuitState, DynEgress, NodeMetricsSnapshot, PoolMetricsSnapshot,
    ReplicaClientConfig, ReplicaClientFactory, RouteHandle, Router, RouterConfig, RouterEgress,
    RouterError, RouterMetricsSnapshot, WeightHysteresis, extract_arrow_shard_key,
    extract_ipc_shard_key, resolve_pinned_route,
};
