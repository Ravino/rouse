//! Нейтральные доменные типы и контракты Rouse 2.0.
//!
//! Крейт находится в основании графа зависимостей и не зависит от остальных крейтов workspace:
//! - [`id`] — [`BatchId`], [`BundleHash`], [`SchemaId`], [`Generation`];
//! - [`batch`] — неизменяемые метаданные батча и [`DeliveryAck`];
//! - [`route`] — декларативные маршруты (`default pool`, explicit `@N`, опциональный hash);
//! - [`schema`] — неизменяемые схемы и маппинг колонок ClickHouse;
//! - [`snapshot`] — атомарная публикация [`RuntimeSnapshot`] через `arc-swap` с fencing;
//! - [`control`] — типы и контракты Control plane ([`BundleManifest`], [`DesiredManifest`],
//!   [`ApplyReport`], [`RolloutStatus`]) без I/O-зависимостей;
//! - [`feedback`] — локальная адаптивная статистика узлов [`NodeFeedback`];
//! - [`trace`] — нейтральный W3C [`TraceContext`] без зависимости от OTel SDK.

#![forbid(unsafe_code)]

mod batch;
mod control;
mod error;
mod feedback;
mod id;
pub mod overlay;
mod route;
mod schema;
mod snapshot;
pub mod trace;

pub use trace::{TraceContext, TraceContextError};

pub use batch::{
    AckStatus, BatchMetadata, Compression, CreditGrant, DeliveryAck, PayloadFormat, RouteTarget,
};
pub use control::{
    ApplyReport, ApplyState, BundleManifest, CohortProgress, DesiredManifest, MAX_DETAIL_CHARS,
    MAX_TARGET_COHORTS, RolloutPhase, RolloutStatus, sanitize_detail, validate_detail,
};
pub use error::{BalanceError, CoreError, ManifestError, RouteError, SnapshotError};
pub use feedback::{BalancePolicy, NodeFeedback, NodeStats, RequestOutcome};
pub use id::{BatchId, BundleHash, Generation, SchemaId};
pub use overlay::{BatchingOverlay, ConfigOverlay};
pub use route::{
    MissingHashKeyPolicy, PinnedRoute, PoolConfig, PushSchemaRouteConfig, PushWireFormat,
    ReplicaConfig, ResolvedRoute, RouteBatchingOverride, RouteDurability, RouteSnapshot,
    ShardKeyValue, ShardPolicy, StorageBackend, StreamRoute, TimeUnit, bucket_for_values,
    deserialize_unique_stream_routes, encode_shard_key, normalize_endpoint, shard_key_bucket,
};
pub use schema::{ColumnMapping, SchemaDefinition, SchemaFormat, SchemaSnapshot};
pub use snapshot::{MAX_CANONICAL_BUNDLE_BYTES, RuntimeSnapshot, SnapshotStore, TransformSpec};
