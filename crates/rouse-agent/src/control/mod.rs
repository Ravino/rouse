//! Control plane Rouse Agent 2.0: единый writer конфигурации, prepare до CAS, durable recovery.
//!
//! - [`ConfigManager`] сериализует local reload, remote apply и rollback;
//! - [`DiskBundleCache`] хранит immutable `blobs/<hex>` и `state.json` (`active`, `previous_known_good`, `prepared`);
//! - HTTP-транспорт доступен за фичей `control-http`, NATS — за `control-nats` (без типов `async_nats` в публичном API).

mod actor;
mod cache;
#[cfg(feature = "control-http")]
mod http;
#[cfg(feature = "control-nats")]
mod nats;

pub use actor::{
    AgentPreparer, ConfigManager, ConfigManagerHandle, ConfigManagerOptions, ControlReporter,
    LocalRouteContext, ManifestSource, ManifestWatch, PreparedRuntime, PreparedTransform,
    RecoveryMode, RuntimePreparer,
};
pub use cache::{
    BootstrapPaths, CacheState, CachedBundle, DiskBundleCache, bootstrap_sidecar_path,
    load_bootstrap_paths, save_bootstrap_paths,
};
#[cfg(feature = "control-http")]
pub use http::{HttpBundleFetcher, HttpControlReporter, HttpManifestSource, HttpTransportConfig};
#[cfg(feature = "control-nats")]
pub use nats::{NatsControlConfig, NatsControlPlane};
