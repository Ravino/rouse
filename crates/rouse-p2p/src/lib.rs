//! Опциональный P2P offload неизменяемых бандлов конфигурации Rouse 2.0.
//!
//! Крейт предоставляет транспортную инфраструктуру обмена проверенными BLAKE3-чанками
//! между узлами Rouse. P2P не является источником истины: доверенный manifest
//! получается через Control plane (HTTPS/NATS), а байты проверяются по `bundle_hash`.
//! Публичный API крейта не экспортирует типы `libp2p`.

#![forbid(unsafe_code)]

mod cache;
mod codec;
mod config;
mod error;
mod fetch;
mod node;
mod peer;
mod source;

pub use cache::{DEFAULT_VERIFIED_CACHE_BYTES, VerifiedBlobCache};
pub use config::{MAX_CHUNK_BYTES, MIN_CHUNK_BYTES, P2pConfig, P2pConfigError};
pub use error::P2pError;
pub use node::{P2pHandle, P2pNode, RunningP2pNode};
pub use source::{BundleSource, ChunkSlice};
