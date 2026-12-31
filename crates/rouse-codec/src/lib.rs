//! Контракты схем, декодеров и трансформаций Rouse 2.0.
//!
//! - [`Decoder`] связывает неизменяемую скомпилированную схему с колоночным батчем без
//!   обращения в schema registry на каждую запись;
//! - [`Transform`] — скомпилированная программа с явными лимитами по времени и памяти;
//! - опциональные возможности включаются фичами `arrow`, `schemas` и `vrl` без утяжеления
//!   минимальной сборки.

#![forbid(unsafe_code)]

mod decoder;
mod error;
mod schema;
mod transform;

pub mod ch_type;
pub mod confluent;
pub mod native_scan;

#[cfg(feature = "arrow")]
pub mod arrow;
#[cfg(feature = "clickhouse")]
pub mod clickhouse;
#[cfg(all(feature = "arrow", feature = "schemas"))]
mod raw_lines;
#[cfg(all(feature = "arrow", feature = "schemas"))]
pub mod rowbinary_decode;
#[cfg(feature = "vrl")]
pub mod vrl_transform;

pub use decoder::{Decoder, JsonLinesDecoder, RawBatchDecoder};
pub use error::{CodecError, TransformError};
#[cfg(all(feature = "arrow", feature = "schemas"))]
pub use raw_lines::decode_raw_lines_arrow;
#[cfg(all(feature = "arrow", feature = "schemas"))]
pub use rowbinary_decode::decode_rowbinary;
#[cfg(feature = "schemas")]
pub use schema::{
    AvroCompiledSchema, JsonCompiledSchema, ProtobufCompiledSchema, RegistrySchemaCompiler,
    compile_registry_proto, resolve_registry_message_name,
};
pub use schema::{CompiledSchema, InMemorySchemaCache, SchemaCompiler, SchemaRegistryCache};
pub use transform::{NoopTransform, Transform, TransformLimits};
