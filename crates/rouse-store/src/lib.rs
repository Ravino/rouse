//! Контракты локального Outbox/WAL, чекпоинтов, DLQ и переиспользуемых буферов Rouse 2.0.
//!
//! - [`Outbox`] фиксирует батч до выдачи durable ACK и продвигает чекпоинт только по
//!   непрерывному префиксу завершённых батчей (доставленных или переведённых в DLQ);
//! - [`BufferPool`] — ограниченный пул буферов с классами размеров и возвратом oversized-буферов
//!   аллокатору (без бессрочного роста capacity, как в Go `sync.Pool`).

#![forbid(unsafe_code)]

mod error;
mod memory;
mod outbox;
mod pool;
mod wal;

pub use error::OutboxError;
pub use memory::{InMemoryOutbox, OutboxCompletion};
pub use outbox::{
    BodyKind, Checkpoint, DlqEntry, DlqReason, Durability, NewOutboxEntry, Outbox, OutboxAck,
    OutboxCursor, OutboxEntry, ReadLimits, RecoveryState, TableQuota,
};
pub use pool::{BufferPool, BufferPoolConfig, PooledBuffer};
pub use wal::{WalConfig, WalOutbox, new_wal_entry};
