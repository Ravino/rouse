//! Изолированный контракт Kafka pull-источника (фича `kafka`).
//!
//! Наружу не экспортируются типы `rdkafka`/librdkafka: конкретная реализация (M12)
//! заменяется без изменения ядра агента. Auto-commit запрещён: offsets подтверждаются
//! вручную только после durable записи соответствующего микробатча в WAL.

use std::future::Future;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Партиция топика Kafka.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct KafkaPartition {
    /// Имя топика.
    pub topic: String,
    /// Номер партиции.
    pub partition: i32,
}

/// Смещение записи в партиции.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct KafkaOffset(pub i64);

/// Смещение для ручного коммита: позиция **следующей** записи, которую должен прочитать consumer.
///
/// Для записи с `offset = N` в Kafka коммитится `next_offset = N + 1`; при восстановлении
/// чтение продолжается с `next_offset`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KafkaCommitOffset {
    /// Партиция.
    pub partition: KafkaPartition,
    /// Смещение следующей записи для коммита.
    pub next_offset: KafkaOffset,
}

impl KafkaCommitOffset {
    /// Создаёт позицию коммита для следующей записи.
    pub fn new(
        partition: KafkaPartition,
        next_offset: KafkaOffset,
    ) -> Result<Self, KafkaSourceError> {
        if next_offset.0 < 0 {
            return Err(KafkaSourceError::InvalidOffset(next_offset));
        }
        Ok(Self {
            partition,
            next_offset,
        })
    }

    /// Вычисляет `next_offset = last_durable_offset + 1` после durable записи батча в WAL.
    pub fn after_record(
        partition: KafkaPartition,
        last_durable_offset: KafkaOffset,
    ) -> Result<Self, KafkaSourceError> {
        let next = last_durable_offset
            .0
            .checked_add(1)
            .filter(|value| *value >= 0)
            .ok_or(KafkaSourceError::OffsetOverflow)?;
        Ok(Self {
            partition,
            next_offset: KafkaOffset(next),
        })
    }
}

/// Назначение партиций конкретному экземпляру consumer group.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KafkaAssignment {
    /// Поколение rebalance (fencing-токен consumer group).
    pub generation: i32,
    /// Назначенные партиции.
    pub partitions: Vec<KafkaPartition>,
}

impl KafkaAssignment {
    /// Проверяет fencing-поколение перед операцией над партициями.
    pub fn check_generation(&self, expected: i32) -> Result<(), KafkaSourceError> {
        if self.generation != expected {
            return Err(KafkaSourceError::StaleGeneration {
                active: expected,
                candidate: self.generation,
            });
        }
        Ok(())
    }
}

/// Итог обработки отзыва партиций агентом.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RevocationOutcome {
    /// Все принятые до отзыва записи durably записаны в WAL; offsets можно коммитить.
    Appended,
    /// Append отменён до записи в WAL; offsets за незаписанный диапазон не коммитятся.
    Aborted,
}

/// Токен отзыва партиций с подтверждением завершения/отмены append.
///
/// Агент обязан вызвать [`Self::complete`] после сброса или отмены буферизованных записей
/// отозванных партиций. Если токен отброшен без подтверждения, источник считает отзыв
/// отменённым и не подтверждает новые offsets за агентом.
#[derive(Debug)]
pub struct KafkaRevocation {
    /// Отзываемое назначение (включая поколение rebalance).
    pub assignment: KafkaAssignment,
    completion: tokio::sync::oneshot::Sender<RevocationOutcome>,
}

impl KafkaRevocation {
    /// Создаёт токен для агента и ожидатель завершения для реализации источника.
    pub fn new(assignment: KafkaAssignment) -> (Self, RevocationWaiter) {
        let (tx, rx) = tokio::sync::oneshot::channel();
        (
            Self {
                assignment,
                completion: tx,
            },
            RevocationWaiter { rx },
        )
    }

    /// Подтверждает завершение (`Appended`) или отмену (`Aborted`) append.
    pub fn complete(self, outcome: RevocationOutcome) {
        let _ = self.completion.send(outcome);
    }
}

/// Сторона источника для ожидания решения агента по отозванным партициям.
#[derive(Debug)]
pub struct RevocationWaiter {
    rx: tokio::sync::oneshot::Receiver<RevocationOutcome>,
}

impl RevocationWaiter {
    /// Ожидает подтверждения; возвращает `Err(RevocationCancelled)` при дропе токена.
    pub async fn wait(self) -> Result<RevocationOutcome, RevocationCancelled> {
        self.rx.await.map_err(|_| RevocationCancelled)
    }
}

/// Токен отзыва отброшен агентом без явного решения (append прерван).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("подтверждение отзыва партиций отменено (токен отброшен)")]
pub struct RevocationCancelled;

/// Событие перебалансировки consumer group.
#[derive(Debug)]
pub enum RebalanceEvent {
    /// Партиции назначены агенту.
    Assigned(KafkaAssignment),
    /// Партиции отзываются: источник ждёт [`KafkaRevocation::complete`] перед освобождением.
    Revoked(KafkaRevocation),
}

/// Одна запись из Kafka.
#[derive(Debug, Clone)]
pub struct KafkaRecord {
    /// Партиция.
    pub partition: KafkaPartition,
    /// Смещение записи.
    pub offset: KafkaOffset,
    /// Ключ сообщения.
    pub key: Option<Bytes>,
    /// Полезная нагрузка.
    pub payload: Bytes,
    /// Временная метка брокера (Unix ms).
    pub timestamp_ms: Option<i64>,
    /// Заголовки сообщения.
    pub headers: Vec<(String, Bytes)>,
}

/// Событие источника: rebalance или порция записей из bounded-потока.
#[derive(Debug)]
pub enum KafkaSourceEvent {
    /// Событие назначения/отзыва партиций.
    Rebalance(RebalanceEvent),
    /// Порция записей.
    Records(Vec<KafkaRecord>),
}

/// Ошибки Kafka-источника.
#[derive(Debug, Error)]
pub enum KafkaSourceError {
    /// Ошибка брокера или протокола.
    #[error("ошибка Kafka-брокера: {0}")]
    Broker(String),
    /// Ошибка ручного commit offsets (не допускает потери данных при следующем ребалансе).
    #[error("ошибка commit offsets: {0}")]
    Commit(String),
    /// Источник остановлен.
    #[error("Kafka-источник остановлен")]
    Stopped,
    /// Отрицательное смещение следующей записи.
    #[error("недопустимое смещение Kafka: {0:?}")]
    InvalidOffset(KafkaOffset),
    /// Переполнение при расчёте `next_offset`.
    #[error("переполнение смещения Kafka при вычислении next_offset")]
    OffsetOverflow,
    /// Операция с устаревшим поколением назначения (fencing).
    #[error("устаревшее поколение назначения: активное {active}, запрошено {candidate}")]
    StaleGeneration {
        /// Активное поколение источника.
        active: i32,
        /// Поколение в команде агента.
        candidate: i32,
    },
}

/// Доменный контракт Kafka-источника с backpressure (pause/resume), fencing и ручным commit.
pub trait KafkaSource: Send + Sync {
    /// Возвращает следующее событие или `None` при штатной остановке.
    fn next_event(
        &self,
    ) -> impl Future<Output = Result<Option<KafkaSourceEvent>, KafkaSourceError>> + Send;

    /// Приостанавливает чтение партиций при исчерпании ёмкости WAL/памяти.
    /// `assignment.generation` обязано совпадать с текущим поколением consumer group.
    fn pause(
        &self,
        assignment: &KafkaAssignment,
        partitions: &[KafkaPartition],
    ) -> impl Future<Output = Result<(), KafkaSourceError>> + Send;

    /// Возобновляет чтение партиций после освобождения ёмкости.
    /// `assignment.generation` обязано совпадать с текущим поколением consumer group.
    fn resume(
        &self,
        assignment: &KafkaAssignment,
        partitions: &[KafkaPartition],
    ) -> impl Future<Output = Result<(), KafkaSourceError>> + Send;

    /// Выполняет ручной commit позиций `next_offset` строго после durable записи батча в WAL.
    /// `assignment.generation` обязано совпадать с поколением, в котором прочитаны записи.
    fn commit_offsets(
        &self,
        assignment: &KafkaAssignment,
        offsets: &[KafkaCommitOffset],
    ) -> impl Future<Output = Result<(), KafkaSourceError>> + Send;
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;

    fn partition() -> KafkaPartition {
        KafkaPartition {
            topic: "events".to_owned(),
            partition: 0,
        }
    }

    struct FakeSource {
        generation: i32,
        committed: Mutex<Vec<KafkaCommitOffset>>,
    }

    impl KafkaSource for FakeSource {
        async fn next_event(&self) -> Result<Option<KafkaSourceEvent>, KafkaSourceError> {
            Ok(None)
        }

        async fn pause(
            &self,
            assignment: &KafkaAssignment,
            _partitions: &[KafkaPartition],
        ) -> Result<(), KafkaSourceError> {
            assignment.check_generation(self.generation)
        }

        async fn resume(
            &self,
            assignment: &KafkaAssignment,
            _partitions: &[KafkaPartition],
        ) -> Result<(), KafkaSourceError> {
            assignment.check_generation(self.generation)
        }

        async fn commit_offsets(
            &self,
            assignment: &KafkaAssignment,
            offsets: &[KafkaCommitOffset],
        ) -> Result<(), KafkaSourceError> {
            assignment.check_generation(self.generation)?;
            self.committed.lock().unwrap().extend_from_slice(offsets);
            Ok(())
        }
    }

    #[test]
    fn commit_offset_models_next_record_position() {
        let commit = KafkaCommitOffset::after_record(partition(), KafkaOffset(41)).unwrap();
        assert_eq!(commit.next_offset, KafkaOffset(42));
        assert!(matches!(
            KafkaCommitOffset::after_record(partition(), KafkaOffset(i64::MAX)),
            Err(KafkaSourceError::OffsetOverflow)
        ));
        assert!(matches!(
            KafkaCommitOffset::new(partition(), KafkaOffset(-1)),
            Err(KafkaSourceError::InvalidOffset(_))
        ));
    }

    #[tokio::test]
    async fn revocation_waits_for_append_completion_or_abort() {
        let assignment = KafkaAssignment {
            generation: 3,
            partitions: vec![partition()],
        };
        let (revocation, waiter) = KafkaRevocation::new(assignment);
        let handle = tokio::spawn(waiter.wait());
        assert!(!handle.is_finished());
        revocation.complete(RevocationOutcome::Aborted);
        assert_eq!(handle.await.unwrap().unwrap(), RevocationOutcome::Aborted);

        let (dropped, waiter) = KafkaRevocation::new(KafkaAssignment {
            generation: 4,
            partitions: vec![],
        });
        drop(dropped);
        assert_eq!(waiter.wait().await, Err(RevocationCancelled));
    }

    #[tokio::test]
    async fn source_operations_fence_stale_assignment_generation() {
        let source = FakeSource {
            generation: 5,
            committed: Mutex::new(Vec::new()),
        };
        let stale = KafkaAssignment {
            generation: 4,
            partitions: vec![partition()],
        };
        assert!(matches!(
            source.pause(&stale, &stale.partitions).await,
            Err(KafkaSourceError::StaleGeneration {
                active: 5,
                candidate: 4
            })
        ));
        let commit = KafkaCommitOffset::after_record(partition(), KafkaOffset(10)).unwrap();
        assert!(
            source
                .commit_offsets(&stale, std::slice::from_ref(&commit))
                .await
                .is_err()
        );
        assert!(source.committed.lock().unwrap().is_empty());

        let active = KafkaAssignment {
            generation: 5,
            partitions: vec![partition()],
        };
        source.commit_offsets(&active, &[commit]).await.unwrap();
        assert_eq!(
            source.committed.lock().unwrap()[0].next_offset,
            KafkaOffset(11)
        );
    }
}
