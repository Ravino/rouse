//! Лёгкие пробники `GET /ping` для ускоренного возобновления доставки из WAL после восстановления CH.
//!
//! Пробник живёт только внутри цикла доставки (без фоновых задач): незавершённый HTTP-запрос
//! хранится в `in_flight` и опрашивается на очередных итерациях цикла. При остановке цикла будущее
//! отбрасывается вместе с запросом. На здоровом пути и при отсутствии кандидатов на раннее
//! пробуждение пробники не выполняются вообще.

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use futures_util::FutureExt;
use tokio::time::Instant as TokioInstant;

use super::PendingReread;
use crate::egress::Egress;

/// Период между пробниками `GET /ping`, пока кадры ждут отложенного ретрая.
pub(super) const DEFAULT_PROBE_INTERVAL: Duration = Duration::from_secs(2);

/// Управление пробниками отложенного ретрая (строго single-flight, без `spawn`).
pub(super) struct RereadProbe<'p> {
    interval: Duration,
    /// Момент разрешения следующего пробника; `None` — кандидатов нет, цикл пробников выключен.
    next_probe_at: Option<TokioInstant>,
    in_flight: Option<Pin<Box<dyn Future<Output = bool> + Send + 'p>>>,
}

impl<'p> RereadProbe<'p> {
    pub fn new(interval: Duration) -> Self {
        Self {
            interval: interval.max(Duration::from_millis(10)),
            next_probe_at: None,
            in_flight: None,
        }
    }

    /// Ближайший момент, когда цикл должен вернуться к опросу пробника из ожидания (`None` — таймер не нужен).
    /// Во время активного пробника ограничен 200 мс, вне его — совпадает с расписанием `next_probe_at`.
    pub fn wake_at(&self, now: TokioInstant) -> Option<TokioInstant> {
        if self.in_flight.is_some() {
            Some(now + Duration::from_millis(200))
        } else {
            self.next_probe_at
        }
    }

    /// Опросить завершение текущего пробника и при необходимости запустить следующий.
    /// Возвращает число кадров, чьё `due` было перенесено на «сейчас + малый джиттер».
    pub fn poll<E: Egress + ?Sized + 'p>(
        &mut self,
        egress: &'p E,
        reread: &mut PendingReread,
        now: TokioInstant,
    ) -> usize {
        if let Some(fut) = self.in_flight.as_mut() {
            let Some(healthy) = fut.as_mut().now_or_never() else {
                // Пробник ещё выполняется: второй параллельно не запускаем и штатный таймер не трогаем.
                return 0;
            };
            self.in_flight = None;
            self.next_probe_at = Some(now + self.interval);
            if healthy {
                return reread.apply_probe_wake(now);
            }
            return 0;
        }

        if !reread.has_probe_candidates(now) {
            self.next_probe_at = None;
            return 0;
        }

        match self.next_probe_at {
            Some(at) if now >= at => {
                self.in_flight = Some(Box::pin(egress.probe_health()));
                0
            }
            Some(_) => 0,
            None => {
                // Не пробуем мгновенно на первом кадре ошибки: короткий штатный backoff успевает
                // отработать без единого лишнего HTTP-запроса.
                self.next_probe_at = Some(now + self.interval);
                0
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::egress::{EgressBatch, EgressError};
    use rouse_core::DeliveryAck;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct FakeEgress {
        healthy: bool,
        pings: AtomicUsize,
    }

    impl Egress for FakeEgress {
        async fn send(&self, batch: EgressBatch) -> Result<DeliveryAck, EgressError> {
            Ok(DeliveryAck::delivered(batch.metadata.batch_id, 1))
        }

        async fn probe_health(&self) -> bool {
            self.pings.fetch_add(1, Ordering::Relaxed);
            self.healthy
        }
    }

    #[test]
    fn probe_respects_interval_single_flight_and_no_candidates() {
        let now = TokioInstant::now();
        let egress = FakeEgress {
            healthy: true,
            pings: AtomicUsize::new(0),
        };
        let mut probe = RereadProbe::new(Duration::from_millis(100));
        let mut reread = PendingReread::default();

        // Нет stranded — ни одного пробника даже после большого времени.
        for step in 0..100u64 {
            probe.poll(&egress, &mut reread, now + Duration::from_secs(step));
        }
        assert_eq!(egress.pings.load(Ordering::Relaxed), 0);

        // Первый вызов только планирует пробник на +interval, не опрашивает мгновенно.
        reread.add_stranded(rouse_core::BatchId::new(), 1, Some(Duration::from_secs(30)));
        reread.prepare(now, Duration::from_millis(50), Duration::from_secs(10));
        assert_eq!(probe.poll(&egress, &mut reread, now), 0);
        assert_eq!(egress.pings.load(Ordering::Relaxed), 0);
        let t1 = now + Duration::from_millis(100);
        assert_eq!(probe.poll(&egress, &mut reread, t1), 0);
        assert_eq!(egress.pings.load(Ordering::Relaxed), 0);

        // Следующий опрос забирает результат, будит кадр ровно один раз и не порождает новых пробников.
        assert_eq!(probe.poll(&egress, &mut reread, t1), 1);
        assert_eq!(egress.pings.load(Ordering::Relaxed), 1);
        for step in 1..50u64 {
            assert_eq!(
                probe.poll(&egress, &mut reread, t1 + Duration::from_secs(step)),
                0
            );
        }
        assert_eq!(egress.pings.load(Ordering::Relaxed), 1);
    }
}
