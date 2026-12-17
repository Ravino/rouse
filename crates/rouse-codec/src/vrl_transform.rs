//! Опциональная VRL-трансформация с компиляцией при prepare и без системных функций.
//!
//! Компиляция выполняется с пустым набором функций (`fns = &[]`): сетевой, файловый,
//! системный и env-доступ отсутствуют на этапе компиляции.
//!
//! Исполнение батча выносится в общий bounded-пул потоков с жёстким дедлайном:
//! - фиксированное число воркеров и ограниченная очередь не дают плодить OS-потоки при таймаутах;
//! - слот пула удерживается задачей до её фактического завершения, даже если вызывающая
//!   сторона уже вернулась по `recv_timeout`;
//! - при исчерпании слотов новые задания сразу отклоняются retryable-ошибкой `Overloaded`;
//! - внутри VRL срабатывает кооперативное прерывание `Runtime::resolve_with_control`.

use std::ops::ControlFlow;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError, mpsc};
use std::time::{Duration, Instant};

use vrl::compiler::runtime::Runtime;
use vrl::compiler::state::RuntimeState;
use vrl::compiler::{CompileConfig, Program, TargetValue, compile_with_external, state};
use vrl::value::{Secrets, Value};

use crate::error::TransformError;
use crate::transform::{Transform, TransformLimits};

/// Число выделенных blocking-воркеров VRL.
const POOL_WORKERS: usize = 4;
/// Ёмкость очереди ожидающих задач VRL.
const POOL_QUEUE_CAPACITY: usize = 32;

type Job = Box<dyn FnOnce() + Send + 'static>;

/// Пермит слота пула: освобождается только при фактическом завершении задачи в воркере.
struct PoolPermit {
    in_flight: Arc<AtomicUsize>,
}

impl Drop for PoolPermit {
    fn drop(&mut self) {
        self.in_flight.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Общий bounded runtime-пул VRL (фиксированные воркеры + ограниченная очередь).
struct VrlRuntimePool {
    tx: mpsc::SyncSender<Job>,
    in_flight: Arc<AtomicUsize>,
    max_in_flight: usize,
}

impl VrlRuntimePool {
    fn global() -> &'static Self {
        static POOL: OnceLock<VrlRuntimePool> = OnceLock::new();
        POOL.get_or_init(|| Self::new(POOL_WORKERS, POOL_QUEUE_CAPACITY))
    }

    fn new(workers: usize, queue_capacity: usize) -> Self {
        let workers = workers.max(1);
        let (tx, rx) = mpsc::sync_channel::<Job>(queue_capacity);
        let rx = Arc::new(Mutex::new(rx));
        for id in 0..workers {
            let rx = Arc::clone(&rx);
            std::thread::Builder::new()
                .name(format!("vrl-pool-{id}"))
                .spawn(move || {
                    loop {
                        let next = {
                            let guard = rx.lock().unwrap_or_else(PoisonError::into_inner);
                            guard.recv()
                        };
                        match next {
                            Ok(job) => job(),
                            Err(_) => break,
                        }
                    }
                })
                .expect("запуск blocking-воркера VRL-пула"); // Пул без воркеров неработоспособен.
        }
        Self {
            tx,
            in_flight: Arc::new(AtomicUsize::new(0)),
            max_in_flight: workers + queue_capacity,
        }
    }

    fn try_acquire(&self, name: &str) -> Result<PoolPermit, TransformError> {
        loop {
            let current = self.in_flight.load(Ordering::Acquire);
            if current >= self.max_in_flight {
                return Err(TransformError::Overloaded {
                    name: name.to_owned(),
                });
            }
            if self
                .in_flight
                .compare_exchange_weak(current, current + 1, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return Ok(PoolPermit {
                    in_flight: Arc::clone(&self.in_flight),
                });
            }
        }
    }

    fn submit(&self, permit: PoolPermit, job: impl FnOnce() + Send + 'static) -> Result<(), ()> {
        let wrapped = Box::new(move || {
            let _permit = permit;
            job();
        });
        self.tx.try_send(wrapped).map_err(|_| ())
    }

    #[cfg(test)]
    fn in_flight(&self) -> usize {
        self.in_flight.load(Ordering::Acquire)
    }

    fn execute<T, F>(
        &self,
        name: &str,
        program: &Arc<Program>,
        max_duration: Duration,
        work: F,
    ) -> Result<T, TransformError>
    where
        T: Send + 'static,
        F: FnOnce(&str, &Program, Instant) -> Result<T, TransformError> + Send + 'static,
    {
        if max_duration.is_zero() {
            return Err(TransformError::LimitExceeded {
                name: name.to_owned(),
                resource: "time",
                detail: "нулевой бюджет времени".to_owned(),
            });
        }
        let start = Instant::now();
        let deadline = start.checked_add(max_duration).unwrap_or(start);
        // Слот удерживается внутри задачи до её фактического завершения: при `recv_timeout`
        // вызывающая сторона освобождает hot path, но воркер остаётся занятым, а пул не растёт.
        let permit = self.try_acquire(name)?;
        let (tx, rx) = mpsc::sync_channel(1);
        let task_name = name.to_owned();
        let program = Arc::clone(program);
        self.submit(permit, move || {
            let result = work(&task_name, &program, deadline);
            let _ = tx.send(result);
        })
        .map_err(|_| TransformError::Overloaded {
            name: name.to_owned(),
        })?;
        let remaining = deadline.saturating_duration_since(Instant::now());
        match rx.recv_timeout(remaining) {
            Ok(result) => result,
            Err(mpsc::RecvTimeoutError::Timeout) => Err(TransformError::LimitExceeded {
                name: name.to_owned(),
                resource: "time",
                detail: format!("{max_duration:?} exceeded (elapsed {:?})", start.elapsed()),
            }),
            Err(mpsc::RecvTimeoutError::Disconnected) => Err(TransformError::Runtime {
                name: name.to_owned(),
                reason: "рабочий поток VRL завершился без результата".to_owned(),
            }),
        }
    }
}

/// Скомпилированная детерминированная VRL-программа.
pub struct VrlTransform {
    name: String,
    program: Arc<Program>,
}

impl VrlTransform {
    /// Компилирует исходник VRL при prepare снапшота.
    pub fn compile(name: impl Into<String>, source: &str) -> Result<Self, TransformError> {
        let name = name.into();
        let external = state::ExternalEnv::default();
        let compiled = compile_with_external(source, &[], &external, CompileConfig::default())
            .map_err(|diagnostics| TransformError::Compile {
                name: name.clone(),
                reason: format!("{diagnostics:?}"),
            })?;
        Ok(Self {
            name,
            program: Arc::new(compiled.program),
        })
    }

    /// Применяет программу к одному значению с контролем времени и размера вывода.
    pub fn apply_value(
        &self,
        value: Value,
        limits: &TransformLimits,
    ) -> Result<Value, TransformError> {
        let mut out = self.apply(vec![value], limits)?;
        out.pop().ok_or_else(|| TransformError::Runtime {
            name: self.name.clone(),
            reason: "VRL не вернула значение для одной строки".to_owned(),
        })
    }

    fn run_isolated<T, F>(&self, max_duration: Duration, work: F) -> Result<T, TransformError>
    where
        T: Send + 'static,
        F: FnOnce(&str, &Program, Instant) -> Result<T, TransformError> + Send + 'static,
    {
        VrlRuntimePool::global().execute(&self.name, &self.program, max_duration, work)
    }

    fn evaluate_row(
        name: &str,
        program: &Program,
        value: Value,
        runtime: &mut Runtime,
        deadline: Instant,
    ) -> Result<Value, TransformError> {
        if Instant::now() >= deadline {
            return Err(TransformError::LimitExceeded {
                name: name.to_owned(),
                resource: "time",
                detail: "общий deadline батча исчерпан".to_owned(),
            });
        }
        let mut target = TargetValue {
            value,
            metadata: Value::Object(Default::default()),
            secrets: Secrets::default(),
        };
        let timezone = vrl::compiler::TimeZone::default();
        let mut control = || {
            if Instant::now() >= deadline {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        };
        runtime
            .resolve_with_control(&mut target, program, &timezone, &mut control)
            .map_err(|e| match e {
                vrl::compiler::runtime::Terminate::Interrupted => TransformError::LimitExceeded {
                    name: name.to_owned(),
                    resource: "time",
                    detail: "прервано по общему deadline батча".to_owned(),
                },
                other => TransformError::Runtime {
                    name: name.to_owned(),
                    reason: other.to_string(),
                },
            })?;
        Ok(target.value)
    }
}

impl Transform for VrlTransform {
    type Batch = Vec<Value>;

    fn name(&self) -> &str {
        &self.name
    }

    fn apply(
        &self,
        batch: Self::Batch,
        limits: &TransformLimits,
    ) -> Result<Self::Batch, TransformError> {
        if batch.len() > limits.max_rows {
            return Err(TransformError::LimitExceeded {
                name: self.name.clone(),
                resource: "rows",
                detail: format!("{} > {}", batch.len(), limits.max_rows),
            });
        }
        if batch.is_empty() {
            return Ok(batch);
        }
        let max_output_bytes = limits.max_output_bytes;
        let max_duration = limits.max_duration;
        self.run_isolated(max_duration, move |name, program, deadline| {
            let mut runtime = Runtime::new(RuntimeState::default());
            let mut out = Vec::with_capacity(batch.len());
            let mut total_output_bytes = 0usize;
            for value in batch {
                let resolved = Self::evaluate_row(name, program, value, &mut runtime, deadline)?;
                let serialized =
                    serde_json::to_vec(&resolved).map_err(|e| TransformError::Runtime {
                        name: name.to_owned(),
                        reason: e.to_string(),
                    })?;
                total_output_bytes = total_output_bytes
                    .checked_add(serialized.len())
                    .ok_or_else(|| TransformError::LimitExceeded {
                        name: name.to_owned(),
                        resource: "bytes",
                        detail: format!("переполнение суммарного размера > {max_output_bytes}"),
                    })?;
                if total_output_bytes > max_output_bytes {
                    return Err(TransformError::LimitExceeded {
                        name: name.to_owned(),
                        resource: "bytes",
                        detail: format!(
                            "суммарный размер {total_output_bytes} > {max_output_bytes}"
                        ),
                    });
                }
                out.push(resolved);
            }
            Ok(out)
        })
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn compiles_pure_vrl_and_rejects_unknown_system_functions() {
        let transform = VrlTransform::compile("add_field", ".processed = true").unwrap();
        let input = Value::from(json!({"id": 1}));
        let out = transform
            .apply(vec![input], &TransformLimits::default())
            .unwrap();
        assert_eq!(
            serde_json::to_value(&out[0]).unwrap()["processed"],
            json!(true)
        );
        assert!(VrlTransform::compile("bad", "getenv(\"HOME\")").is_err());
    }

    #[test]
    fn cumulative_output_limit_applies_to_whole_batch_not_each_row() {
        let transform = VrlTransform::compile("expand", ".pad = \"xxxxxxxxxxxxxxxxxxxx\"").unwrap();
        // Одна строка помещается в лимит (~33 байта), три суммарно — уже нет.
        let limits = TransformLimits {
            max_output_bytes: 40,
            ..TransformLimits::default()
        };
        let batch = vec![
            Value::from(json!({"id": 1})),
            Value::from(json!({"id": 2})),
            Value::from(json!({"id": 3})),
        ];
        assert!(matches!(
            transform.apply(batch.clone(), &limits),
            Err(TransformError::LimitExceeded {
                resource: "bytes",
                ..
            })
        ));

        // В пределах суммарного лимита батч успешно обрабатывается.
        let wide = TransformLimits {
            max_output_bytes: 200,
            ..limits
        };
        assert_eq!(transform.apply(batch, &wide).unwrap().len(), 3);
    }

    #[test]
    fn overall_deadline_interrupts_long_running_batch() {
        // Длинная программа без stdlib-функций + общий deadline на весь батч.
        let mut source = String::from(".acc = 0\n");
        for i in 0..2_000 {
            source.push_str(&format!(".acc = .acc + {i}\n"));
        }
        let transform = VrlTransform::compile("long_program", &source).unwrap();
        let limits = TransformLimits {
            max_duration: Duration::from_micros(50),
            ..TransformLimits::default()
        };
        let batch = vec![Value::from(json!({"id": 1})); 16];
        let started = Instant::now();
        let result = transform.apply(batch, &limits);
        assert!(matches!(
            result,
            Err(TransformError::LimitExceeded {
                resource: "time",
                ..
            })
        ));
        assert!(
            started.elapsed() < Duration::from_millis(500),
            "исчерпание deadline не должно удерживать hot path"
        );
    }

    #[test]
    fn cooperative_control_breaks_execution_at_deadline() {
        let transform = VrlTransform::compile("check", &".acc = 0\n".repeat(200)).unwrap();
        let mut runtime = Runtime::new(RuntimeState::default());
        let past_deadline = Instant::now();
        let value = Value::from(json!({}));
        let err = VrlTransform::evaluate_row(
            "check",
            &transform.program,
            value.clone(),
            &mut runtime,
            past_deadline,
        )
        .unwrap_err();
        assert!(matches!(
            err,
            TransformError::LimitExceeded {
                resource: "time",
                ..
            }
        ));

        let mut control = || {
            if Instant::now() >= past_deadline {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        };
        let mut target = TargetValue {
            value,
            metadata: Value::Object(Default::default()),
            secrets: Secrets::default(),
        };
        assert!(matches!(
            runtime.resolve_with_control(
                &mut target,
                &transform.program,
                &vrl::compiler::TimeZone::default(),
                &mut control,
            ),
            Err(vrl::compiler::runtime::Terminate::Interrupted)
        ));
    }

    #[test]
    fn exhausted_pool_rejects_immediately_with_retryable_overload() {
        let pool = VrlRuntimePool::new(2, 4);
        let transform = VrlTransform::compile("identity", ".ok = true").unwrap();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let release_rx = Arc::new(Mutex::new(release_rx));
        let started = Arc::new(AtomicUsize::new(0));

        // Занимаем обоих воркеров задачами, ожидающими сигнала освобождения.
        for _ in 0..2 {
            let rx = Arc::clone(&release_rx);
            let started = Arc::clone(&started);
            let permit = pool.try_acquire("blocker").unwrap();
            pool.submit(permit, move || {
                started.fetch_add(1, Ordering::AcqRel);
                let rx = rx.lock().unwrap_or_else(PoisonError::into_inner);
                let _ = rx.recv_timeout(Duration::from_secs(5));
            })
            .unwrap();
        }
        let start_deadline = Instant::now() + Duration::from_secs(2);
        while started.load(Ordering::Acquire) < 2 && Instant::now() < start_deadline {
            std::thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(started.load(Ordering::Acquire), 2);

        // Заполняем очередь до отказа слотов (2 активных + 4 ожидающих).
        for _ in 0..4 {
            let rx = Arc::clone(&release_rx);
            let permit = pool.try_acquire("queued-blocker").unwrap();
            pool.submit(permit, move || {
                let rx = rx.lock().unwrap_or_else(PoisonError::into_inner);
                let _ = rx.recv_timeout(Duration::from_secs(5));
            })
            .unwrap();
        }
        assert_eq!(pool.in_flight(), 6);

        let started_call = Instant::now();
        let err = pool
            .execute(
                "victim",
                &transform.program,
                Duration::from_millis(100),
                |_, _, _| Ok(()),
            )
            .unwrap_err();
        assert!(matches!(err, TransformError::Overloaded { .. }));
        assert!(err.is_retryable());
        assert!(started_call.elapsed() < Duration::from_millis(50));

        drop(release_tx);
        let deadline_drain = Instant::now() + Duration::from_secs(2);
        while pool.in_flight() > 0 && Instant::now() < deadline_drain {
            std::thread::sleep(Duration::from_millis(2));
        }
        assert_eq!(pool.in_flight(), 0);
        let out = pool
            .execute(
                "identity",
                &transform.program,
                Duration::from_secs(1),
                |name, program, deadline| {
                    VrlTransform::evaluate_row(
                        name,
                        program,
                        Value::from(json!({"id": 1})),
                        &mut Runtime::new(RuntimeState::default()),
                        deadline,
                    )
                },
            )
            .unwrap();
        assert_eq!(serde_json::to_value(&out).unwrap()["ok"], json!(true));
    }

    #[test]
    fn repeated_timeouts_do_not_grow_os_thread_count() {
        let mut source = String::from(".acc = 0\n");
        for i in 0..1_000 {
            source.push_str(&format!(".acc = .acc + {i}\n"));
        }
        let transform = VrlTransform::compile("heavy", &source).unwrap();
        // Прогреваем ленивую инициализацию общего пула до замера числа потоков.
        let warmup = VrlTransform::compile("warmup", ".ok = true").unwrap();
        warmup
            .apply(vec![Value::from(json!({}))], &TransformLimits::default())
            .unwrap();
        let baseline_pool_threads = count_named_threads("vrl-pool-");
        assert_eq!(baseline_pool_threads, POOL_WORKERS);

        let limits = TransformLimits {
            max_duration: Duration::from_micros(50),
            ..TransformLimits::default()
        };
        let batch = vec![Value::from(json!({"id": 1})); 8];
        for _ in 0..48 {
            let result = transform.apply(batch.clone(), &limits);
            assert!(
                matches!(
                    result,
                    Err(TransformError::LimitExceeded {
                        resource: "time",
                        ..
                    }) | Err(TransformError::Overloaded { .. })
                ),
                "неожиданный результат при таймауте: {result:?}"
            );
            let pool = VrlRuntimePool::global();
            assert!(pool.in_flight() <= POOL_WORKERS + POOL_QUEUE_CAPACITY);
        }

        assert_eq!(count_named_threads("vrl-pool-"), baseline_pool_threads);
    }

    fn count_named_threads(prefix: &str) -> usize {
        #[cfg(target_os = "linux")]
        {
            let Ok(tasks) = std::fs::read_dir("/proc/self/task") else {
                return 0;
            };
            tasks
                .flatten()
                .filter(|entry| {
                    std::fs::read_to_string(entry.path().join("comm"))
                        .is_ok_and(|comm| comm.trim().starts_with(prefix))
                })
                .count()
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = prefix;
            0
        }
    }
}
