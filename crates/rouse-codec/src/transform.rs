use std::time::Duration;

use crate::error::TransformError;

/// Жёсткие лимиты исполнения одной трансформации на одном батче.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TransformLimits {
    /// Максимальный размер результирующего батча в байтах.
    pub max_output_bytes: usize,
    /// Максимальное число строк.
    pub max_rows: usize,
    /// Бюджет времени исполнения.
    pub max_duration: Duration,
}

impl Default for TransformLimits {
    fn default() -> Self {
        Self {
            max_output_bytes: 16 << 20,
            max_rows: 100_000,
            max_duration: Duration::from_millis(50),
        }
    }
}

/// Скомпилированная программа трансформации.
///
/// Компиляция выполняется один раз при prepare снапшота; `apply` не компилирует код заново.
pub trait Transform: Send + Sync {
    /// Тип обрабатываемого батча.
    type Batch: Send;

    /// Имя программы для диагностики и метрик (низкокардинальное).
    fn name(&self) -> &str;

    /// Применяет программу к батчу в рамках лимитов.
    fn apply(
        &self,
        batch: Self::Batch,
        limits: &TransformLimits,
    ) -> Result<Self::Batch, TransformError>;
}

/// Детерминированная трансформация-заглушка: проверяет лимиты и возвращает батч без изменений.
#[derive(Debug, Clone)]
pub struct NoopTransform {
    name: String,
}

impl NoopTransform {
    /// Создаёт трансформацию с заданным именем.
    pub fn new(name: impl Into<String>) -> Self {
        Self { name: name.into() }
    }
}

impl Transform for NoopTransform {
    type Batch = bytes::Bytes;

    fn name(&self) -> &str {
        &self.name
    }

    fn apply(
        &self,
        batch: Self::Batch,
        limits: &TransformLimits,
    ) -> Result<Self::Batch, TransformError> {
        if batch.len() > limits.max_output_bytes {
            return Err(TransformError::LimitExceeded {
                name: self.name.clone(),
                resource: "bytes",
                detail: format!("{} > {}", batch.len(), limits.max_output_bytes),
            });
        }
        Ok(batch)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn noop_transform_enforces_output_byte_limit() {
        let transform = NoopTransform::new("identity");
        let limits = TransformLimits {
            max_output_bytes: 4,
            ..TransformLimits::default()
        };
        assert!(
            transform
                .apply(bytes::Bytes::from_static(b"abcd"), &limits)
                .is_ok()
        );
        assert!(matches!(
            transform.apply(bytes::Bytes::from_static(b"abcde"), &limits),
            Err(TransformError::LimitExceeded {
                resource: "bytes",
                ..
            })
        ));
    }
}
