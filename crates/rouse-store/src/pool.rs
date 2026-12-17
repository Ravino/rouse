use std::ops::{Deref, DerefMut};
use std::sync::{Arc, Mutex};

use bytes::{Bytes, BytesMut};

/// Конфигурация ограниченного пула буферов.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BufferPoolConfig {
    /// Классы размеров в байтах (отсортированы по возрастанию).
    pub size_classes: Vec<usize>,
    /// Максимум свободных буферов в каждом классе.
    pub max_idle_per_class: usize,
}

impl Default for BufferPoolConfig {
    fn default() -> Self {
        Self {
            size_classes: vec![4096, 16_384, 65_536, 262_144, 1_048_576],
            max_idle_per_class: 64,
        }
    }
}

struct ClassPool {
    capacity: usize,
    max_idle: usize,
    idle: Mutex<Vec<BytesMut>>,
}

/// Ограниченный пул переиспользуемых буферов.
///
/// В отличие от Go `sync.Pool` без лимита capacity, буфер, выросший сверх максимального класса
/// (например, после одного гигантского запроса), не возвращается в пул и освобождается аллокатором.
#[derive(Clone)]
pub struct BufferPool {
    classes: Arc<[Arc<ClassPool>]>,
}

impl BufferPool {
    /// Создаёт пул с заданной конфигурацией.
    pub fn new(mut config: BufferPoolConfig) -> Result<Self, std::io::Error> {
        config.size_classes.sort_unstable();
        config.size_classes.dedup();
        if config.size_classes.is_empty() || config.size_classes.contains(&0) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "size_classes обязаны быть непустыми положительными размерами",
            ));
        }
        let classes: Vec<Arc<ClassPool>> = config
            .size_classes
            .into_iter()
            .map(|capacity| {
                Arc::new(ClassPool {
                    capacity,
                    max_idle: config.max_idle_per_class,
                    idle: Mutex::new(Vec::new()),
                })
            })
            .collect();
        Ok(Self {
            classes: classes.into(),
        })
    }

    /// Берёт буфер с ёмкостью не меньше `min_capacity` и сбрасывает его длину в `0`.
    ///
    /// Запрос сверх максимального класса выделяется напрямую и не попадает в пул при Drop.
    pub fn checkout(&self, min_capacity: usize) -> PooledBuffer {
        let class_idx = self
            .classes
            .binary_search_by(|class| class.capacity.cmp(&min_capacity))
            .unwrap_or_else(|insertion| insertion);
        let Some(class) = self.classes.get(class_idx) else {
            return PooledBuffer {
                buffer: BytesMut::with_capacity(min_capacity),
                pool: None,
            };
        };
        let pooled = class.idle.lock().ok().and_then(|mut idle| idle.pop());
        let mut buffer = pooled.unwrap_or_else(|| BytesMut::with_capacity(class.capacity));
        if buffer.capacity() < class.capacity {
            buffer.reserve(class.capacity - buffer.capacity());
        }
        buffer.clear();
        PooledBuffer {
            buffer,
            pool: Some(Arc::clone(class)),
        }
    }

    /// Возвращает суммарное число свободных буферов во всех классах (для тестов/метрик).
    pub fn idle_count(&self) -> usize {
        self.classes
            .iter()
            .map(|c| c.idle.lock().map(|v| v.len()).unwrap_or(0))
            .sum()
    }

    /// Возвращает максимальный размер класса в байтах.
    pub fn max_class_capacity(&self) -> usize {
        self.classes.last().map_or(0, |c| c.capacity)
    }
}

/// Буфер, арендованный из [`BufferPool`].
///
/// Через [`PooledBuffer::into_bytes`] можно передать заполненные байты владельцу батча
/// без копирования; остаточная ёмкость буфера при этом не удерживается пулом.
pub struct PooledBuffer {
    buffer: BytesMut,
    pool: Option<Arc<ClassPool>>,
}

impl PooledBuffer {
    /// Переводит буфер в неизменяемый `Bytes` без копирования содержимого.
    pub fn into_bytes(mut self) -> Bytes {
        // Буфер покидает пул целиком вместе с аллокацией.
        self.pool = None;
        self.buffer.split().freeze()
    }
}

impl Deref for PooledBuffer {
    type Target = BytesMut;

    fn deref(&self) -> &Self::Target {
        &self.buffer
    }
}

impl DerefMut for PooledBuffer {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.buffer
    }
}

impl Drop for PooledBuffer {
    fn drop(&mut self) {
        let Some(class) = &self.pool else {
            return;
        };
        if self.buffer.capacity() > class.capacity {
            return;
        }
        self.buffer.clear();
        if let Ok(mut idle) = class.idle.lock()
            && idle.len() < class.max_idle
        {
            idle.push(std::mem::take(&mut self.buffer));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reuses_class_buffers_and_drops_oversized_growth() {
        let pool = BufferPool::new(BufferPoolConfig {
            size_classes: vec![1024, 4096],
            max_idle_per_class: 2,
        })
        .unwrap();

        {
            let mut buf = pool.checkout(512);
            assert!(buf.capacity() >= 1024);
            buf.extend_from_slice(&vec![7u8; 900]);
        }
        assert_eq!(pool.idle_count(), 1);

        // Буфер, раздутый сверх максимального класса, не возвращается в пул.
        {
            let mut buf = pool.checkout(512);
            buf.reserve(8192);
            assert!(buf.capacity() > 4096);
        }
        assert_eq!(pool.idle_count(), 0, "oversized capacity не удерживается");

        // Новый обычный буфер снова попадает в пул.
        drop(pool.checkout(512));
        assert_eq!(pool.idle_count(), 1);

        // Oversized-запрос сразу идёт мимо пула.
        let _huge = pool.checkout(65_536);
        assert_eq!(pool.idle_count(), 1);
    }

    #[test]
    fn into_bytes_transfers_ownership_without_copy() {
        let pool = BufferPool::new(BufferPoolConfig::default()).unwrap();
        let mut buf = pool.checkout(1024);
        buf.extend_from_slice(b"payload");
        let bytes = buf.into_bytes();
        assert_eq!(&bytes[..], b"payload");
        assert_eq!(pool.idle_count(), 0);
    }
}
