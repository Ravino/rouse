//! Микробенчмарк M7/M8: ограниченный `BufferPool` против выделения `BytesMut` на каждый кадр.
//!
//! Сравнивает стоимость checkout/fill/return для типичного кадра 4 KiB и 64 KiB.

use std::hint::black_box;

use bytes::{BytesMut, buf::BufMut};
use criterion::{Criterion, criterion_group, criterion_main};
use rouse_store::{BufferPool, BufferPoolConfig};

const FRAME_4K: &[u8] = &[0xAB; 4096];
const FRAME_64K: &[u8] = &[0xCD; 65_536];

fn fill_and_checksum(buf: &mut BytesMut) -> usize {
    buf.put_slice(FRAME_4K);
    buf.len()
}

fn buffer_pool(c: &mut Criterion) {
    let pool = BufferPool::new(BufferPoolConfig {
        size_classes: vec![4096, 16_384, 65_536],
        max_idle_per_class: 32,
    })
    .unwrap();

    let mut group = c.benchmark_group("buffer_4k");
    group.bench_function("fresh_bytesmut", |b| {
        b.iter(|| {
            let mut buf = BytesMut::with_capacity(FRAME_4K.len());
            let len = fill_and_checksum(&mut buf);
            black_box((buf, len))
        });
    });
    group.bench_function("pooled_bytesmut", |b| {
        b.iter(|| {
            let mut buf = pool.checkout(FRAME_4K.len());
            let len = fill_and_checksum(&mut buf);
            black_box(len)
        });
    });
    group.finish();

    let mut large = c.benchmark_group("buffer_64k");
    large.bench_function("fresh_bytesmut", |b| {
        b.iter(|| {
            let mut buf = BytesMut::with_capacity(FRAME_64K.len());
            buf.put_slice(FRAME_64K);
            black_box(buf.len())
        });
    });
    large.bench_function("pooled_bytesmut", |b| {
        b.iter(|| {
            let mut buf = pool.checkout(FRAME_64K.len());
            buf.put_slice(FRAME_64K);
            black_box(buf.len())
        });
    });
    large.finish();
}

criterion_group!(benches, buffer_pool);
criterion_main!(benches);
