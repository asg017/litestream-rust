use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use ritestream_sqlite::wal_checksum;

fn bench_wal_checksum(c: &mut Criterion) {
    let mut group = c.benchmark_group("wal_checksum");

    // Benchmark different page sizes (the most common data sizes for checksumming)
    for page_size in [512, 4096, 8192, 32768, 65536] {
        let data = vec![0xABu8; page_size];
        group.throughput(Throughput::Bytes(page_size as u64));
        group.bench_with_input(
            BenchmarkId::new("native_endian", page_size),
            &data,
            |b, data| {
                b.iter(|| wal_checksum(black_box(data), 0, 0, true));
            },
        );
        group.bench_with_input(
            BenchmarkId::new("big_endian", page_size),
            &data,
            |b, data| {
                b.iter(|| wal_checksum(black_box(data), 0, 0, false));
            },
        );
    }

    group.finish();
}

criterion_group!(benches, bench_wal_checksum);
criterion_main!(benches);
