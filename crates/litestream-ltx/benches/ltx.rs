use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use litestream_ltx::{compact, LtxHeader, LtxReader, LtxWriter, LTX_MAGIC};

fn make_ltx(page_size: u32, num_pages: u32) -> Vec<u8> {
    let header = LtxHeader {
        magic: LTX_MAGIC,
        flags: 0,
        page_size,
        commit: num_pages,
        min_txid: 1,
        max_txid: 1,
        timestamp: 1000,
        pre_apply_checksum: 0,
        wal_offset: 0,
        wal_size: 0,
        wal_salt1: 0,
        wal_salt2: 0,
        node_id: 0,
    };
    let mut buf = Vec::with_capacity(100 + (4 + page_size as usize) * num_pages as usize + 16);
    let mut writer = LtxWriter::new(&mut buf, header).unwrap();
    let page_data = vec![0xABu8; page_size as usize];
    for pgno in 1..=num_pages {
        writer.write_page(pgno, &page_data).unwrap();
    }
    writer.finish(0).unwrap();
    buf
}

fn bench_ltx_write(c: &mut Criterion) {
    let mut group = c.benchmark_group("ltx_write");

    for (page_size, num_pages) in [(4096, 10), (4096, 100), (4096, 1000)] {
        let total_bytes = (4 + page_size) * num_pages;
        group.throughput(Throughput::Bytes(total_bytes as u64));
        group.bench_with_input(
            BenchmarkId::new("pages", num_pages),
            &(page_size, num_pages),
            |b, &(ps, np)| {
                b.iter(|| {
                    black_box(make_ltx(ps as u32, np as u32));
                });
            },
        );
    }

    group.finish();
}

fn bench_ltx_read(c: &mut Criterion) {
    let mut group = c.benchmark_group("ltx_read");

    for (page_size, num_pages) in [(4096, 10), (4096, 100), (4096, 1000)] {
        let ltx_data = make_ltx(page_size, num_pages);
        let total_bytes = (4 + page_size as usize) * num_pages as usize;
        group.throughput(Throughput::Bytes(total_bytes as u64));
        group.bench_with_input(
            BenchmarkId::new("pages", num_pages),
            &ltx_data,
            |b, data| {
                b.iter(|| {
                    let mut reader = LtxReader::new(black_box(data.as_slice())).unwrap();
                    while let Ok(Some(_page)) = reader.read_page() {}
                });
            },
        );
    }

    group.finish();
}

fn bench_ltx_compact(c: &mut Criterion) {
    let mut group = c.benchmark_group("ltx_compact");

    // Compact 2 files of N pages each (50% page overlap)
    for num_pages in [10u32, 100, 500] {
        let ltx1 = make_ltx(4096, num_pages);
        let mut header2 = LtxHeader {
            magic: LTX_MAGIC,
            flags: 0,
            page_size: 4096,
            commit: num_pages,
            min_txid: 2,
            max_txid: 2,
            timestamp: 2000,
            pre_apply_checksum: 0,
            wal_offset: 0,
            wal_size: 0,
            wal_salt1: 0,
            wal_salt2: 0,
            node_id: 0,
        };
        let _ = header2; // used below
        // Create second file with overlapping pages (half overlap)
        let half = num_pages / 2;
        let mut buf2 = Vec::new();
        let mut writer2 = LtxWriter::new(
            &mut buf2,
            LtxHeader {
                magic: LTX_MAGIC,
                flags: 0,
                page_size: 4096,
                commit: num_pages,
                min_txid: 2,
                max_txid: 2,
                timestamp: 2000,
                pre_apply_checksum: 0,
                wal_offset: 0,
                wal_size: 0,
                wal_salt1: 0,
                wal_salt2: 0,
                node_id: 0,
            },
        )
        .unwrap();
        let page_data = vec![0xCDu8; 4096];
        for pgno in (half + 1)..=(half + num_pages) {
            writer2.write_page(pgno, &page_data).unwrap();
        }
        writer2.finish(0).unwrap();

        let total_input_bytes = ltx1.len() + buf2.len();
        group.throughput(Throughput::Bytes(total_input_bytes as u64));
        group.bench_with_input(
            BenchmarkId::new("pages_per_file", num_pages),
            &(ltx1.clone(), buf2.clone()),
            |b, (d1, d2)| {
                b.iter(|| {
                    let r1 = LtxReader::new(black_box(d1.as_slice())).unwrap();
                    let r2 = LtxReader::new(black_box(d2.as_slice())).unwrap();
                    let mut output = Vec::new();
                    compact(&mut [r1, r2], &mut output).unwrap();
                    black_box(output);
                });
            },
        );
    }

    group.finish();
}

criterion_group!(benches, bench_ltx_write, bench_ltx_read, bench_ltx_compact);
criterion_main!(benches);
