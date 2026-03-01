use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use ritestream_sqlite::{wal_checksum, WAL_FRAME_HEADER_SIZE, WAL_HEADER_SIZE, WAL_VERSION};
use ritestream_wal::WalReader;
use std::io::Cursor;

/// Build a minimal valid WAL with the given page size and number of frames.
fn build_wal(page_size: u32, num_frames: usize) -> Vec<u8> {
    let magic: u32 = ritestream_sqlite::WAL_MAGIC_LE;
    let salt1: u32 = 0xDEAD_BEEF;
    let salt2: u32 = 0xCAFE_BABE;

    let frame_size = WAL_FRAME_HEADER_SIZE + page_size as usize;
    let mut buf = Vec::with_capacity(WAL_HEADER_SIZE + frame_size * num_frames);

    // Write header
    let mut hdr = [0u8; WAL_HEADER_SIZE];
    hdr[0..4].copy_from_slice(&magic.to_be_bytes());
    hdr[4..8].copy_from_slice(&WAL_VERSION.to_be_bytes());
    hdr[8..12].copy_from_slice(&page_size.to_be_bytes());
    hdr[12..16].copy_from_slice(&0u32.to_be_bytes());
    hdr[16..20].copy_from_slice(&salt1.to_be_bytes());
    hdr[20..24].copy_from_slice(&salt2.to_be_bytes());

    let (ck0, ck1) = wal_checksum(&hdr[..24], 0, 0, true);
    hdr[24..28].copy_from_slice(&ck0.to_be_bytes());
    hdr[28..32].copy_from_slice(&ck1.to_be_bytes());
    buf.extend_from_slice(&hdr);

    let mut running_ck = (ck0, ck1);
    let page_data = vec![0xABu8; page_size as usize];

    for i in 0..num_frames {
        let page_no = (i + 1) as u32;
        let commit = if i == num_frames - 1 {
            num_frames as u32
        } else {
            0
        };

        let mut frame_hdr = [0u8; WAL_FRAME_HEADER_SIZE];
        frame_hdr[0..4].copy_from_slice(&page_no.to_be_bytes());
        frame_hdr[4..8].copy_from_slice(&commit.to_be_bytes());
        frame_hdr[8..12].copy_from_slice(&salt1.to_be_bytes());
        frame_hdr[12..16].copy_from_slice(&salt2.to_be_bytes());

        let (s0, s1) = wal_checksum(&frame_hdr[..8], running_ck.0, running_ck.1, true);
        let (s0, s1) = wal_checksum(&page_data, s0, s1, true);

        frame_hdr[16..20].copy_from_slice(&s0.to_be_bytes());
        frame_hdr[20..24].copy_from_slice(&s1.to_be_bytes());

        running_ck = (s0, s1);

        buf.extend_from_slice(&frame_hdr);
        buf.extend_from_slice(&page_data);
    }

    buf
}

fn bench_wal_read(c: &mut Criterion) {
    let mut group = c.benchmark_group("wal_read");

    for (page_size, num_frames) in [(4096, 10), (4096, 100), (4096, 1000)] {
        let wal_data = build_wal(page_size, num_frames);
        let total_bytes = (WAL_FRAME_HEADER_SIZE + page_size as usize) * num_frames;
        group.throughput(Throughput::Bytes(total_bytes as u64));
        group.bench_with_input(
            BenchmarkId::new("frames", num_frames),
            &wal_data,
            |b, data| {
                b.iter(|| {
                    let mut reader =
                        WalReader::new(Cursor::new(black_box(data.as_slice()))).unwrap();
                    while let Ok(Some(_frame)) = reader.read_frame() {}
                });
            },
        );
    }

    group.finish();
}

fn bench_wal_page_map(c: &mut Criterion) {
    let mut group = c.benchmark_group("wal_page_map");

    for num_frames in [10, 100, 1000] {
        let wal_data = build_wal(4096, num_frames);
        group.throughput(Throughput::Elements(num_frames as u64));
        group.bench_with_input(
            BenchmarkId::new("frames", num_frames),
            &wal_data,
            |b, data| {
                b.iter(|| {
                    let mut reader =
                        WalReader::new(Cursor::new(black_box(data.as_slice()))).unwrap();
                    black_box(reader.page_map().unwrap());
                });
            },
        );
    }

    group.finish();
}

criterion_group!(benches, bench_wal_read, bench_wal_page_map);
criterion_main!(benches);
