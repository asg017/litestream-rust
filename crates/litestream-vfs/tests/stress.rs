//! Stress tests for concurrent VFS access.
//!
//! Verifies thread safety and correctness under load with:
//! - Concurrent readers on the page cache
//! - Writer (poller) updating pages while readers are active
//! - LRU eviction under pressure

use std::sync::Arc;
use std::time::Duration;

use litestream_ltx::{LtxHeader, LtxWriter, LTX_MAGIC};
use litestream_storage::{ObjectStoreBackend, ReplicaClient};
use litestream_vfs::{ReplicaVfs, VfsConfig};
use object_store::memory::InMemory;
use object_store::path::Path;

fn test_client() -> Arc<dyn ReplicaClient> {
    let store = Arc::new(InMemory::new());
    Arc::new(ObjectStoreBackend::new(store, Path::from("test"), "memory"))
}

fn make_ltx(
    page_size: u32,
    min_txid: u64,
    max_txid: u64,
    pages: &[(u32, u8)],
    commit: u32,
) -> Vec<u8> {
    let header = LtxHeader {
        magic: LTX_MAGIC,
        flags: 0,
        page_size,
        commit,
        min_txid,
        max_txid,
        timestamp: max_txid as i64 * 1000,
        pre_apply_checksum: 0,
        wal_offset: 0,
        wal_size: 0,
        wal_salt1: 0,
        wal_salt2: 0,
        node_id: 0,
    };
    let mut buf = Vec::new();
    let mut writer = LtxWriter::new(&mut buf, header).unwrap();
    for &(pgno, fill) in pages {
        let data = vec![fill; page_size as usize];
        writer.write_page(pgno, &data).unwrap();
    }
    writer.finish(0).unwrap();
    buf
}

/// Concurrent readers on a hydrated VFS should never panic or return
/// inconsistent data.
#[tokio::test]
async fn test_concurrent_readers() {
    let client = test_client();

    // Write 100 pages
    let pages: Vec<(u32, u8)> = (1..=100).map(|i| (i, (i % 256) as u8)).collect();
    let ltx = make_ltx(512, 1, 1, &pages, 100);
    client.write_ltx_file(0, 1, 1, &ltx).await.unwrap();

    let vfs = Arc::new(ReplicaVfs::new(client, VfsConfig::default()));
    vfs.hydrate().await.unwrap();

    // Spawn 64 concurrent readers
    let mut handles = Vec::new();
    for reader_id in 0..64 {
        let vfs = vfs.clone();
        handles.push(tokio::spawn(async move {
            for _ in 0..100 {
                // Read different pages
                for page_no in 1..=100u32 {
                    let expected = (page_no % 256) as u8;
                    if let Some(data) = vfs.read_page(page_no) {
                        assert_eq!(
                            data[0], expected,
                            "reader {reader_id}: page {page_no} has wrong data"
                        );
                        assert_eq!(data.len(), 512);
                    }
                }
            }
        }));
    }

    for handle in handles {
        handle.await.unwrap();
    }
}

/// Concurrent readers + a writer (via poll) should not panic or deadlock.
#[tokio::test]
async fn test_concurrent_readers_with_writer() {
    let client = test_client();

    // Initial state: 10 pages
    let pages: Vec<(u32, u8)> = (1..=10).map(|i| (i, 0xAA)).collect();
    let ltx = make_ltx(512, 1, 1, &pages, 10);
    client.write_ltx_file(0, 1, 1, &ltx).await.unwrap();

    let vfs = Arc::new(ReplicaVfs::new(
        client.clone(),
        VfsConfig {
            poll_interval: Duration::from_millis(5),
            ..Default::default()
        },
    ));
    vfs.hydrate().await.unwrap();

    // Start poller (writer)
    let cancel = tokio_util::sync::CancellationToken::new();
    let cancel_clone = cancel.clone();
    let vfs_poller = vfs.clone();
    let poller_handle = tokio::spawn(async move {
        vfs_poller.start_poller(cancel_clone).await;
    });

    // Concurrently write new LTX files while readers are active
    let writer_client = client.clone();
    let writer_handle = tokio::spawn(async move {
        for txid in 2..=20u64 {
            let pages: Vec<(u32, u8)> = (1..=10).map(|i| (i, (txid % 256) as u8)).collect();
            let ltx = make_ltx(512, txid, txid, &pages, 10);
            writer_client
                .write_ltx_file(0, txid, txid, &ltx)
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    });

    // Spawn 32 readers that keep reading while writes happen
    let mut reader_handles = Vec::new();
    for _ in 0..32 {
        let vfs = vfs.clone();
        reader_handles.push(tokio::spawn(async move {
            for _ in 0..200 {
                for page_no in 1..=10u32 {
                    if let Some(data) = vfs.read_page(page_no) {
                        // Data should be consistently filled with the same byte
                        let fill = data[0];
                        assert!(
                            data.iter().all(|&b| b == fill),
                            "page {page_no} has inconsistent data"
                        );
                    }
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }));
    }

    // Wait for writer to finish
    writer_handle.await.unwrap();

    // Wait for readers to finish
    for handle in reader_handles {
        handle.await.unwrap();
    }

    // Stop poller
    cancel.cancel();
    poller_handle.await.unwrap();
}

/// LRU eviction under pressure from concurrent access should not panic.
#[tokio::test]
async fn test_concurrent_lru_pressure() {
    let client = test_client();

    // Write 200 pages but cache limited to 50
    let pages: Vec<(u32, u8)> = (1..=200).map(|i| (i, (i % 256) as u8)).collect();
    let ltx = make_ltx(512, 1, 1, &pages, 200);
    client.write_ltx_file(0, 1, 1, &ltx).await.unwrap();

    let vfs = Arc::new(ReplicaVfs::new(
        client,
        VfsConfig {
            max_cached_pages: 50,
            ..Default::default()
        },
    ));
    vfs.hydrate().await.unwrap();

    // Cached pages should be limited
    assert!(vfs.cached_pages() <= 50);

    // Spawn readers that access random pages, causing eviction churn
    let mut handles = Vec::new();
    for _ in 0..32 {
        let vfs = vfs.clone();
        handles.push(tokio::spawn(async move {
            for i in 0..500 {
                // Access pages in a pattern that causes LRU churn
                let page_no = ((i * 7 + 3) % 200) + 1;
                let _ = vfs.read_page(page_no as u32);
            }
        }));
    }

    for handle in handles {
        handle.await.unwrap();
    }

    // Cache should still be within limits
    assert!(vfs.cached_pages() <= 50);
}

/// read_at with concurrent access should return consistent byte slices.
#[tokio::test]
async fn test_concurrent_read_at() {
    let client = test_client();

    // Create pages with known patterns
    let mut pages = Vec::new();
    for i in 1..=10u32 {
        pages.push((i, (i * 17 % 256) as u8));
    }
    let ltx = make_ltx(4096, 1, 1, &pages, 10);
    client.write_ltx_file(0, 1, 1, &ltx).await.unwrap();

    let vfs = Arc::new(ReplicaVfs::new(client, VfsConfig::default()));
    vfs.hydrate().await.unwrap();

    // Concurrent read_at from different offsets
    let mut handles = Vec::new();
    for reader in 0..16 {
        let vfs = vfs.clone();
        handles.push(tokio::spawn(async move {
            for _ in 0..100 {
                // Read from different page boundaries
                let page = (reader % 10) as u64;
                let offset = page * 4096;
                let mut buf = [0u8; 16];
                vfs.read_at(&mut buf, offset).unwrap();

                // All bytes should be the same fill value
                let expected = ((page as u32 + 1) * 17 % 256) as u8;
                assert!(
                    buf.iter().all(|&b| b == expected),
                    "read_at at offset {offset} returned inconsistent data"
                );
            }
        }));
    }

    for handle in handles {
        handle.await.unwrap();
    }
}
