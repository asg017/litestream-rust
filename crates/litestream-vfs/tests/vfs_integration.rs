//! Integration tests for litestream-vfs exercising the full pipeline.

use std::sync::Arc;
use std::time::Duration;

use litestream_ltx::{LtxHeader, LtxWriter, LTX_MAGIC, TXID};
use litestream_storage::{ObjectStoreBackend, ReplicaClient};
use litestream_vfs::{ReplicaVfs, VfsConfig};
use object_store::memory::InMemory;
use object_store::path::Path;
use tokio_util::sync::CancellationToken;

fn test_client() -> Arc<dyn ReplicaClient> {
    let store = Arc::new(InMemory::new());
    Arc::new(ObjectStoreBackend::new(store, Path::from("test"), "memory"))
}

fn make_ltx_with_commit(
    page_size: u32,
    min_txid: TXID,
    max_txid: TXID,
    commit: u32,
    pages: &[(u32, u8)],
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

fn make_ltx(page_size: u32, min_txid: TXID, max_txid: TXID, pages: &[(u32, u8)]) -> Vec<u8> {
    let commit = pages.iter().map(|&(pgno, _)| pgno).max().unwrap_or(0);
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

/// Test full pipeline: write LTX files, hydrate VFS, read pages, poll for updates.
#[tokio::test]
async fn test_full_vfs_pipeline() {
    let client = test_client();

    // Phase 1: Write initial LTX files (simulating 3 transactions)
    let ltx1 = make_ltx(4096, 1, 1, &[(1, 0x11), (2, 0x22)]);
    let ltx2 = make_ltx(4096, 2, 2, &[(2, 0x33), (3, 0x44)]);
    // ltx3 updates page 1 only, but commit=3 means DB still has 3 pages
    let ltx3 = make_ltx_with_commit(4096, 3, 3, 3, &[(1, 0x55)]);
    client.write_ltx_file(0, 1, 1, &ltx1).await.unwrap();
    client.write_ltx_file(0, 2, 2, &ltx2).await.unwrap();
    client.write_ltx_file(0, 3, 3, &ltx3).await.unwrap();

    // Phase 2: Create VFS and hydrate
    let vfs = ReplicaVfs::new(client.clone(), VfsConfig::default());
    let result = vfs.hydrate().await.unwrap();

    assert_eq!(result.page_size, 4096);
    assert_eq!(result.db_size, 3);
    assert_eq!(result.max_txid, 3);
    assert_eq!(result.files_read, 3);

    // Verify page data reflects latest writes
    let page1 = vfs.read_page(1).unwrap();
    assert_eq!(page1[0], 0x55); // Updated by txid 3
    assert_eq!(page1.len(), 4096);

    let page2 = vfs.read_page(2).unwrap();
    assert_eq!(page2[0], 0x33); // Updated by txid 2

    let page3 = vfs.read_page(3).unwrap();
    assert_eq!(page3[0], 0x44); // Added by txid 2

    // Phase 3: Write a new transaction and poll
    let ltx4 = make_ltx(4096, 4, 4, &[(3, 0xFF)]);
    client.write_ltx_file(0, 4, 4, &ltx4).await.unwrap();

    let poll_result = vfs.poll().await.unwrap();
    assert!(poll_result.changed);
    assert_eq!(poll_result.new_txid, 4);

    let page3_updated = vfs.read_page(3).unwrap();
    assert_eq!(page3_updated[0], 0xFF);

    // Phase 4: Verify byte-level reads work across pages
    let mut buf = [0u8; 8192]; // 2 pages
    vfs.read_at(&mut buf, 0).unwrap();
    assert_eq!(buf[0], 0x55); // start of page 1
    assert_eq!(buf[4096], 0x33); // start of page 2
}

/// Test VFS with SQLite-like header page.
#[tokio::test]
async fn test_vfs_sqlite_header() {
    let client = test_client();

    // Create a page that looks like a SQLite header
    let mut page1 = vec![0u8; 4096];
    page1[..16].copy_from_slice(b"SQLite format 3\0");
    page1[16..18].copy_from_slice(&4096u16.to_be_bytes()); // page size

    let header = LtxHeader {
        magic: LTX_MAGIC,
        flags: 0,
        page_size: 4096,
        commit: 1,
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
    let mut buf = Vec::new();
    let mut writer = LtxWriter::new(&mut buf, header).unwrap();
    writer.write_page(1, &page1).unwrap();
    writer.finish(0).unwrap();
    client.write_ltx_file(0, 1, 1, &buf).await.unwrap();

    let vfs = ReplicaVfs::new(client, VfsConfig::default());
    vfs.hydrate().await.unwrap();

    // Read the SQLite header string via read_at
    let mut header_buf = [0u8; 16];
    vfs.read_at(&mut header_buf, 0).unwrap();
    assert_eq!(&header_buf, b"SQLite format 3\0");

    // Read page size from offset 16
    let mut ps_buf = [0u8; 2];
    vfs.read_at(&mut ps_buf, 16).unwrap();
    assert_eq!(u16::from_be_bytes(ps_buf), 4096);
}

/// Test background poller with cancellation.
#[tokio::test]
async fn test_vfs_poller_with_updates() {
    let client = test_client();
    let ltx1 = make_ltx(512, 1, 1, &[(1, 0xAA)]);
    client.write_ltx_file(0, 1, 1, &ltx1).await.unwrap();

    let vfs = Arc::new(ReplicaVfs::new(
        client.clone(),
        VfsConfig {
            poll_interval: Duration::from_millis(20),
            ..Default::default()
        },
    ));
    vfs.hydrate().await.unwrap();

    let cancel = CancellationToken::new();
    let cancel_clone = cancel.clone();
    let vfs_clone = vfs.clone();
    let handle = tokio::spawn(async move {
        vfs_clone.start_poller(cancel_clone).await;
    });

    // Write a new transaction while poller is running
    let ltx2 = make_ltx(512, 2, 2, &[(1, 0xBB)]);
    client.write_ltx_file(0, 2, 2, &ltx2).await.unwrap();

    // Wait for poller to pick it up
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Page should be updated
    assert_eq!(vfs.read_page(1).unwrap()[0], 0xBB);
    assert_eq!(vfs.pos().await, 2);

    cancel.cancel();
    handle.await.unwrap();
}

/// Test VFS with cached pages limit (LRU eviction).
#[tokio::test]
async fn test_vfs_lru_eviction() {
    let client = test_client();
    let ltx = make_ltx(
        512,
        1,
        1,
        &[(1, 0xAA), (2, 0xBB), (3, 0xCC), (4, 0xDD), (5, 0xEE)],
    );
    client.write_ltx_file(0, 1, 1, &ltx).await.unwrap();

    let vfs = ReplicaVfs::new(
        client,
        VfsConfig {
            max_cached_pages: 3,
            ..Default::default()
        },
    );
    vfs.hydrate().await.unwrap();

    // Only the last 3 pages should be cached (LRU evicts oldest)
    assert_eq!(vfs.cached_pages(), 3);
    // Pages 4 and 5 should be present
    assert!(vfs.read_page(4).is_some());
    assert!(vfs.read_page(5).is_some());
}
