//! Integration tests for the NATS JetStream backend.
//!
//! These tests require a running NATS server with JetStream enabled
//! and are gated behind the `integration-nats` feature flag.
//!
//! Run with:
//!   cargo test -p litestream-nats --features integration-nats
//!
//! Environment variables:
//!   NATS_URL    - NATS server URL (default: nats://localhost:4222)
//!   NATS_BUCKET - JetStream object store bucket (default: litestream-test)

#![cfg(feature = "integration-nats")]

use litestream_ltx::{LtxHeader, LtxWriter, LTX_MAGIC};
use litestream_nats::{NatsBackend, NatsConfig};
use litestream_storage::ReplicaClient;

fn test_config() -> NatsConfig {
    NatsConfig {
        url: std::env::var("NATS_URL").unwrap_or_else(|_| "nats://localhost:4222".to_string()),
        bucket: std::env::var("NATS_BUCKET")
            .unwrap_or_else(|_| "litestream-test".to_string()),
        prefix: format!("test-{}", std::process::id()),
    }
}

fn make_ltx(min_txid: u64, max_txid: u64) -> Vec<u8> {
    let header = LtxHeader {
        magic: LTX_MAGIC,
        flags: 0,
        page_size: 4096,
        commit: 1,
        min_txid,
        max_txid,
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
    let page = vec![0xAB; 4096];
    writer.write_page(1, &page).unwrap();
    writer.finish(0).unwrap();
    buf
}

#[tokio::test]
async fn test_nats_write_and_read() {
    let backend = NatsBackend::new(test_config());
    backend.init().await.expect("init failed");

    // Write
    let ltx_data = make_ltx(1, 1);
    let info = backend
        .write_ltx_file(0, 1, 1, &ltx_data)
        .await
        .expect("write failed");
    assert_eq!(info.min_txid, 1);
    assert_eq!(info.size, ltx_data.len() as u64);

    // List
    let files = backend.ltx_files(0, 0, false).await.expect("list failed");
    assert!(files.iter().any(|f| f.min_txid == 1 && f.max_txid == 1));

    // Read
    let data = backend
        .open_ltx_file(0, 1, 1, 0, 0)
        .await
        .expect("read failed");
    assert_eq!(data, ltx_data);

    // Cleanup
    let to_delete = vec![litestream_ltx::FileInfo {
        level: 0,
        min_txid: 1,
        max_txid: 1,
        size: ltx_data.len() as u64,
        timestamp: 0,
    }];
    backend.delete_ltx_files(&to_delete).await.unwrap();
}

#[tokio::test]
async fn test_nats_seek_filter() {
    let backend = NatsBackend::new(test_config());
    backend.init().await.expect("init failed");

    // Write files at txids 1, 2, 3
    for txid in 1..=3u64 {
        let ltx = make_ltx(txid, txid);
        backend.write_ltx_file(0, txid, txid, &ltx).await.unwrap();
    }

    // Seek past txid 1 - should only return 2, 3
    let files = backend.ltx_files(0, 1, false).await.unwrap();
    assert!(files.iter().all(|f| f.min_txid > 1));

    // Cleanup
    for txid in 1..=3u64 {
        let to_delete = vec![litestream_ltx::FileInfo {
            level: 0,
            min_txid: txid,
            max_txid: txid,
            size: 0,
            timestamp: 0,
        }];
        let _ = backend.delete_ltx_files(&to_delete).await;
    }
}
