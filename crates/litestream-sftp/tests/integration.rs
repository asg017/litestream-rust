//! Integration tests for the SFTP backend.
//!
//! These tests require a running SFTP server and are gated behind the
//! `integration-sftp` feature flag.
//!
//! Run with:
//!   cargo test -p litestream-sftp --features integration-sftp
//!
//! Environment variables:
//!   SFTP_HOST     - SFTP server hostname (default: localhost)
//!   SFTP_PORT     - SFTP server port (default: 2222)
//!   SFTP_USER     - SSH username (default: test)
//!   SFTP_PASSWORD - SSH password (default: test)
//!   SFTP_PATH     - Remote path prefix (default: /upload/test-litestream)

#![cfg(feature = "integration-sftp")]

use litestream_ltx::{LtxHeader, LtxWriter, LTX_MAGIC};
use litestream_sftp::{SftpBackend, SftpConfig};
use litestream_storage::ReplicaClient;

fn test_config() -> SftpConfig {
    SftpConfig {
        host: std::env::var("SFTP_HOST").unwrap_or_else(|_| "localhost".to_string()),
        port: std::env::var("SFTP_PORT")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(2222),
        user: std::env::var("SFTP_USER").unwrap_or_else(|_| "test".to_string()),
        password: Some(
            std::env::var("SFTP_PASSWORD").unwrap_or_else(|_| "test".to_string()),
        ),
        key_path: None,
        path: std::env::var("SFTP_PATH")
            .unwrap_or_else(|_| "/upload/test-litestream".to_string()),
        keepalive_interval: 10,
        max_retries: 2,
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
async fn test_sftp_write_and_read() {
    let backend = SftpBackend::new(test_config());
    backend.init().await.expect("init failed");

    // Clean up first
    let _ = backend.delete_all().await;

    // Write
    let ltx_data = make_ltx(1, 1);
    let info = backend
        .write_ltx_file(0, 1, 1, &ltx_data)
        .await
        .expect("write failed");
    assert_eq!(info.min_txid, 1);
    assert_eq!(info.max_txid, 1);

    // List
    let files = backend.ltx_files(0, 0, false).await.expect("list failed");
    assert!(!files.is_empty());
    assert!(files.iter().any(|f| f.min_txid == 1 && f.max_txid == 1));

    // Read
    let data = backend
        .open_ltx_file(0, 1, 1, 0, 0)
        .await
        .expect("read failed");
    assert_eq!(data, ltx_data);

    // Cleanup
    backend.delete_all().await.expect("cleanup failed");
}

#[tokio::test]
async fn test_sftp_delete() {
    let backend = SftpBackend::new(test_config());
    backend.init().await.expect("init failed");
    let _ = backend.delete_all().await;

    // Write two files
    let ltx1 = make_ltx(1, 1);
    let ltx2 = make_ltx(2, 2);
    backend.write_ltx_file(0, 1, 1, &ltx1).await.unwrap();
    backend.write_ltx_file(0, 2, 2, &ltx2).await.unwrap();

    // Delete first file
    let files = vec![litestream_ltx::FileInfo {
        level: 0,
        min_txid: 1,
        max_txid: 1,
        size: ltx1.len() as u64,
        timestamp: 0,
    }];
    backend.delete_ltx_files(&files).await.unwrap();

    // Only second file should remain
    let remaining = backend.ltx_files(0, 0, false).await.unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].min_txid, 2);

    backend.delete_all().await.unwrap();
}
