//! Integration tests for the S3 backend via `object_store`.
//!
//! These tests require access to an S3-compatible bucket and are gated behind
//! the `integration-s3` feature flag.
//!
//! Run with:
//!   cargo test -p litestream-storage --features integration-s3
//!
//! Environment variables:
//!   LITESTREAM_S3_BUCKET          - S3 bucket name (required)
//!   LITESTREAM_S3_ENDPOINT        - Custom endpoint URL (optional, for MinIO/R2/Tigris)
//!   LITESTREAM_S3_FORCE_PATH_STYLE - Set to "true" for path-style access (optional)
//!   AWS_ACCESS_KEY_ID             - AWS access key
//!   AWS_SECRET_ACCESS_KEY         - AWS secret key
//!   AWS_REGION                    - AWS region (default: us-east-1)

#![cfg(feature = "integration-s3")]

use litestream_ltx::{FileInfo, LtxHeader, LtxWriter, LTX_MAGIC};
use litestream_storage::{ObjectStoreBackend, ReplicaClient};
use object_store::aws::AmazonS3Builder;
use object_store::path::Path;
use std::sync::Arc;

fn test_backend() -> ObjectStoreBackend {
    let bucket = std::env::var("LITESTREAM_S3_BUCKET").expect("LITESTREAM_S3_BUCKET must be set");

    let mut builder = AmazonS3Builder::from_env().with_bucket_name(&bucket);

    if let Ok(endpoint) = std::env::var("LITESTREAM_S3_ENDPOINT") {
        builder = builder.with_endpoint(&endpoint);
    }

    if std::env::var("LITESTREAM_S3_FORCE_PATH_STYLE")
        .map(|v| v == "true" || v == "1")
        .unwrap_or(false)
    {
        builder = builder.with_virtual_hosted_style_request(false);
    }

    let store = Arc::new(builder.build().expect("failed to build S3 client"));
    let prefix = Path::from("litestream-test");
    ObjectStoreBackend::new(store, prefix, "s3")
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
async fn test_s3_write_and_read() {
    let backend = test_backend();
    let _ = backend.delete_all().await;

    let ltx_data = make_ltx(1, 1);
    let info = backend
        .write_ltx_file(0, 1, 1, &ltx_data)
        .await
        .expect("write failed");
    assert_eq!(info.min_txid, 1);
    assert_eq!(info.max_txid, 1);

    let data = backend
        .open_ltx_file(0, 1, 1, 0, 0)
        .await
        .expect("read failed");
    assert_eq!(data, ltx_data);

    backend.delete_all().await.expect("cleanup failed");
}

#[tokio::test]
async fn test_s3_list_with_seek() {
    let backend = test_backend();
    let _ = backend.delete_all().await;

    let ltx1 = make_ltx(1, 1);
    let ltx2 = make_ltx(2, 2);
    let ltx3 = make_ltx(3, 3);
    backend.write_ltx_file(0, 1, 1, &ltx1).await.unwrap();
    backend.write_ltx_file(0, 2, 2, &ltx2).await.unwrap();
    backend.write_ltx_file(0, 3, 3, &ltx3).await.unwrap();

    // List all
    let files = backend.ltx_files(0, 0, false).await.unwrap();
    assert_eq!(files.len(), 3);

    // List with seek
    let files = backend.ltx_files(0, 2, false).await.unwrap();
    assert_eq!(files.len(), 2);
    assert_eq!(files[0].min_txid, 2);
    assert_eq!(files[1].min_txid, 3);

    backend.delete_all().await.unwrap();
}

#[tokio::test]
async fn test_s3_delete() {
    let backend = test_backend();
    let _ = backend.delete_all().await;

    let ltx1 = make_ltx(1, 1);
    let ltx2 = make_ltx(2, 2);
    backend.write_ltx_file(0, 1, 1, &ltx1).await.unwrap();
    backend.write_ltx_file(0, 2, 2, &ltx2).await.unwrap();

    let to_delete = vec![FileInfo {
        level: 0,
        min_txid: 1,
        max_txid: 1,
        size: ltx1.len() as u64,
        timestamp: 0,
    }];
    backend.delete_ltx_files(&to_delete).await.unwrap();

    let remaining = backend.ltx_files(0, 0, false).await.unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].min_txid, 2);

    backend.delete_all().await.unwrap();
}

#[tokio::test]
async fn test_s3_range_read() {
    let backend = test_backend();
    let _ = backend.delete_all().await;

    let ltx_data = make_ltx(1, 1);
    backend.write_ltx_file(0, 1, 1, &ltx_data).await.unwrap();

    // Read only the header
    let header_data = backend
        .open_ltx_file(0, 1, 1, 0, litestream_ltx::LTX_HEADER_SIZE as i64)
        .await
        .unwrap();
    assert_eq!(header_data.len(), litestream_ltx::LTX_HEADER_SIZE);
    assert_eq!(header_data, &ltx_data[..litestream_ltx::LTX_HEADER_SIZE]);

    backend.delete_all().await.unwrap();
}

#[tokio::test]
async fn test_s3_delete_all() {
    let backend = test_backend();
    let _ = backend.delete_all().await;

    let ltx1 = make_ltx(1, 1);
    let ltx2 = make_ltx(2, 2);
    backend.write_ltx_file(0, 1, 1, &ltx1).await.unwrap();
    backend.write_ltx_file(1, 2, 2, &ltx2).await.unwrap();

    backend.delete_all().await.unwrap();

    let files0 = backend.ltx_files(0, 0, false).await.unwrap();
    let files1 = backend.ltx_files(1, 0, false).await.unwrap();
    assert!(files0.is_empty());
    assert!(files1.is_empty());
}
