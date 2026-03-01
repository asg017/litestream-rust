//! Blocking restore and sync API for ritestream.
//!
//! Provides a simple, synchronous interface for restoring and syncing SQLite
//! databases against a replica URL. A Tokio runtime is created internally —
//! callers see a pure blocking API.
//!
//! # Examples
//!
//! ```no_run
//! use std::path::Path;
//!
//! // Restore a database from S3
//! ritestream_api::restore("s3://bucket/prefix", Path::new("my.db")).unwrap();
//!
//! // Sync local WAL changes to the replica
//! if let Some(result) = ritestream_api::sync("s3://bucket/prefix", Path::new("my.db")).unwrap() {
//!     println!("synced txid={}, {} pages", result.txid, result.page_count);
//! }
//! ```

pub mod client;
pub mod error;
#[cfg(feature = "ffi")]
pub mod ffi;

pub use client::client_from_url;
pub use error::{Error, Result};
pub use ritestream_core::sync::SyncResult;
pub use ritestream_storage::ReplicaClient;

use std::path::Path;

/// Restore a database from a replica URL.
///
/// Downloads all LTX files from the replica and applies them to build a
/// complete database at `db_path`. Creates a Tokio runtime internally.
pub fn restore(url: &str, db_path: &Path) -> Result<()> {
    let client = client_from_url(url)?;
    restore_with_client(client.as_ref(), db_path)
}

/// Restore a database using a pre-built replica client.
///
/// Downloads all LTX files from the replica and applies them to build a
/// complete database at `db_path`. Creates a Tokio runtime internally.
pub fn restore_with_client(client: &dyn ReplicaClient, db_path: &Path) -> Result<()> {
    let rt = tokio::runtime::Runtime::new().map_err(|e| Error::Runtime(e.to_string()))?;
    rt.block_on(ritestream_core::sync::restore_from_replica(
        client, db_path, 0,
    ))?;
    tracing::info!(path = %db_path.display(), "restore complete");
    Ok(())
}

/// Sync a database's WAL changes to a replica URL.
///
/// Reads the WAL file for the database at `db_path`, generates an LTX file
/// from committed frames, and uploads it to the replica. If no WAL exists or
/// it contains no committed frames, performs a full snapshot from the database
/// file.
///
/// Returns `Ok(None)` if the database file does not exist or is empty.
/// Creates a Tokio runtime internally.
pub fn sync(url: &str, db_path: &Path) -> Result<Option<SyncResult>> {
    let client = client_from_url(url)?;
    sync_with_client(client.as_ref(), db_path)
}

/// Sync a database's WAL changes using a pre-built replica client.
///
/// See [`sync`] for details. Creates a Tokio runtime internally.
pub fn sync_with_client(client: &dyn ReplicaClient, db_path: &Path) -> Result<Option<SyncResult>> {
    if !db_path.exists() {
        return Ok(None);
    }

    let db_data = std::fs::read(db_path)?;
    if db_data.is_empty() {
        return Ok(None);
    }

    // Detect page size from the database header (bytes 16-17, big-endian).
    let page_size = if db_data.len() >= 100 {
        let raw = u16::from_be_bytes([db_data[16], db_data[17]]);
        // SQLite uses 1 to mean 65536
        if raw == 1 {
            65536u32
        } else {
            raw as u32
        }
    } else {
        4096
    };

    let wal_path = ritestream_core::monitor::wal_path_for(db_path);
    let timestamp_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64;

    // Determine next TXID by checking what's already on the replica.
    let rt = tokio::runtime::Runtime::new().map_err(|e| Error::Runtime(e.to_string()))?;
    let files = rt.block_on(client.ltx_files(0, 0, false))?;
    let next_txid = files.iter().map(|f| f.max_txid).max().unwrap_or(0) + 1;

    // Try WAL-based incremental sync first, fall back to full snapshot.
    let sync_result = if wal_path.exists() {
        let wal_data = std::fs::read(&wal_path)?;
        match ritestream_core::sync::generate_ltx_from_wal(
            &wal_data,
            next_txid,
            page_size,
            timestamp_ms,
        )? {
            Some(r) => Some(r),
            None => ritestream_core::sync::generate_ltx_from_db(
                &db_data,
                page_size,
                next_txid,
                timestamp_ms,
            )?,
        }
    } else {
        ritestream_core::sync::generate_ltx_from_db(&db_data, page_size, next_txid, timestamp_ms)?
    };

    // Upload the generated LTX file.
    if let Some(ref result) = sync_result {
        rt.block_on(client.write_ltx_file(0, result.txid, result.txid, &result.ltx_data))?;
        tracing::info!(
            path = %db_path.display(),
            txid = result.txid,
            pages = result.page_count,
            "sync complete"
        );
    }

    Ok(sync_result)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use ritestream_storage::ObjectStoreBackend;

    fn memory_client(name: &str) -> Arc<dyn ReplicaClient> {
        let store = Arc::new(object_store::memory::InMemory::new());
        Arc::new(ObjectStoreBackend::new(
            store,
            object_store::path::Path::from(name),
            "memory",
        ))
    }

    #[test]
    fn test_sync_missing_db_returns_none() {
        let client = memory_client("test-sync-missing");
        let result =
            sync_with_client(client.as_ref(), Path::new("/nonexistent/db.sqlite")).unwrap();
        assert!(result.is_none());
    }

    #[test]
    fn test_sync_and_restore_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("test.db");

        // Create a minimal SQLite database (header + one page).
        let page_size = 4096u32;
        let mut db_data = vec![0u8; page_size as usize];
        // SQLite header magic
        db_data[..16].copy_from_slice(b"SQLite format 3\0");
        // Page size at offset 16 (big-endian)
        db_data[16..18].copy_from_slice(&(page_size as u16).to_be_bytes());
        std::fs::write(&db_path, &db_data).unwrap();

        let client = memory_client("test-roundtrip");

        // Sync (full snapshot, no WAL)
        let result = sync_with_client(client.as_ref(), &db_path).unwrap();
        assert!(result.is_some());
        let sr = result.unwrap();
        assert_eq!(sr.txid, 1);
        assert_eq!(sr.page_count, 1);

        // Restore to a new path
        let restored_path = dir.path().join("restored.db");
        restore_with_client(client.as_ref(), &restored_path).unwrap();

        let restored = std::fs::read(&restored_path).unwrap();
        assert_eq!(restored, db_data);
    }

    #[test]
    fn test_client_from_url_local_path() {
        let dir = tempfile::tempdir().unwrap();
        let url = dir.path().join("replica").to_string_lossy().to_string();
        let client = client_from_url(&url).unwrap();
        assert_eq!(client.client_type(), "file");
    }

    #[test]
    fn test_client_from_url_file_scheme() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("file://{}", dir.path().join("replica").display());
        let client = client_from_url(&url).unwrap();
        assert_eq!(client.client_type(), "file");
    }
}
