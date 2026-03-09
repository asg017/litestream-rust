//! ReplicaClient trait and object_store adapter for litestream.
//!
//! Defines the abstract storage backend interface and provides a unified
//! adapter wrapping any `object_store::ObjectStore` implementation.

use std::sync::Arc;

use object_store::path::Path;
use object_store::{ObjectStore, PutPayload};

pub use ritestream_ltx::{FileInfo, LtxFileIterator, TXID};

/// Errors from storage operations.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("storage error: {0}")]
    Storage(#[from] object_store::Error),

    #[error("LTX error: {0}")]
    Ltx(#[from] ritestream_ltx::Error),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("LTX file not found: level={level} txid={min_txid}-{max_txid}")]
    LtxNotFound {
        level: u8,
        min_txid: TXID,
        max_txid: TXID,
    },

    #[error("invalid filename in storage: {0}")]
    InvalidFilename(String),

    #[error("{0}")]
    Other(String),
}

pub type Result<T> = std::result::Result<T, Error>;

/// Core trait for storage backends, matching Go's ReplicaClient interface.
///
/// Ported from: litestream/replica_client.go
#[async_trait::async_trait]
pub trait ReplicaClient: Send + Sync {
    /// Returns the backend type name (e.g., "s3", "gcs", "file").
    fn client_type(&self) -> &str;

    /// Initialize the backend (create directories, verify access, etc.).
    async fn init(&self) -> Result<()>;

    /// List LTX files at the given level, starting after `seek` TXID.
    async fn ltx_files(&self, level: u8, seek: TXID, use_metadata: bool) -> Result<Vec<FileInfo>>;

    /// Open an LTX file for reading, optionally at a byte offset/size.
    async fn open_ltx_file(
        &self,
        level: u8,
        min_txid: TXID,
        max_txid: TXID,
        offset: i64,
        size: i64,
    ) -> Result<Vec<u8>>;

    /// Write an LTX file to storage.
    async fn write_ltx_file(
        &self,
        level: u8,
        min_txid: TXID,
        max_txid: TXID,
        data: &[u8],
    ) -> Result<FileInfo>;

    /// Delete the specified LTX files.
    async fn delete_ltx_files(&self, files: &[FileInfo]) -> Result<()>;

    /// Download an LTX file, calling `on_chunk` after each chunk received.
    ///
    /// Returns the complete file data. The default implementation delegates to
    /// [`open_ltx_file`](Self::open_ltx_file) with no intermediate progress.
    /// Backends backed by streaming stores (e.g. S3) can override this to
    /// report byte-level progress.
    async fn open_ltx_file_streaming(
        &self,
        level: u8,
        min_txid: TXID,
        max_txid: TXID,
        on_chunk: &(dyn Fn(usize) + Send + Sync),
    ) -> Result<Vec<u8>> {
        let data = self.open_ltx_file(level, min_txid, max_txid, 0, 0).await?;
        on_chunk(data.len());
        Ok(data)
    }

    /// Delete all data for this replica.
    async fn delete_all(&self) -> Result<()>;
}

/// Wraps any `object_store::ObjectStore` into a `ReplicaClient`.
///
/// Supports S3, GCS, Azure, local filesystem, and in-memory backends
/// through the unified `object_store` crate.
///
/// **Path layout on storage:**
/// ```text
/// {prefix}/ltx/{level}/{min_txid:016x}-{max_txid:016x}.ltx
/// ```
///
/// Ported from: litestream/s3/replica_client.go, litestream/file/replica_client.go
pub struct ObjectStoreBackend {
    store: Arc<dyn ObjectStore>,
    prefix: Path,
    /// Backend type name for display/logging.
    backend_type: String,
}

impl ObjectStoreBackend {
    /// Create a new backend wrapping the given object store.
    pub fn new(store: Arc<dyn ObjectStore>, prefix: Path, backend_type: &str) -> Self {
        Self {
            store,
            prefix,
            backend_type: backend_type.to_string(),
        }
    }

    /// Build the object_store path for an LTX file.
    ///
    /// Uses `{prefix}/{level:04x}/{filename}` to match Go litestream's S3
    /// replica client path format (see s3/replica_client.go).
    fn ltx_path(&self, level: u8, min_txid: TXID, max_txid: TXID) -> Path {
        let filename = ritestream_ltx::format_filename(min_txid, max_txid);
        Path::from(format!("{}/{:04x}/{filename}", self.prefix, level))
    }

    /// Build the prefix path for listing a level directory.
    fn level_prefix(&self, level: u8) -> Path {
        Path::from(format!("{}/{:04x}/", self.prefix, level))
    }
}

#[async_trait::async_trait]
impl ReplicaClient for ObjectStoreBackend {
    fn client_type(&self) -> &str {
        &self.backend_type
    }

    async fn init(&self) -> Result<()> {
        // object_store backends are initialized on construction.
        // For file backends, the directory is created on first write.
        Ok(())
    }

    async fn ltx_files(&self, level: u8, seek: TXID, _use_metadata: bool) -> Result<Vec<FileInfo>> {
        let prefix = self.level_prefix(level);

        let mut files = Vec::new();
        let list_result = self.store.list(Some(&prefix));

        use futures::TryStreamExt;
        let objects: Vec<_> = list_result.try_collect().await?;

        for meta in objects {
            // Extract filename from the full path
            let filename = meta
                .location
                .filename()
                .ok_or_else(|| Error::InvalidFilename(meta.location.to_string()))?;

            let (min_txid, max_txid) = match ritestream_ltx::parse_filename(filename) {
                Some(ids) => ids,
                None => continue, // Skip non-LTX files silently
            };

            // Apply seek filter: skip files with min_txid < seek
            if min_txid < seek {
                continue;
            }

            files.push(FileInfo {
                level,
                min_txid,
                max_txid,
                size: meta.size as u64,
                // Use last_modified as timestamp (ms since epoch).
                // For accurate timestamps, backends that support metadata
                // would read the `litestream-timestamp` attribute.
                timestamp: meta.last_modified.timestamp_millis(),
            });
        }

        // Sort by min_txid for consistent ordering
        files.sort_by_key(|f| f.min_txid);

        Ok(files)
    }

    async fn open_ltx_file(
        &self,
        level: u8,
        min_txid: TXID,
        max_txid: TXID,
        offset: i64,
        size: i64,
    ) -> Result<Vec<u8>> {
        let path = self.ltx_path(level, min_txid, max_txid);

        let data = if size > 0 {
            // Range read
            let start = offset as usize;
            let end = start + size as usize;
            let result = self.store.get_range(&path, start..end).await;
            match result {
                Ok(bytes) => bytes.to_vec(),
                Err(object_store::Error::NotFound { .. }) => {
                    return Err(Error::LtxNotFound {
                        level,
                        min_txid,
                        max_txid,
                    });
                }
                Err(e) => return Err(e.into()),
            }
        } else if offset > 0 {
            // Read from offset to end: get full object then slice
            let result = self.store.get(&path).await;
            match result {
                Ok(get_result) => {
                    let bytes = get_result.bytes().await?;
                    bytes.slice(offset as usize..).to_vec()
                }
                Err(object_store::Error::NotFound { .. }) => {
                    return Err(Error::LtxNotFound {
                        level,
                        min_txid,
                        max_txid,
                    });
                }
                Err(e) => return Err(e.into()),
            }
        } else {
            // Read entire file
            let result = self.store.get(&path).await;
            match result {
                Ok(get_result) => get_result.bytes().await?.to_vec(),
                Err(object_store::Error::NotFound { .. }) => {
                    return Err(Error::LtxNotFound {
                        level,
                        min_txid,
                        max_txid,
                    });
                }
                Err(e) => return Err(e.into()),
            }
        };

        Ok(data)
    }

    async fn open_ltx_file_streaming(
        &self,
        level: u8,
        min_txid: TXID,
        max_txid: TXID,
        on_chunk: &(dyn Fn(usize) + Send + Sync),
    ) -> Result<Vec<u8>> {
        let path = self.ltx_path(level, min_txid, max_txid);
        let get_result = match self.store.get(&path).await {
            Ok(r) => r,
            Err(object_store::Error::NotFound { .. }) => {
                return Err(Error::LtxNotFound {
                    level,
                    min_txid,
                    max_txid,
                });
            }
            Err(e) => return Err(e.into()),
        };

        use futures::StreamExt;
        let mut buf = Vec::new();
        let mut stream = get_result.into_stream();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk?;
            buf.extend_from_slice(&chunk);
            on_chunk(chunk.len());
        }
        Ok(buf)
    }

    async fn write_ltx_file(
        &self,
        level: u8,
        min_txid: TXID,
        max_txid: TXID,
        data: &[u8],
    ) -> Result<FileInfo> {
        let path = self.ltx_path(level, min_txid, max_txid);
        let size = data.len() as u64;

        // Extract timestamp from the LTX header if present
        let timestamp = if data.len() >= ritestream_ltx::LTX_HEADER_SIZE {
            let mut hdr_buf = [0u8; ritestream_ltx::LTX_HEADER_SIZE];
            hdr_buf.copy_from_slice(&data[..ritestream_ltx::LTX_HEADER_SIZE]);
            match ritestream_ltx::LtxHeader::from_bytes(&hdr_buf) {
                Ok(hdr) => hdr.timestamp,
                Err(_) => 0,
            }
        } else {
            0
        };

        let payload = PutPayload::from(data.to_vec());
        self.store.put(&path, payload).await?;

        Ok(FileInfo {
            level,
            min_txid,
            max_txid,
            size,
            timestamp,
        })
    }

    async fn delete_ltx_files(&self, files: &[FileInfo]) -> Result<()> {
        for file in files {
            let path = self.ltx_path(file.level, file.min_txid, file.max_txid);
            match self.store.delete(&path).await {
                Ok(()) => {}
                Err(object_store::Error::NotFound { .. }) => {
                    // Ignore not-found errors (idempotent delete)
                }
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }

    async fn delete_all(&self) -> Result<()> {
        use futures::TryStreamExt;
        let list_result = self.store.list(Some(&self.prefix));
        let objects: Vec<_> = list_result.try_collect().await?;

        for meta in objects {
            self.store.delete(&meta.location).await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;

    fn test_backend() -> ObjectStoreBackend {
        let store = Arc::new(InMemory::new());
        ObjectStoreBackend::new(store, Path::from("test-db"), "memory")
    }

    #[test]
    fn test_trait_is_object_safe() {
        fn _assert_object_safe(_: &dyn ReplicaClient) {}
    }

    #[test]
    fn test_ltx_path() {
        let backend = test_backend();
        let path = backend.ltx_path(0, 1, 16);
        assert_eq!(
            path.to_string(),
            "test-db/0000/0000000000000001-0000000000000010.ltx"
        );
    }

    #[test]
    fn test_ltx_path_high_level() {
        let backend = test_backend();
        let path = backend.ltx_path(9, 1, 1234);
        assert_eq!(
            path.to_string(),
            "test-db/0009/0000000000000001-00000000000004d2.ltx"
        );
    }

    #[tokio::test]
    async fn test_write_and_read_ltx_file() {
        let backend = test_backend();

        // Create a minimal LTX file
        let header = ritestream_ltx::LtxHeader {
            magic: ritestream_ltx::LTX_MAGIC,
            flags: 0,
            page_size: 512,
            commit: 1,
            min_txid: 1,
            max_txid: 5,
            timestamp: 1000,
            pre_apply_checksum: 0,
            wal_offset: 0,
            wal_size: 0,
            wal_salt1: 0,
            wal_salt2: 0,
            node_id: 0,
        };
        let mut buf = Vec::new();
        let mut writer = ritestream_ltx::LtxWriter::new(&mut buf, header).unwrap();
        writer.write_page(1, &[0xAA; 512]).unwrap();
        writer.finish(0).unwrap();

        // Write
        let info = backend.write_ltx_file(0, 1, 5, &buf).await.unwrap();
        assert_eq!(info.level, 0);
        assert_eq!(info.min_txid, 1);
        assert_eq!(info.max_txid, 5);
        assert_eq!(info.size, buf.len() as u64);
        assert_eq!(info.timestamp, 1000);

        // Read entire file
        let data = backend.open_ltx_file(0, 1, 5, 0, 0).await.unwrap();
        assert_eq!(data, buf);

        // Read with range
        let partial = backend
            .open_ltx_file(0, 1, 5, 0, ritestream_ltx::LTX_HEADER_SIZE as i64)
            .await
            .unwrap();
        assert_eq!(partial.len(), ritestream_ltx::LTX_HEADER_SIZE);
        assert_eq!(partial, &buf[..ritestream_ltx::LTX_HEADER_SIZE]);
    }

    #[tokio::test]
    async fn test_ltx_files_listing() {
        let backend = test_backend();

        // Write a few LTX files at different levels
        let dummy = vec![0u8; 50];
        backend.write_ltx_file(0, 1, 5, &dummy).await.unwrap();
        backend.write_ltx_file(0, 6, 10, &dummy).await.unwrap();
        backend.write_ltx_file(0, 11, 15, &dummy).await.unwrap();
        backend.write_ltx_file(1, 1, 15, &dummy).await.unwrap();

        // List level 0
        let files = backend.ltx_files(0, 0, false).await.unwrap();
        assert_eq!(files.len(), 3);
        assert_eq!(files[0].min_txid, 1);
        assert_eq!(files[1].min_txid, 6);
        assert_eq!(files[2].min_txid, 11);

        // List level 0 with seek
        let files = backend.ltx_files(0, 6, false).await.unwrap();
        assert_eq!(files.len(), 2);
        assert_eq!(files[0].min_txid, 6);
        assert_eq!(files[1].min_txid, 11);

        // List level 1
        let files = backend.ltx_files(1, 0, false).await.unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].min_txid, 1);
        assert_eq!(files[0].max_txid, 15);
    }

    #[tokio::test]
    async fn test_delete_ltx_files() {
        let backend = test_backend();

        let dummy = vec![0u8; 50];
        backend.write_ltx_file(0, 1, 5, &dummy).await.unwrap();
        backend.write_ltx_file(0, 6, 10, &dummy).await.unwrap();

        // Delete first file
        let to_delete = [FileInfo {
            level: 0,
            min_txid: 1,
            max_txid: 5,
            size: 50,
            timestamp: 0,
        }];
        backend.delete_ltx_files(&to_delete).await.unwrap();

        // Only second file remains
        let files = backend.ltx_files(0, 0, false).await.unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].min_txid, 6);
    }

    #[tokio::test]
    async fn test_delete_all() {
        let backend = test_backend();

        let dummy = vec![0u8; 50];
        backend.write_ltx_file(0, 1, 5, &dummy).await.unwrap();
        backend.write_ltx_file(1, 1, 5, &dummy).await.unwrap();

        backend.delete_all().await.unwrap();

        let files0 = backend.ltx_files(0, 0, false).await.unwrap();
        let files1 = backend.ltx_files(1, 0, false).await.unwrap();
        assert!(files0.is_empty());
        assert!(files1.is_empty());
    }

    #[tokio::test]
    async fn test_open_nonexistent_file() {
        let backend = test_backend();
        let result = backend.open_ltx_file(0, 999, 999, 0, 0).await;
        assert!(matches!(result, Err(Error::LtxNotFound { .. })));
    }

    #[tokio::test]
    async fn test_delete_nonexistent_is_ok() {
        let backend = test_backend();
        let to_delete = [FileInfo {
            level: 0,
            min_txid: 999,
            max_txid: 999,
            size: 0,
            timestamp: 0,
        }];
        // Should not error
        backend.delete_ltx_files(&to_delete).await.unwrap();
    }

    #[tokio::test]
    async fn test_init_is_noop() {
        let backend = test_backend();
        backend.init().await.unwrap();
    }

    #[test]
    fn test_client_type() {
        let backend = test_backend();
        assert_eq!(backend.client_type(), "memory");
    }
}
