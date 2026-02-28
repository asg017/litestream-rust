//! ReplicaClient trait and object_store adapter for litestream.
//!
//! Defines the abstract storage backend interface and provides a unified
//! adapter wrapping any `object_store::ObjectStore` implementation.

pub use litestream_ltx::{FileInfo, LtxFileIterator, TXID};

/// Errors from storage operations.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("storage error: {0}")]
    Storage(#[from] object_store::Error),

    #[error("LTX error: {0}")]
    Ltx(#[from] litestream_ltx::Error),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
}

pub type Result<T> = std::result::Result<T, Error>;

/// Core trait for storage backends, matching Go's ReplicaClient interface.
#[async_trait::async_trait]
pub trait ReplicaClient: Send + Sync {
    /// Returns the backend type name (e.g., "s3", "gcs", "file").
    fn client_type(&self) -> &str;

    /// Initialize the backend (create directories, verify access, etc.).
    async fn init(&self) -> Result<()>;

    /// List LTX files at the given level, starting after `seek` TXID.
    async fn ltx_files(
        &self,
        level: u8,
        seek: TXID,
        use_metadata: bool,
    ) -> Result<Box<dyn LtxFileIterator>>;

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

    /// Delete all data for this replica.
    async fn delete_all(&self) -> Result<()>;
}

// ObjectStoreBackend will be implemented here once the trait is finalized.

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_trait_is_object_safe() {
        // Verify the trait can be used as a trait object
        fn _assert_object_safe(_: &dyn ReplicaClient) {}
    }
}
