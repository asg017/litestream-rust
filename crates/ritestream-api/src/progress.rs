//! Progress events for sync and restore operations.

/// Progress events emitted during sync operations.
#[derive(Debug, Clone)]
pub enum SyncProgress {
    /// Reading WAL / generating LTX from database.
    Generating,
    /// Uploading LTX file to replica.
    Uploading { bytes: u64 },
    /// Upload complete.
    Uploaded { txid: u64, pages: u32, bytes: u64 },
}

/// Progress events emitted during restore operations.
#[derive(Debug, Clone)]
pub enum RestoreProgress {
    /// Listed LTX files on the replica.
    Listed {
        total_files: usize,
        total_bytes: u64,
    },
    /// Progress during download — cumulative bytes so far.
    Progress {
        bytes_downloaded: u64,
        total_bytes: u64,
    },
    /// Writing restored database to disk.
    Writing,
}
