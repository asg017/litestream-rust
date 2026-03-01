//! SQLite VFS extension for litestream read replicas.
//!
//! Provides page-level access to a SQLite database replicated via LTX files.
//! The [`ReplicaVfs`] struct hydrates pages from a [`ReplicaClient`] backend,
//! caches them in memory, and supports background polling for new transactions.
//!
//! # Architecture
//!
//! ```text
//! SQLite read ──► ReplicaVfs::read_at() ──► PageCache (in-memory)
//!                                                ▲
//!                                                │
//!                                           hydrate / poll
//!                                                │
//!                                           ReplicaClient
//!                                          (S3/GCS/File/...)
//! ```
//!
//! # Usage
//!
//! ```ignore
//! let client = Arc::new(some_replica_client);
//! let vfs = ReplicaVfs::new(client, VfsConfig::default());
//! vfs.hydrate().await?;
//!
//! // Read page 1 (the SQLite header page)
//! let page = vfs.read_page(1).unwrap();
//!
//! // Start background poller for live updates
//! let cancel = CancellationToken::new();
//! tokio::spawn(vfs.start_poller(cancel.clone()));
//! ```

#[cfg(feature = "ffi")]
pub mod ffi;
#[cfg(feature = "ffi")]
pub mod handle;
mod page_cache;
pub mod wal_index;
#[cfg(feature = "write")]
pub mod write_overlay;

#[cfg(feature = "ffi")]
pub use ffi::LitestreamVfs;
#[cfg(feature = "ffi")]
pub use handle::LitestreamHandle;
pub use page_cache::PageCache;
pub use wal_index::InMemoryWalIndex;
#[cfg(feature = "write")]
pub use write_overlay::WriteOverlay;

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::Duration;

use ritestream_ltx::{LtxReader, TXID};
use ritestream_storage::ReplicaClient;
use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;

/// Configuration for the replica VFS.
#[derive(Debug, Clone)]
pub struct VfsConfig {
    /// Maximum number of pages to cache in memory (0 = unlimited).
    pub max_cached_pages: usize,
    /// Polling interval for checking new LTX files.
    pub poll_interval: Duration,
}

impl Default for VfsConfig {
    fn default() -> Self {
        Self {
            max_cached_pages: 0, // unlimited
            poll_interval: Duration::from_secs(1),
        }
    }
}

/// Read-only replica VFS backed by a [`ReplicaClient`].
///
/// Provides page-level access to a SQLite database by hydrating from
/// LTX files stored on a remote replica.
pub struct ReplicaVfs {
    client: Arc<dyn ReplicaClient>,
    cache: PageCache,
    page_size: AtomicU32,
    /// Database size in pages (the "commit" field from the last LTX header).
    db_size: AtomicU32,
    /// Current replication position (max TXID applied).
    pos: RwLock<TXID>,
    config: VfsConfig,
    #[cfg(feature = "write")]
    overlay: std::sync::Mutex<WriteOverlay>,
}

impl ReplicaVfs {
    /// Create a new replica VFS. Call [`hydrate()`](Self::hydrate) before reading pages.
    pub fn new(client: Arc<dyn ReplicaClient>, config: VfsConfig) -> Self {
        Self {
            client,
            cache: PageCache::new(config.max_cached_pages),
            page_size: AtomicU32::new(0),
            db_size: AtomicU32::new(0),
            pos: RwLock::new(0),
            config,
            #[cfg(feature = "write")]
            overlay: std::sync::Mutex::new(WriteOverlay::new()),
        }
    }

    /// Hydrate the page cache by downloading all LTX files from the replica.
    ///
    /// Scans levels 0-3 for LTX files and applies them in TXID order.
    /// Higher levels contain compacted files that cover wider TXID ranges.
    /// Must be called before reading pages.
    pub async fn hydrate(&self) -> Result<HydrateResult, ritestream_storage::Error> {
        let mut total_pages = 0usize;
        let mut total_files = 0usize;
        let mut max_txid: TXID = 0;

        // Scan levels 3 down to 0. Higher levels have compacted files
        // that cover wider ranges, so we start there for efficiency.
        for level in (0..=3u8).rev() {
            let files = self.client.ltx_files(level, 0, false).await?;

            for file_info in &files {
                // Skip files we've already covered from a higher level
                if file_info.max_txid <= max_txid {
                    continue;
                }

                let data = self
                    .client
                    .open_ltx_file(
                        file_info.level,
                        file_info.min_txid,
                        file_info.max_txid,
                        0,
                        0,
                    )
                    .await?;

                let pages = self.apply_ltx_data(&data)?;
                total_pages += pages;
                total_files += 1;

                if file_info.max_txid > max_txid {
                    max_txid = file_info.max_txid;
                }
            }
        }

        *self.pos.write().await = max_txid;

        Ok(HydrateResult {
            page_size: self.page_size(),
            db_size: self.db_size(),
            max_txid,
            pages_loaded: total_pages,
            files_read: total_files,
        })
    }

    /// Apply a raw LTX file's pages to the cache.
    fn apply_ltx_data(&self, data: &[u8]) -> Result<usize, ritestream_storage::Error> {
        let mut reader = LtxReader::new(data)
            .map_err(|e| ritestream_storage::Error::Other(format!("LTX read error: {e}")))?;

        let header = reader.header();

        // Set page size from first LTX file
        if header.page_size > 0 {
            self.page_size.store(header.page_size, Ordering::Relaxed);
        }

        // Update database size (commit = total pages after this transaction)
        if header.commit > 0 {
            let new_commit = header.commit;
            self.db_size.store(new_commit, Ordering::Relaxed);

            // Truncate pages beyond the new commit size
            self.cache.truncate(new_commit);
        }

        let mut count = 0;
        while let Some(frame) = reader
            .read_page()
            .map_err(|e| ritestream_storage::Error::Other(format!("LTX page read error: {e}")))?
        {
            self.cache.put(frame.page_no, frame.data);
            count += 1;
        }

        Ok(count)
    }

    /// Poll for new LTX files and apply them to the cache.
    ///
    /// Returns information about what changed. Call this periodically
    /// or use [`start_poller()`](Self::start_poller) for automatic polling.
    pub async fn poll(&self) -> Result<PollResult, ritestream_storage::Error> {
        let current_pos = *self.pos.read().await;
        let mut new_pages = 0usize;
        let mut new_txid = current_pos;
        let mut new_files = 0usize;

        // Check for new files at level 0 (most recent transactions)
        let files = self.client.ltx_files(0, current_pos, false).await?;

        for file_info in &files {
            // Skip files we've already applied
            if file_info.max_txid <= current_pos {
                continue;
            }

            let data = self
                .client
                .open_ltx_file(
                    file_info.level,
                    file_info.min_txid,
                    file_info.max_txid,
                    0,
                    0,
                )
                .await?;

            let pages = self.apply_ltx_data(&data)?;
            new_pages += pages;
            new_files += 1;

            if file_info.max_txid > new_txid {
                new_txid = file_info.max_txid;
            }
        }

        if new_txid > current_pos {
            *self.pos.write().await = new_txid;
        }

        Ok(PollResult {
            new_files,
            new_pages,
            new_txid,
            changed: new_txid > current_pos,
        })
    }

    /// Start a background polling task that checks for new LTX files.
    ///
    /// Runs until the cancellation token is triggered.
    pub async fn start_poller(&self, cancel: CancellationToken) {
        loop {
            tokio::select! {
                _ = cancel.cancelled() => {
                    tracing::info!("VFS poller shutting down");
                    return;
                }
                _ = tokio::time::sleep(self.config.poll_interval) => {
                    match self.poll().await {
                        Ok(result) if result.changed => {
                            tracing::debug!(
                                files = result.new_files,
                                pages = result.new_pages,
                                txid = result.new_txid,
                                "VFS poller applied updates"
                            );
                        }
                        Err(e) => {
                            tracing::warn!(error = %e, "VFS poller error");
                        }
                        _ => {}
                    }
                }
            }
        }
    }

    /// Read a page from the cache.
    ///
    /// Returns `None` if the page is not cached.
    /// Pages are 1-indexed (page 1 is the SQLite database header).
    pub fn read_page(&self, page_no: u32) -> Option<Vec<u8>> {
        self.cache.get(page_no)
    }

    /// Read a byte range from the virtual database file.
    ///
    /// Translates byte offsets into page reads. SQLite calls this to
    /// read database content.
    pub fn read_at(&self, buf: &mut [u8], offset: u64) -> std::io::Result<()> {
        let page_size = self.page_size() as u64;
        if page_size == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "database not hydrated",
            ));
        }

        let mut bytes_read = 0usize;
        let mut current_offset = offset;

        while bytes_read < buf.len() {
            let page_no = (current_offset / page_size) as u32 + 1; // 1-indexed
            let page_offset = (current_offset % page_size) as usize;
            let remaining = buf.len() - bytes_read;
            let available = page_size as usize - page_offset;
            let to_copy = remaining.min(available);

            let dst = &mut buf[bytes_read..bytes_read + to_copy];
            if !self.cache.read_slice(page_no, page_offset, dst) {
                // Page not in cache — zero-fill (SQLite treats as empty)
                dst.fill(0);
            }

            bytes_read += to_copy;
            current_offset += to_copy as u64;
        }

        Ok(())
    }

    /// Get the current page size (0 if not yet hydrated).
    pub fn page_size(&self) -> u32 {
        self.page_size.load(Ordering::Relaxed)
    }

    /// Get the database size in pages (0 if not yet hydrated).
    pub fn db_size(&self) -> u32 {
        self.db_size.load(Ordering::Relaxed)
    }

    /// Get the database size in bytes.
    pub fn db_size_bytes(&self) -> u64 {
        self.db_size() as u64 * self.page_size() as u64
    }

    /// Get the current replication position (max TXID applied).
    pub async fn pos(&self) -> TXID {
        *self.pos.read().await
    }

    /// Get the number of pages currently cached.
    pub fn cached_pages(&self) -> usize {
        self.cache.len()
    }
}

#[cfg(feature = "write")]
impl ReplicaVfs {
    /// Write a page to the overlay. The page will be flushed on the next
    /// call to [`flush()`](Self::flush).
    pub fn write_page(&self, page_no: u32, data: Vec<u8>) {
        self.overlay.lock().unwrap().write_page(page_no, data);
    }

    /// Read a page, checking the write overlay first, then the cache.
    pub fn read_page_with_overlay(&self, page_no: u32) -> Option<Vec<u8>> {
        let overlay = self.overlay.lock().unwrap();
        if let Some(data) = overlay.read_page(page_no) {
            return Some(data.to_vec());
        }
        drop(overlay);
        self.cache.get(page_no)
    }

    /// Check if there are dirty pages waiting to be flushed.
    pub fn has_dirty_pages(&self) -> bool {
        self.overlay.lock().unwrap().is_dirty()
    }

    /// Flush dirty pages to the replica as a new LTX file.
    ///
    /// Takes all dirty pages from the overlay, builds an LTX file, uploads
    /// it via the client, then applies the pages to the local cache.
    pub async fn flush(
        &self,
    ) -> Result<Option<ritestream_ltx::FileInfo>, ritestream_storage::Error> {
        let (dirty_pages, truncated_size) = self.overlay.lock().unwrap().take_dirty();
        if dirty_pages.is_empty() && truncated_size.is_none() {
            return Ok(None);
        }

        let page_size = self.page_size();
        let current_pos = *self.pos.read().await;
        let new_txid = current_pos + 1;

        // Determine commit size: truncated or max page_no from dirty + current db_size
        let commit = truncated_size.unwrap_or_else(|| {
            let max_dirty_page = dirty_pages.keys().next_back().copied().unwrap_or(0);
            max_dirty_page.max(self.db_size())
        });

        let header = ritestream_ltx::LtxHeader {
            magic: ritestream_ltx::LTX_MAGIC,
            flags: 0,
            page_size,
            commit,
            min_txid: new_txid,
            max_txid: new_txid,
            timestamp: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as i64,
            pre_apply_checksum: 0,
            wal_offset: 0,
            wal_size: 0,
            wal_salt1: 0,
            wal_salt2: 0,
            node_id: 0,
        };

        let mut buf = Vec::new();
        let mut writer = ritestream_ltx::LtxWriter::new(&mut buf, header)
            .map_err(|e| ritestream_storage::Error::Other(format!("LTX write error: {e}")))?;
        for (&page_no, data) in &dirty_pages {
            writer.write_page(page_no, data).map_err(|e| {
                ritestream_storage::Error::Other(format!("LTX page write error: {e}"))
            })?;
        }
        writer
            .finish(0)
            .map_err(|e| ritestream_storage::Error::Other(format!("LTX finish error: {e}")))?;

        // Upload
        let info = self
            .client
            .write_ltx_file(0, new_txid, new_txid, &buf)
            .await?;

        // Apply to local cache
        for (page_no, data) in dirty_pages {
            self.cache.put(page_no, data);
        }
        if let Some(ts) = truncated_size {
            self.db_size.store(ts, Ordering::Relaxed);
            self.cache.truncate(ts);
        } else {
            let new_db_size = commit;
            self.db_size.store(new_db_size, Ordering::Relaxed);
        }
        *self.pos.write().await = new_txid;

        Ok(Some(info))
    }
}

/// Result of hydrating the page cache from the replica.
#[derive(Debug)]
pub struct HydrateResult {
    /// Database page size in bytes.
    pub page_size: u32,
    /// Database size in pages.
    pub db_size: u32,
    /// Maximum transaction ID applied.
    pub max_txid: TXID,
    /// Total number of pages loaded into cache.
    pub pages_loaded: usize,
    /// Number of LTX files read.
    pub files_read: usize,
}

/// Result of a poll operation.
#[derive(Debug)]
pub struct PollResult {
    /// Number of new LTX files applied.
    pub new_files: usize,
    /// Number of new pages applied.
    pub new_pages: usize,
    /// New maximum transaction ID.
    pub new_txid: TXID,
    /// Whether any changes were detected.
    pub changed: bool,
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use ritestream_ltx::{LtxHeader, LtxWriter, LTX_MAGIC};
    use ritestream_storage::ObjectStoreBackend;

    fn test_client() -> Arc<dyn ReplicaClient> {
        let store = Arc::new(InMemory::new());
        Arc::new(ObjectStoreBackend::new(store, Path::from("test"), "memory"))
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

    #[tokio::test]
    async fn test_hydrate_single_file() {
        let client = test_client();
        let ltx = make_ltx(512, 1, 1, &[(1, 0xAA), (2, 0xBB)]);
        client.write_ltx_file(0, 1, 1, &ltx).await.unwrap();

        let vfs = ReplicaVfs::new(client, VfsConfig::default());
        let result = vfs.hydrate().await.unwrap();

        assert_eq!(result.page_size, 512);
        assert_eq!(result.db_size, 2);
        assert_eq!(result.max_txid, 1);
        assert_eq!(result.pages_loaded, 2);
        assert_eq!(result.files_read, 1);
        assert_eq!(vfs.cached_pages(), 2);

        let page1 = vfs.read_page(1).unwrap();
        assert_eq!(page1[0], 0xAA);
        assert_eq!(page1.len(), 512);

        let page2 = vfs.read_page(2).unwrap();
        assert_eq!(page2[0], 0xBB);
    }

    #[tokio::test]
    async fn test_hydrate_multiple_files() {
        let client = test_client();
        let ltx1 = make_ltx(512, 1, 1, &[(1, 0xAA), (2, 0xBB)]);
        let ltx2 = make_ltx(512, 2, 2, &[(2, 0xCC), (3, 0xDD)]);
        client.write_ltx_file(0, 1, 1, &ltx1).await.unwrap();
        client.write_ltx_file(0, 2, 2, &ltx2).await.unwrap();

        let vfs = ReplicaVfs::new(client, VfsConfig::default());
        let result = vfs.hydrate().await.unwrap();

        assert_eq!(result.max_txid, 2);
        assert_eq!(result.files_read, 2);

        // Page 2 should have the latest value (from ltx2)
        assert_eq!(vfs.read_page(1).unwrap()[0], 0xAA);
        assert_eq!(vfs.read_page(2).unwrap()[0], 0xCC);
        assert_eq!(vfs.read_page(3).unwrap()[0], 0xDD);
    }

    #[tokio::test]
    async fn test_read_at() {
        let client = test_client();
        let mut page1 = vec![0u8; 512];
        page1[0] = b'S';
        page1[1] = b'Q';
        page1[2] = b'L';

        let header = LtxHeader {
            magic: LTX_MAGIC,
            flags: 0,
            page_size: 512,
            commit: 2,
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
        writer.write_page(2, &vec![0xFF; 512]).unwrap();
        writer.finish(0).unwrap();
        client.write_ltx_file(0, 1, 1, &buf).await.unwrap();

        let vfs = ReplicaVfs::new(client, VfsConfig::default());
        vfs.hydrate().await.unwrap();

        // Read first 3 bytes (within page 1)
        let mut out = [0u8; 3];
        vfs.read_at(&mut out, 0).unwrap();
        assert_eq!(&out, b"SQL");

        // Read across page boundary (last byte of page 1 + first byte of page 2)
        let mut out = [0u8; 2];
        vfs.read_at(&mut out, 511).unwrap();
        assert_eq!(out[0], 0); // last byte of page 1
        assert_eq!(out[1], 0xFF); // first byte of page 2
    }

    #[tokio::test]
    async fn test_read_at_not_hydrated() {
        let client = test_client();
        let vfs = ReplicaVfs::new(client, VfsConfig::default());
        let mut buf = [0u8; 4];
        let err = vfs.read_at(&mut buf, 0).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::NotFound);
    }

    #[tokio::test]
    async fn test_poll_detects_new_files() {
        let client = test_client();
        let ltx1 = make_ltx(512, 1, 1, &[(1, 0xAA)]);
        client.write_ltx_file(0, 1, 1, &ltx1).await.unwrap();

        let vfs = ReplicaVfs::new(client.clone(), VfsConfig::default());
        vfs.hydrate().await.unwrap();
        assert_eq!(vfs.pos().await, 1);

        // Write a new LTX file
        let ltx2 = make_ltx(512, 2, 2, &[(1, 0xBB)]);
        client.write_ltx_file(0, 2, 2, &ltx2).await.unwrap();

        // Poll should detect the new file
        let result = vfs.poll().await.unwrap();
        assert!(result.changed);
        assert_eq!(result.new_files, 1);
        assert_eq!(result.new_pages, 1);
        assert_eq!(result.new_txid, 2);

        // Page 1 should now have the updated value
        assert_eq!(vfs.read_page(1).unwrap()[0], 0xBB);
    }

    #[tokio::test]
    async fn test_poll_no_changes() {
        let client = test_client();
        let ltx1 = make_ltx(512, 1, 1, &[(1, 0xAA)]);
        client.write_ltx_file(0, 1, 1, &ltx1).await.unwrap();

        let vfs = ReplicaVfs::new(client, VfsConfig::default());
        vfs.hydrate().await.unwrap();

        let result = vfs.poll().await.unwrap();
        assert!(!result.changed);
        assert_eq!(result.new_files, 0);
    }

    #[tokio::test]
    async fn test_hydrate_empty_replica() {
        let client = test_client();
        let vfs = ReplicaVfs::new(client, VfsConfig::default());
        let result = vfs.hydrate().await.unwrap();
        assert_eq!(result.page_size, 0);
        assert_eq!(result.max_txid, 0);
        assert_eq!(result.pages_loaded, 0);
    }

    #[tokio::test]
    async fn test_db_size_bytes() {
        let client = test_client();
        let ltx = make_ltx(4096, 1, 1, &[(1, 0xAA), (2, 0xBB), (3, 0xCC)]);
        client.write_ltx_file(0, 1, 1, &ltx).await.unwrap();

        let vfs = ReplicaVfs::new(client, VfsConfig::default());
        vfs.hydrate().await.unwrap();
        assert_eq!(vfs.db_size(), 3);
        assert_eq!(vfs.page_size(), 4096);
        assert_eq!(vfs.db_size_bytes(), 3 * 4096);
    }

    #[tokio::test]
    async fn test_poller_shutdown() {
        let client = test_client();
        let vfs = Arc::new(ReplicaVfs::new(
            client,
            VfsConfig {
                poll_interval: Duration::from_millis(10),
                ..Default::default()
            },
        ));

        let cancel = CancellationToken::new();
        let cancel_clone = cancel.clone();
        let vfs_clone = vfs.clone();
        let handle = tokio::spawn(async move {
            vfs_clone.start_poller(cancel_clone).await;
        });

        // Let it run a couple of poll cycles
        tokio::time::sleep(Duration::from_millis(30)).await;
        cancel.cancel();
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn test_truncation_on_smaller_commit() {
        let client = test_client();

        // First transaction: 3 pages
        let ltx1 = make_ltx(512, 1, 1, &[(1, 0xAA), (2, 0xBB), (3, 0xCC)]);
        client.write_ltx_file(0, 1, 1, &ltx1).await.unwrap();

        // Second transaction: db shrinks to 2 pages (page 3 removed)
        let header = LtxHeader {
            magic: LTX_MAGIC,
            flags: 0,
            page_size: 512,
            commit: 2, // only 2 pages now
            min_txid: 2,
            max_txid: 2,
            timestamp: 2000,
            pre_apply_checksum: 0,
            wal_offset: 0,
            wal_size: 0,
            wal_salt1: 0,
            wal_salt2: 0,
            node_id: 0,
        };
        let mut buf = Vec::new();
        let mut writer = LtxWriter::new(&mut buf, header).unwrap();
        writer.write_page(1, &vec![0xDD; 512]).unwrap();
        writer.finish(0).unwrap();
        client.write_ltx_file(0, 2, 2, &buf).await.unwrap();

        let vfs = ReplicaVfs::new(client, VfsConfig::default());
        vfs.hydrate().await.unwrap();

        assert_eq!(vfs.db_size(), 2);
        assert!(vfs.read_page(1).is_some());
        assert!(vfs.read_page(2).is_some());
        assert!(vfs.read_page(3).is_none()); // truncated
    }
}
