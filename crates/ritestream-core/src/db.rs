//! Database monitoring and replication.
//!
//! The `DB` struct manages a single SQLite database: monitoring its WAL for
//! changes, generating LTX files, checkpointing, and restoring from replicas.
//!
//! Ported from: litestream/db.go

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;

use crate::config::{
    DBConfig, DEFAULT_BUSY_TIMEOUT, DEFAULT_CHECKPOINT_INTERVAL, DEFAULT_MIN_CHECKPOINT_PAGE_N,
    DEFAULT_MONITOR_INTERVAL, DEFAULT_TRUNCATE_PAGE_N,
};
use crate::pos::Pos;
use crate::replica::Replica;

/// Metadata directory suffix appended to the database path.
const META_DIR_SUFFIX: &str = "-litestream";

/// SQLite checkpoint modes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckpointMode {
    Passive,
    Full,
    Restart,
    Truncate,
}

impl CheckpointMode {
    /// Returns the SQLite PRAGMA checkpoint mode string.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Passive => "PASSIVE",
            Self::Full => "FULL",
            Self::Restart => "RESTART",
            Self::Truncate => "TRUNCATE",
        }
    }
}

/// Errors from DB operations.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("database not open: {0}")]
    NotOpen(PathBuf),

    #[error("database already open: {0}")]
    AlreadyOpen(PathBuf),

    #[error("database file not found: {0}")]
    NotFound(PathBuf),

    #[error("WAL error: {0}")]
    Wal(#[from] ritestream_wal::Error),

    #[error("LTX error: {0}")]
    Ltx(#[from] ritestream_ltx::Error),

    #[error("storage error: {0}")]
    Storage(#[from] ritestream_storage::Error),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("{0}")]
    Other(String),
}

pub type Result<T> = std::result::Result<T, Error>;

/// Manages monitoring and replication of a single SQLite database.
///
/// Ported from: litestream/db.go DB
pub struct DB {
    /// Path to the SQLite database file.
    path: PathBuf,

    /// Path to the metadata directory ({path}-litestream).
    meta_path: PathBuf,

    /// SQLite page size (detected on open).
    page_size: u32,

    /// Current replication position.
    pos: Arc<RwLock<Pos>>,

    /// Replica for remote storage.
    replica: Option<Replica>,

    /// Whether the DB is currently open.
    opened: bool,

    /// Cancellation token for background tasks.
    cancel: CancellationToken,

    // --- Configuration ---
    /// How often to check for WAL changes.
    pub monitor_interval: Duration,

    /// Time-based checkpoint interval.
    pub checkpoint_interval: Duration,

    /// SQLite PRAGMA busy_timeout.
    pub busy_timeout: Duration,

    /// Minimum WAL page count for PASSIVE checkpoint.
    pub min_checkpoint_page_n: u32,

    /// WAL page count for TRUNCATE checkpoint.
    pub truncate_page_n: u32,

    /// Whether data has been synced since the last checkpoint.
    /// Used to avoid unnecessary time-based checkpoints.
    synced_since_checkpoint: bool,

    /// Timestamp of the last checkpoint.
    last_checkpoint: Option<Instant>,
}

impl DB {
    /// Create a new DB instance from a config.
    pub fn new(config: &DBConfig) -> Self {
        let path = config.path.clone();
        let meta_path = config
            .meta_path
            .clone()
            .unwrap_or_else(|| PathBuf::from(format!("{}{META_DIR_SUFFIX}", path.display())));

        Self {
            path,
            meta_path,
            page_size: 0,
            pos: Arc::new(RwLock::new(Pos::default())),
            replica: None,
            opened: false,
            cancel: CancellationToken::new(),
            monitor_interval: config.monitor_interval.unwrap_or(DEFAULT_MONITOR_INTERVAL),
            checkpoint_interval: config
                .checkpoint_interval
                .unwrap_or(DEFAULT_CHECKPOINT_INTERVAL),
            busy_timeout: config.busy_timeout.unwrap_or(DEFAULT_BUSY_TIMEOUT),
            min_checkpoint_page_n: config
                .min_checkpoint_page_count
                .unwrap_or(DEFAULT_MIN_CHECKPOINT_PAGE_N),
            truncate_page_n: config
                .truncate_page_count
                .unwrap_or(DEFAULT_TRUNCATE_PAGE_N),
            synced_since_checkpoint: false,
            last_checkpoint: None,
        }
    }

    /// Returns the database file path.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Returns the metadata directory path.
    pub fn meta_path(&self) -> &Path {
        &self.meta_path
    }

    /// Returns true if the DB is currently open and monitoring.
    pub fn is_open(&self) -> bool {
        self.opened
    }

    /// Returns the detected SQLite page size (0 if not yet opened).
    pub fn page_size(&self) -> u32 {
        self.page_size
    }

    /// Returns the current replication position.
    pub async fn pos(&self) -> Pos {
        *self.pos.read().await
    }

    /// Returns a reference to the replica, if configured.
    pub fn replica(&self) -> Option<&Replica> {
        self.replica.as_ref()
    }

    /// Set the replica for this database.
    pub fn set_replica(&mut self, replica: Replica) {
        self.replica = Some(replica);
    }

    /// Open the database for monitoring.
    ///
    /// This reads the database header to detect page size, creates the
    /// metadata directory, and prepares for WAL monitoring.
    ///
    /// The actual background monitor loop is started by `start_monitor()`.
    pub async fn open(&mut self) -> Result<()> {
        if self.opened {
            return Err(Error::AlreadyOpen(self.path.clone()));
        }

        // Verify database file exists
        if !self.path.exists() {
            return Err(Error::NotFound(self.path.clone()));
        }

        // Read page size from database header
        let header = tokio::fs::read(&self.path).await?;
        self.page_size = ritestream_sqlite::read_page_size(&header);
        if self.page_size == 0 {
            return Err(Error::Other(format!(
                "could not read page size from {}",
                self.path.display()
            )));
        }

        // Create metadata directory
        tokio::fs::create_dir_all(&self.meta_path).await?;

        self.opened = true;
        tracing::info!(
            path = %self.path.display(),
            page_size = self.page_size,
            "database opened"
        );

        Ok(())
    }

    /// Close the database and stop monitoring.
    pub async fn close(&mut self) -> Result<()> {
        if !self.opened {
            return Ok(());
        }

        // Cancel background tasks
        self.cancel.cancel();

        self.opened = false;
        tracing::info!(path = %self.path.display(), "database closed");
        Ok(())
    }

    /// Returns the cancellation token for this DB's background tasks.
    pub fn cancel_token(&self) -> CancellationToken {
        self.cancel.clone()
    }

    /// Compute the metadata directory path for a given database path.
    pub fn meta_dir_for(db_path: &Path) -> PathBuf {
        PathBuf::from(format!("{}{META_DIR_SUFFIX}", db_path.display()))
    }

    /// Record that a sync produced data, enabling time-based checkpoints.
    pub fn mark_synced(&mut self) {
        self.synced_since_checkpoint = true;
    }

    /// Determine which checkpoint mode to use, if any.
    ///
    /// Implements the 3-tier checkpoint strategy:
    /// 1. TRUNCATE when WAL >= truncate_page_n (emergency, blocking)
    /// 2. PASSIVE when WAL >= min_checkpoint_page_n (regular, non-blocking)
    /// 3. PASSIVE on checkpoint_interval timer (time-based, non-blocking)
    ///
    /// Returns `None` if no checkpoint is needed.
    ///
    /// Ported from: litestream/db.go checkpointIfNeeded
    pub fn checkpoint_mode_needed(&self, wal_page_count: u32) -> Option<CheckpointMode> {
        // Priority 1: Emergency TRUNCATE checkpoint
        if self.truncate_page_n > 0 && wal_page_count >= self.truncate_page_n {
            tracing::warn!(
                wal_pages = wal_page_count,
                threshold = self.truncate_page_n,
                "WAL exceeds truncate threshold, forcing TRUNCATE checkpoint"
            );
            return Some(CheckpointMode::Truncate);
        }

        // Priority 2: Regular PASSIVE checkpoint at min threshold
        if wal_page_count >= self.min_checkpoint_page_n {
            return Some(CheckpointMode::Passive);
        }

        // Priority 3: Time-based PASSIVE checkpoint
        if self.synced_since_checkpoint && wal_page_count > 0 {
            let elapsed = self
                .last_checkpoint
                .map(|t| t.elapsed())
                .unwrap_or(self.checkpoint_interval);
            if elapsed >= self.checkpoint_interval {
                return Some(CheckpointMode::Passive);
            }
        }

        None
    }

    /// Record that a checkpoint was performed.
    pub fn mark_checkpointed(&mut self) {
        self.synced_since_checkpoint = false;
        self.last_checkpoint = Some(Instant::now());
    }

    /// Calculate WAL file size for the given number of frames.
    pub fn calc_wal_size(&self, page_count: u32) -> u64 {
        calc_wal_size(self.page_size, page_count)
    }
}

/// Calculate the expected WAL file size for a given page size and frame count.
///
/// Formula: WAL_HEADER_SIZE + (WAL_FRAME_HEADER_SIZE + page_size) * page_count
pub fn calc_wal_size(page_size: u32, page_count: u32) -> u64 {
    ritestream_sqlite::WAL_HEADER_SIZE as u64
        + (ritestream_sqlite::WAL_FRAME_HEADER_SIZE as u64 + page_size as u64) * page_count as u64
}

/// Estimate the number of WAL frames from a WAL file size.
pub fn wal_frame_count(wal_size: u64, page_size: u32) -> u32 {
    if wal_size <= ritestream_sqlite::WAL_HEADER_SIZE as u64 || page_size == 0 {
        return 0;
    }
    let frame_size = ritestream_sqlite::WAL_FRAME_HEADER_SIZE as u64 + page_size as u64;
    ((wal_size - ritestream_sqlite::WAL_HEADER_SIZE as u64) / frame_size) as u32
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_config(path: &str) -> DBConfig {
        DBConfig {
            path: PathBuf::from(path),
            meta_path: None,
            monitor_interval: None,
            checkpoint_interval: None,
            busy_timeout: None,
            min_checkpoint_page_count: None,
            truncate_page_count: None,
            restore_if_db_not_exists: false,
            replica: None,
        }
    }

    #[test]
    fn test_db_meta_path_default() {
        let db = DB::new(&test_config("/data/myapp.db"));
        assert_eq!(db.meta_path(), Path::new("/data/myapp.db-litestream"));
    }

    #[test]
    fn test_db_meta_path_custom() {
        let config = DBConfig {
            meta_path: Some(PathBuf::from("/tmp/meta")),
            ..test_config("/data/myapp.db")
        };
        let db = DB::new(&config);
        assert_eq!(db.meta_path(), Path::new("/tmp/meta"));
    }

    #[test]
    fn test_db_default_intervals() {
        let db = DB::new(&test_config("/data/test.db"));
        assert_eq!(db.monitor_interval, DEFAULT_MONITOR_INTERVAL);
        assert_eq!(db.checkpoint_interval, DEFAULT_CHECKPOINT_INTERVAL);
        assert_eq!(db.busy_timeout, DEFAULT_BUSY_TIMEOUT);
        assert_eq!(db.min_checkpoint_page_n, DEFAULT_MIN_CHECKPOINT_PAGE_N);
        assert_eq!(db.truncate_page_n, DEFAULT_TRUNCATE_PAGE_N);
    }

    #[test]
    fn test_db_custom_intervals() {
        let config = DBConfig {
            monitor_interval: Some(Duration::from_secs(5)),
            checkpoint_interval: Some(Duration::from_secs(120)),
            busy_timeout: Some(Duration::from_secs(10)),
            min_checkpoint_page_count: Some(500),
            truncate_page_count: Some(50000),
            ..test_config("/data/test.db")
        };
        let db = DB::new(&config);
        assert_eq!(db.monitor_interval, Duration::from_secs(5));
        assert_eq!(db.checkpoint_interval, Duration::from_secs(120));
        assert_eq!(db.busy_timeout, Duration::from_secs(10));
        assert_eq!(db.min_checkpoint_page_n, 500);
        assert_eq!(db.truncate_page_n, 50000);
    }

    #[test]
    fn test_db_not_open_initially() {
        let db = DB::new(&test_config("/data/test.db"));
        assert!(!db.is_open());
        assert_eq!(db.page_size(), 0);
    }

    #[test]
    fn test_checkpoint_mode_str() {
        assert_eq!(CheckpointMode::Passive.as_str(), "PASSIVE");
        assert_eq!(CheckpointMode::Full.as_str(), "FULL");
        assert_eq!(CheckpointMode::Restart.as_str(), "RESTART");
        assert_eq!(CheckpointMode::Truncate.as_str(), "TRUNCATE");
    }

    #[test]
    fn test_meta_dir_for() {
        assert_eq!(
            DB::meta_dir_for(Path::new("/data/app.db")),
            PathBuf::from("/data/app.db-litestream")
        );
    }

    #[test]
    fn test_checkpoint_truncate() {
        let mut config = test_config("/data/test.db");
        config.truncate_page_count = Some(100);
        let db = DB::new(&config);
        // WAL at threshold => TRUNCATE
        assert_eq!(
            db.checkpoint_mode_needed(100),
            Some(CheckpointMode::Truncate)
        );
        // WAL over threshold => TRUNCATE
        assert_eq!(
            db.checkpoint_mode_needed(200),
            Some(CheckpointMode::Truncate)
        );
    }

    #[test]
    fn test_checkpoint_passive_min_threshold() {
        let db = DB::new(&test_config("/data/test.db"));
        // WAL at min threshold => PASSIVE
        assert_eq!(
            db.checkpoint_mode_needed(DEFAULT_MIN_CHECKPOINT_PAGE_N),
            Some(CheckpointMode::Passive)
        );
        // WAL below threshold => None (no time-based since no sync)
        assert_eq!(db.checkpoint_mode_needed(500), None);
    }

    #[test]
    fn test_checkpoint_time_based() {
        let mut db = DB::new(&test_config("/data/test.db"));
        // No data synced, no checkpoint needed even with WAL pages
        assert_eq!(db.checkpoint_mode_needed(10), None);

        // Mark synced
        db.mark_synced();
        // With synced data and no previous checkpoint (elapsed >= interval)
        assert_eq!(db.checkpoint_mode_needed(10), Some(CheckpointMode::Passive));

        // After checkpoint, no longer needs time-based
        db.mark_checkpointed();
        assert_eq!(db.checkpoint_mode_needed(10), None);
    }

    #[test]
    fn test_calc_wal_size() {
        // WAL_HEADER=32, FRAME_HEADER=24, page_size=4096
        // 32 + (24 + 4096) * 1000 = 32 + 4120000 = 4120032
        assert_eq!(calc_wal_size(4096, 1000), 4_120_032);
        assert_eq!(calc_wal_size(4096, 0), 32);
    }

    #[test]
    fn test_wal_frame_count() {
        assert_eq!(wal_frame_count(0, 4096), 0);
        assert_eq!(wal_frame_count(32, 4096), 0);
        // 32 + (24 + 4096) * 1 = 4152
        assert_eq!(wal_frame_count(4152, 4096), 1);
        assert_eq!(wal_frame_count(calc_wal_size(4096, 100), 4096), 100);
    }
}
