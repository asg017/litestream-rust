//! WAL monitor background task.
//!
//! Polls the SQLite WAL file for changes and triggers sync + checkpoint
//! when new committed frames are detected.
//!
//! Ported from: litestream/db.go monitor()

use std::path::{Path, PathBuf};
use std::time::Duration;

use tokio_util::sync::CancellationToken;

use crate::config::{DEFAULT_MONITOR_INTERVAL, DEFAULT_SYNC_BACKOFF_MAX};

/// Change detection signals cached between polls.
///
/// The monitor uses three cheap signals to detect WAL changes:
/// 1. WAL file size (stat syscall)
/// 2. WAL header bytes (32-byte read, detects salt/restart)
/// 3. SHM mxFrame (4-byte read from WAL-index, detects commits)
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WalState {
    /// WAL file size in bytes.
    pub wal_size: u64,
    /// WAL header (first 32 bytes).
    pub wal_header: [u8; ritestream_sqlite::WAL_HEADER_SIZE],
    /// mxFrame from WAL-index (SHM) file.
    pub shm_mx_frame: u32,
}

impl WalState {
    /// Returns true if any change signal differs from the other state.
    pub fn changed_from(&self, other: &WalState) -> bool {
        self.wal_size != other.wal_size
            || self.wal_header != other.wal_header
            || self.shm_mx_frame != other.shm_mx_frame
    }
}

/// Read the current WAL state from the filesystem.
///
/// Returns `None` if the WAL file doesn't exist yet.
pub async fn read_wal_state(db_path: &Path) -> std::io::Result<Option<WalState>> {
    let wal_path = wal_path_for(db_path);
    let shm_path = shm_path_for(db_path);

    // Stat the WAL file
    let wal_meta = match tokio::fs::metadata(&wal_path).await {
        Ok(m) => m,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };

    let wal_size = wal_meta.len();

    // Read WAL header (first 32 bytes)
    let mut wal_header = [0u8; ritestream_sqlite::WAL_HEADER_SIZE];
    if wal_size >= ritestream_sqlite::WAL_HEADER_SIZE as u64 {
        let data = tokio::fs::read(&wal_path).await?;
        if data.len() >= ritestream_sqlite::WAL_HEADER_SIZE {
            wal_header.copy_from_slice(&data[..ritestream_sqlite::WAL_HEADER_SIZE]);
        }
    }

    // Read mxFrame from SHM file (4 bytes at offset 0)
    let shm_mx_frame = match tokio::fs::read(&shm_path).await {
        Ok(data) if data.len() >= 4 => u32::from_ne_bytes([data[0], data[1], data[2], data[3]]),
        _ => 0,
    };

    Ok(Some(WalState {
        wal_size,
        wal_header,
        shm_mx_frame,
    }))
}

/// Compute the WAL file path for a database.
pub fn wal_path_for(db_path: &Path) -> PathBuf {
    let mut wal = db_path.as_os_str().to_owned();
    wal.push("-wal");
    PathBuf::from(wal)
}

/// Compute the SHM file path for a database.
pub fn shm_path_for(db_path: &Path) -> PathBuf {
    let mut shm = db_path.as_os_str().to_owned();
    shm.push("-shm");
    PathBuf::from(shm)
}

/// Configuration for the WAL monitor loop.
#[derive(Debug, Clone)]
pub struct MonitorConfig {
    /// How often to poll for WAL changes.
    pub monitor_interval: Duration,
    /// Maximum backoff on repeated errors.
    pub backoff_max: Duration,
}

impl Default for MonitorConfig {
    fn default() -> Self {
        Self {
            monitor_interval: DEFAULT_MONITOR_INTERVAL,
            backoff_max: DEFAULT_SYNC_BACKOFF_MAX,
        }
    }
}

/// Result of a single monitor poll cycle.
#[derive(Debug, PartialEq, Eq)]
pub enum PollResult {
    /// No changes detected; skipped sync.
    NoChange,
    /// WAL changes detected; sync should be triggered.
    Changed,
    /// WAL file doesn't exist yet.
    NoWal,
}

/// The WAL monitor state machine.
///
/// Tracks change detection signals and backoff state between polls.
/// The actual I/O (sync, checkpoint) is performed by the caller.
pub struct Monitor {
    /// Database path being monitored.
    db_path: PathBuf,
    /// Last observed WAL state.
    last_state: WalState,
    /// Current error count for backoff calculation.
    error_count: u32,
    /// Configuration.
    config: MonitorConfig,
}

impl Monitor {
    /// Create a new monitor for the given database path.
    pub fn new(db_path: PathBuf, config: MonitorConfig) -> Self {
        Self {
            db_path,
            last_state: WalState::default(),
            error_count: 0,
            config,
        }
    }

    /// Returns the database path.
    pub fn db_path(&self) -> &Path {
        &self.db_path
    }

    /// Check if WAL has changed since last poll.
    ///
    /// Returns `PollResult::Changed` if sync should be triggered.
    pub async fn poll(&mut self) -> std::io::Result<PollResult> {
        let state = read_wal_state(&self.db_path).await?;

        match state {
            None => Ok(PollResult::NoWal),
            Some(new_state) => {
                if new_state.changed_from(&self.last_state) {
                    self.last_state = new_state;
                    Ok(PollResult::Changed)
                } else {
                    Ok(PollResult::NoChange)
                }
            }
        }
    }

    /// Record a successful sync, resetting backoff.
    pub fn record_success(&mut self) {
        self.error_count = 0;
    }

    /// Record a sync error, incrementing backoff.
    pub fn record_error(&mut self) {
        self.error_count = self.error_count.saturating_add(1);
    }

    /// Returns the current error count.
    pub fn error_count(&self) -> u32 {
        self.error_count
    }

    /// Calculate the current backoff duration.
    ///
    /// Uses exponential backoff: `monitor_interval * 2^errors`,
    /// capped at `backoff_max` (default 5 minutes).
    pub fn backoff_duration(&self) -> Duration {
        if self.error_count == 0 {
            return self.config.monitor_interval;
        }

        let base_ms = self.config.monitor_interval.as_millis() as u64;
        let factor = 1u64.checked_shl(self.error_count).unwrap_or(u64::MAX);
        let backoff_ms = base_ms.saturating_mul(factor);
        let max_ms = self.config.backoff_max.as_millis() as u64;
        Duration::from_millis(backoff_ms.min(max_ms))
    }

    /// Run the monitor loop until cancellation.
    ///
    /// Calls `on_change` when WAL changes are detected. The callback
    /// should perform sync and checkpoint operations.
    ///
    /// Ported from: litestream/db.go monitor()
    pub async fn run<F, Fut>(&mut self, cancel: CancellationToken, mut on_change: F)
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = Result<(), crate::db::Error>>,
    {
        tracing::info!(
            path = %self.db_path.display(),
            interval = ?self.config.monitor_interval,
            "WAL monitor started"
        );

        loop {
            let wait = self.backoff_duration();

            tokio::select! {
                _ = cancel.cancelled() => {
                    tracing::info!(
                        path = %self.db_path.display(),
                        "WAL monitor stopped"
                    );
                    return;
                }
                _ = tokio::time::sleep(wait) => {}
            }

            match self.poll().await {
                Ok(PollResult::Changed) => match on_change().await {
                    Ok(()) => {
                        self.record_success();
                    }
                    Err(e) => {
                        self.record_error();
                        tracing::error!(
                            path = %self.db_path.display(),
                            error = %e,
                            error_count = self.error_count,
                            backoff = ?self.backoff_duration(),
                            "sync error"
                        );
                    }
                },
                Ok(PollResult::NoChange | PollResult::NoWal) => {
                    // Nothing to do
                }
                Err(e) => {
                    self.record_error();
                    tracing::error!(
                        path = %self.db_path.display(),
                        error = %e,
                        "WAL state read error"
                    );
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_wal_path() {
        assert_eq!(
            wal_path_for(Path::new("/data/app.db")),
            PathBuf::from("/data/app.db-wal")
        );
    }

    #[test]
    fn test_shm_path() {
        assert_eq!(
            shm_path_for(Path::new("/data/app.db")),
            PathBuf::from("/data/app.db-shm")
        );
    }

    #[test]
    fn test_wal_state_changed() {
        let s1 = WalState::default();
        let s2 = WalState {
            wal_size: 100,
            ..Default::default()
        };
        assert!(s2.changed_from(&s1));
        assert!(!s1.changed_from(&s1));
    }

    #[test]
    fn test_wal_state_header_change() {
        let s1 = WalState::default();
        let mut s2 = WalState::default();
        s2.wal_header[0] = 0xFF;
        assert!(s2.changed_from(&s1));
    }

    #[test]
    fn test_wal_state_shm_change() {
        let s1 = WalState::default();
        let s2 = WalState {
            shm_mx_frame: 42,
            ..Default::default()
        };
        assert!(s2.changed_from(&s1));
    }

    #[test]
    fn test_monitor_backoff() {
        let config = MonitorConfig {
            monitor_interval: Duration::from_secs(1),
            backoff_max: Duration::from_secs(300),
        };
        let mut monitor = Monitor::new(PathBuf::from("/tmp/test.db"), config);

        // No errors: normal interval
        assert_eq!(monitor.backoff_duration(), Duration::from_secs(1));

        // 1 error: 2s
        monitor.record_error();
        assert_eq!(monitor.backoff_duration(), Duration::from_secs(2));

        // 2 errors: 4s
        monitor.record_error();
        assert_eq!(monitor.backoff_duration(), Duration::from_secs(4));

        // 5 errors: 32s
        monitor.error_count = 5;
        assert_eq!(monitor.backoff_duration(), Duration::from_secs(32));

        // Large error count: capped at 300s
        monitor.error_count = 20;
        assert_eq!(monitor.backoff_duration(), Duration::from_secs(300));

        // Reset on success
        monitor.record_success();
        assert_eq!(monitor.backoff_duration(), Duration::from_secs(1));
        assert_eq!(monitor.error_count(), 0);
    }

    #[tokio::test]
    async fn test_poll_no_wal() {
        let config = MonitorConfig::default();
        let mut monitor = Monitor::new(PathBuf::from("/tmp/nonexistent_test_db.db"), config);
        let result = monitor.poll().await.unwrap();
        assert_eq!(result, PollResult::NoWal);
    }

    #[tokio::test]
    async fn test_monitor_cancellation() {
        let config = MonitorConfig {
            monitor_interval: Duration::from_secs(60), // Long interval
            ..Default::default()
        };
        let mut monitor = Monitor::new(PathBuf::from("/tmp/test_cancel.db"), config);
        let cancel = CancellationToken::new();
        let cancel2 = cancel.clone();

        // Cancel immediately
        cancel2.cancel();

        let call_count = std::sync::Arc::new(std::sync::atomic::AtomicU32::new(0));
        let cc = call_count.clone();

        monitor
            .run(cancel, move || {
                cc.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                async { Ok(()) }
            })
            .await;

        // Should exit without calling on_change
        assert_eq!(call_count.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn test_read_wal_state_creates_state() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("test.db");
        let wal_path = wal_path_for(&db_path);

        // No WAL file
        let state = read_wal_state(&db_path).await.unwrap();
        assert!(state.is_none());

        // Create a WAL file with some content
        let mut wal_data = vec![0u8; 64];
        wal_data[0..4].copy_from_slice(&ritestream_sqlite::WAL_MAGIC_LE.to_be_bytes());
        tokio::fs::write(&wal_path, &wal_data).await.unwrap();

        let state = read_wal_state(&db_path).await.unwrap();
        assert!(state.is_some());
        let state = state.unwrap();
        assert_eq!(state.wal_size, 64);
        assert_eq!(
            &state.wal_header[0..4],
            &ritestream_sqlite::WAL_MAGIC_LE.to_be_bytes()
        );
    }
}
