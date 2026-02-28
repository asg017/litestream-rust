//! Store — manages multiple databases.
//!
//! The `Store` is the top-level container that holds all managed databases,
//! runs compaction, and coordinates lifecycle.
//!
//! Ported from: litestream/store.go

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

use crate::config::Config;
use crate::db::DB;

/// Manages multiple databases and their replication lifecycle.
///
/// Ported from: litestream/store.go Store
pub struct Store {
    /// All managed databases.
    dbs: Arc<Mutex<Vec<DB>>>,

    /// Cancellation token for background tasks.
    cancel: CancellationToken,

    // --- Configuration ---
    /// Snapshot interval.
    pub snapshot_interval: Duration,

    /// Snapshot retention.
    pub snapshot_retention: Duration,

    /// L0 file retention.
    pub l0_retention: Duration,

    /// Verify compaction output.
    pub verify_compaction: bool,

    /// Enable retention enforcement.
    pub retention_enabled: bool,
}

impl Store {
    /// Create a new store from configuration.
    pub fn from_config(config: &Config) -> Self {
        let dbs: Vec<DB> = config.dbs.iter().map(DB::new).collect();

        Self {
            dbs: Arc::new(Mutex::new(dbs)),
            cancel: CancellationToken::new(),
            snapshot_interval: config.snapshot.interval,
            snapshot_retention: config.snapshot.retention,
            l0_retention: config.l0_retention,
            verify_compaction: config.verify_compaction,
            retention_enabled: config.retention.enabled,
        }
    }

    /// Create an empty store with default settings.
    pub fn new() -> Self {
        Self {
            dbs: Arc::new(Mutex::new(Vec::new())),
            cancel: CancellationToken::new(),
            snapshot_interval: Duration::from_secs(86400),
            snapshot_retention: Duration::from_secs(86400),
            l0_retention: Duration::from_secs(300),
            verify_compaction: false,
            retention_enabled: false,
        }
    }

    /// Returns the number of managed databases.
    pub async fn db_count(&self) -> usize {
        self.dbs.lock().await.len()
    }

    /// Returns the cancellation token.
    pub fn cancel_token(&self) -> CancellationToken {
        self.cancel.clone()
    }

    /// Add a database to the store.
    pub async fn add_db(&self, db: DB) {
        self.dbs.lock().await.push(db);
    }

    /// Find a database by path. Returns the index if found.
    pub async fn find_db_index(&self, path: &Path) -> Option<usize> {
        let dbs = self.dbs.lock().await;
        dbs.iter().position(|db| db.path() == path)
    }

    /// Open all databases.
    pub async fn open(&self) -> crate::db::Result<()> {
        let mut dbs = self.dbs.lock().await;
        for db in dbs.iter_mut() {
            db.open().await?;
        }
        Ok(())
    }

    /// Close all databases and cancel background tasks.
    pub async fn close(&self) -> crate::db::Result<()> {
        self.cancel.cancel();
        let mut dbs = self.dbs.lock().await;
        for db in dbs.iter_mut() {
            db.close().await?;
        }
        Ok(())
    }
}

impl Default for Store {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_store_new_empty() {
        let store = Store::new();
        assert_eq!(store.db_count().await, 0);
    }

    #[tokio::test]
    async fn test_store_from_config() {
        let yaml = r#"
dbs:
  - path: /data/db1.db
  - path: /data/db2.db
"#;
        let config = Config::from_yaml(yaml).unwrap();
        let store = Store::from_config(&config);
        assert_eq!(store.db_count().await, 2);
    }

    #[tokio::test]
    async fn test_store_add_and_find() {
        let store = Store::new();

        let config = crate::config::DBConfig {
            path: "/data/test.db".into(),
            meta_path: None,
            monitor_interval: None,
            checkpoint_interval: None,
            busy_timeout: None,
            min_checkpoint_page_count: None,
            truncate_page_count: None,
            restore_if_db_not_exists: false,
            replica: None,
        };

        store.add_db(DB::new(&config)).await;
        assert_eq!(store.db_count().await, 1);

        let idx = store.find_db_index(Path::new("/data/test.db")).await;
        assert_eq!(idx, Some(0));

        let idx = store.find_db_index(Path::new("/data/other.db")).await;
        assert_eq!(idx, None);
    }
}
