//! Replica management — uploads LTX files to remote storage.
//!
//! The `Replica` struct manages the connection to a remote storage backend
//! and handles uploading new LTX files, with exponential backoff on errors.
//!
//! Ported from: litestream/replica.go

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::RwLock;

use litestream_storage::ReplicaClient;

use crate::config::{DEFAULT_SYNC_BACKOFF_MAX, DEFAULT_SYNC_INTERVAL};
use crate::pos::Pos;

/// Manages replication to a remote storage backend.
///
/// Ported from: litestream/replica.go Replica
pub struct Replica {
    /// Remote storage client.
    client: Arc<dyn ReplicaClient>,

    /// Current replicated position (last uploaded TXID).
    pos: Arc<RwLock<Pos>>,

    /// How often to sync (upload new LTX files).
    pub sync_interval: Duration,

    /// Maximum backoff between sync retries.
    pub sync_backoff_max: Duration,

    /// Automatically recover from LTX errors by resetting state.
    pub auto_recover: bool,
}

impl Replica {
    /// Create a new replica with the given storage client.
    pub fn new(client: Arc<dyn ReplicaClient>) -> Self {
        Self {
            client,
            pos: Arc::new(RwLock::new(Pos::default())),
            sync_interval: DEFAULT_SYNC_INTERVAL,
            sync_backoff_max: DEFAULT_SYNC_BACKOFF_MAX,
            auto_recover: false,
        }
    }

    /// Returns a reference to the storage client.
    pub fn client(&self) -> &dyn ReplicaClient {
        self.client.as_ref()
    }

    /// Returns the client type name (e.g., "s3", "file").
    pub fn client_type(&self) -> &str {
        self.client.client_type()
    }

    /// Returns the current replicated position.
    pub async fn pos(&self) -> Pos {
        *self.pos.read().await
    }

    /// Set the replicated position.
    pub async fn set_pos(&self, pos: Pos) {
        *self.pos.write().await = pos;
    }

    /// Calculate the current position by querying remote storage.
    ///
    /// Finds the maximum TXID in level 0 LTX files.
    pub async fn calc_pos(&self) -> litestream_storage::Result<Pos> {
        let files = self.client.ltx_files(0, 0, false).await?;
        let max_txid = files.iter().map(|f| f.max_txid).max().unwrap_or(0);
        Ok(Pos { txid: max_txid })
    }

    /// Compute the backoff duration for a given error count.
    ///
    /// Uses exponential backoff: `sync_interval * 2^errors`, capped at
    /// `sync_backoff_max` (default 5 minutes).
    pub fn backoff_duration(&self, error_count: u32) -> Duration {
        let base = self.sync_interval.as_millis() as u64;
        let factor = 1u64.checked_shl(error_count).unwrap_or(u64::MAX);
        let backoff_ms = base.saturating_mul(factor);
        let max_ms = self.sync_backoff_max.as_millis() as u64;
        Duration::from_millis(backoff_ms.min(max_ms))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Simple mock client for testing
    struct MockClient;

    #[async_trait::async_trait]
    impl ReplicaClient for MockClient {
        fn client_type(&self) -> &str {
            "mock"
        }
        async fn init(&self) -> litestream_storage::Result<()> {
            Ok(())
        }
        async fn ltx_files(
            &self,
            _level: u8,
            _seek: litestream_ltx::TXID,
            _use_metadata: bool,
        ) -> litestream_storage::Result<Vec<litestream_ltx::FileInfo>> {
            Ok(vec![])
        }
        async fn open_ltx_file(
            &self,
            _level: u8,
            _min_txid: litestream_ltx::TXID,
            _max_txid: litestream_ltx::TXID,
            _offset: i64,
            _size: i64,
        ) -> litestream_storage::Result<Vec<u8>> {
            Ok(vec![])
        }
        async fn write_ltx_file(
            &self,
            _level: u8,
            _min_txid: litestream_ltx::TXID,
            _max_txid: litestream_ltx::TXID,
            _data: &[u8],
        ) -> litestream_storage::Result<litestream_ltx::FileInfo> {
            Ok(litestream_ltx::FileInfo {
                level: 0,
                min_txid: 0,
                max_txid: 0,
                size: 0,
                timestamp: 0,
            })
        }
        async fn delete_ltx_files(
            &self,
            _files: &[litestream_ltx::FileInfo],
        ) -> litestream_storage::Result<()> {
            Ok(())
        }
        async fn delete_all(&self) -> litestream_storage::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn test_replica_defaults() {
        let replica = Replica::new(Arc::new(MockClient));
        assert_eq!(replica.sync_interval, DEFAULT_SYNC_INTERVAL);
        assert_eq!(replica.sync_backoff_max, DEFAULT_SYNC_BACKOFF_MAX);
        assert!(!replica.auto_recover);
    }

    #[test]
    fn test_replica_client_type() {
        let replica = Replica::new(Arc::new(MockClient));
        assert_eq!(replica.client_type(), "mock");
    }

    #[test]
    fn test_backoff_duration() {
        let replica = Replica::new(Arc::new(MockClient));

        // 0 errors: 1s
        assert_eq!(replica.backoff_duration(0), Duration::from_secs(1));

        // 1 error: 2s
        assert_eq!(replica.backoff_duration(1), Duration::from_secs(2));

        // 2 errors: 4s
        assert_eq!(replica.backoff_duration(2), Duration::from_secs(4));

        // 5 errors: 32s
        assert_eq!(replica.backoff_duration(5), Duration::from_secs(32));

        // Large error count: capped at 5 minutes
        assert_eq!(replica.backoff_duration(20), Duration::from_secs(300));
    }

    #[tokio::test]
    async fn test_replica_pos() {
        let replica = Replica::new(Arc::new(MockClient));
        assert!(replica.pos().await.is_zero());

        replica.set_pos(Pos { txid: 42 }).await;
        assert_eq!(replica.pos().await.txid, 42);
    }

    #[tokio::test]
    async fn test_calc_pos_empty() {
        let replica = Replica::new(Arc::new(MockClient));
        let pos = replica.calc_pos().await.unwrap();
        assert!(pos.is_zero());
    }
}
