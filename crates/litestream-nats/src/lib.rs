//! NATS JetStream storage backend for litestream.
//!
//! Implements `ReplicaClient` using NATS JetStream Object Store.
//!
//! Ported from: litestream/nats/replica_client.go

use async_trait::async_trait;
use tokio::sync::Mutex;

use litestream_ltx::{FileInfo, TXID};
use litestream_storage::{Error, ReplicaClient, Result};

/// Configuration for the NATS backend.
#[derive(Debug, Clone)]
pub struct NatsConfig {
    /// NATS server URL (e.g., "nats://localhost:4222").
    pub url: String,
    /// JetStream object store bucket name.
    pub bucket: String,
    /// Path prefix for LTX files within the bucket.
    pub prefix: String,
}

impl Default for NatsConfig {
    fn default() -> Self {
        Self {
            url: "nats://localhost:4222".to_string(),
            bucket: "litestream".to_string(),
            prefix: String::new(),
        }
    }
}

/// NATS JetStream backend implementing `ReplicaClient`.
pub struct NatsBackend {
    config: NatsConfig,
    store: Mutex<Option<async_nats::jetstream::object_store::ObjectStore>>,
}

impl NatsBackend {
    /// Create a new NATS backend with the given configuration.
    pub fn new(config: NatsConfig) -> Self {
        Self {
            config,
            store: Mutex::new(None),
        }
    }

    /// Build the object key for an LTX file.
    fn ltx_key(&self, level: u8, min_txid: TXID, max_txid: TXID) -> String {
        if self.config.prefix.is_empty() {
            format!(
                "{:04x}/{}-{}.ltx",
                level,
                litestream_ltx::format_filename(min_txid, max_txid),
                litestream_ltx::format_level(level),
            )
        } else {
            format!(
                "{}/{:04x}/{}-{}.ltx",
                self.config.prefix,
                level,
                litestream_ltx::format_filename(min_txid, max_txid),
                litestream_ltx::format_level(level),
            )
        }
    }

    /// Build the key prefix for a level.
    fn level_prefix(&self, level: u8) -> String {
        if self.config.prefix.is_empty() {
            format!("{:04x}/", level)
        } else {
            format!("{}/{:04x}/", self.config.prefix, level)
        }
    }

    /// Ensure connection to NATS and object store.
    async fn ensure_connected(&self) -> Result<()> {
        let mut guard = self.store.lock().await;
        if guard.is_some() {
            return Ok(());
        }

        let client = async_nats::connect(&self.config.url)
            .await
            .map_err(|e| Error::Other(format!("NATS connect failed: {e}")))?;

        let jetstream = async_nats::jetstream::new(client);

        let store = jetstream
            .get_object_store(&self.config.bucket)
            .await
            .map_err(|e| Error::Other(format!("NATS object store open failed: {e}")))?;

        *guard = Some(store);
        tracing::info!(
            url = &self.config.url,
            bucket = &self.config.bucket,
            "NATS connected"
        );

        Ok(())
    }
}

#[async_trait]
impl ReplicaClient for NatsBackend {
    fn client_type(&self) -> &str {
        "nats"
    }

    async fn init(&self) -> Result<()> {
        self.ensure_connected().await
    }

    async fn ltx_files(&self, level: u8, seek: TXID, _use_metadata: bool) -> Result<Vec<FileInfo>> {
        let guard = self.store.lock().await;
        let store = guard
            .as_ref()
            .ok_or_else(|| Error::Other("not connected".to_string()))?;

        let prefix = self.level_prefix(level);

        // List all objects and filter by prefix
        let objects = store
            .list()
            .await
            .map_err(|e| Error::Other(format!("NATS list failed: {e}")))?;

        use futures::StreamExt;
        let objects: Vec<_> = objects.collect().await;

        let mut files = Vec::new();
        for obj_result in objects {
            let obj = match obj_result {
                Ok(o) => o,
                Err(_) => continue,
            };

            if !obj.name.starts_with(&prefix) {
                continue;
            }

            let filename = &obj.name[prefix.len()..];
            if let Some((min_txid, max_txid)) = litestream_ltx::parse_filename(filename) {
                if seek > 0 && max_txid <= seek {
                    continue;
                }

                files.push(FileInfo {
                    level,
                    min_txid,
                    max_txid,
                    size: obj.size as u64,
                    timestamp: 0,
                });
            }
        }

        files.sort_by_key(|f| f.min_txid);
        Ok(files)
    }

    async fn open_ltx_file(
        &self,
        level: u8,
        min_txid: TXID,
        max_txid: TXID,
        offset: i64,
        _size: i64,
    ) -> Result<Vec<u8>> {
        let guard = self.store.lock().await;
        let store = guard
            .as_ref()
            .ok_or_else(|| Error::Other("not connected".to_string()))?;

        let key = self.ltx_key(level, min_txid, max_txid);
        let mut obj = store
            .get(&key)
            .await
            .map_err(|e| Error::Other(format!("NATS get failed: {e}")))?;

        use tokio::io::AsyncReadExt;
        let mut data = Vec::new();
        obj.read_to_end(&mut data)
            .await
            .map_err(|e| Error::Other(format!("NATS read failed: {e}")))?;

        if offset > 0 {
            let start = offset as usize;
            if start < data.len() {
                return Ok(data[start..].to_vec());
            }
        }

        Ok(data)
    }

    async fn write_ltx_file(
        &self,
        level: u8,
        min_txid: TXID,
        max_txid: TXID,
        data: &[u8],
    ) -> Result<FileInfo> {
        let guard = self.store.lock().await;
        let store = guard
            .as_ref()
            .ok_or_else(|| Error::Other("not connected".to_string()))?;

        let key = self.ltx_key(level, min_txid, max_txid);
        let mut reader = tokio::io::BufReader::new(data);
        store
            .put(key.as_str(), &mut reader)
            .await
            .map_err(|e| Error::Other(format!("NATS put failed: {e}")))?;

        let timestamp = if data.len() >= litestream_ltx::LTX_HEADER_SIZE {
            let mut hdr = [0u8; litestream_ltx::LTX_HEADER_SIZE];
            hdr.copy_from_slice(&data[..litestream_ltx::LTX_HEADER_SIZE]);
            litestream_ltx::LtxHeader::from_bytes(&hdr)
                .map(|h| h.timestamp)
                .unwrap_or(0)
        } else {
            0
        };

        Ok(FileInfo {
            level,
            min_txid,
            max_txid,
            size: data.len() as u64,
            timestamp,
        })
    }

    async fn delete_ltx_files(&self, files: &[FileInfo]) -> Result<()> {
        let guard = self.store.lock().await;
        let store = guard
            .as_ref()
            .ok_or_else(|| Error::Other("not connected".to_string()))?;

        for file in files {
            let key = self.ltx_key(file.level, file.min_txid, file.max_txid);
            if let Err(e) = store.delete(&key).await {
                tracing::warn!(key, error = %e, "NATS delete failed");
            }
        }

        Ok(())
    }

    async fn delete_all(&self) -> Result<()> {
        tracing::warn!("delete_all not fully implemented for NATS backend");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_ltx_key() {
        let backend = NatsBackend::new(NatsConfig {
            prefix: "mydb".to_string(),
            ..Default::default()
        });
        let key = backend.ltx_key(0, 1, 5);
        assert!(key.starts_with("mydb/0000/"));
        assert!(key.ends_with(".ltx"));
    }

    #[test]
    fn test_ltx_key_no_prefix() {
        let backend = NatsBackend::new(NatsConfig::default());
        let key = backend.ltx_key(1, 10, 20);
        assert!(key.starts_with("0001/"));
    }

    #[test]
    fn test_level_prefix() {
        let backend = NatsBackend::new(NatsConfig {
            prefix: "data".to_string(),
            ..Default::default()
        });
        assert_eq!(backend.level_prefix(0), "data/0000/");
        assert_eq!(backend.level_prefix(2), "data/0002/");
    }

    #[test]
    fn test_client_type() {
        let backend = NatsBackend::new(NatsConfig::default());
        assert_eq!(backend.client_type(), "nats");
    }

    #[test]
    fn test_default_config() {
        let config = NatsConfig::default();
        assert_eq!(config.url, "nats://localhost:4222");
        assert_eq!(config.bucket, "litestream");
        assert!(config.prefix.is_empty());
    }
}
