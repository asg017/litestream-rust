//! SFTP storage backend for litestream.
//!
//! Implements `ReplicaClient` using pure-Rust SSH via `russh` + `russh-sftp`.
//!
//! Ported from: litestream/sftp/replica_client.go

use std::sync::Arc;

use async_trait::async_trait;
use russh::client;
use russh_sftp::client::SftpSession;
use tokio::sync::Mutex;

use ritestream_ltx::{FileInfo, TXID};
use ritestream_storage::{Error, ReplicaClient, Result};

/// Configuration for the SFTP backend.
#[derive(Debug, Clone)]
pub struct SftpConfig {
    /// SSH host (hostname or IP).
    pub host: String,
    /// SSH port (default: 22).
    pub port: u16,
    /// SSH username.
    pub user: String,
    /// Path to SSH private key file.
    pub key_path: Option<String>,
    /// SSH password (fallback if no key).
    pub password: Option<String>,
    /// Remote path prefix for LTX files.
    pub path: String,
    /// SSH keepalive interval in seconds (0 = disabled, default: 30).
    pub keepalive_interval: u32,
    /// Maximum number of connection retries on disconnect (default: 3).
    pub max_retries: u32,
}

impl Default for SftpConfig {
    fn default() -> Self {
        Self {
            host: "localhost".to_string(),
            port: 22,
            user: String::new(),
            key_path: None,
            password: None,
            path: String::new(),
            keepalive_interval: 30,
            max_retries: 3,
        }
    }
}

/// SFTP backend implementing `ReplicaClient`.
///
/// Maintains a persistent SSH connection with SFTP subsystem.
pub struct SftpBackend {
    config: SftpConfig,
    sftp: Mutex<Option<SftpSession>>,
}

impl SftpBackend {
    /// Create a new SFTP backend with the given configuration.
    pub fn new(config: SftpConfig) -> Self {
        Self {
            config,
            sftp: Mutex::new(None),
        }
    }

    /// Build the remote path for an LTX file.
    fn ltx_path(&self, level: u8, min_txid: TXID, max_txid: TXID) -> String {
        let level_dir = ritestream_ltx::format_level(level);
        let filename = ritestream_ltx::format_filename(min_txid, max_txid);
        format!("{}/ltx/{level_dir}/{filename}", self.config.path)
    }

    /// Build the remote directory for a level.
    fn level_dir(&self, level: u8) -> String {
        let level_dir = ritestream_ltx::format_level(level);
        format!("{}/ltx/{level_dir}", self.config.path)
    }

    /// Establish a new SFTP connection.
    async fn connect(&self) -> Result<SftpSession> {
        let mut ssh_config = client::Config::default();
        if self.config.keepalive_interval > 0 {
            ssh_config.keepalive_interval = Some(std::time::Duration::from_secs(
                self.config.keepalive_interval as u64,
            ));
        }

        let addr = format!("{}:{}", self.config.host, self.config.port);

        let handler = SshHandler;
        let mut session = client::connect(Arc::new(ssh_config), &addr, handler)
            .await
            .map_err(|e| Error::Other(format!("SSH connect failed: {e}")))?;

        // Authenticate
        if let Some(ref key_path) = self.config.key_path {
            let key = russh_keys::load_secret_key(key_path, None)
                .map_err(|e| Error::Other(format!("failed to load SSH key: {e}")))?;
            session
                .authenticate_publickey(&self.config.user, Arc::new(key))
                .await
                .map_err(|e| Error::Other(format!("SSH auth failed: {e}")))?;
        } else if let Some(ref password) = self.config.password {
            session
                .authenticate_password(&self.config.user, password)
                .await
                .map_err(|e| Error::Other(format!("SSH password auth failed: {e}")))?;
        } else {
            return Err(Error::Other(
                "SFTP: no key_path or password configured".to_string(),
            ));
        }

        let channel = session
            .channel_open_session()
            .await
            .map_err(|e| Error::Other(format!("SSH channel open failed: {e}")))?;
        channel
            .request_subsystem(true, "sftp")
            .await
            .map_err(|e| Error::Other(format!("SFTP subsystem request failed: {e}")))?;

        let sftp = SftpSession::new(channel.into_stream())
            .await
            .map_err(|e| Error::Other(format!("SFTP session init failed: {e}")))?;

        tracing::info!(host = &self.config.host, "SFTP connected");
        Ok(sftp)
    }

    /// Ensure SFTP connection is established.
    async fn ensure_connected(&self) -> Result<()> {
        let mut guard = self.sftp.lock().await;
        if guard.is_some() {
            return Ok(());
        }

        let sftp = self.connect().await?;
        *guard = Some(sftp);
        Ok(())
    }

    /// Disconnect the current session, forcing a reconnect on next use.
    async fn disconnect(&self) {
        let mut guard = self.sftp.lock().await;
        if guard.take().is_some() {
            tracing::debug!(host = &self.config.host, "SFTP disconnected");
        }
    }

    /// Get a reference to the SFTP session.
    async fn sftp(&self) -> Result<tokio::sync::MutexGuard<'_, Option<SftpSession>>> {
        self.ensure_connected().await?;
        Ok(self.sftp.lock().await)
    }

    /// Execute an SFTP operation with automatic reconnection on failure.
    ///
    /// If the operation fails, disconnects and retries up to `max_retries` times.
    async fn with_retry<F, Fut, T>(&self, op_name: &str, f: F) -> Result<T>
    where
        F: Fn() -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        let max_retries = self.config.max_retries;
        let mut last_err = None;

        for attempt in 0..=max_retries {
            match f().await {
                Ok(val) => return Ok(val),
                Err(e) => {
                    if attempt < max_retries {
                        tracing::warn!(
                            op = op_name,
                            attempt = attempt + 1,
                            max_retries,
                            error = %e,
                            "SFTP operation failed, reconnecting"
                        );
                        self.disconnect().await;
                    }
                    last_err = Some(e);
                }
            }
        }

        Err(last_err.unwrap())
    }
}

/// SSH client handler (minimal, accepts all host keys).
struct SshHandler;

#[async_trait]
impl client::Handler for SshHandler {
    type Error = russh::Error;

    async fn check_server_key(
        &mut self,
        _server_public_key: &ssh_key::public::PublicKey,
    ) -> std::result::Result<bool, Self::Error> {
        // Accept all host keys (like Go litestream)
        Ok(true)
    }
}

#[async_trait]
impl ReplicaClient for SftpBackend {
    fn client_type(&self) -> &str {
        "sftp"
    }

    async fn init(&self) -> Result<()> {
        self.ensure_connected().await?;

        // Create base directory
        let guard = self.sftp().await?;
        let sftp = guard.as_ref().unwrap();
        let _ = sftp.create_dir(&self.config.path).await;

        Ok(())
    }

    async fn ltx_files(&self, level: u8, seek: TXID, _use_metadata: bool) -> Result<Vec<FileInfo>> {
        self.with_retry("ltx_files", || async {
            let dir = self.level_dir(level);
            let guard = self.sftp().await?;
            let sftp = guard.as_ref().unwrap();

            let entries = match sftp.read_dir(&dir).await {
                Ok(entries) => entries,
                Err(_) => return Ok(vec![]), // Directory doesn't exist
            };

            let mut files = Vec::new();
            for entry in entries {
                let name = entry.file_name();
                if !name.ends_with(".ltx") {
                    continue;
                }

                if let Some((min_txid, max_txid)) = ritestream_ltx::parse_filename(&name) {
                    if seek > 0 && max_txid <= seek {
                        continue;
                    }

                    let size = entry.metadata().size.unwrap_or(0);

                    files.push(FileInfo {
                        level,
                        min_txid,
                        max_txid,
                        size,
                        timestamp: 0,
                    });
                }
            }

            files.sort_by_key(|f| f.min_txid);
            Ok(files)
        })
        .await
    }

    async fn open_ltx_file(
        &self,
        level: u8,
        min_txid: TXID,
        max_txid: TXID,
        offset: i64,
        size: i64,
    ) -> Result<Vec<u8>> {
        self.with_retry("open_ltx_file", || async {
            let path = self.ltx_path(level, min_txid, max_txid);
            let guard = self.sftp().await?;
            let sftp = guard.as_ref().unwrap();

            let data = sftp
                .read(&path)
                .await
                .map_err(|e| Error::Other(format!("SFTP read failed: {e}")))?;

            // Apply offset and size
            if offset > 0 || size > 0 {
                let start = offset.max(0) as usize;
                let end = if size > 0 {
                    (start + size as usize).min(data.len())
                } else {
                    data.len()
                };
                if start < data.len() {
                    return Ok(data[start..end].to_vec());
                }
            }

            Ok(data)
        })
        .await
    }

    async fn write_ltx_file(
        &self,
        level: u8,
        min_txid: TXID,
        max_txid: TXID,
        data: &[u8],
    ) -> Result<FileInfo> {
        self.with_retry("write_ltx_file", || async {
            let dir = self.level_dir(level);
            let path = self.ltx_path(level, min_txid, max_txid);

            let guard = self.sftp().await?;
            let sftp = guard.as_ref().unwrap();

            // Ensure level directory exists
            let _ = sftp.create_dir(&dir).await;

            // Write file
            sftp.write(&path, data)
                .await
                .map_err(|e| Error::Other(format!("SFTP write failed: {e}")))?;

            // Extract timestamp from LTX header
            let timestamp = if data.len() >= ritestream_ltx::LTX_HEADER_SIZE {
                let mut hdr = [0u8; ritestream_ltx::LTX_HEADER_SIZE];
                hdr.copy_from_slice(&data[..ritestream_ltx::LTX_HEADER_SIZE]);
                ritestream_ltx::LtxHeader::from_bytes(&hdr)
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
        })
        .await
    }

    async fn delete_ltx_files(&self, files: &[FileInfo]) -> Result<()> {
        self.with_retry("delete_ltx_files", || async {
            let guard = self.sftp().await?;
            let sftp = guard.as_ref().unwrap();

            for file in files {
                let path = self.ltx_path(file.level, file.min_txid, file.max_txid);
                if let Err(e) = sftp.remove_file(&path).await {
                    tracing::warn!(path, error = %e, "SFTP delete failed (may not exist)");
                }
            }

            Ok(())
        })
        .await
    }

    async fn delete_all(&self) -> Result<()> {
        self.with_retry("delete_all", || async {
            let guard = self.sftp().await?;
            let sftp = guard.as_ref().unwrap();

            // Delete all level directories
            for level in 0..=9u8 {
                let dir = self.level_dir(level);
                if let Ok(entries) = sftp.read_dir(&dir).await {
                    for entry in entries {
                        let path = format!("{}/{}", dir, entry.file_name());
                        let _ = sftp.remove_file(&path).await;
                    }
                    let _ = sftp.remove_dir(&dir).await;
                }
            }

            // Try to remove base directory
            let _ = sftp.remove_dir(&self.config.path).await;

            Ok(())
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_ltx_path() {
        let backend = SftpBackend::new(SftpConfig {
            path: "/backups/mydb".to_string(),
            ..Default::default()
        });

        let path = backend.ltx_path(0, 1, 5);
        assert!(path.starts_with("/backups/mydb/ltx/0/"));
        assert!(path.ends_with(".ltx"));
    }

    #[test]
    fn test_level_dir() {
        let backend = SftpBackend::new(SftpConfig {
            path: "/data/replicas".to_string(),
            ..Default::default()
        });

        assert_eq!(backend.level_dir(0), "/data/replicas/ltx/0");
        assert_eq!(backend.level_dir(1), "/data/replicas/ltx/1");
    }

    #[test]
    fn test_client_type() {
        let backend = SftpBackend::new(SftpConfig::default());
        assert_eq!(backend.client_type(), "sftp");
    }

    #[test]
    fn test_default_config() {
        let config = SftpConfig::default();
        assert_eq!(config.host, "localhost");
        assert_eq!(config.port, 22);
        assert_eq!(config.keepalive_interval, 30);
        assert_eq!(config.max_retries, 3);
    }
}
