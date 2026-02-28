//! Configuration types for litestream.
//!
//! Parsed from YAML config files. Supports environment variable expansion.
//!
//! Ported from: litestream/config.go

use std::path::PathBuf;
use std::time::Duration;

use serde::Deserialize;

/// Top-level configuration.
///
/// Ported from: litestream/config.go Config
#[derive(Debug, Deserialize, Default)]
#[serde(rename_all = "kebab-case")]
pub struct Config {
    /// Global replica settings (applied as defaults to all replicas).
    #[serde(flatten)]
    pub replica_settings: ReplicaSettings,

    /// Compaction levels (L1, L2, L3, etc.).
    #[serde(default)]
    pub levels: Vec<CompactionLevelConfig>,

    /// Snapshot settings.
    #[serde(default)]
    pub snapshot: SnapshotConfig,

    /// L0 file retention duration.
    #[serde(
        default = "default_l0_retention",
        deserialize_with = "deserialize_duration_secs"
    )]
    pub l0_retention: Duration,

    /// Verify compaction output.
    #[serde(default)]
    pub verify_compaction: bool,

    /// Enable retention enforcement.
    #[serde(default)]
    pub retention: RetentionConfig,

    /// Logging configuration.
    #[serde(default)]
    pub logging: LoggingConfig,

    /// Database configurations.
    #[serde(default)]
    pub dbs: Vec<DBConfig>,
}

/// Snapshot configuration.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct SnapshotConfig {
    /// Interval between full snapshots.
    #[serde(
        default = "default_snapshot_interval",
        deserialize_with = "deserialize_duration_secs"
    )]
    pub interval: Duration,

    /// How long to keep old snapshots.
    #[serde(
        default = "default_snapshot_retention",
        deserialize_with = "deserialize_duration_secs"
    )]
    pub retention: Duration,
}

impl Default for SnapshotConfig {
    fn default() -> Self {
        Self {
            interval: default_snapshot_interval(),
            retention: default_snapshot_retention(),
        }
    }
}

/// Compaction level configuration.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct CompactionLevelConfig {
    /// Compaction interval for this level.
    #[serde(deserialize_with = "deserialize_duration_secs")]
    pub interval: Duration,
}

/// Retention configuration.
#[derive(Debug, Deserialize, Default)]
#[serde(rename_all = "kebab-case")]
pub struct RetentionConfig {
    #[serde(default)]
    pub enabled: bool,
}

/// Logging configuration.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct LoggingConfig {
    #[serde(default = "default_log_level")]
    pub level: String,

    #[serde(default = "default_log_type")]
    pub r#type: String,

    #[serde(default)]
    pub stderr: bool,
}

impl Default for LoggingConfig {
    fn default() -> Self {
        Self {
            level: default_log_level(),
            r#type: default_log_type(),
            stderr: false,
        }
    }
}

/// Per-database configuration.
///
/// Ported from: litestream/config.go DBConfig
#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct DBConfig {
    /// Path to the SQLite database file.
    pub path: PathBuf,

    /// Override for the metadata directory path.
    #[serde(default)]
    pub meta_path: Option<PathBuf>,

    /// How often to check for WAL changes.
    #[serde(default, deserialize_with = "deserialize_option_duration_secs")]
    pub monitor_interval: Option<Duration>,

    /// Time-based checkpoint interval.
    #[serde(default, deserialize_with = "deserialize_option_duration_secs")]
    pub checkpoint_interval: Option<Duration>,

    /// SQLite PRAGMA busy_timeout.
    #[serde(default, deserialize_with = "deserialize_option_duration_secs")]
    pub busy_timeout: Option<Duration>,

    /// Minimum WAL page count for PASSIVE checkpoint.
    #[serde(default)]
    pub min_checkpoint_page_count: Option<u32>,

    /// WAL page count that triggers TRUNCATE checkpoint.
    #[serde(default)]
    pub truncate_page_count: Option<u32>,

    /// Automatically restore if DB file doesn't exist.
    #[serde(default)]
    pub restore_if_db_not_exists: bool,

    /// Replica configuration.
    #[serde(default)]
    pub replica: Option<ReplicaConfig>,
}

/// Replica configuration.
///
/// Ported from: litestream/config.go ReplicaConfig
#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct ReplicaConfig {
    /// Replica type: "file", "s3", "gs", "abs", "sftp", "nats".
    #[serde(default)]
    pub r#type: Option<String>,

    /// Local path (for file replicas) or path prefix (for cloud).
    #[serde(default)]
    pub path: Option<String>,

    /// Cloud URL (e.g., "s3://bucket/path", "file:///path").
    #[serde(default)]
    pub url: Option<String>,

    /// Inline replica settings.
    #[serde(flatten)]
    pub settings: ReplicaSettings,
}

/// Shared replica settings (can be global or per-replica).
///
/// Ported from: litestream/config.go ReplicaSettings
#[derive(Debug, Deserialize, Default)]
#[serde(rename_all = "kebab-case")]
pub struct ReplicaSettings {
    /// Sync interval for replica uploads.
    #[serde(default, deserialize_with = "deserialize_option_duration_secs")]
    pub sync_interval: Option<Duration>,

    /// Automatically recover from LTX errors.
    #[serde(default)]
    pub auto_recover: bool,

    // S3 settings
    #[serde(default)]
    pub access_key_id: Option<String>,
    #[serde(default)]
    pub secret_access_key: Option<String>,
    #[serde(default)]
    pub region: Option<String>,
    #[serde(default)]
    pub bucket: Option<String>,
    #[serde(default)]
    pub endpoint: Option<String>,
    #[serde(default)]
    pub force_path_style: Option<bool>,
}

impl ReplicaSettings {
    /// Merge per-replica settings over global settings.
    /// Per-replica values take precedence; global values are used as fallback.
    pub fn merge(&self, other: &ReplicaSettings) -> ReplicaSettings {
        ReplicaSettings {
            sync_interval: other.sync_interval.or(self.sync_interval),
            auto_recover: other.auto_recover || self.auto_recover,
            access_key_id: other
                .access_key_id
                .clone()
                .or_else(|| self.access_key_id.clone()),
            secret_access_key: other
                .secret_access_key
                .clone()
                .or_else(|| self.secret_access_key.clone()),
            region: other.region.clone().or_else(|| self.region.clone()),
            bucket: other.bucket.clone().or_else(|| self.bucket.clone()),
            endpoint: other.endpoint.clone().or_else(|| self.endpoint.clone()),
            force_path_style: other.force_path_style.or(self.force_path_style),
        }
    }
}

impl Config {
    /// Parse a YAML config from a string.
    pub fn from_yaml(s: &str) -> std::result::Result<Self, serde_yaml::Error> {
        serde_yaml::from_str(s)
    }

    /// Parse a YAML config from a reader.
    pub fn from_reader<R: std::io::Read>(
        reader: R,
    ) -> std::result::Result<Self, serde_yaml::Error> {
        serde_yaml::from_reader(reader)
    }
}

// --- Default values (matching Go defaults) ---

/// Default monitor interval: 1 second.
pub const DEFAULT_MONITOR_INTERVAL: Duration = Duration::from_secs(1);

/// Default checkpoint interval: 1 minute.
pub const DEFAULT_CHECKPOINT_INTERVAL: Duration = Duration::from_secs(60);

/// Default busy timeout: 1 second.
pub const DEFAULT_BUSY_TIMEOUT: Duration = Duration::from_secs(1);

/// Default minimum WAL page count for PASSIVE checkpoint: 1000 pages (~4MB).
pub const DEFAULT_MIN_CHECKPOINT_PAGE_N: u32 = 1000;

/// Default WAL page count for TRUNCATE checkpoint: 121,359 pages (~500MB).
pub const DEFAULT_TRUNCATE_PAGE_N: u32 = 121_359;

/// Default replica sync interval: 1 second.
pub const DEFAULT_SYNC_INTERVAL: Duration = Duration::from_secs(1);

/// Maximum sync backoff: 5 minutes.
pub const DEFAULT_SYNC_BACKOFF_MAX: Duration = Duration::from_secs(300);

/// Default shutdown sync timeout: 30 seconds.
pub const DEFAULT_SHUTDOWN_SYNC_TIMEOUT: Duration = Duration::from_secs(30);

/// Default L0 retention: 5 minutes.
pub const DEFAULT_L0_RETENTION: Duration = Duration::from_secs(300);

fn default_l0_retention() -> Duration {
    DEFAULT_L0_RETENTION
}
fn default_snapshot_interval() -> Duration {
    Duration::from_secs(86400)
}
fn default_snapshot_retention() -> Duration {
    Duration::from_secs(86400)
}
fn default_log_level() -> String {
    "info".to_string()
}
fn default_log_type() -> String {
    "text".to_string()
}

// --- Custom serde deserializers for Duration ---

fn deserialize_duration_secs<'de, D>(deserializer: D) -> std::result::Result<Duration, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let s = String::deserialize(deserializer)?;
    parse_duration(&s).map_err(serde::de::Error::custom)
}

fn deserialize_option_duration_secs<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<Duration>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let opt: Option<String> = Option::deserialize(deserializer)?;
    match opt {
        Some(s) => {
            let d = parse_duration(&s).map_err(serde::de::Error::custom)?;
            Ok(Some(d))
        }
        None => Ok(None),
    }
}

/// Parse a Go-style duration string (e.g., "1s", "5m", "24h", "500ms").
pub fn parse_duration(s: &str) -> std::result::Result<Duration, String> {
    let s = s.trim();
    if s.is_empty() {
        return Err("empty duration string".to_string());
    }

    if let Some(ms) = s.strip_suffix("ms") {
        let val: u64 = ms.parse().map_err(|e| format!("invalid duration: {e}"))?;
        return Ok(Duration::from_millis(val));
    }
    if let Some(secs) = s.strip_suffix('s') {
        let val: u64 = secs.parse().map_err(|e| format!("invalid duration: {e}"))?;
        return Ok(Duration::from_secs(val));
    }
    if let Some(mins) = s.strip_suffix('m') {
        let val: u64 = mins.parse().map_err(|e| format!("invalid duration: {e}"))?;
        return Ok(Duration::from_secs(val * 60));
    }
    if let Some(hrs) = s.strip_suffix('h') {
        let val: u64 = hrs.parse().map_err(|e| format!("invalid duration: {e}"))?;
        return Ok(Duration::from_secs(val * 3600));
    }
    if let Some(days) = s.strip_suffix('d') {
        let val: u64 = days.parse().map_err(|e| format!("invalid duration: {e}"))?;
        return Ok(Duration::from_secs(val * 86400));
    }

    // Try parsing as raw seconds
    let val: u64 = s
        .parse()
        .map_err(|_| format!("invalid duration format: {s}"))?;
    Ok(Duration::from_secs(val))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_duration() {
        assert_eq!(parse_duration("1s").unwrap(), Duration::from_secs(1));
        assert_eq!(parse_duration("5m").unwrap(), Duration::from_secs(300));
        assert_eq!(parse_duration("24h").unwrap(), Duration::from_secs(86400));
        assert_eq!(parse_duration("500ms").unwrap(), Duration::from_millis(500));
        assert_eq!(parse_duration("7d").unwrap(), Duration::from_secs(604800));
        assert_eq!(parse_duration("60").unwrap(), Duration::from_secs(60));
    }

    #[test]
    fn test_parse_duration_invalid() {
        assert!(parse_duration("").is_err());
        assert!(parse_duration("abc").is_err());
        assert!(parse_duration("1x").is_err());
    }

    #[test]
    fn test_basic_yaml_config() {
        let yaml = r#"
dbs:
  - path: /data/myapp.db
    replica:
      type: s3
      url: s3://my-bucket/myapp
"#;
        let config = Config::from_yaml(yaml).unwrap();
        assert_eq!(config.dbs.len(), 1);
        assert_eq!(config.dbs[0].path, PathBuf::from("/data/myapp.db"));
        let replica = config.dbs[0].replica.as_ref().unwrap();
        assert_eq!(replica.r#type.as_deref(), Some("s3"));
        assert_eq!(replica.url.as_deref(), Some("s3://my-bucket/myapp"));
    }

    #[test]
    fn test_yaml_config_with_overrides() {
        let yaml = r#"
sync-interval: 5s
dbs:
  - path: /data/test.db
    monitor-interval: 2s
    checkpoint-interval: 30s
    min-checkpoint-page-count: 500
    truncate-page-count: 50000
    replica:
      type: file
      path: /backups/test
"#;
        let config = Config::from_yaml(yaml).unwrap();
        assert_eq!(
            config.replica_settings.sync_interval,
            Some(Duration::from_secs(5))
        );
        let db = &config.dbs[0];
        assert_eq!(db.monitor_interval, Some(Duration::from_secs(2)));
        assert_eq!(db.checkpoint_interval, Some(Duration::from_secs(30)));
        assert_eq!(db.min_checkpoint_page_count, Some(500));
        assert_eq!(db.truncate_page_count, Some(50000));
    }

    #[test]
    fn test_yaml_config_with_levels() {
        let yaml = r#"
levels:
  - interval: 1h
  - interval: 24h
  - interval: 7d
snapshot:
  interval: 24h
  retention: 48h
dbs: []
"#;
        let config = Config::from_yaml(yaml).unwrap();
        assert_eq!(config.levels.len(), 3);
        assert_eq!(config.levels[0].interval, Duration::from_secs(3600));
        assert_eq!(config.levels[1].interval, Duration::from_secs(86400));
        assert_eq!(config.levels[2].interval, Duration::from_secs(604800));
        assert_eq!(config.snapshot.interval, Duration::from_secs(86400));
        assert_eq!(config.snapshot.retention, Duration::from_secs(172800));
    }

    #[test]
    fn test_default_values() {
        assert_eq!(DEFAULT_MONITOR_INTERVAL, Duration::from_secs(1));
        assert_eq!(DEFAULT_CHECKPOINT_INTERVAL, Duration::from_secs(60));
        assert_eq!(DEFAULT_MIN_CHECKPOINT_PAGE_N, 1000);
        assert_eq!(DEFAULT_TRUNCATE_PAGE_N, 121_359);
        assert_eq!(DEFAULT_SYNC_INTERVAL, Duration::from_secs(1));
        assert_eq!(DEFAULT_SYNC_BACKOFF_MAX, Duration::from_secs(300));
    }
}
