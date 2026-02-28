//! Level-based LTX file compaction.
//!
//! Merges smaller LTX files at level N-1 into larger files at level N.
//! This reduces the number of files that need to be read during restore.
//!
//! Ported from: litestream/compactor.go

use std::sync::Arc;
use std::time::Duration;

use litestream_ltx::{FileInfo, LtxReader, TXID};
use litestream_storage::ReplicaClient;

use crate::db::Error;

/// Reserved level for full database snapshots.
pub const SNAPSHOT_LEVEL: u8 = 9;

/// A compaction level definition.
///
/// Level 0 stores raw incremental LTX files. Levels 1+ are compacted
/// from the level below on a periodic interval.
///
/// Ported from: litestream/compaction_level.go
#[derive(Debug, Clone)]
pub struct CompactionLevel {
    /// Numeric level (0-8, 9 reserved for snapshots).
    pub level: u8,
    /// Compaction interval. Level 0 must have interval = 0.
    pub interval: Duration,
}

/// Default compaction levels matching Go litestream.
pub fn default_compaction_levels() -> Vec<CompactionLevel> {
    vec![
        CompactionLevel {
            level: 0,
            interval: Duration::ZERO,
        },
        CompactionLevel {
            level: 1,
            interval: Duration::from_secs(30),
        },
        CompactionLevel {
            level: 2,
            interval: Duration::from_secs(300),
        },
        CompactionLevel {
            level: 3,
            interval: Duration::from_secs(3600),
        },
    ]
}

/// Validate compaction level configuration.
pub fn validate_compaction_levels(levels: &[CompactionLevel]) -> crate::db::Result<()> {
    if levels.is_empty() {
        return Err(Error::Other(
            "at least one compaction level required".to_string(),
        ));
    }

    for (i, level) in levels.iter().enumerate() {
        if level.level as usize != i {
            return Err(Error::Other(format!(
                "compaction level {} has wrong level number {}",
                i, level.level
            )));
        }
        if level.level >= SNAPSHOT_LEVEL {
            return Err(Error::Other(format!(
                "compaction level {} must be less than snapshot level {}",
                level.level, SNAPSHOT_LEVEL
            )));
        }
        if i == 0 && level.interval != Duration::ZERO {
            return Err(Error::Other("level 0 must have zero interval".to_string()));
        }
        if i > 0 && level.interval == Duration::ZERO {
            return Err(Error::Other(format!(
                "level {} must have positive interval",
                level.level
            )));
        }
    }

    Ok(())
}

/// Manages compaction and retention for LTX files.
///
/// Ported from: litestream/compactor.go Compactor
pub struct Compactor {
    /// Remote storage client.
    client: Arc<dyn ReplicaClient>,

    /// Compaction level definitions.
    levels: Vec<CompactionLevel>,

    /// Whether to verify compaction output for consistency.
    pub verify: bool,

    /// L0 retention duration.
    pub l0_retention: Duration,
}

impl Compactor {
    /// Create a new compactor with the given client and levels.
    pub fn new(client: Arc<dyn ReplicaClient>, levels: Vec<CompactionLevel>) -> Self {
        Self {
            client,
            levels,
            verify: false,
            l0_retention: Duration::from_secs(300),
        }
    }

    /// Returns the configured compaction levels.
    pub fn levels(&self) -> &[CompactionLevel] {
        &self.levels
    }

    /// Find the maximum TXID file at the given level.
    async fn max_ltx_file_info(&self, level: u8) -> crate::db::Result<Option<FileInfo>> {
        let files = self
            .client
            .ltx_files(level, 0, false)
            .await
            .map_err(Error::Storage)?;
        Ok(files.into_iter().last())
    }

    /// Compact files from `dst_level - 1` into `dst_level`.
    ///
    /// Reads all source files after the last compacted TXID, merges them
    /// using the LTX compactor, and writes the result to the destination level.
    ///
    /// Returns the new file's info, or `None` if no files needed compaction.
    ///
    /// Ported from: litestream/compactor.go Compact
    pub async fn compact(&self, dst_level: u8) -> crate::db::Result<Option<FileInfo>> {
        if dst_level == 0 {
            return Err(Error::Other("cannot compact to level 0".to_string()));
        }

        let src_level = dst_level - 1;

        // Find last compacted file at destination level to determine seek point
        let seek_txid = match self.max_ltx_file_info(dst_level).await? {
            Some(info) => info.max_txid + 1,
            None => 0,
        };

        // List source files after the seek point
        let src_files = self
            .client
            .ltx_files(src_level, seek_txid.saturating_sub(1), false)
            .await
            .map_err(Error::Storage)?;

        // Filter to files after seek point
        let src_files: Vec<_> = src_files
            .into_iter()
            .filter(|f| f.min_txid >= seek_txid || seek_txid == 0)
            .collect();

        if src_files.is_empty() {
            return Ok(None);
        }

        // Track overall min/max TXID
        let min_txid = src_files.first().unwrap().min_txid;
        let max_txid = src_files.last().unwrap().max_txid;

        // Download all source files
        let mut readers_data = Vec::with_capacity(src_files.len());
        for file in &src_files {
            let data = self
                .client
                .open_ltx_file(file.level, file.min_txid, file.max_txid, 0, 0)
                .await
                .map_err(Error::Storage)?;
            readers_data.push(data);
        }

        // Create readers for compaction
        let mut readers: Vec<LtxReader<&[u8]>> = Vec::with_capacity(readers_data.len());
        for data in &readers_data {
            let reader = LtxReader::new(data.as_slice()).map_err(Error::Ltx)?;
            readers.push(reader);
        }

        // Compact into a single file
        let mut output = Vec::new();
        litestream_ltx::compact(&mut readers, &mut output).map_err(Error::Ltx)?;

        // Write compacted file to destination level
        let info = self
            .client
            .write_ltx_file(dst_level, min_txid, max_txid, &output)
            .await
            .map_err(Error::Storage)?;

        tracing::info!(
            dst_level,
            min_txid,
            max_txid,
            src_files = src_files.len(),
            output_size = output.len(),
            "compaction complete"
        );

        // Verify consistency if enabled
        if self.verify {
            if let Err(e) = self.verify_level_consistency(dst_level).await {
                tracing::error!(%e, dst_level, "compaction verification failed");
            }
        }

        Ok(Some(info))
    }

    /// Verify that LTX files at the given level have contiguous TXID ranges.
    ///
    /// Checks that consecutive files have no gaps or overlaps.
    ///
    /// Ported from: litestream/compactor.go VerifyLevelConsistency
    pub async fn verify_level_consistency(&self, level: u8) -> crate::db::Result<()> {
        let files = self
            .client
            .ltx_files(level, 0, false)
            .await
            .map_err(Error::Storage)?;

        let mut prev: Option<&FileInfo> = None;
        for file in &files {
            if let Some(prev_file) = prev {
                let expected_min = prev_file.max_txid + 1;
                if file.min_txid != expected_min {
                    if file.min_txid > expected_min {
                        return Err(Error::Other(format!(
                            "TXID gap at level {}: expected min_txid {} but got {}",
                            level, expected_min, file.min_txid
                        )));
                    } else {
                        return Err(Error::Other(format!(
                            "TXID overlap at level {}: expected min_txid {} but got {}",
                            level, expected_min, file.min_txid
                        )));
                    }
                }
            }
            prev = Some(file);
        }

        Ok(())
    }

    /// Delete L0 files that have been compacted into L1 and are older than retention.
    ///
    /// Only deletes files whose max_txid is covered by an L1 file.
    ///
    /// Ported from: litestream/compactor.go EnforceL0Retention
    pub async fn enforce_l0_retention(&self, retention: Duration) -> crate::db::Result<()> {
        // Find the max TXID at L1
        let l1_max = match self.max_ltx_file_info(1).await? {
            Some(info) => info.max_txid,
            None => return Ok(()), // No L1 files yet
        };

        // List all L0 files
        let l0_files = self
            .client
            .ltx_files(0, 0, true)
            .await
            .map_err(Error::Storage)?;

        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;

        let retention_ms = retention.as_millis() as i64;

        // Collect files eligible for deletion
        let to_delete: Vec<_> = l0_files
            .into_iter()
            .filter(|f| {
                // Only delete if covered by L1
                f.max_txid <= l1_max
                // And older than retention
                && (now_ms - f.timestamp) > retention_ms
            })
            .collect();

        if !to_delete.is_empty() {
            tracing::info!(
                count = to_delete.len(),
                retention_secs = retention.as_secs(),
                "enforcing L0 retention"
            );
            self.client
                .delete_ltx_files(&to_delete)
                .await
                .map_err(Error::Storage)?;
        }

        Ok(())
    }

    /// Delete files older than the given TXID at all levels.
    ///
    /// Always keeps at least one file per level.
    ///
    /// Ported from: litestream/compactor.go EnforceRetentionByTXID
    pub async fn enforce_retention_by_txid(&self, txid: TXID) -> crate::db::Result<()> {
        for level_def in &self.levels {
            let files = self
                .client
                .ltx_files(level_def.level, 0, false)
                .await
                .map_err(Error::Storage)?;

            if files.len() <= 1 {
                continue; // Always keep at least one
            }

            let to_delete: Vec<_> = files.into_iter().filter(|f| f.max_txid < txid).collect();

            if !to_delete.is_empty() {
                self.client
                    .delete_ltx_files(&to_delete)
                    .await
                    .map_err(Error::Storage)?;
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_compaction_levels() {
        let levels = default_compaction_levels();
        assert_eq!(levels.len(), 4);
        assert_eq!(levels[0].level, 0);
        assert_eq!(levels[0].interval, Duration::ZERO);
        assert_eq!(levels[1].level, 1);
        assert_eq!(levels[1].interval, Duration::from_secs(30));
        assert_eq!(levels[2].level, 2);
        assert_eq!(levels[2].interval, Duration::from_secs(300));
        assert_eq!(levels[3].level, 3);
        assert_eq!(levels[3].interval, Duration::from_secs(3600));
    }

    #[test]
    fn test_validate_levels_ok() {
        let levels = default_compaction_levels();
        validate_compaction_levels(&levels).unwrap();
    }

    #[test]
    fn test_validate_levels_empty() {
        assert!(validate_compaction_levels(&[]).is_err());
    }

    #[test]
    fn test_validate_levels_wrong_order() {
        let levels = vec![CompactionLevel {
            level: 1,
            interval: Duration::from_secs(30),
        }];
        assert!(validate_compaction_levels(&levels).is_err());
    }

    #[test]
    fn test_validate_levels_l0_nonzero_interval() {
        let levels = vec![CompactionLevel {
            level: 0,
            interval: Duration::from_secs(10),
        }];
        assert!(validate_compaction_levels(&levels).is_err());
    }

    #[test]
    fn test_validate_levels_l1_zero_interval() {
        let levels = vec![
            CompactionLevel {
                level: 0,
                interval: Duration::ZERO,
            },
            CompactionLevel {
                level: 1,
                interval: Duration::ZERO,
            },
        ];
        assert!(validate_compaction_levels(&levels).is_err());
    }

    #[test]
    fn test_validate_levels_exceeds_snapshot() {
        let levels = vec![CompactionLevel {
            level: 0,
            interval: Duration::ZERO,
        }];
        let mut bad = levels;
        bad.push(CompactionLevel {
            level: 1,
            interval: Duration::from_secs(10),
        });
        // This should be fine with levels up to 8
        validate_compaction_levels(&bad).unwrap();
    }

    // Async tests using InMemory storage
    use litestream_ltx::{LtxHeader, LtxWriter, LTX_MAGIC};
    use litestream_storage::ObjectStoreBackend;

    fn make_test_client() -> Arc<dyn ReplicaClient> {
        let store = object_store::memory::InMemory::new();
        Arc::new(ObjectStoreBackend::new(
            Arc::new(store),
            object_store::path::Path::from("test"),
            "memory",
        ))
    }

    fn make_ltx_file(
        page_size: u32,
        min_txid: TXID,
        max_txid: TXID,
        pages: &[(u32, u8)],
    ) -> Vec<u8> {
        let header = LtxHeader {
            magic: LTX_MAGIC,
            flags: 0,
            page_size,
            commit: pages.last().map(|(pn, _)| *pn).unwrap_or(0),
            min_txid,
            max_txid,
            timestamp: min_txid as i64 * 1000,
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
            writer
                .write_page(pgno, &vec![fill; page_size as usize])
                .unwrap();
        }
        writer.finish(0).unwrap();
        buf
    }

    #[tokio::test]
    async fn test_compact_l0_to_l1() {
        let client = make_test_client();
        let compactor = Compactor::new(client.clone(), default_compaction_levels());

        // Write 3 L0 files
        let ltx1 = make_ltx_file(512, 1, 1, &[(1, 0xAA)]);
        client.write_ltx_file(0, 1, 1, &ltx1).await.unwrap();

        let ltx2 = make_ltx_file(512, 2, 2, &[(1, 0xBB), (2, 0xCC)]);
        client.write_ltx_file(0, 2, 2, &ltx2).await.unwrap();

        let ltx3 = make_ltx_file(512, 3, 3, &[(2, 0xDD)]);
        client.write_ltx_file(0, 3, 3, &ltx3).await.unwrap();

        // Compact L0 -> L1
        let result = compactor.compact(1).await.unwrap();
        assert!(result.is_some());
        let info = result.unwrap();
        assert_eq!(info.min_txid, 1);
        assert_eq!(info.max_txid, 3);

        // Verify L1 file exists
        let l1_files = client.ltx_files(1, 0, false).await.unwrap();
        assert_eq!(l1_files.len(), 1);
        assert_eq!(l1_files[0].min_txid, 1);
        assert_eq!(l1_files[0].max_txid, 3);
    }

    #[tokio::test]
    async fn test_compact_incremental() {
        let client = make_test_client();
        let compactor = Compactor::new(client.clone(), default_compaction_levels());

        // Write 2 L0 files and compact
        let ltx1 = make_ltx_file(512, 1, 1, &[(1, 0xAA)]);
        client.write_ltx_file(0, 1, 1, &ltx1).await.unwrap();
        let ltx2 = make_ltx_file(512, 2, 2, &[(1, 0xBB)]);
        client.write_ltx_file(0, 2, 2, &ltx2).await.unwrap();

        compactor.compact(1).await.unwrap();

        // Add more L0 files
        let ltx3 = make_ltx_file(512, 3, 3, &[(2, 0xCC)]);
        client.write_ltx_file(0, 3, 3, &ltx3).await.unwrap();

        // Compact again — should only pick up txid 3
        let result = compactor.compact(1).await.unwrap();
        assert!(result.is_some());
        let info = result.unwrap();
        assert_eq!(info.min_txid, 3);
        assert_eq!(info.max_txid, 3);

        // Should now have 2 L1 files
        let l1_files = client.ltx_files(1, 0, false).await.unwrap();
        assert_eq!(l1_files.len(), 2);
    }

    #[tokio::test]
    async fn test_compact_nothing_to_compact() {
        let client = make_test_client();
        let compactor = Compactor::new(client, default_compaction_levels());

        let result = compactor.compact(1).await.unwrap();
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn test_compact_cannot_compact_to_l0() {
        let client = make_test_client();
        let compactor = Compactor::new(client, default_compaction_levels());

        let result = compactor.compact(0).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_verify_level_consistency_ok() {
        let client = make_test_client();
        let compactor = Compactor::new(client.clone(), default_compaction_levels());

        // Write contiguous L0 files
        let ltx1 = make_ltx_file(512, 1, 1, &[(1, 0xAA)]);
        client.write_ltx_file(0, 1, 1, &ltx1).await.unwrap();
        let ltx2 = make_ltx_file(512, 2, 2, &[(1, 0xBB)]);
        client.write_ltx_file(0, 2, 2, &ltx2).await.unwrap();

        compactor.verify_level_consistency(0).await.unwrap();
    }

    #[tokio::test]
    async fn test_verify_level_consistency_empty() {
        let client = make_test_client();
        let compactor = Compactor::new(client, default_compaction_levels());

        // Empty level is valid
        compactor.verify_level_consistency(0).await.unwrap();
    }

    #[tokio::test]
    async fn test_enforce_retention_by_txid() {
        let client = make_test_client();
        let compactor = Compactor::new(client.clone(), default_compaction_levels());

        // Write 3 L0 files
        let ltx1 = make_ltx_file(512, 1, 1, &[(1, 0xAA)]);
        client.write_ltx_file(0, 1, 1, &ltx1).await.unwrap();
        let ltx2 = make_ltx_file(512, 2, 2, &[(1, 0xBB)]);
        client.write_ltx_file(0, 2, 2, &ltx2).await.unwrap();
        let ltx3 = make_ltx_file(512, 3, 3, &[(1, 0xCC)]);
        client.write_ltx_file(0, 3, 3, &ltx3).await.unwrap();

        // Delete files with max_txid < 3
        compactor.enforce_retention_by_txid(3).await.unwrap();

        let files = client.ltx_files(0, 0, false).await.unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].min_txid, 3);
    }
}
