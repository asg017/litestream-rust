//! Global database registry mapping filenames to page caches.
//!
//! JS calls `ritestream_create("mydb")` to register a database, then
//! `ritestream_apply_ltx("mydb", data)` to populate it with LTX data.
//! The VFS looks up the page cache by filename when SQLite opens a database.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use crate::page_cache::PageCache;

/// State for a single registered database.
pub struct DbState {
    /// In-memory page cache.
    pub cache: PageCache,
    /// Database page size in bytes (from LTX header).
    pub page_size: AtomicU32,
    /// Database size in pages (commit field from LTX header).
    pub db_size: AtomicU32,
    /// Maximum transaction ID applied.
    pub max_txid: AtomicU64,
}

struct RegistryInner {
    dbs: HashMap<String, Arc<DbState>>,
    last_error: Option<String>,
}

static REGISTRY: OnceLock<Mutex<RegistryInner>> = OnceLock::new();

fn registry() -> &'static Mutex<RegistryInner> {
    REGISTRY.get_or_init(|| {
        Mutex::new(RegistryInner {
            dbs: HashMap::new(),
            last_error: None,
        })
    })
}

/// Global database registry.
pub struct DbRegistry;

impl DbRegistry {
    /// Create a new database entry. Returns `true` on success.
    pub fn create(name: &str, max_pages: usize) -> bool {
        let mut inner = registry().lock().unwrap();
        if inner.dbs.contains_key(name) {
            inner.last_error = Some(format!("database '{}' already registered", name));
            return false;
        }
        inner.dbs.insert(
            name.to_string(),
            Arc::new(DbState {
                cache: PageCache::new(max_pages),
                page_size: AtomicU32::new(0),
                db_size: AtomicU32::new(0),
                max_txid: AtomicU64::new(0),
            }),
        );
        true
    }

    /// Remove a database entry. Returns `true` if it existed.
    pub fn destroy(name: &str) -> bool {
        let mut inner = registry().lock().unwrap();
        inner.dbs.remove(name).is_some()
    }

    /// Get an `Arc` reference to a database's state.
    pub fn get(name: &str) -> Option<Arc<DbState>> {
        let inner = registry().lock().unwrap();
        inner.dbs.get(name).cloned()
    }

    /// Check if a database is registered.
    pub fn contains(name: &str) -> bool {
        let inner = registry().lock().unwrap();
        inner.dbs.contains_key(name)
    }

    /// Apply an LTX file to a registered database.
    ///
    /// Parses the LTX data and populates the page cache.
    pub fn apply_ltx(name: &str, data: &[u8]) -> Result<(), String> {
        let state = {
            let inner = registry().lock().unwrap();
            inner
                .dbs
                .get(name)
                .cloned()
                .ok_or_else(|| format!("database '{}' not registered", name))?
        };

        let mut reader =
            ritestream_ltx::LtxReader::new(data).map_err(|e| format!("LTX read error: {e}"))?;

        let header = reader.header();
        let page_size = header.page_size;
        let commit = header.commit;
        let max_txid = header.max_txid;

        // Set page size from first LTX file
        if page_size > 0 {
            state.page_size.store(page_size, Ordering::Relaxed);
        }

        // Update database size (commit = total pages after this transaction)
        if commit > 0 {
            state.db_size.store(commit, Ordering::Relaxed);
            state.cache.truncate(commit);
        }

        while let Some(frame) = reader
            .read_page()
            .map_err(|e| format!("LTX page read error: {e}"))?
        {
            state.cache.put(frame.page_no, frame.data);
        }
        state.max_txid.fetch_max(max_txid, Ordering::Relaxed);

        Ok(())
    }

    /// Get database info: (page_size, db_size, max_txid).
    pub fn info(name: &str) -> Option<(u32, u32, u64)> {
        let state = Self::get(name)?;
        Some((
            state.page_size.load(Ordering::Relaxed),
            state.db_size.load(Ordering::Relaxed),
            state.max_txid.load(Ordering::Relaxed),
        ))
    }

    /// Store an error message for later retrieval.
    pub fn set_error(msg: String) {
        let mut inner = registry().lock().unwrap();
        inner.last_error = Some(msg);
    }

    /// Take and clear the last error message.
    pub fn take_error() -> Option<String> {
        let mut inner = registry().lock().unwrap();
        inner.last_error.take()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Use unique names per test to avoid global state conflicts.

    #[test]
    fn test_create_and_destroy() {
        assert!(DbRegistry::create("reg_test_1", 0));
        assert!(DbRegistry::contains("reg_test_1"));
        assert!(!DbRegistry::create("reg_test_1", 0)); // duplicate
        assert!(DbRegistry::destroy("reg_test_1"));
        assert!(!DbRegistry::contains("reg_test_1"));
    }

    #[test]
    fn test_apply_ltx() {
        use ritestream_ltx::{LtxHeader, LtxWriter, LTX_MAGIC};

        DbRegistry::create("reg_test_2", 0);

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
        writer.write_page(1, &vec![0xAA; 512]).unwrap();
        writer.write_page(2, &vec![0xBB; 512]).unwrap();
        writer.finish(0).unwrap();

        DbRegistry::apply_ltx("reg_test_2", &buf).unwrap();

        let state = DbRegistry::get("reg_test_2").unwrap();
        assert_eq!(state.page_size.load(Ordering::Relaxed), 512);
        assert_eq!(state.db_size.load(Ordering::Relaxed), 2);
        assert_eq!(state.max_txid.load(Ordering::Relaxed), 1);
        assert_eq!(state.cache.len(), 2);
        assert_eq!(state.cache.get(1).unwrap()[0], 0xAA);
        assert_eq!(state.cache.get(2).unwrap()[0], 0xBB);

        DbRegistry::destroy("reg_test_2");
    }

    #[test]
    fn test_apply_ltx_not_registered() {
        let result = DbRegistry::apply_ltx("nonexistent", &[]);
        assert!(result.is_err());
    }

    #[test]
    fn test_info() {
        DbRegistry::create("reg_test_3", 0);

        let info = DbRegistry::info("reg_test_3").unwrap();
        assert_eq!(info, (0, 0, 0));

        assert!(DbRegistry::info("nonexistent").is_none());

        DbRegistry::destroy("reg_test_3");
    }

    #[test]
    fn test_error_handling() {
        DbRegistry::set_error("test error".to_string());
        assert_eq!(DbRegistry::take_error(), Some("test error".to_string()));
        assert_eq!(DbRegistry::take_error(), None); // cleared
    }
}
