//! SQLite VFS implementation for WASM.
//!
//! `WasmVfs` implements `sqlite_vfs::Vfs` and looks up the page cache by
//! database filename in the global `DbRegistry`. `WasmHandle` implements
//! `sqlite_vfs::DatabaseHandle` and reads pages from the cache.

use std::borrow::Cow;
use std::sync::Arc;
use std::time::Duration;

use crate::registry::{DbRegistry, DbState};
use crate::wal_index::{InMemoryWalIndex, WalLockKind, WAL_INDEX_REGION_SIZE};

use std::sync::atomic::Ordering;

/// SQLite VFS backed by the global `DbRegistry`.
pub struct WasmVfs;

impl sqlite_vfs::Vfs for WasmVfs {
    type Handle = WasmHandle;

    fn open(
        &self,
        db: &str,
        opts: sqlite_vfs::OpenOptions,
    ) -> Result<Self::Handle, std::io::Error> {
        let name = parse_db_name(db);

        let state = DbRegistry::get(&name).ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::NotFound,
                format!(
                    "database '{}' not registered; call ritestream_create() first",
                    name
                ),
            )
        })?;

        let wal_index = InMemoryWalIndex::new();

        match opts.kind {
            sqlite_vfs::OpenKind::MainDb => Ok(WasmHandle::database(state, wal_index)),
            sqlite_vfs::OpenKind::Wal => Ok(WasmHandle::wal(state, wal_index)),
            _ => Ok(WasmHandle::journal(state, wal_index)),
        }
    }

    fn delete(&self, _db: &str) -> Result<(), std::io::Error> {
        Ok(())
    }

    fn exists(&self, db: &str) -> Result<bool, std::io::Error> {
        let name = parse_db_name(db);
        Ok(DbRegistry::contains(&name))
    }

    fn temporary_name(&self) -> String {
        // Simple counter-based naming since we don't have good randomness in WASM.
        use std::sync::atomic::AtomicU64;
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        format!("ritestream-tmp-{}", n)
    }

    fn random(&self, buffer: &mut [i8]) {
        // Simple xorshift PRNG — not cryptographic, but sufficient for SQLite's needs.
        use std::sync::atomic::AtomicU64;
        static STATE: AtomicU64 = AtomicU64::new(0x5851_F42D_4C95_7F2D);
        let mut state = STATE.load(Ordering::Relaxed);
        for byte in buffer.iter_mut() {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            *byte = (state >> 33) as i8;
        }
        STATE.store(state, Ordering::Relaxed);
    }

    fn sleep(&self, _duration: Duration) -> Duration {
        // No-op in WASM — cannot block the main thread.
        Duration::ZERO
    }

    fn access(&self, _db: &str, _write: bool) -> Result<bool, std::io::Error> {
        Ok(true)
    }

    fn full_pathname<'a>(&self, db: &'a str) -> Result<Cow<'a, str>, std::io::Error> {
        Ok(db.into())
    }
}

/// Extract the database name from a URI or path.
///
/// SQLite's URI processing strips `file:` prefix and `?` query parameters
/// before passing the filename to the VFS. Handle edge cases where
/// remnants of URI syntax might remain.
fn parse_db_name(db: &str) -> String {
    let name = db.strip_prefix("file:").unwrap_or(db);
    // Strip any query parameters
    let name = name.split('?').next().unwrap_or(name);
    // Strip any leading slashes for simple names
    let name = name.strip_prefix('/').unwrap_or(name);
    name.to_string()
}

// --- Handle ---

/// Handle kind — SQLite opens separate handles for the DB, WAL, and journal.
enum HandleKind {
    Database,
    Wal,
    Journal,
}

/// A database handle for the WASM VFS.
pub struct WasmHandle {
    kind: HandleKind,
    state: Arc<DbState>,
    wal_index: InMemoryWalIndex,
    lock: sqlite_vfs::LockKind,
}

impl WasmHandle {
    pub(crate) fn database(state: Arc<DbState>, wal_index: InMemoryWalIndex) -> Self {
        Self {
            kind: HandleKind::Database,
            state,
            wal_index,
            lock: sqlite_vfs::LockKind::None,
        }
    }

    pub(crate) fn wal(state: Arc<DbState>, wal_index: InMemoryWalIndex) -> Self {
        Self {
            kind: HandleKind::Wal,
            state,
            wal_index,
            lock: sqlite_vfs::LockKind::None,
        }
    }

    pub(crate) fn journal(state: Arc<DbState>, wal_index: InMemoryWalIndex) -> Self {
        Self {
            kind: HandleKind::Journal,
            state,
            wal_index,
            lock: sqlite_vfs::LockKind::None,
        }
    }
}

/// WAL index bridge for the sqlite_vfs trait.
pub struct WasmWalIndex {
    inner: InMemoryWalIndex,
}

impl sqlite_vfs::wip::WalIndex for WasmWalIndex {
    fn enabled() -> bool {
        true
    }

    fn map(&mut self, region: u32) -> Result<[u8; WAL_INDEX_REGION_SIZE], std::io::Error> {
        Ok(self.inner.map(region))
    }

    fn lock(
        &mut self,
        locks: std::ops::Range<u8>,
        lock: sqlite_vfs::wip::WalIndexLock,
    ) -> Result<bool, std::io::Error> {
        let kind = match lock {
            sqlite_vfs::wip::WalIndexLock::None => WalLockKind::None,
            sqlite_vfs::wip::WalIndexLock::Shared => WalLockKind::Shared,
            sqlite_vfs::wip::WalIndexLock::Exclusive => WalLockKind::Exclusive,
        };
        Ok(self.inner.lock(locks, kind))
    }

    fn delete(self) -> Result<(), std::io::Error> {
        self.inner.delete();
        Ok(())
    }

    fn pull(
        &mut self,
        region: u32,
        data: &mut [u8; WAL_INDEX_REGION_SIZE],
    ) -> Result<(), std::io::Error> {
        self.inner.pull(region, data);
        Ok(())
    }

    fn push(
        &mut self,
        region: u32,
        data: &[u8; WAL_INDEX_REGION_SIZE],
    ) -> Result<(), std::io::Error> {
        self.inner.push(region, data);
        Ok(())
    }
}

impl sqlite_vfs::DatabaseHandle for WasmHandle {
    type WalIndex = WasmWalIndex;

    fn size(&self) -> Result<u64, std::io::Error> {
        match self.kind {
            HandleKind::Database => {
                let page_size = self.state.page_size.load(Ordering::Relaxed) as u64;
                let db_size = self.state.db_size.load(Ordering::Relaxed) as u64;
                Ok(db_size * page_size)
            }
            HandleKind::Wal | HandleKind::Journal => Ok(0),
        }
    }

    fn read_exact_at(&mut self, buf: &mut [u8], offset: u64) -> Result<(), std::io::Error> {
        match self.kind {
            HandleKind::Database => read_at(&self.state, buf, offset),
            HandleKind::Wal | HandleKind::Journal => {
                buf.fill(0);
                Ok(())
            }
        }
    }

    fn write_all_at(&mut self, _buf: &[u8], _offset: u64) -> Result<(), std::io::Error> {
        match self.kind {
            HandleKind::Database => Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "read-only replica",
            )),
            HandleKind::Wal | HandleKind::Journal => Ok(()),
        }
    }

    fn sync(&mut self, _data_only: bool) -> Result<(), std::io::Error> {
        Ok(())
    }

    fn set_len(&mut self, _size: u64) -> Result<(), std::io::Error> {
        Ok(())
    }

    fn lock(&mut self, lock: sqlite_vfs::LockKind) -> Result<bool, std::io::Error> {
        match lock {
            sqlite_vfs::LockKind::None | sqlite_vfs::LockKind::Shared => {
                self.lock = lock;
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    fn reserved(&mut self) -> Result<bool, std::io::Error> {
        Ok(matches!(
            self.lock,
            sqlite_vfs::LockKind::Reserved
                | sqlite_vfs::LockKind::Pending
                | sqlite_vfs::LockKind::Exclusive
        ))
    }

    fn current_lock(&self) -> Result<sqlite_vfs::LockKind, std::io::Error> {
        Ok(self.lock)
    }

    fn wal_index(&self, _readonly: bool) -> Result<Self::WalIndex, std::io::Error> {
        Ok(WasmWalIndex {
            inner: self.wal_index.clone(),
        })
    }
}

/// Read a byte range from the virtual database file.
///
/// Translates byte offsets into page reads via the page cache.
fn read_at(state: &DbState, buf: &mut [u8], offset: u64) -> std::io::Result<()> {
    let page_size = state.page_size.load(Ordering::Relaxed) as u64;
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
        if !state.cache.read_slice(page_no, page_offset, dst) {
            // Page not in cache — zero-fill (SQLite treats as empty)
            dst.fill(0);
        }

        bytes_read += to_copy;
        current_offset += to_copy as u64;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU32, AtomicU64};

    fn make_state(page_size: u32, pages: &[(u32, u8)]) -> Arc<DbState> {
        let state = Arc::new(DbState {
            cache: crate::page_cache::PageCache::new(0),
            page_size: AtomicU32::new(page_size),
            db_size: AtomicU32::new(pages.iter().map(|&(p, _)| p).max().unwrap_or(0)),
            max_txid: AtomicU64::new(0),
        });
        for &(pgno, fill) in pages {
            state.cache.put(pgno, vec![fill; page_size as usize]);
        }
        state
    }

    #[test]
    fn test_read_at_single_page() {
        let state = make_state(512, &[(1, 0xAA)]);
        let mut buf = [0u8; 3];
        read_at(&state, &mut buf, 0).unwrap();
        assert_eq!(buf, [0xAA, 0xAA, 0xAA]);
    }

    #[test]
    fn test_read_at_cross_page() {
        let state = make_state(512, &[(1, 0xAA), (2, 0xBB)]);
        let mut buf = [0u8; 2];
        read_at(&state, &mut buf, 511).unwrap();
        assert_eq!(buf[0], 0xAA);
        assert_eq!(buf[1], 0xBB);
    }

    #[test]
    fn test_read_at_missing_page() {
        let state = make_state(512, &[(1, 0xAA)]);
        let mut buf = [0u8; 4];
        read_at(&state, &mut buf, 512).unwrap(); // page 2 missing
        assert_eq!(buf, [0, 0, 0, 0]);
    }

    #[test]
    fn test_read_at_not_hydrated() {
        let state = Arc::new(DbState {
            cache: crate::page_cache::PageCache::new(0),
            page_size: AtomicU32::new(0),
            db_size: AtomicU32::new(0),
            max_txid: AtomicU64::new(0),
        });
        let mut buf = [0u8; 4];
        let err = read_at(&state, &mut buf, 0).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::NotFound);
    }

    #[test]
    fn test_parse_db_name() {
        assert_eq!(parse_db_name("mydb"), "mydb");
        assert_eq!(parse_db_name("file:mydb"), "mydb");
        assert_eq!(parse_db_name("file:mydb?vfs=litestream"), "mydb");
        assert_eq!(parse_db_name("/mydb"), "mydb");
        assert_eq!(parse_db_name("mydb.db"), "mydb.db");
    }
}
