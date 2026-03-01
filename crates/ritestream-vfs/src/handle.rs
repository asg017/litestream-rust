//! Database handle implementing `sqlite_vfs::DatabaseHandle`.
//!
//! Each open database gets a handle that bridges SQLite's synchronous VFS
//! calls to our async `ReplicaVfs`.

use std::sync::Arc;

use crate::wal_index::InMemoryWalIndex;
use crate::ReplicaVfs;

/// Handle kind — SQLite opens separate handles for the DB, WAL, and journal.
enum HandleKind {
    /// Main database file, backed by our ReplicaVfs.
    Database,
    /// WAL file — no-op for read replicas (WAL data lives in the WAL index).
    Wal,
    /// Journal file — no-op for read replicas.
    Journal,
}

/// A database handle for the litestream VFS.
pub struct LitestreamHandle {
    kind: HandleKind,
    vfs: Arc<ReplicaVfs>,
    wal_index: InMemoryWalIndex,
    lock: sqlite_vfs::LockKind,
}

impl LitestreamHandle {
    pub(crate) fn database(vfs: Arc<ReplicaVfs>, wal_index: InMemoryWalIndex) -> Self {
        Self {
            kind: HandleKind::Database,
            vfs,
            wal_index,
            lock: sqlite_vfs::LockKind::None,
        }
    }

    pub(crate) fn wal(vfs: Arc<ReplicaVfs>, wal_index: InMemoryWalIndex) -> Self {
        Self {
            kind: HandleKind::Wal,
            vfs,
            wal_index,
            lock: sqlite_vfs::LockKind::None,
        }
    }

    pub(crate) fn journal(vfs: Arc<ReplicaVfs>, wal_index: InMemoryWalIndex) -> Self {
        Self {
            kind: HandleKind::Journal,
            vfs,
            wal_index,
            lock: sqlite_vfs::LockKind::None,
        }
    }
}

/// WAL index bridge wrapping our InMemoryWalIndex for the sqlite_vfs trait.
pub struct LitestreamWalIndex {
    inner: InMemoryWalIndex,
}

impl sqlite_vfs::wip::WalIndex for LitestreamWalIndex {
    fn enabled() -> bool {
        true
    }

    fn map(&mut self, region: u32) -> Result<[u8; 32768], std::io::Error> {
        Ok(self.inner.map(region))
    }

    fn lock(
        &mut self,
        locks: std::ops::Range<u8>,
        lock: sqlite_vfs::wip::WalIndexLock,
    ) -> Result<bool, std::io::Error> {
        let kind = match lock {
            sqlite_vfs::wip::WalIndexLock::None => crate::wal_index::WalLockKind::None,
            sqlite_vfs::wip::WalIndexLock::Shared => crate::wal_index::WalLockKind::Shared,
            sqlite_vfs::wip::WalIndexLock::Exclusive => crate::wal_index::WalLockKind::Exclusive,
        };
        Ok(self.inner.lock(locks, kind))
    }

    fn delete(self) -> Result<(), std::io::Error> {
        self.inner.delete();
        Ok(())
    }

    fn pull(&mut self, region: u32, data: &mut [u8; 32768]) -> Result<(), std::io::Error> {
        self.inner.pull(region, data);
        Ok(())
    }

    fn push(&mut self, region: u32, data: &[u8; 32768]) -> Result<(), std::io::Error> {
        self.inner.push(region, data);
        Ok(())
    }
}

impl sqlite_vfs::DatabaseHandle for LitestreamHandle {
    type WalIndex = LitestreamWalIndex;

    fn size(&self) -> Result<u64, std::io::Error> {
        match self.kind {
            HandleKind::Database => Ok(self.vfs.db_size_bytes()),
            HandleKind::Wal | HandleKind::Journal => Ok(0),
        }
    }

    fn read_exact_at(&mut self, buf: &mut [u8], offset: u64) -> Result<(), std::io::Error> {
        match self.kind {
            HandleKind::Database => self.vfs.read_at(buf, offset),
            HandleKind::Wal | HandleKind::Journal => {
                // WAL/Journal reads return zeros for read replicas
                buf.fill(0);
                Ok(())
            }
        }
    }

    fn write_all_at(&mut self, _buf: &[u8], _offset: u64) -> Result<(), std::io::Error> {
        match self.kind {
            HandleKind::Database => {
                // Read-only by default; write feature would handle this
                Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "read-only replica",
                ))
            }
            HandleKind::Wal | HandleKind::Journal => {
                // No-op for WAL/Journal on read replicas
                Ok(())
            }
        }
    }

    fn sync(&mut self, _data_only: bool) -> Result<(), std::io::Error> {
        Ok(())
    }

    fn set_len(&mut self, _size: u64) -> Result<(), std::io::Error> {
        Ok(())
    }

    fn lock(&mut self, lock: sqlite_vfs::LockKind) -> Result<bool, std::io::Error> {
        // Read-only replicas allow up to Shared lock
        match lock {
            sqlite_vfs::LockKind::None | sqlite_vfs::LockKind::Shared => {
                self.lock = lock;
                Ok(true)
            }
            _ => {
                // Higher locks not allowed on read-only replicas
                Ok(false)
            }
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
        Ok(LitestreamWalIndex {
            inner: self.wal_index.clone(),
        })
    }
}
