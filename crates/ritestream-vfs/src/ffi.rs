//! SQLite VFS implementation using `sqlite_vfs` traits.
//!
//! Bridges the async `ReplicaVfs` into SQLite's synchronous VFS interface.

use std::borrow::Cow;
use std::sync::Arc;
use std::time::Duration;

use crate::handle::LitestreamHandle;
use crate::wal_index::InMemoryWalIndex;
use crate::ReplicaVfs;

/// SQLite VFS backed by a litestream replica.
pub struct LitestreamVfs {
    vfs: Arc<ReplicaVfs>,
    wal_index: InMemoryWalIndex,
    runtime: tokio::runtime::Handle,
}

impl LitestreamVfs {
    /// Create a new VFS wrapping a hydrated `ReplicaVfs`.
    ///
    /// The `runtime` handle is used for blocking on async operations during
    /// `open()`. Callers should pass a handle to a Tokio runtime that is
    /// **not** the current thread (i.e., SQLite calls the VFS from non-Tokio
    /// threads, so `block_on` is safe).
    pub fn new(vfs: Arc<ReplicaVfs>, runtime: tokio::runtime::Handle) -> Self {
        Self {
            vfs,
            wal_index: InMemoryWalIndex::new(),
            runtime,
        }
    }

    /// Get a reference to the underlying `ReplicaVfs`.
    pub fn replica_vfs(&self) -> &Arc<ReplicaVfs> {
        &self.vfs
    }

    /// Get a reference to the Tokio runtime handle.
    pub fn runtime(&self) -> &tokio::runtime::Handle {
        &self.runtime
    }
}

impl sqlite_vfs::Vfs for LitestreamVfs {
    type Handle = LitestreamHandle;

    fn open(
        &self,
        _db: &str,
        opts: sqlite_vfs::OpenOptions,
    ) -> Result<Self::Handle, std::io::Error> {
        match opts.kind {
            sqlite_vfs::OpenKind::MainDb => Ok(LitestreamHandle::database(
                self.vfs.clone(),
                self.wal_index.clone(),
            )),
            sqlite_vfs::OpenKind::Wal => Ok(LitestreamHandle::wal(
                self.vfs.clone(),
                self.wal_index.clone(),
            )),
            _ => Ok(LitestreamHandle::journal(
                self.vfs.clone(),
                self.wal_index.clone(),
            )),
        }
    }

    fn delete(&self, _db: &str) -> Result<(), std::io::Error> {
        // No-op for replica VFS — we don't manage local files
        Ok(())
    }

    fn exists(&self, _db: &str) -> Result<bool, std::io::Error> {
        // The database "exists" if we have been hydrated
        Ok(self.vfs.page_size() > 0)
    }

    fn temporary_name(&self) -> String {
        format!("litestream-tmp-{}", rand_u64())
    }

    fn random(&self, buffer: &mut [i8]) {
        // Simple PRNG seeded from system time for randomness SQLite needs
        let mut state = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as u64;
        for byte in buffer.iter_mut() {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            *byte = (state >> 33) as i8;
        }
    }

    fn sleep(&self, duration: Duration) -> Duration {
        std::thread::sleep(duration);
        duration
    }

    fn access(&self, _db: &str, _write: bool) -> Result<bool, std::io::Error> {
        Ok(true)
    }

    fn full_pathname<'a>(&self, db: &'a str) -> Result<Cow<'a, str>, std::io::Error> {
        Ok(db.into())
    }
}

/// Simple random u64 using system time (not cryptographic).
fn rand_u64() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64
}
