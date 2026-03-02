//! In-memory WAL index (shared-memory) for read replicas.
//!
//! Copied from `ritestream-vfs` to avoid pulling in tokio/async dependencies.
//! SQLite's WAL mode uses shared-memory regions (32KB each) and a locking
//! protocol to coordinate readers and writers. For a read-only replica VFS,
//! we provide in-memory regions (zero-initialized so SQLite sees an empty WAL)
//! and a lock manager that supports the standard locking protocol.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

/// Size of each WAL index shared-memory region in bytes.
pub const WAL_INDEX_REGION_SIZE: usize = 32768;

/// Number of WAL index lock slots (matching SQLite's WALINDEX_LOCK_OFFSET count).
pub const WAL_INDEX_LOCK_COUNT: usize = 8;

/// In-memory WAL index, shareable across handles via `Arc`.
#[derive(Clone)]
pub struct InMemoryWalIndex {
    inner: Arc<Mutex<WalIndexInner>>,
}

struct WalIndexInner {
    /// Shared-memory regions, keyed by region number.
    regions: HashMap<u32, [u8; WAL_INDEX_REGION_SIZE]>,
    /// Lock state for each of the 8 lock slots.
    locks: [LockState; WAL_INDEX_LOCK_COUNT],
}

/// The kind of lock on a single slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalLockKind {
    None,
    Shared,
    Exclusive,
}

/// The current state of a single lock slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LockState {
    Unlocked,
    Shared(u32),
    Exclusive,
}

impl InMemoryWalIndex {
    /// Create a new empty WAL index.
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(WalIndexInner {
                regions: HashMap::new(),
                locks: [LockState::Unlocked; WAL_INDEX_LOCK_COUNT],
            })),
        }
    }

    /// Map (get or create) a shared-memory region.
    ///
    /// Returns a copy of the region data. New regions are zero-initialized,
    /// which tells SQLite the WAL is empty.
    pub fn map(&self, region: u32) -> [u8; WAL_INDEX_REGION_SIZE] {
        let mut inner = self.inner.lock().unwrap();
        inner
            .regions
            .entry(region)
            .or_insert([0u8; WAL_INDEX_REGION_SIZE])
            .to_owned()
    }

    /// Write data back to a region.
    pub fn push(&self, region: u32, data: &[u8; WAL_INDEX_REGION_SIZE]) {
        let mut inner = self.inner.lock().unwrap();
        inner.regions.insert(region, *data);
    }

    /// Read latest data from a region into the provided buffer.
    pub fn pull(&self, region: u32, data: &mut [u8; WAL_INDEX_REGION_SIZE]) {
        let inner = self.inner.lock().unwrap();
        if let Some(region_data) = inner.regions.get(&region) {
            *data = *region_data;
        }
    }

    /// Acquire a lock on a range of lock slots.
    ///
    /// Returns `true` if the lock was acquired, `false` if it conflicts.
    pub fn lock(&self, range: std::ops::Range<u8>, kind: WalLockKind) -> bool {
        let mut inner = self.inner.lock().unwrap();

        // Check for conflicts first
        for i in range.start..range.end {
            let slot = i as usize;
            if slot >= WAL_INDEX_LOCK_COUNT {
                return false;
            }
            match (kind, inner.locks[slot]) {
                (WalLockKind::None, _) => {} // always ok
                (WalLockKind::Shared, LockState::Exclusive) => return false,
                (WalLockKind::Shared, _) => {}
                (WalLockKind::Exclusive, LockState::Unlocked) => {}
                (WalLockKind::Exclusive, _) => return false,
            }
        }

        // Apply locks
        for i in range.start..range.end {
            let slot = i as usize;
            if slot >= WAL_INDEX_LOCK_COUNT {
                break;
            }
            match kind {
                WalLockKind::None => match inner.locks[slot] {
                    LockState::Shared(n) if n > 1 => {
                        inner.locks[slot] = LockState::Shared(n - 1);
                    }
                    _ => {
                        inner.locks[slot] = LockState::Unlocked;
                    }
                },
                WalLockKind::Shared => match inner.locks[slot] {
                    LockState::Shared(n) => {
                        inner.locks[slot] = LockState::Shared(n + 1);
                    }
                    _ => {
                        inner.locks[slot] = LockState::Shared(1);
                    }
                },
                WalLockKind::Exclusive => {
                    inner.locks[slot] = LockState::Exclusive;
                }
            }
        }

        true
    }

    /// Delete the WAL index, clearing all regions and locks.
    pub fn delete(&self) {
        let mut inner = self.inner.lock().unwrap();
        inner.regions.clear();
        inner.locks = [LockState::Unlocked; WAL_INDEX_LOCK_COUNT];
    }
}

impl Default for InMemoryWalIndex {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_region_init_zero() {
        let idx = InMemoryWalIndex::new();
        let data = idx.map(0);
        assert!(data.iter().all(|&b| b == 0));
    }

    #[test]
    fn test_shared_locks() {
        let idx = InMemoryWalIndex::new();
        assert!(idx.lock(0..1, WalLockKind::Shared));
        assert!(idx.lock(0..1, WalLockKind::Shared));
        assert!(!idx.lock(0..1, WalLockKind::Exclusive));
        assert!(idx.lock(0..1, WalLockKind::None));
        assert!(idx.lock(0..1, WalLockKind::None));
        assert!(idx.lock(0..1, WalLockKind::Exclusive));
    }

    #[test]
    fn test_exclusive_lock() {
        let idx = InMemoryWalIndex::new();
        assert!(idx.lock(0..1, WalLockKind::Exclusive));
        assert!(!idx.lock(0..1, WalLockKind::Shared));
        assert!(idx.lock(0..1, WalLockKind::None));
        assert!(idx.lock(0..1, WalLockKind::Shared));
    }

    #[test]
    fn test_delete_clears_all() {
        let idx = InMemoryWalIndex::new();
        let mut data = [0u8; WAL_INDEX_REGION_SIZE];
        data[0] = 0xFF;
        idx.push(0, &data);
        idx.lock(0..1, WalLockKind::Shared);
        idx.delete();
        let fresh = idx.map(0);
        assert!(fresh.iter().all(|&b| b == 0));
        assert!(idx.lock(0..1, WalLockKind::Exclusive));
    }
}
