//! In-memory page cache with LRU eviction.
//!
//! Pages are stored in a `HashMap` with simple LRU tracking via a `VecDeque`.
//! When the cache exceeds `max_pages`, the least recently accessed pages are
//! evicted.

use std::collections::{HashMap, VecDeque};
use std::sync::RwLock;

/// In-memory page cache with size-based LRU eviction.
pub struct PageCache {
    inner: RwLock<CacheInner>,
    /// Maximum number of pages to cache. 0 = unlimited.
    max_pages: usize,
}

struct CacheInner {
    pages: HashMap<u32, Vec<u8>>,
    /// LRU order: front = oldest, back = newest.
    lru: VecDeque<u32>,
}

impl PageCache {
    /// Create a new page cache. `max_pages` of 0 means unlimited.
    pub fn new(max_pages: usize) -> Self {
        Self {
            inner: RwLock::new(CacheInner {
                pages: HashMap::new(),
                lru: VecDeque::new(),
            }),
            max_pages,
        }
    }

    /// Get a page from the cache, updating LRU order.
    pub fn get(&self, page_no: u32) -> Option<Vec<u8>> {
        let mut inner = self.inner.write().unwrap();
        if let Some(data) = inner.pages.get(&page_no) {
            let data = data.clone();
            // Move to back (most recently used)
            inner.lru.retain(|&p| p != page_no);
            inner.lru.push_back(page_no);
            Some(data)
        } else {
            None
        }
    }

    /// Read a byte slice from a page without cloning the entire page.
    pub fn read_slice(&self, page_no: u32, offset: usize, buf: &mut [u8]) -> bool {
        let inner = self.inner.read().unwrap();
        if let Some(data) = inner.pages.get(&page_no) {
            let end = offset + buf.len();
            if end <= data.len() {
                buf.copy_from_slice(&data[offset..end]);
                return true;
            }
        }
        false
    }

    /// Insert or update a page in the cache.
    pub fn put(&self, page_no: u32, data: Vec<u8>) {
        let mut inner = self.inner.write().unwrap();
        if inner.pages.contains_key(&page_no) {
            inner.lru.retain(|&p| p != page_no);
        }
        inner.pages.insert(page_no, data);
        inner.lru.push_back(page_no);

        // Evict if over limit
        if self.max_pages > 0 {
            while inner.pages.len() > self.max_pages {
                if let Some(evicted) = inner.lru.pop_front() {
                    inner.pages.remove(&evicted);
                } else {
                    break;
                }
            }
        }
    }

    /// Number of pages currently cached.
    pub fn len(&self) -> usize {
        self.inner.read().unwrap().pages.len()
    }

    /// Whether the cache is empty.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Check if a page exists in the cache.
    pub fn contains(&self, page_no: u32) -> bool {
        self.inner.read().unwrap().pages.contains_key(&page_no)
    }

    /// Remove all pages from the cache.
    pub fn clear(&self) {
        let mut inner = self.inner.write().unwrap();
        inner.pages.clear();
        inner.lru.clear();
    }

    /// Remove pages with page_no > commit (truncate database).
    pub fn truncate(&self, commit: u32) {
        let mut inner = self.inner.write().unwrap();
        inner.pages.retain(|&pgno, _| pgno <= commit);
        inner.lru.retain(|&pgno| pgno <= commit);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_put_and_get() {
        let cache = PageCache::new(0);
        cache.put(1, vec![0xAA; 4096]);
        cache.put(2, vec![0xBB; 4096]);

        assert_eq!(cache.get(1).unwrap()[0], 0xAA);
        assert_eq!(cache.get(2).unwrap()[0], 0xBB);
        assert!(cache.get(3).is_none());
    }

    #[test]
    fn test_lru_eviction() {
        let cache = PageCache::new(2);
        cache.put(1, vec![0xAA; 512]);
        cache.put(2, vec![0xBB; 512]);
        cache.put(3, vec![0xCC; 512]); // evicts page 1

        assert!(cache.get(1).is_none());
        assert!(cache.get(2).is_some());
        assert!(cache.get(3).is_some());
    }

    #[test]
    fn test_lru_access_updates_order() {
        let cache = PageCache::new(2);
        cache.put(1, vec![0xAA; 512]);
        cache.put(2, vec![0xBB; 512]);
        cache.get(1); // touch page 1, making page 2 the LRU
        cache.put(3, vec![0xCC; 512]); // evicts page 2

        assert!(cache.get(1).is_some());
        assert!(cache.get(2).is_none());
        assert!(cache.get(3).is_some());
    }

    #[test]
    fn test_unlimited_cache() {
        let cache = PageCache::new(0);
        for i in 1..=1000 {
            cache.put(i, vec![0; 512]);
        }
        assert_eq!(cache.len(), 1000);
    }

    #[test]
    fn test_overwrite_page() {
        let cache = PageCache::new(0);
        cache.put(1, vec![0xAA; 512]);
        cache.put(1, vec![0xBB; 512]);
        assert_eq!(cache.get(1).unwrap()[0], 0xBB);
        assert_eq!(cache.len(), 1);
    }

    #[test]
    fn test_truncate() {
        let cache = PageCache::new(0);
        cache.put(1, vec![0; 512]);
        cache.put(2, vec![0; 512]);
        cache.put(3, vec![0; 512]);
        cache.truncate(2);
        assert_eq!(cache.len(), 2);
        assert!(cache.contains(1));
        assert!(cache.contains(2));
        assert!(!cache.contains(3));
    }

    #[test]
    fn test_read_slice() {
        let cache = PageCache::new(0);
        let mut data = vec![0u8; 512];
        data[100] = 0xAA;
        data[101] = 0xBB;
        cache.put(1, data);

        let mut buf = [0u8; 2];
        assert!(cache.read_slice(1, 100, &mut buf));
        assert_eq!(buf, [0xAA, 0xBB]);

        assert!(!cache.read_slice(2, 0, &mut buf));
    }

    #[test]
    fn test_clear() {
        let cache = PageCache::new(0);
        cache.put(1, vec![0; 512]);
        cache.put(2, vec![0; 512]);
        cache.clear();
        assert!(cache.is_empty());
    }
}
