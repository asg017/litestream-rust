//! Write overlay for the replica VFS.
//!
//! Provides a simple dirty-page overlay on top of the read-only page cache.
//! Dirty pages are stored in memory and can be flushed to the replica as
//! an LTX file.
//!
//! This is a minimal V1 implementation: single-writer, no conflict resolution.

use std::collections::BTreeMap;

/// In-memory overlay tracking dirty pages that haven't been flushed.
pub struct WriteOverlay {
    /// Dirty pages: page_no -> page data.
    dirty: BTreeMap<u32, Vec<u8>>,
    /// Optional truncated database size (in pages).
    truncated_size: Option<u32>,
}

impl WriteOverlay {
    /// Create a new empty write overlay.
    pub fn new() -> Self {
        Self {
            dirty: BTreeMap::new(),
            truncated_size: None,
        }
    }

    /// Write a page to the overlay.
    pub fn write_page(&mut self, page_no: u32, data: Vec<u8>) {
        self.dirty.insert(page_no, data);
    }

    /// Read a page from the overlay.
    ///
    /// Returns `Some` if the page has been written but not yet flushed,
    /// `None` otherwise (caller should fall through to the page cache).
    pub fn read_page(&self, page_no: u32) -> Option<&[u8]> {
        self.dirty.get(&page_no).map(|v| v.as_slice())
    }

    /// Check if there are any dirty pages.
    pub fn is_dirty(&self) -> bool {
        !self.dirty.is_empty() || self.truncated_size.is_some()
    }

    /// Set the truncated database size. Takes effect on next flush.
    pub fn set_truncated_size(&mut self, size: u32) {
        self.truncated_size = Some(size);
    }

    /// Get the truncated size, if set.
    pub fn truncated_size(&self) -> Option<u32> {
        self.truncated_size
    }

    /// Take all dirty pages and the truncated size, leaving the overlay clean.
    ///
    /// Returns `(dirty_pages, truncated_size)` where dirty_pages is a sorted
    /// map of page_no -> page data.
    pub fn take_dirty(&mut self) -> (BTreeMap<u32, Vec<u8>>, Option<u32>) {
        let pages = std::mem::take(&mut self.dirty);
        let truncated = self.truncated_size.take();
        (pages, truncated)
    }

    /// Clear all dirty state without returning it.
    pub fn clear(&mut self) {
        self.dirty.clear();
        self.truncated_size = None;
    }

    /// Number of dirty pages.
    pub fn dirty_count(&self) -> usize {
        self.dirty.len()
    }
}

impl Default for WriteOverlay {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_write_and_read() {
        let mut overlay = WriteOverlay::new();
        assert!(!overlay.is_dirty());

        overlay.write_page(1, vec![0xAA; 512]);
        overlay.write_page(2, vec![0xBB; 512]);

        assert!(overlay.is_dirty());
        assert_eq!(overlay.dirty_count(), 2);
        assert_eq!(overlay.read_page(1).unwrap()[0], 0xAA);
        assert_eq!(overlay.read_page(2).unwrap()[0], 0xBB);
        assert!(overlay.read_page(3).is_none());
    }

    #[test]
    fn test_overlay_overwrite() {
        let mut overlay = WriteOverlay::new();
        overlay.write_page(1, vec![0xAA; 512]);
        overlay.write_page(1, vec![0xBB; 512]);

        assert_eq!(overlay.dirty_count(), 1);
        assert_eq!(overlay.read_page(1).unwrap()[0], 0xBB);
    }

    #[test]
    fn test_take_dirty() {
        let mut overlay = WriteOverlay::new();
        overlay.write_page(1, vec![0xAA; 512]);
        overlay.write_page(3, vec![0xCC; 512]);
        overlay.set_truncated_size(5);

        let (pages, truncated) = overlay.take_dirty();
        assert_eq!(pages.len(), 2);
        assert!(pages.contains_key(&1));
        assert!(pages.contains_key(&3));
        assert_eq!(truncated, Some(5));

        // Overlay should be clean now
        assert!(!overlay.is_dirty());
        assert_eq!(overlay.dirty_count(), 0);
        assert!(overlay.read_page(1).is_none());
    }

    #[test]
    fn test_clear() {
        let mut overlay = WriteOverlay::new();
        overlay.write_page(1, vec![0xAA; 512]);
        overlay.set_truncated_size(3);

        overlay.clear();
        assert!(!overlay.is_dirty());
        assert_eq!(overlay.dirty_count(), 0);
        assert!(overlay.truncated_size().is_none());
    }
}
