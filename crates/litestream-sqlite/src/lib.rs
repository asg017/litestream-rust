//! SQLite format constants, checksums, and utilities.
//!
//! This crate provides shared SQLite knowledge used by the WAL parser,
//! LTX format crate, and VFS extension. It is `no_std` compatible.

#![cfg_attr(not(feature = "std"), no_std)]

/// Size of the SQLite database file header in bytes.
pub const HEADER_SIZE: usize = 100;

/// Size of a WAL file header in bytes.
pub const WAL_HEADER_SIZE: usize = 32;

/// Size of a WAL frame header in bytes.
pub const WAL_FRAME_HEADER_SIZE: usize = 24;

/// WAL magic number for big-endian checksums.
pub const WAL_MAGIC_BE: u32 = 0x377f_0682;

/// WAL magic number for native (little-endian) checksums.
pub const WAL_MAGIC_LE: u32 = 0x377f_0683;

/// WAL format version supported by SQLite 3.7+.
pub const WAL_VERSION: u32 = 3007000;

/// Minimum valid SQLite page size.
pub const MIN_PAGE_SIZE: u32 = 512;

/// Maximum valid SQLite page size.
pub const MAX_PAGE_SIZE: u32 = 65536;

/// Read the page size from the first 100 bytes of a SQLite database header.
///
/// The page size is stored as a big-endian 2-byte value at offset 16.
/// A stored value of 1 means 65536. Returns 0 if the header is too short.
///
/// Ported from: litestream/litestream.go
pub fn read_page_size(db_header: &[u8]) -> u32 {
    if db_header.len() < HEADER_SIZE {
        return 0;
    }
    let raw = u16::from_be_bytes([db_header[16], db_header[17]]);
    if raw == 1 {
        65536
    } else {
        raw as u32
    }
}

/// Returns true if the given page number is the SQLite lock page.
///
/// The lock page is at the 1GB boundary (byte offset 0x40000000) divided by
/// the page size. This page is never written to the WAL or replicated.
///
/// Ported from: litestream/litestream.go
pub fn is_lock_page(page_no: u32, page_size: u32) -> bool {
    if page_size == 0 {
        return false;
    }
    page_no == 0x4000_0000 / page_size + 1
}

/// Compute the SQLite WAL checksum over a byte slice.
///
/// SQLite WAL uses a custom checksum that processes data in 8-byte chunks,
/// reading two 32-bit words per chunk. The byte order of the words depends
/// on the `native_endian` flag (derived from the WAL magic number).
///
/// Returns the updated (s0, s1) checksum pair.
///
/// Ported from: litestream/wal_reader.go (walChecksumBytes)
pub fn wal_checksum(data: &[u8], mut s0: u32, mut s1: u32, native_endian: bool) -> (u32, u32) {
    // Process 8 bytes at a time
    let chunks = data.len() / 8;
    for i in 0..chunks {
        let offset = i * 8;
        let (w0, w1) = if native_endian {
            (
                u32::from_le_bytes([
                    data[offset],
                    data[offset + 1],
                    data[offset + 2],
                    data[offset + 3],
                ]),
                u32::from_le_bytes([
                    data[offset + 4],
                    data[offset + 5],
                    data[offset + 6],
                    data[offset + 7],
                ]),
            )
        } else {
            (
                u32::from_be_bytes([
                    data[offset],
                    data[offset + 1],
                    data[offset + 2],
                    data[offset + 3],
                ]),
                u32::from_be_bytes([
                    data[offset + 4],
                    data[offset + 5],
                    data[offset + 6],
                    data[offset + 7],
                ]),
            )
        };
        s0 = s0.wrapping_add(w0).wrapping_add(s1);
        s1 = s1.wrapping_add(w1).wrapping_add(s0);
    }
    (s0, s1)
}

/// Determine if WAL checksums use native (little-endian) byte order
/// based on the WAL magic number.
pub fn is_native_endian(magic: u32) -> Option<bool> {
    match magic {
        WAL_MAGIC_LE => Some(true),
        WAL_MAGIC_BE => Some(false),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_read_page_size_4096() {
        let mut header = [0u8; 100];
        // Page size at offset 16-17, big-endian
        header[16] = 0x10; // 4096 = 0x1000
        header[17] = 0x00;
        assert_eq!(read_page_size(&header), 4096);
    }

    #[test]
    fn test_read_page_size_65536() {
        let mut header = [0u8; 100];
        // Value of 1 means 65536
        header[16] = 0x00;
        header[17] = 0x01;
        assert_eq!(read_page_size(&header), 65536);
    }

    #[test]
    fn test_read_page_size_512() {
        let mut header = [0u8; 100];
        header[16] = 0x02; // 512 = 0x0200
        header[17] = 0x00;
        assert_eq!(read_page_size(&header), 512);
    }

    #[test]
    fn test_read_page_size_short_header() {
        let header = [0u8; 50];
        assert_eq!(read_page_size(&header), 0);
    }

    #[test]
    fn test_is_lock_page() {
        // Lock page at 1GB boundary / page_size + 1
        // For 4096 byte pages: 0x40000000 / 4096 + 1 = 262145
        assert!(is_lock_page(262145, 4096));
        assert!(!is_lock_page(262144, 4096));
        assert!(!is_lock_page(262146, 4096));
        assert!(!is_lock_page(1, 4096));
    }

    #[test]
    fn test_is_lock_page_zero_page_size() {
        assert!(!is_lock_page(1, 0));
    }

    #[test]
    fn test_wal_checksum_empty() {
        // Empty data should return initial values unchanged
        let (s0, s1) = wal_checksum(&[], 0, 0, true);
        assert_eq!(s0, 0);
        assert_eq!(s1, 0);
    }

    #[test]
    fn test_wal_checksum_deterministic() {
        let data = [0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08];
        let (s0a, s1a) = wal_checksum(&data, 0, 0, true);
        let (s0b, s1b) = wal_checksum(&data, 0, 0, true);
        assert_eq!(s0a, s0b);
        assert_eq!(s1a, s1b);
    }

    #[test]
    fn test_wal_checksum_endian_differs() {
        let data = [0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08];
        let (s0_le, s1_le) = wal_checksum(&data, 0, 0, true);
        let (s0_be, s1_be) = wal_checksum(&data, 0, 0, false);
        // Different endianness should produce different checksums
        // (unless the data happens to be symmetric, which this isn't)
        assert_ne!((s0_le, s1_le), (s0_be, s1_be));
    }

    #[test]
    fn test_wal_checksum_accumulates() {
        let data = [0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08];
        let (s0_zero, s1_zero) = wal_checksum(&data, 0, 0, true);
        let (s0_nonzero, s1_nonzero) = wal_checksum(&data, 100, 200, true);
        // Non-zero initial values should produce different results
        assert_ne!((s0_zero, s1_zero), (s0_nonzero, s1_nonzero));
    }

    #[test]
    fn test_is_native_endian() {
        assert_eq!(is_native_endian(WAL_MAGIC_LE), Some(true));
        assert_eq!(is_native_endian(WAL_MAGIC_BE), Some(false));
        assert_eq!(is_native_endian(0x12345678), None);
    }
}
