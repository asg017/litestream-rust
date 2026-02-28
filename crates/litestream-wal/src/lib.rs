//! SQLite WAL (Write-Ahead Log) file parser.
//!
//! Reads and validates WAL files, extracting frames with checksum verification.
//!
//! Ported from: litestream/wal_reader.go

use std::collections::HashMap;
use std::io::{self, Read, Seek, SeekFrom};

use litestream_sqlite::{
    is_native_endian, wal_checksum, WAL_FRAME_HEADER_SIZE, WAL_HEADER_SIZE, WAL_VERSION,
};

/// Errors that can occur when reading a WAL file.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("WAL header too short: expected {WAL_HEADER_SIZE} bytes, got {0}")]
    HeaderTooShort(usize),

    #[error("invalid WAL magic: 0x{0:08x}")]
    InvalidMagic(u32),

    #[error("unsupported WAL version: {0} (expected {WAL_VERSION})")]
    UnsupportedVersion(u32),

    #[error("invalid page size: {0}")]
    InvalidPageSize(u32),

    #[error("WAL header checksum mismatch")]
    HeaderChecksumMismatch,

    #[error("WAL frame checksum mismatch at frame offset {0}")]
    FrameChecksumMismatch(u64),

    #[error("WAL frame salt mismatch at frame offset {0}")]
    FrameSaltMismatch(u64),

    #[error("I/O error: {0}")]
    Io(#[from] io::Error),
}

pub type Result<T> = std::result::Result<T, Error>;

/// Parsed WAL file header (32 bytes).
#[derive(Debug, Clone, Copy)]
pub struct WalHeader {
    pub magic: u32,
    pub version: u32,
    pub page_size: u32,
    pub checkpoint_seq: u32,
    pub salt1: u32,
    pub salt2: u32,
    pub checksum: (u32, u32),
}

/// A single WAL frame: header metadata + page data.
#[derive(Debug, Clone)]
pub struct WalFrame {
    pub page_no: u32,
    /// Non-zero value indicates this is the last frame in a transaction.
    /// The value is the database size in pages after the transaction.
    pub commit: u32,
    pub salt1: u32,
    pub salt2: u32,
    pub checksum: (u32, u32),
    pub data: Vec<u8>,
}

/// Streaming reader for SQLite WAL files.
///
/// Reads the WAL header on construction, then yields frames one at a time
/// via `read_frame()`. Validates checksums and salts during reading.
pub struct WalReader<R: Read + Seek> {
    reader: R,
    header: WalHeader,
    native_endian: bool,
    /// Running checksum state for frame chain validation.
    checksum: (u32, u32),
}

impl<R: Read + Seek> WalReader<R> {
    /// Create a new WAL reader, parsing and validating the header.
    pub fn new(mut reader: R) -> Result<Self> {
        reader.seek(SeekFrom::Start(0))?;

        let mut buf = [0u8; WAL_HEADER_SIZE];
        let n = reader.read(&mut buf)?;
        if n < WAL_HEADER_SIZE {
            return Err(Error::HeaderTooShort(n));
        }

        let magic = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);
        let native_endian = is_native_endian(magic).ok_or(Error::InvalidMagic(magic))?;

        let version = u32::from_be_bytes([buf[4], buf[5], buf[6], buf[7]]);
        if version != WAL_VERSION {
            return Err(Error::UnsupportedVersion(version));
        }

        let page_size = u32::from_be_bytes([buf[8], buf[9], buf[10], buf[11]]);
        if !page_size.is_power_of_two()
            || !(litestream_sqlite::MIN_PAGE_SIZE..=litestream_sqlite::MAX_PAGE_SIZE)
                .contains(&page_size)
        {
            return Err(Error::InvalidPageSize(page_size));
        }

        let checkpoint_seq = u32::from_be_bytes([buf[12], buf[13], buf[14], buf[15]]);
        let salt1 = u32::from_be_bytes([buf[16], buf[17], buf[18], buf[19]]);
        let salt2 = u32::from_be_bytes([buf[20], buf[21], buf[22], buf[23]]);
        let ck0 = u32::from_be_bytes([buf[24], buf[25], buf[26], buf[27]]);
        let ck1 = u32::from_be_bytes([buf[28], buf[29], buf[30], buf[31]]);

        // Verify header checksum (covers first 24 bytes)
        let (expected_ck0, expected_ck1) = wal_checksum(&buf[..24], 0, 0, native_endian);
        if ck0 != expected_ck0 || ck1 != expected_ck1 {
            return Err(Error::HeaderChecksumMismatch);
        }

        let header = WalHeader {
            magic,
            version,
            page_size,
            checkpoint_seq,
            salt1,
            salt2,
            checksum: (ck0, ck1),
        };

        Ok(Self {
            reader,
            header,
            native_endian,
            checksum: (ck0, ck1),
        })
    }

    /// Returns the parsed WAL header.
    pub fn header(&self) -> &WalHeader {
        &self.header
    }

    /// Read the next frame from the WAL.
    ///
    /// Returns `Ok(None)` at end of file or when a frame fails salt/checksum
    /// validation (indicating the end of valid frames).
    pub fn read_frame(&mut self) -> Result<Option<WalFrame>> {
        let frame_offset = self.reader.stream_position()?;

        // Read frame header (24 bytes)
        let mut frame_hdr = [0u8; WAL_FRAME_HEADER_SIZE];
        match self.reader.read_exact(&mut frame_hdr) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
            Err(e) => return Err(e.into()),
        }

        let page_no = u32::from_be_bytes([frame_hdr[0], frame_hdr[1], frame_hdr[2], frame_hdr[3]]);
        let commit = u32::from_be_bytes([frame_hdr[4], frame_hdr[5], frame_hdr[6], frame_hdr[7]]);
        let salt1 = u32::from_be_bytes([frame_hdr[8], frame_hdr[9], frame_hdr[10], frame_hdr[11]]);
        let salt2 =
            u32::from_be_bytes([frame_hdr[12], frame_hdr[13], frame_hdr[14], frame_hdr[15]]);
        let ck0 = u32::from_be_bytes([frame_hdr[16], frame_hdr[17], frame_hdr[18], frame_hdr[19]]);
        let ck1 = u32::from_be_bytes([frame_hdr[20], frame_hdr[21], frame_hdr[22], frame_hdr[23]]);

        // Verify salt matches header
        if salt1 != self.header.salt1 || salt2 != self.header.salt2 {
            // Salt mismatch means end of valid frames (WAL was restarted)
            self.reader.seek(SeekFrom::Start(frame_offset))?;
            return Ok(None);
        }

        // Read page data
        let mut data = vec![0u8; self.header.page_size as usize];
        match self.reader.read_exact(&mut data) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
            Err(e) => return Err(e.into()),
        }

        // Verify checksum: chain from previous checksum over frame header (first 8 bytes) + page data
        let (s0, s1) = wal_checksum(
            &frame_hdr[..8],
            self.checksum.0,
            self.checksum.1,
            self.native_endian,
        );
        let (s0, s1) = wal_checksum(&data, s0, s1, self.native_endian);
        if s0 != ck0 || s1 != ck1 {
            self.reader.seek(SeekFrom::Start(frame_offset))?;
            return Ok(None);
        }

        // Update running checksum
        self.checksum = (ck0, ck1);

        Ok(Some(WalFrame {
            page_no,
            commit,
            salt1,
            salt2,
            checksum: (ck0, ck1),
            data,
        }))
    }

    /// Build a map of page_no -> byte offset for the latest version of each page.
    ///
    /// Reads all frames from the current position. Later frames overwrite earlier
    /// ones for the same page number, so the map always points to the newest version.
    pub fn page_map(&mut self) -> Result<HashMap<u32, u64>> {
        self.reader.seek(SeekFrom::Start(WAL_HEADER_SIZE as u64))?;
        // Reset checksum to header checksum for re-reading
        self.checksum = self.header.checksum;

        let mut map = HashMap::new();
        let frame_size = WAL_FRAME_HEADER_SIZE as u64 + self.header.page_size as u64;
        let mut frame_idx: u64 = 0;

        while let Some(frame) = self.read_frame()? {
            let offset = WAL_HEADER_SIZE as u64 + frame_idx * frame_size;
            map.insert(frame.page_no, offset);
            frame_idx += 1;
        }

        Ok(map)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    /// Build a minimal valid WAL with the given page size and frames.
    fn build_wal(page_size: u32, frames: &[(u32, u32, &[u8])]) -> Vec<u8> {
        let native_endian = true; // Use LE magic
        let magic: u32 = litestream_sqlite::WAL_MAGIC_LE;
        let salt1: u32 = 0xDEAD_BEEF;
        let salt2: u32 = 0xCAFE_BABE;

        let mut buf = Vec::new();

        // Write header (first 24 bytes for checksum, then checksum itself)
        let mut hdr = [0u8; WAL_HEADER_SIZE];
        hdr[0..4].copy_from_slice(&magic.to_be_bytes());
        hdr[4..8].copy_from_slice(&WAL_VERSION.to_be_bytes());
        hdr[8..12].copy_from_slice(&page_size.to_be_bytes());
        hdr[12..16].copy_from_slice(&0u32.to_be_bytes()); // checkpoint_seq
        hdr[16..20].copy_from_slice(&salt1.to_be_bytes());
        hdr[20..24].copy_from_slice(&salt2.to_be_bytes());

        let (ck0, ck1) = wal_checksum(&hdr[..24], 0, 0, native_endian);
        hdr[24..28].copy_from_slice(&ck0.to_be_bytes());
        hdr[28..32].copy_from_slice(&ck1.to_be_bytes());

        buf.extend_from_slice(&hdr);

        let mut running_ck = (ck0, ck1);

        for &(page_no, commit, page_data) in frames {
            let mut frame_hdr = [0u8; WAL_FRAME_HEADER_SIZE];
            frame_hdr[0..4].copy_from_slice(&page_no.to_be_bytes());
            frame_hdr[4..8].copy_from_slice(&commit.to_be_bytes());
            frame_hdr[8..12].copy_from_slice(&salt1.to_be_bytes());
            frame_hdr[12..16].copy_from_slice(&salt2.to_be_bytes());

            // Pad or truncate page data to page_size
            let mut padded = vec![0u8; page_size as usize];
            let copy_len = page_data.len().min(page_size as usize);
            padded[..copy_len].copy_from_slice(&page_data[..copy_len]);

            // Compute checksum over first 8 bytes of frame header + page data
            let (s0, s1) = wal_checksum(&frame_hdr[..8], running_ck.0, running_ck.1, native_endian);
            let (s0, s1) = wal_checksum(&padded, s0, s1, native_endian);

            frame_hdr[16..20].copy_from_slice(&s0.to_be_bytes());
            frame_hdr[20..24].copy_from_slice(&s1.to_be_bytes());

            running_ck = (s0, s1);

            buf.extend_from_slice(&frame_hdr);
            buf.extend_from_slice(&padded);
        }

        buf
    }

    #[test]
    fn test_read_empty_wal() {
        let wal = build_wal(4096, &[]);
        let mut reader = WalReader::new(Cursor::new(wal)).unwrap();
        assert_eq!(reader.header().page_size, 4096);
        assert!(reader.read_frame().unwrap().is_none());
    }

    #[test]
    fn test_read_single_frame() {
        let page_data = vec![0xAB; 512];
        let wal = build_wal(512, &[(1, 1, &page_data)]);
        let mut reader = WalReader::new(Cursor::new(wal)).unwrap();

        let frame = reader.read_frame().unwrap().unwrap();
        assert_eq!(frame.page_no, 1);
        assert_eq!(frame.commit, 1);
        assert_eq!(frame.data, page_data);

        // No more frames
        assert!(reader.read_frame().unwrap().is_none());
    }

    #[test]
    fn test_read_multiple_frames() {
        let page1 = vec![0x01; 512];
        let page2 = vec![0x02; 512];
        let page3 = vec![0x03; 512];
        let wal = build_wal(512, &[(1, 0, &page1), (2, 0, &page2), (3, 3, &page3)]);
        let mut reader = WalReader::new(Cursor::new(wal)).unwrap();

        let f1 = reader.read_frame().unwrap().unwrap();
        assert_eq!(f1.page_no, 1);
        assert_eq!(f1.commit, 0); // not a commit frame

        let f2 = reader.read_frame().unwrap().unwrap();
        assert_eq!(f2.page_no, 2);

        let f3 = reader.read_frame().unwrap().unwrap();
        assert_eq!(f3.page_no, 3);
        assert_eq!(f3.commit, 3); // commit frame

        assert!(reader.read_frame().unwrap().is_none());
    }

    #[test]
    fn test_page_map() {
        // Write page 1 twice — map should point to the second occurrence
        let page1a = vec![0x01; 512];
        let page2 = vec![0x02; 512];
        let page1b = vec![0xFF; 512];
        let wal = build_wal(512, &[(1, 0, &page1a), (2, 0, &page2), (1, 3, &page1b)]);
        let mut reader = WalReader::new(Cursor::new(wal)).unwrap();
        let map = reader.page_map().unwrap();

        assert_eq!(map.len(), 2); // pages 1 and 2
        assert!(map.contains_key(&1));
        assert!(map.contains_key(&2));

        // Page 1's offset should be the third frame (index 2)
        let frame_size = WAL_FRAME_HEADER_SIZE as u64 + 512;
        let expected_offset = WAL_HEADER_SIZE as u64 + 2 * frame_size;
        assert_eq!(map[&1], expected_offset);
    }

    #[test]
    fn test_invalid_magic() {
        let mut wal = build_wal(512, &[]);
        // Corrupt magic
        wal[0] = 0x00;
        let result = WalReader::new(Cursor::new(wal));
        assert!(matches!(result, Err(Error::InvalidMagic(_))));
    }

    #[test]
    fn test_header_too_short() {
        let buf = vec![0u8; 10];
        let result = WalReader::new(Cursor::new(buf));
        assert!(matches!(result, Err(Error::HeaderTooShort(10))));
    }

    // --- Property-based tests ---

    mod prop {
        use super::*;
        use proptest::prelude::*;
        use std::io::Cursor;

        /// Generate a valid page size.
        fn page_size_strategy() -> impl Strategy<Value = u32> {
            prop_oneof![Just(512), Just(1024), Just(4096), Just(8192),]
        }

        proptest! {
            /// WAL write -> read roundtrip preserves frame data.
            #[test]
            fn wal_roundtrip(
                page_size in page_size_strategy(),
                num_frames in 1usize..=5,
                fill_byte in 0u8..=255,
            ) {
                let frames: Vec<(u32, u32, Vec<u8>)> = (0..num_frames)
                    .map(|i| {
                        let pgno = (i + 1) as u32;
                        let commit = if i == num_frames - 1 { num_frames as u32 } else { 0 };
                        let data = vec![fill_byte.wrapping_add(i as u8); page_size as usize];
                        (pgno, commit, data)
                    })
                    .collect();

                let frame_refs: Vec<(u32, u32, &[u8])> = frames
                    .iter()
                    .map(|(pgno, commit, data)| (*pgno, *commit, data.as_slice()))
                    .collect();

                let wal = build_wal(page_size, &frame_refs);
                let mut reader = WalReader::new(Cursor::new(wal)).unwrap();

                prop_assert_eq!(reader.header().page_size, page_size);

                for (expected_pgno, expected_commit, expected_data) in &frames {
                    let frame = reader.read_frame().unwrap().unwrap();
                    prop_assert_eq!(frame.page_no, *expected_pgno);
                    prop_assert_eq!(frame.commit, *expected_commit);
                    prop_assert_eq!(&frame.data, expected_data);
                }

                prop_assert!(reader.read_frame().unwrap().is_none());
            }

            /// Checksum is deterministic for same input.
            #[test]
            fn checksum_deterministic(
                data in proptest::collection::vec(any::<u8>(), 0..256),
                s0 in any::<u32>(),
                s1 in any::<u32>(),
                native in any::<bool>(),
            ) {
                // Pad to multiple of 8 for wal_checksum
                let mut padded = data.clone();
                while padded.len() % 8 != 0 {
                    padded.push(0);
                }
                let (a0, a1) = wal_checksum(&padded, s0, s1, native);
                let (b0, b1) = wal_checksum(&padded, s0, s1, native);
                prop_assert_eq!(a0, b0);
                prop_assert_eq!(a1, b1);
            }
        }

        /// Malformed WAL data should not panic.
        #[test]
        fn malformed_wal_no_panic() {
            // Empty
            assert!(WalReader::new(Cursor::new(vec![])).is_err());

            // Random garbage
            assert!(WalReader::new(Cursor::new(vec![0xFF; 100])).is_err());

            // Valid header but truncated frame
            let wal = build_wal(512, &[]);
            let mut truncated = wal.clone();
            truncated.extend_from_slice(&[0u8; 10]); // partial frame header
            let mut reader = WalReader::new(Cursor::new(truncated)).unwrap();
            // Should return None (salt mismatch or truncation), not panic
            let _ = reader.read_frame();
        }
    }
}
