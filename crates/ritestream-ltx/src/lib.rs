//! LTX file format reader, writer, and compactor.
//!
//! LTX is litestream's replication unit — a compact representation of
//! database page changes for a range of transaction IDs.
//!
//! File layout (v3, matching Go superfly/ltx v0.5.1):
//! ```text
//! [Header (100 bytes)]
//! [PageBlock]*
//! [Empty PageHeader (6 zero bytes)]
//! [PageIndex (varint-encoded)]
//! [Trailer (16 bytes)]
//!
//! PageBlock:
//!   [PageHeader: pgno u32 BE + flags u16 BE (6 bytes)]
//!   [CompressedData: LZ4 frame compressed page data]
//! ```
//!
//! Ported from: superfly/ltx Go package v0.5.1

use std::collections::BTreeMap;
use std::io::{self, Read, Write};

/// Transaction ID type.
pub type TXID = u64;

/// LTX file magic bytes: "LTX1"
pub const LTX_MAGIC: [u8; 4] = [b'L', b'T', b'X', b'1'];

/// Size of the LTX file header in bytes.
pub const LTX_HEADER_SIZE: usize = 100;

/// Size of the LTX file trailer in bytes.
pub const LTX_TRAILER_SIZE: usize = 16;

/// Size of a page header in bytes (pgno u32 + flags u16).
pub const PAGE_HEADER_SIZE: usize = 6;

/// Page header flag indicating a 4-byte size field follows the header.
/// When set, data uses LZ4 block format.
pub const PAGE_HEADER_FLAG_SIZE: u16 = 1 << 0;

/// Flag ORed into checksums to ensure they are non-zero.
pub const CHECKSUM_FLAG: u64 = 1u64 << 63;

/// Header flag: no checksum tracking for pre/post-apply checksums.
pub const HEADER_FLAG_NO_CHECKSUM: u32 = 1 << 1;

/// CRC-64 ISO polynomial (matches Go's hash/crc64 with crc64.ISO).
const CRC64_ISO: crc::Crc<u64> = crc::Crc::<u64>::new(&crc::CRC_64_GO_ISO);

/// Compute the CRC-64/ISO checksum for a single page.
///
/// Matches Go's `ltx.ChecksumPage(pgno, data)`: CRC-64/ISO of [pgno BE u32 || data],
/// with `CHECKSUM_FLAG` ORed in.
pub fn checksum_page(pgno: u32, data: &[u8]) -> u64 {
    let mut digest = CRC64_ISO.digest();
    digest.update(&pgno.to_be_bytes());
    digest.update(data);
    CHECKSUM_FLAG | digest.finalize()
}

/// Compute the rolling post-apply checksum for a database.
///
/// For each page (skipping lock pages), XOR `checksum_page` into the accumulator,
/// then OR with `CHECKSUM_FLAG`. Matches Go's `ltx.ChecksumReader`.
pub fn checksum_database(db_data: &[u8], page_size: u32) -> u64 {
    if db_data.is_empty() || page_size == 0 {
        return 0;
    }
    let mut chksum: u64 = 0;
    let page_count = db_data.len() as u32 / page_size;
    for pgno in 1..=page_count {
        if ritestream_sqlite::is_lock_page(pgno, page_size) {
            continue;
        }
        let offset = ((pgno - 1) * page_size) as usize;
        let end = offset + page_size as usize;
        if end > db_data.len() {
            break;
        }
        chksum = CHECKSUM_FLAG | (chksum ^ checksum_page(pgno, &db_data[offset..end]));
    }
    chksum
}

/// Errors that can occur when reading/writing LTX files.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid LTX magic: expected {LTX_MAGIC:?}, got {0:?}")]
    InvalidMagic([u8; 4]),

    #[error("invalid page size: {0}")]
    InvalidPageSize(u32),

    #[error("min_txid ({min}) > max_txid ({max})")]
    InvalidTxidRange { min: TXID, max: TXID },

    #[error("LTX file checksum mismatch: expected 0x{expected:016x}, got 0x{actual:016x}")]
    ChecksumMismatch { expected: u64, actual: u64 },

    #[error("unexpected end of LTX file")]
    UnexpectedEof,

    #[error("decompression error: {0}")]
    Decompress(String),

    #[error("I/O error: {0}")]
    Io(#[from] io::Error),
}

pub type Result<T> = std::result::Result<T, Error>;

/// LTX file header (100 bytes).
#[derive(Debug, Clone, Copy)]
pub struct LtxHeader {
    pub magic: [u8; 4],
    pub flags: u32,
    pub page_size: u32,
    pub commit: u32,
    pub min_txid: TXID,
    pub max_txid: TXID,
    pub timestamp: i64,
    pub pre_apply_checksum: u64,
    pub wal_offset: i64,
    pub wal_size: i64,
    pub wal_salt1: u32,
    pub wal_salt2: u32,
    pub node_id: u64,
}

impl LtxHeader {
    /// Serialize the header to exactly 100 bytes (big-endian).
    pub fn to_bytes(&self) -> [u8; LTX_HEADER_SIZE] {
        let mut buf = [0u8; LTX_HEADER_SIZE];
        buf[0..4].copy_from_slice(&self.magic);
        buf[4..8].copy_from_slice(&self.flags.to_be_bytes());
        buf[8..12].copy_from_slice(&self.page_size.to_be_bytes());
        buf[12..16].copy_from_slice(&self.commit.to_be_bytes());
        buf[16..24].copy_from_slice(&self.min_txid.to_be_bytes());
        buf[24..32].copy_from_slice(&self.max_txid.to_be_bytes());
        buf[32..40].copy_from_slice(&self.timestamp.to_be_bytes());
        buf[40..48].copy_from_slice(&self.pre_apply_checksum.to_be_bytes());
        buf[48..56].copy_from_slice(&self.wal_offset.to_be_bytes());
        buf[56..64].copy_from_slice(&self.wal_size.to_be_bytes());
        buf[64..68].copy_from_slice(&self.wal_salt1.to_be_bytes());
        buf[68..72].copy_from_slice(&self.wal_salt2.to_be_bytes());
        buf[72..80].copy_from_slice(&self.node_id.to_be_bytes());
        // bytes 80..100 are reserved (zeros)
        buf
    }

    /// Parse a header from exactly 100 bytes (big-endian).
    pub fn from_bytes(buf: &[u8; LTX_HEADER_SIZE]) -> Result<Self> {
        let mut magic = [0u8; 4];
        magic.copy_from_slice(&buf[0..4]);
        if magic != LTX_MAGIC {
            return Err(Error::InvalidMagic(magic));
        }

        let page_size = u32::from_be_bytes([buf[8], buf[9], buf[10], buf[11]]);
        if page_size != 0
            && (!page_size.is_power_of_two()
                || !(ritestream_sqlite::MIN_PAGE_SIZE..=ritestream_sqlite::MAX_PAGE_SIZE)
                    .contains(&page_size))
        {
            return Err(Error::InvalidPageSize(page_size));
        }

        let min_txid = u64::from_be_bytes([
            buf[16], buf[17], buf[18], buf[19], buf[20], buf[21], buf[22], buf[23],
        ]);
        let max_txid = u64::from_be_bytes([
            buf[24], buf[25], buf[26], buf[27], buf[28], buf[29], buf[30], buf[31],
        ]);
        if min_txid > max_txid {
            return Err(Error::InvalidTxidRange {
                min: min_txid,
                max: max_txid,
            });
        }

        Ok(Self {
            magic,
            flags: u32::from_be_bytes([buf[4], buf[5], buf[6], buf[7]]),
            page_size,
            commit: u32::from_be_bytes([buf[12], buf[13], buf[14], buf[15]]),
            min_txid,
            max_txid,
            timestamp: i64::from_be_bytes([
                buf[32], buf[33], buf[34], buf[35], buf[36], buf[37], buf[38], buf[39],
            ]),
            pre_apply_checksum: u64::from_be_bytes([
                buf[40], buf[41], buf[42], buf[43], buf[44], buf[45], buf[46], buf[47],
            ]),
            wal_offset: i64::from_be_bytes([
                buf[48], buf[49], buf[50], buf[51], buf[52], buf[53], buf[54], buf[55],
            ]),
            wal_size: i64::from_be_bytes([
                buf[56], buf[57], buf[58], buf[59], buf[60], buf[61], buf[62], buf[63],
            ]),
            wal_salt1: u32::from_be_bytes([buf[64], buf[65], buf[66], buf[67]]),
            wal_salt2: u32::from_be_bytes([buf[68], buf[69], buf[70], buf[71]]),
            node_id: u64::from_be_bytes([
                buf[72], buf[73], buf[74], buf[75], buf[76], buf[77], buf[78], buf[79],
            ]),
        })
    }
}

/// LTX file trailer (16 bytes, written at the end of the file).
#[derive(Debug, Clone, Copy)]
pub struct LtxTrailer {
    pub post_apply_checksum: u64,
    pub file_checksum: u64,
}

impl LtxTrailer {
    pub fn to_bytes(&self) -> [u8; LTX_TRAILER_SIZE] {
        let mut buf = [0u8; LTX_TRAILER_SIZE];
        buf[0..8].copy_from_slice(&self.post_apply_checksum.to_be_bytes());
        buf[8..16].copy_from_slice(&self.file_checksum.to_be_bytes());
        buf
    }

    pub fn from_bytes(buf: &[u8; LTX_TRAILER_SIZE]) -> Self {
        Self {
            post_apply_checksum: u64::from_be_bytes([
                buf[0], buf[1], buf[2], buf[3], buf[4], buf[5], buf[6], buf[7],
            ]),
            file_checksum: u64::from_be_bytes([
                buf[8], buf[9], buf[10], buf[11], buf[12], buf[13], buf[14], buf[15],
            ]),
        }
    }
}

/// A single page in an LTX file.
#[derive(Debug, Clone)]
pub struct PageFrame {
    pub page_no: u32,
    pub data: Vec<u8>,
}

/// Metadata about an LTX file in storage.
#[derive(Debug, Clone, Copy)]
pub struct FileInfo {
    pub level: u8,
    pub min_txid: TXID,
    pub max_txid: TXID,
    pub size: u64,
    pub timestamp: i64,
}

/// Page index entry tracking byte offset and size in the file.
#[derive(Debug, Clone, Copy)]
struct PageIndexElem {
    offset: i64,
    size: i64,
}

// ---------------------------------------------------------------------------
// Varint encoding (unsigned LEB128, matches Go's binary.PutUvarint/ReadUvarint)
// ---------------------------------------------------------------------------

fn encode_uvarint(buf: &mut [u8; 10], value: u64) -> usize {
    let mut v = value;
    let mut i = 0;
    while v >= 0x80 {
        buf[i] = (v as u8) | 0x80;
        v >>= 7;
        i += 1;
    }
    buf[i] = v as u8;
    i + 1
}

// ---------------------------------------------------------------------------
// Reader
// ---------------------------------------------------------------------------

/// Streaming LTX file reader.
///
/// Reads the header, then yields page frames, and finally reads the trailer.
/// Supports both the current v3 format (6-byte page headers, LZ4 block
/// compression, page index) and raw uncompressed data (flags=0).
pub struct LtxReader<R: Read> {
    reader: R,
    header: LtxHeader,
    digest: crc::Digest<'static, u64>,
    trailer: Option<LtxTrailer>,
    done: bool,
}

impl<R: Read> LtxReader<R> {
    /// Create a new LTX reader, parsing the header.
    pub fn new(mut reader: R) -> Result<Self> {
        let mut buf = [0u8; LTX_HEADER_SIZE];
        reader.read_exact(&mut buf).map_err(|e| {
            if e.kind() == io::ErrorKind::UnexpectedEof {
                Error::UnexpectedEof
            } else {
                Error::Io(e)
            }
        })?;

        let header = LtxHeader::from_bytes(&buf)?;

        let mut digest = CRC64_ISO.digest();
        digest.update(&buf);

        Ok(Self {
            reader,
            header,
            digest,
            trailer: None,
            done: false,
        })
    }

    /// Returns the parsed header.
    pub fn header(&self) -> &LtxHeader {
        &self.header
    }

    /// Read the next page frame.
    ///
    /// Returns `Ok(None)` when there are no more pages (end-of-pages marker reached).
    pub fn read_page(&mut self) -> Result<Option<PageFrame>> {
        if self.done {
            return Ok(None);
        }

        // Read 6-byte page header: pgno (4) + flags (2)
        let mut page_hdr = [0u8; PAGE_HEADER_SIZE];
        match self.reader.read_exact(&mut page_hdr) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
                self.done = true;
                return Ok(None);
            }
            Err(e) => return Err(Error::Io(e)),
        }

        let page_no = u32::from_be_bytes([page_hdr[0], page_hdr[1], page_hdr[2], page_hdr[3]]);
        let flags = u16::from_be_bytes([page_hdr[4], page_hdr[5]]);

        // Zero page header = end of pages
        if page_no == 0 && flags == 0 {
            self.done = true;
            self.digest.update(&page_hdr);

            // Read all remaining data (page index + trailer)
            let mut remaining = Vec::new();
            self.reader.read_to_end(&mut remaining).map_err(|e| {
                if e.kind() == io::ErrorKind::UnexpectedEof {
                    Error::UnexpectedEof
                } else {
                    Error::Io(e)
                }
            })?;

            if remaining.len() < LTX_TRAILER_SIZE {
                return Err(Error::UnexpectedEof);
            }

            // Hash everything except the last 8 bytes (file_checksum)
            let hash_end = remaining.len() - 8;
            self.digest.update(&remaining[..hash_end]);

            // Parse trailer from last 16 bytes
            let trailer_start = remaining.len() - LTX_TRAILER_SIZE;
            let trailer_bytes: &[u8; LTX_TRAILER_SIZE] =
                remaining[trailer_start..].try_into().unwrap();
            self.trailer = Some(LtxTrailer::from_bytes(trailer_bytes));

            return Ok(None);
        }

        // Hash page header
        self.digest.update(&page_hdr);

        // Read page data based on flags
        let data = if flags & PAGE_HEADER_FLAG_SIZE != 0 {
            // Block format (post-v0.5.1): read 4-byte size prefix + LZ4 block data
            let mut size_buf = [0u8; 4];
            self.reader.read_exact(&mut size_buf).map_err(|e| {
                if e.kind() == io::ErrorKind::UnexpectedEof {
                    Error::UnexpectedEof
                } else {
                    Error::Io(e)
                }
            })?;
            self.digest.update(&size_buf);

            let compressed_size = u32::from_be_bytes(size_buf) as usize;
            let mut compressed = vec![0u8; compressed_size];
            self.reader.read_exact(&mut compressed).map_err(|e| {
                if e.kind() == io::ErrorKind::UnexpectedEof {
                    Error::UnexpectedEof
                } else {
                    Error::Io(e)
                }
            })?;

            let decompressed = lz4_flex::decompress(&compressed, self.header.page_size as usize)
                .map_err(|e| Error::Decompress(e.to_string()))?;

            // Hash uncompressed data (not compressed)
            self.digest.update(&decompressed);
            decompressed
        } else {
            // Frame format (v0.5.1): LZ4 frame compressed data, self-delimiting
            let mut decoder = lz4_flex::frame::FrameDecoder::new(&mut self.reader);
            let mut data = vec![0u8; self.header.page_size as usize];
            decoder.read_exact(&mut data).map_err(|e| {
                if e.kind() == io::ErrorKind::UnexpectedEof {
                    Error::UnexpectedEof
                } else {
                    Error::Io(e)
                }
            })?;
            // Read to EOF to consume the LZ4 frame footer (end mark + optional checksum).
            // This matches Go's readLZ4Trailer() behavior.
            let mut eof_buf = [0u8; 1];
            let _ = decoder.read(&mut eof_buf);
            self.digest.update(&data);
            data
        };

        Ok(Some(PageFrame { page_no, data }))
    }

    /// Finalize reading and verify the file checksum.
    ///
    /// Must be called after all pages have been read (i.e., `read_page()` returned `None`).
    pub fn verify(self) -> Result<LtxTrailer> {
        let computed = CHECKSUM_FLAG | self.digest.finalize();

        if let Some(trailer) = self.trailer {
            if trailer.file_checksum != 0 && computed != trailer.file_checksum {
                return Err(Error::ChecksumMismatch {
                    expected: trailer.file_checksum,
                    actual: computed,
                });
            }
            Ok(trailer)
        } else {
            Ok(LtxTrailer {
                post_apply_checksum: 0,
                file_checksum: computed,
            })
        }
    }
}

// ---------------------------------------------------------------------------
// Writer
// ---------------------------------------------------------------------------

/// Streaming LTX file writer.
///
/// Writes header, then LZ4-compressed page frames with 6-byte page headers,
/// then a varint-encoded page index, then trailer with CRC-64/ISO checksum.
pub struct LtxWriter<W: Write> {
    writer: W,
    header: LtxHeader,
    digest: crc::Digest<'static, u64>,
    page_count: u32,
    /// Tracks actual bytes written to the file (for page index offsets).
    n: i64,
    /// Page index: pgno -> (offset, size) in the file.
    index: BTreeMap<u32, PageIndexElem>,
}

impl<W: Write> LtxWriter<W> {
    /// Create a new LTX writer with the given header.
    pub fn new(mut writer: W, header: LtxHeader) -> Result<Self> {
        let buf = header.to_bytes();
        writer.write_all(&buf)?;

        let mut digest = CRC64_ISO.digest();
        digest.update(&buf);

        Ok(Self {
            writer,
            header,
            digest,
            page_count: 0,
            n: LTX_HEADER_SIZE as i64,
            index: BTreeMap::new(),
        })
    }

    /// Returns the header.
    pub fn header(&self) -> &LtxHeader {
        &self.header
    }

    /// Write a page frame with LZ4 frame compression.
    ///
    /// Matches Go ltx v0.5.1: flags=0, LZ4 frame format per page.
    pub fn write_page(&mut self, page_no: u32, data: &[u8]) -> Result<()> {
        assert_eq!(
            data.len(),
            self.header.page_size as usize,
            "page data must be exactly page_size bytes"
        );

        let offset = self.n;

        // Write 6-byte page header: pgno (4) + flags (2), flags=0
        let mut page_hdr = [0u8; PAGE_HEADER_SIZE];
        page_hdr[0..4].copy_from_slice(&page_no.to_be_bytes());
        // flags remain 0 — v0.5.1 reserves them for future use
        self.writer.write_all(&page_hdr)?;
        self.digest.update(&page_hdr);
        self.n += PAGE_HEADER_SIZE as i64;

        // LZ4 frame compress and write the page data
        let mut compressed_buf = Vec::new();
        {
            let mut encoder = lz4_flex::frame::FrameEncoder::new(&mut compressed_buf);
            encoder.write_all(data)?;
            encoder
                .finish()
                .map_err(|e| Error::Io(io::Error::other(e.to_string())))?;
        }
        self.writer.write_all(&compressed_buf)?;

        // Hash UNCOMPRESSED data (matches Go behavior)
        self.digest.update(data);
        self.n += compressed_buf.len() as i64;

        // Track page index entry
        self.index.insert(
            page_no,
            PageIndexElem {
                offset,
                size: self.n - offset,
            },
        );

        self.page_count += 1;
        Ok(())
    }

    /// Finalize the LTX file by writing end-of-pages marker, page index, and trailer.
    pub fn finish(mut self, post_apply_checksum: u64) -> Result<LtxTrailer> {
        // Write empty page header (6 zero bytes) — end-of-pages marker
        let empty = [0u8; PAGE_HEADER_SIZE];
        self.writer.write_all(&empty)?;
        self.digest.update(&empty);
        self.n += PAGE_HEADER_SIZE as i64;

        // Write page index
        self.write_page_index()?;

        // Write post_apply_checksum (included in file checksum)
        let pac_bytes = post_apply_checksum.to_be_bytes();
        self.writer.write_all(&pac_bytes)?;
        self.digest.update(&pac_bytes);

        // Compute file checksum with ChecksumFlag
        let file_checksum = CHECKSUM_FLAG | self.digest.finalize();
        let fc_bytes = file_checksum.to_be_bytes();
        self.writer.write_all(&fc_bytes)?;
        self.writer.flush()?;

        Ok(LtxTrailer {
            post_apply_checksum,
            file_checksum,
        })
    }

    /// Write the varint-encoded page index.
    fn write_page_index(&mut self) -> Result<()> {
        let index_start = self.n;

        // Write entries in sorted page number order (BTreeMap is already sorted)
        let entries: Vec<(u32, PageIndexElem)> = self.index.iter().map(|(&k, &v)| (k, v)).collect();
        for (pgno, elem) in &entries {
            self.write_varint(*pgno as u64)?;
            self.write_varint(elem.offset as u64)?;
            self.write_varint(elem.size as u64)?;
        }

        // Write end marker (pgno = 0)
        self.write_varint(0)?;

        // Write total index size (8 bytes, big-endian)
        let index_size = (self.n - index_start) as u64;
        let size_bytes = index_size.to_be_bytes();
        self.writer.write_all(&size_bytes)?;
        self.digest.update(&size_bytes);
        self.n += 8;

        Ok(())
    }

    /// Write a single varint to output and hash.
    fn write_varint(&mut self, value: u64) -> Result<()> {
        let mut buf = [0u8; 10];
        let len = encode_uvarint(&mut buf, value);
        self.writer.write_all(&buf[..len])?;
        self.digest.update(&buf[..len]);
        self.n += len as i64;
        Ok(())
    }

    /// Number of pages written so far.
    pub fn page_count(&self) -> u32 {
        self.page_count
    }
}

// ---------------------------------------------------------------------------
// Public utilities
// ---------------------------------------------------------------------------

/// Iterator trait for streaming LTX file metadata from storage.
pub trait LtxFileIterator: Send {
    /// Returns the next file info, or `None` when exhausted.
    fn next_file(&mut self) -> Result<Option<FileInfo>>;
}

/// Format an LTX filename from TXID range.
///
/// Returns a string like `0000000000000001-0000000000000010.ltx`.
pub fn format_filename(min_txid: TXID, max_txid: TXID) -> String {
    format!("{min_txid:016x}-{max_txid:016x}.ltx")
}

/// Parse an LTX filename into (min_txid, max_txid).
///
/// Accepts filenames like `0000000000000001-0000000000000010.ltx`.
/// Returns `None` if the filename doesn't match the expected format.
pub fn parse_filename(name: &str) -> Option<(TXID, TXID)> {
    let name = name.strip_suffix(".ltx")?;
    let (min_str, max_str) = name.split_once('-')?;
    if min_str.len() != 16 || max_str.len() != 16 {
        return None;
    }
    let min_txid = TXID::from_str_radix(min_str, 16).ok()?;
    let max_txid = TXID::from_str_radix(max_str, 16).ok()?;
    if min_txid > max_txid {
        return None;
    }
    Some((min_txid, max_txid))
}

/// Format a level directory name (decimal, matching Go's `strconv.Itoa`).
pub fn format_level(level: u8) -> String {
    format!("{level}")
}

/// Compact (merge) multiple LTX files into a single output.
///
/// Reads pages from all input LTX files, keeping only the latest version
/// of each page (from the last reader that contains it). Pages are written
/// in sorted order by page number.
///
/// The output header uses the min TXID from the first reader and the max TXID
/// from the last reader.
pub fn compact<R: Read, W: Write>(readers: &mut [LtxReader<R>], writer: W) -> Result<LtxTrailer> {
    if readers.is_empty() {
        return Err(Error::Io(io::Error::new(
            io::ErrorKind::InvalidInput,
            "no readers provided for compaction",
        )));
    }

    // Collect all pages from all readers.
    // BTreeMap keeps pages sorted by page_no.
    // Later readers overwrite earlier ones (latest wins).
    let mut pages: BTreeMap<u32, Vec<u8>> = BTreeMap::new();
    let mut page_size = 0u32;
    let mut min_txid = TXID::MAX;
    let mut max_txid = 0u64;
    let mut last_timestamp = 0i64;
    let mut last_commit = 0u32;
    let mut last_pre_apply_checksum = 0u64;
    let mut last_wal_salt1 = 0u32;
    let mut last_wal_salt2 = 0u32;
    let mut last_node_id = 0u64;

    for reader in readers.iter_mut() {
        let hdr = reader.header();
        if page_size == 0 {
            page_size = hdr.page_size;
        }
        if hdr.min_txid < min_txid {
            min_txid = hdr.min_txid;
        }
        if hdr.max_txid > max_txid {
            max_txid = hdr.max_txid;
        }
        last_timestamp = hdr.timestamp;
        last_commit = hdr.commit;
        last_pre_apply_checksum = hdr.pre_apply_checksum;
        last_wal_salt1 = hdr.wal_salt1;
        last_wal_salt2 = hdr.wal_salt2;
        last_node_id = hdr.node_id;

        while let Some(page) = reader.read_page()? {
            pages.insert(page.page_no, page.data);
        }
    }

    // Write compacted output
    let header = LtxHeader {
        magic: LTX_MAGIC,
        flags: 0,
        page_size,
        commit: last_commit,
        min_txid,
        max_txid,
        timestamp: last_timestamp,
        pre_apply_checksum: last_pre_apply_checksum,
        wal_offset: 0,
        wal_size: 0,
        wal_salt1: last_wal_salt1,
        wal_salt2: last_wal_salt2,
        node_id: last_node_id,
    };

    let mut ltx_writer = LtxWriter::new(writer, header)?;
    for (page_no, data) in &pages {
        ltx_writer.write_page(*page_no, data)?;
    }

    // Use 0 for post_apply_checksum during compaction
    // (the real checksum is only meaningful for live replication)
    ltx_writer.finish(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_header(page_size: u32) -> LtxHeader {
        LtxHeader {
            magic: LTX_MAGIC,
            flags: 0,
            page_size,
            commit: 1,
            min_txid: 1,
            max_txid: 1,
            timestamp: 1000,
            pre_apply_checksum: 0,
            wal_offset: 0,
            wal_size: 0,
            wal_salt1: 0,
            wal_salt2: 0,
            node_id: 0,
        }
    }

    #[test]
    fn test_header_roundtrip() {
        let header = test_header(4096);
        let bytes = header.to_bytes();
        let parsed = LtxHeader::from_bytes(&bytes).unwrap();
        assert_eq!(parsed.magic, LTX_MAGIC);
        assert_eq!(parsed.page_size, 4096);
        assert_eq!(parsed.min_txid, 1);
        assert_eq!(parsed.max_txid, 1);
        assert_eq!(parsed.timestamp, 1000);
    }

    #[test]
    fn test_header_invalid_magic() {
        let mut bytes = test_header(4096).to_bytes();
        bytes[0] = b'X';
        let result = LtxHeader::from_bytes(&bytes);
        assert!(matches!(result, Err(Error::InvalidMagic(_))));
    }

    #[test]
    fn test_header_invalid_txid_range() {
        let mut header = test_header(4096);
        header.min_txid = 10;
        header.max_txid = 5;
        let bytes = header.to_bytes();
        let result = LtxHeader::from_bytes(&bytes);
        assert!(matches!(result, Err(Error::InvalidTxidRange { .. })));
    }

    #[test]
    fn test_trailer_roundtrip() {
        let trailer = LtxTrailer {
            post_apply_checksum: 0x1234_5678_9ABC_DEF0,
            file_checksum: 0xFEDC_BA98_7654_3210,
        };
        let bytes = trailer.to_bytes();
        let parsed = LtxTrailer::from_bytes(&bytes);
        assert_eq!(parsed.post_apply_checksum, trailer.post_apply_checksum);
        assert_eq!(parsed.file_checksum, trailer.file_checksum);
    }

    #[test]
    fn test_write_read_roundtrip_no_pages() {
        let header = test_header(4096);
        let mut buf = Vec::new();

        // Write
        let writer = LtxWriter::new(&mut buf, header).unwrap();
        assert_eq!(writer.page_count(), 0);
        let trailer = writer.finish(42).unwrap();
        assert_eq!(trailer.post_apply_checksum, 42);
        // File checksum must have ChecksumFlag set
        assert_ne!(trailer.file_checksum & CHECKSUM_FLAG, 0);

        // Read
        let mut reader = LtxReader::new(buf.as_slice()).unwrap();
        assert_eq!(reader.header().page_size, 4096);
        assert!(reader.read_page().unwrap().is_none());

        // Verify checksum
        let verified = reader.verify().unwrap();
        assert_eq!(verified.file_checksum, trailer.file_checksum);
    }

    #[test]
    fn test_write_read_roundtrip_with_pages() {
        let header = test_header(512);
        let page1 = vec![0xAA; 512];
        let page2 = vec![0xBB; 512];

        let mut buf = Vec::new();

        // Write
        let mut writer = LtxWriter::new(&mut buf, header).unwrap();
        writer.write_page(1, &page1).unwrap();
        writer.write_page(3, &page2).unwrap();
        assert_eq!(writer.page_count(), 2);
        let trailer = writer.finish(99).unwrap();

        // Read
        let mut reader = LtxReader::new(buf.as_slice()).unwrap();
        assert_eq!(reader.header().page_size, 512);
        assert_eq!(reader.header().min_txid, 1);

        let p1 = reader.read_page().unwrap().unwrap();
        assert_eq!(p1.page_no, 1);
        assert_eq!(p1.data, page1);

        let p2 = reader.read_page().unwrap().unwrap();
        assert_eq!(p2.page_no, 3);
        assert_eq!(p2.data, page2);

        assert!(reader.read_page().unwrap().is_none());

        // Verify checksum
        let verified = reader.verify().unwrap();
        assert_eq!(verified.file_checksum, trailer.file_checksum);
        assert_eq!(verified.post_apply_checksum, 99);
    }

    #[test]
    fn test_file_checksum_deterministic() {
        let header = test_header(512);
        let page = vec![0xCC; 512];

        let write = |buf: &mut Vec<u8>| {
            let mut w = LtxWriter::new(buf, header).unwrap();
            w.write_page(1, &page).unwrap();
            w.finish(0).unwrap()
        };

        let mut buf1 = Vec::new();
        let t1 = write(&mut buf1);

        let mut buf2 = Vec::new();
        let t2 = write(&mut buf2);

        assert_eq!(t1.file_checksum, t2.file_checksum);
        assert_eq!(buf1, buf2);
    }

    #[test]
    fn test_checksum_flag_set() {
        let header = test_header(512);
        let mut buf = Vec::new();
        let writer = LtxWriter::new(&mut buf, header).unwrap();
        let trailer = writer.finish(0).unwrap();

        // ChecksumFlag (high bit) must be set
        assert_ne!(trailer.file_checksum & CHECKSUM_FLAG, 0);
    }

    #[test]
    fn test_page_header_size() {
        // Verify the page header is 6 bytes (pgno u32 + flags u16)
        assert_eq!(PAGE_HEADER_SIZE, 6);
    }

    #[test]
    fn test_varint_encoding() {
        let mut buf = [0u8; 10];

        // Single byte values
        assert_eq!(encode_uvarint(&mut buf, 0), 1);
        assert_eq!(buf[0], 0);

        assert_eq!(encode_uvarint(&mut buf, 127), 1);
        assert_eq!(buf[0], 127);

        // Two byte values
        assert_eq!(encode_uvarint(&mut buf, 128), 2);
        assert_eq!(buf[0], 0x80);
        assert_eq!(buf[1], 0x01);

        assert_eq!(encode_uvarint(&mut buf, 300), 2);
        assert_eq!(buf[0], 0xAC);
        assert_eq!(buf[1], 0x02);
    }

    // --- Filename helpers ---

    #[test]
    fn test_format_filename() {
        assert_eq!(
            format_filename(1, 16),
            "0000000000000001-0000000000000010.ltx"
        );
        assert_eq!(
            format_filename(0, 0),
            "0000000000000000-0000000000000000.ltx"
        );
    }

    #[test]
    fn test_parse_filename() {
        assert_eq!(
            parse_filename("0000000000000001-0000000000000010.ltx"),
            Some((1, 16))
        );
        assert_eq!(
            parse_filename("0000000000000000-0000000000000000.ltx"),
            Some((0, 0))
        );
    }

    #[test]
    fn test_parse_filename_invalid() {
        assert_eq!(parse_filename("not-a-file.txt"), None);
        assert_eq!(parse_filename("abc.ltx"), None);
        assert_eq!(parse_filename("0001-0002.ltx"), None); // too short
                                                           // min > max
        assert_eq!(
            parse_filename("0000000000000010-0000000000000001.ltx"),
            None
        );
    }

    #[test]
    fn test_filename_roundtrip() {
        let name = format_filename(42, 100);
        let (min, max) = parse_filename(&name).unwrap();
        assert_eq!(min, 42);
        assert_eq!(max, 100);
    }

    #[test]
    fn test_format_level() {
        assert_eq!(format_level(0), "0");
        assert_eq!(format_level(1), "1");
        assert_eq!(format_level(9), "9");
        assert_eq!(format_level(255), "255");
    }

    // --- Compactor ---

    /// Helper to create an LTX file in memory with given pages.
    fn make_ltx(page_size: u32, min_txid: TXID, max_txid: TXID, pages: &[(u32, u8)]) -> Vec<u8> {
        let header = LtxHeader {
            magic: LTX_MAGIC,
            flags: 0,
            page_size,
            commit: 1,
            min_txid,
            max_txid,
            timestamp: max_txid as i64 * 1000,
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
            let data = vec![fill; page_size as usize];
            writer.write_page(pgno, &data).unwrap();
        }
        writer.finish(0).unwrap();
        buf
    }

    #[test]
    fn test_compact_single_file() {
        let ltx = make_ltx(512, 1, 5, &[(1, 0xAA), (2, 0xBB)]);
        let reader = LtxReader::new(ltx.as_slice()).unwrap();

        let mut output = Vec::new();
        compact(&mut [reader], &mut output).unwrap();

        // Verify output
        let mut out_reader = LtxReader::new(output.as_slice()).unwrap();
        assert_eq!(out_reader.header().min_txid, 1);
        assert_eq!(out_reader.header().max_txid, 5);

        let p1 = out_reader.read_page().unwrap().unwrap();
        assert_eq!(p1.page_no, 1);
        assert_eq!(p1.data[0], 0xAA);

        let p2 = out_reader.read_page().unwrap().unwrap();
        assert_eq!(p2.page_no, 2);
        assert_eq!(p2.data[0], 0xBB);

        assert!(out_reader.read_page().unwrap().is_none());
    }

    #[test]
    fn test_compact_deduplicates_pages() {
        let ltx1 = make_ltx(512, 1, 5, &[(1, 0xAA), (2, 0xBB)]);
        let ltx2 = make_ltx(512, 6, 10, &[(2, 0xCC), (3, 0xDD)]);

        let r1 = LtxReader::new(ltx1.as_slice()).unwrap();
        let r2 = LtxReader::new(ltx2.as_slice()).unwrap();

        let mut output = Vec::new();
        let _trailer = compact(&mut [r1, r2], &mut output).unwrap();

        let mut out_reader = LtxReader::new(output.as_slice()).unwrap();
        assert_eq!(out_reader.header().min_txid, 1);
        assert_eq!(out_reader.header().max_txid, 10);

        let p1 = out_reader.read_page().unwrap().unwrap();
        assert_eq!(p1.page_no, 1);
        assert_eq!(p1.data[0], 0xAA);

        let p2 = out_reader.read_page().unwrap().unwrap();
        assert_eq!(p2.page_no, 2);
        assert_eq!(p2.data[0], 0xCC); // Latest wins!

        let p3 = out_reader.read_page().unwrap().unwrap();
        assert_eq!(p3.page_no, 3);
        assert_eq!(p3.data[0], 0xDD);

        assert!(out_reader.read_page().unwrap().is_none());
    }

    #[test]
    fn test_compact_sorted_output() {
        let ltx1 = make_ltx(512, 1, 1, &[(5, 0x55), (1, 0x11)]);
        let ltx2 = make_ltx(512, 2, 2, &[(3, 0x33)]);

        let r1 = LtxReader::new(ltx1.as_slice()).unwrap();
        let r2 = LtxReader::new(ltx2.as_slice()).unwrap();

        let mut output = Vec::new();
        compact(&mut [r1, r2], &mut output).unwrap();

        let mut out_reader = LtxReader::new(output.as_slice()).unwrap();
        let p1 = out_reader.read_page().unwrap().unwrap();
        let p2 = out_reader.read_page().unwrap().unwrap();
        let p3 = out_reader.read_page().unwrap().unwrap();
        assert!(out_reader.read_page().unwrap().is_none());

        assert_eq!(p1.page_no, 1);
        assert_eq!(p2.page_no, 3);
        assert_eq!(p3.page_no, 5);
    }

    // --- Property-based tests ---

    mod prop {
        use super::*;
        use proptest::prelude::*;

        /// Generate a valid page size (power of 2, 512..=65536).
        fn page_size_strategy() -> impl Strategy<Value = u32> {
            prop_oneof![
                Just(512),
                Just(1024),
                Just(2048),
                Just(4096),
                Just(8192),
                Just(16384),
                Just(32768),
                Just(65536),
            ]
        }

        /// Generate a valid TXID range.
        fn txid_range_strategy() -> impl Strategy<Value = (TXID, TXID)> {
            (1u64..=1_000_000u64).prop_flat_map(|min| (Just(min), min..=min + 1000))
        }

        proptest! {
            /// LTX header roundtrip: to_bytes -> from_bytes = identity.
            #[test]
            fn header_roundtrip(
                flags in 0u32..=0xFFFF,
                page_size in page_size_strategy(),
                commit in 1u32..=100_000,
                (min_txid, max_txid) in txid_range_strategy(),
                timestamp in -1_000_000i64..=1_000_000_000_000i64,
            ) {
                let header = LtxHeader {
                    magic: LTX_MAGIC,
                    flags,
                    page_size,
                    commit,
                    min_txid,
                    max_txid,
                    timestamp,
                    pre_apply_checksum: 0,
                    wal_offset: 0,
                    wal_size: 0,
                    wal_salt1: 0,
                    wal_salt2: 0,
                    node_id: 0,
                };
                let bytes = header.to_bytes();
                let parsed = LtxHeader::from_bytes(&bytes).unwrap();
                prop_assert_eq!(parsed.magic, LTX_MAGIC);
                prop_assert_eq!(parsed.flags, flags);
                prop_assert_eq!(parsed.page_size, page_size);
                prop_assert_eq!(parsed.commit, commit);
                prop_assert_eq!(parsed.min_txid, min_txid);
                prop_assert_eq!(parsed.max_txid, max_txid);
                prop_assert_eq!(parsed.timestamp, timestamp);
            }

            /// LTX write -> read roundtrip for arbitrary pages.
            #[test]
            fn write_read_roundtrip(
                page_size in page_size_strategy(),
                (min_txid, max_txid) in txid_range_strategy(),
                num_pages in 0usize..=10,
                fill_byte in 0u8..=255,
            ) {
                let commit = num_pages as u32;
                let header = LtxHeader {
                    magic: LTX_MAGIC,
                    flags: 0,
                    page_size,
                    commit,
                    min_txid,
                    max_txid,
                    timestamp: 0,
                    pre_apply_checksum: 0,
                    wal_offset: 0,
                    wal_size: 0,
                    wal_salt1: 0,
                    wal_salt2: 0,
                    node_id: 0,
                };

                // Write
                let mut buf = Vec::new();
                let mut writer = LtxWriter::new(&mut buf, header).unwrap();
                for pgno in 1..=num_pages as u32 {
                    let data = vec![fill_byte; page_size as usize];
                    writer.write_page(pgno, &data).unwrap();
                }
                let trailer = writer.finish(0).unwrap();

                // Read
                let mut reader = LtxReader::new(buf.as_slice()).unwrap();
                prop_assert_eq!(reader.header().page_size, page_size);
                prop_assert_eq!(reader.header().min_txid, min_txid);
                prop_assert_eq!(reader.header().max_txid, max_txid);

                for pgno in 1..=num_pages as u32 {
                    let page = reader.read_page().unwrap().unwrap();
                    prop_assert_eq!(page.page_no, pgno);
                    prop_assert_eq!(page.data.len(), page_size as usize);
                    prop_assert!(page.data.iter().all(|&b| b == fill_byte));
                }
                prop_assert!(reader.read_page().unwrap().is_none());

                // Verify checksum
                let verified = reader.verify().unwrap();
                prop_assert_eq!(verified.file_checksum, trailer.file_checksum);
            }

            /// Compaction preserves latest page data.
            #[test]
            fn compaction_preserves_latest(
                page_size in page_size_strategy(),
                fill1 in 0u8..=127,
                fill2 in 128u8..=255,
            ) {
                let ltx1 = make_ltx(page_size, 1, 1, &[(1, fill1), (2, fill1)]);
                let ltx2 = make_ltx(page_size, 2, 2, &[(2, fill2)]);

                let r1 = LtxReader::new(ltx1.as_slice()).unwrap();
                let r2 = LtxReader::new(ltx2.as_slice()).unwrap();

                let mut output = Vec::new();
                compact(&mut [r1, r2], &mut output).unwrap();

                let mut reader = LtxReader::new(output.as_slice()).unwrap();
                let p1 = reader.read_page().unwrap().unwrap();
                prop_assert_eq!(p1.page_no, 1);
                prop_assert_eq!(p1.data[0], fill1);

                let p2 = reader.read_page().unwrap().unwrap();
                prop_assert_eq!(p2.page_no, 2);
                prop_assert_eq!(p2.data[0], fill2); // latest wins

                prop_assert!(reader.read_page().unwrap().is_none());
            }

            /// Filename roundtrip for arbitrary TXIDs.
            #[test]
            fn filename_roundtrip(
                (min, max) in txid_range_strategy()
            ) {
                let name = format_filename(min, max);
                let (parsed_min, parsed_max) = parse_filename(&name).unwrap();
                prop_assert_eq!(parsed_min, min);
                prop_assert_eq!(parsed_max, max);
            }
        }

        /// Malformed LTX data should not panic (fuzz-like test).
        #[test]
        fn malformed_data_no_panic() {
            // Empty
            assert!(LtxReader::new(&[][..]).is_err());

            // Too short
            assert!(LtxReader::new(&[0u8; 50][..]).is_err());

            // Wrong magic
            let mut bad = LtxHeader {
                magic: LTX_MAGIC,
                flags: 0,
                page_size: 4096,
                commit: 1,
                min_txid: 1,
                max_txid: 1,
                timestamp: 0,
                pre_apply_checksum: 0,
                wal_offset: 0,
                wal_size: 0,
                wal_salt1: 0,
                wal_salt2: 0,
                node_id: 0,
            }
            .to_bytes();
            bad[0] = 0xFF;
            assert!(LtxReader::new(&bad[..]).is_err());

            // Valid header but truncated page data
            let header = LtxHeader {
                magic: LTX_MAGIC,
                flags: 0,
                page_size: 4096,
                commit: 1,
                min_txid: 1,
                max_txid: 1,
                timestamp: 0,
                pre_apply_checksum: 0,
                wal_offset: 0,
                wal_size: 0,
                wal_salt1: 0,
                wal_salt2: 0,
                node_id: 0,
            };
            let mut buf = header.to_bytes().to_vec();
            // Add a page header but truncate the data
            buf.extend_from_slice(&1u32.to_be_bytes()); // pgno
            buf.extend_from_slice(&PAGE_HEADER_FLAG_SIZE.to_be_bytes()); // flags
            buf.extend_from_slice(&100u32.to_be_bytes()); // compressed size
            buf.extend_from_slice(&[0xAA; 10]); // only 10 bytes, need 100
            let mut reader = LtxReader::new(buf.as_slice()).unwrap();
            assert!(reader.read_page().is_err());
        }
    }
}
