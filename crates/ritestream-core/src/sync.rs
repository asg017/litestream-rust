//! WAL-to-LTX sync pipeline.
//!
//! Reads WAL frames, generates LTX files, and coordinates with replicas.
//!
//! Ported from: litestream/db.go (sync, writeLTXFromWAL, writeLTXFromDB)

use std::collections::BTreeMap;
use std::io::Cursor;
use std::path::Path;

use ritestream_ltx::{LtxHeader, LtxWriter, HEADER_FLAG_NO_CHECKSUM, LTX_MAGIC, TXID};
use ritestream_wal::WalReader;

use crate::db::Error;

/// Information about a sync operation's starting state.
///
/// Determines whether to do an incremental sync or full snapshot.
///
/// Ported from: litestream/db.go syncInfo
#[derive(Debug, Clone)]
pub struct SyncInfo {
    /// WAL byte offset to start reading from.
    pub offset: u64,
    /// WAL salt1 for frame validation.
    pub salt1: u32,
    /// WAL salt2 for frame validation.
    pub salt2: u32,
    /// If true, capture all pages (full snapshot).
    pub snapshotting: bool,
    /// Debug reason for snapshot.
    pub reason: String,
}

/// Result of generating an LTX file from WAL frames.
#[derive(Debug)]
pub struct SyncResult {
    /// The generated LTX file data.
    pub ltx_data: Vec<u8>,
    /// Transaction ID assigned to this LTX file.
    pub txid: TXID,
    /// Number of pages in the LTX file.
    pub page_count: u32,
    /// Database commit size (total pages) after this transaction.
    pub commit: u32,
    /// WAL offset after this sync.
    pub final_offset: u64,
    /// WAL size covered by this LTX file.
    pub wal_size: u64,
}

/// Generate an LTX file from WAL frames (incremental mode).
///
/// Reads frames from the WAL starting at `info.offset`, collects committed
/// pages, and writes them as an LTX file. Pages are deduplicated (latest
/// version wins) and sorted by page number.
///
/// Returns `Ok(None)` if no new committed frames are found.
///
/// Ported from: litestream/db.go writeLTXFromWAL
pub fn generate_ltx_from_wal(
    wal_data: &[u8],
    txid: TXID,
    page_size: u32,
    timestamp_ms: i64,
) -> crate::db::Result<Option<SyncResult>> {
    if wal_data.len() < ritestream_sqlite::WAL_HEADER_SIZE {
        return Ok(None);
    }

    let mut reader = WalReader::new(Cursor::new(wal_data)).map_err(Error::Wal)?;
    let wal_header = *reader.header();

    // Build page map: collect all committed frames
    // Track pages within each transaction; only include committed ones
    let mut committed_pages: BTreeMap<u32, Vec<u8>> = BTreeMap::new();
    let mut pending_pages: BTreeMap<u32, Vec<u8>> = BTreeMap::new();
    let mut commit = 0u32;

    while let Some(frame) = reader.read_frame().map_err(Error::Wal)? {
        pending_pages.insert(frame.page_no, frame.data);

        if frame.commit > 0 {
            // Transaction committed — merge pending into committed
            committed_pages.append(&mut pending_pages);
            commit = frame.commit;
        }
    }

    if committed_pages.is_empty() {
        return Ok(None);
    }

    // Generate LTX file
    let header = LtxHeader {
        magic: LTX_MAGIC,
        flags: HEADER_FLAG_NO_CHECKSUM,
        page_size,
        commit,
        min_txid: txid,
        max_txid: txid,
        timestamp: timestamp_ms,
        pre_apply_checksum: 0,
        wal_offset: ritestream_sqlite::WAL_HEADER_SIZE as i64,
        wal_size: wal_data.len() as i64 - ritestream_sqlite::WAL_HEADER_SIZE as i64,
        wal_salt1: wal_header.salt1,
        wal_salt2: wal_header.salt2,
        node_id: 0,
    };

    let mut ltx_buf = Vec::new();
    let mut writer = LtxWriter::new(&mut ltx_buf, header).map_err(Error::Ltx)?;
    let page_count = committed_pages.len() as u32;

    for (pgno, data) in &committed_pages {
        writer.write_page(*pgno, data).map_err(Error::Ltx)?;
    }
    writer.finish(0).map_err(Error::Ltx)?;

    Ok(Some(SyncResult {
        ltx_data: ltx_buf,
        txid,
        page_count,
        commit,
        final_offset: wal_data.len() as u64,
        wal_size: wal_data.len() as u64 - ritestream_sqlite::WAL_HEADER_SIZE as u64,
    }))
}

/// Generate an LTX file from a full database snapshot.
///
/// Reads all pages from the database file and writes them as an LTX file.
/// Used when WAL continuity is broken (salt mismatch, first sync, etc.).
///
/// Ported from: litestream/db.go writeLTXFromDB
pub fn generate_ltx_from_db(
    db_data: &[u8],
    page_size: u32,
    txid: TXID,
    timestamp_ms: i64,
) -> crate::db::Result<Option<SyncResult>> {
    if db_data.is_empty() || page_size == 0 {
        return Ok(None);
    }

    let page_count = db_data.len() as u32 / page_size;
    if page_count == 0 {
        return Ok(None);
    }

    let header = LtxHeader {
        magic: LTX_MAGIC,
        flags: HEADER_FLAG_NO_CHECKSUM,
        page_size,
        commit: page_count,
        min_txid: txid,
        max_txid: txid,
        timestamp: timestamp_ms,
        pre_apply_checksum: 0,
        wal_offset: 0,
        wal_size: 0,
        wal_salt1: 0,
        wal_salt2: 0,
        node_id: 0,
    };

    let mut ltx_buf = Vec::new();
    let mut writer = LtxWriter::new(&mut ltx_buf, header).map_err(Error::Ltx)?;

    for pgno in 1..=page_count {
        let offset = ((pgno - 1) * page_size) as usize;
        let end = offset + page_size as usize;
        if end > db_data.len() {
            break;
        }
        // Skip lock page
        if ritestream_sqlite::is_lock_page(pgno, page_size) {
            continue;
        }
        writer
            .write_page(pgno, &db_data[offset..end])
            .map_err(Error::Ltx)?;
    }

    // NoChecksum flag: post-apply checksum must be 0 (matches Go litestream behavior)
    writer.finish(0).map_err(Error::Ltx)?;

    Ok(Some(SyncResult {
        ltx_data: ltx_buf,
        txid,
        page_count,
        commit: page_count,
        final_offset: 0,
        wal_size: 0,
    }))
}

/// Restore a database from LTX files downloaded from a replica.
///
/// Applies pages from each LTX file to the output database file.
/// LTX files must be applied in TXID order.
///
/// Ported from: litestream/replica.go applyLTXFile
pub fn apply_ltx_to_db(
    ltx_data: &[u8],
    db_data: &mut Vec<u8>,
    page_size: u32,
) -> crate::db::Result<()> {
    let mut reader = ritestream_ltx::LtxReader::new(ltx_data).map_err(Error::Ltx)?;
    let commit = reader.header().commit;

    while let Some(page) = reader.read_page().map_err(Error::Ltx)? {
        let offset = ((page.page_no - 1) as usize) * page_size as usize;
        let end = offset + page_size as usize;

        // Grow database if needed
        if end > db_data.len() {
            db_data.resize(end, 0);
        }

        db_data[offset..end].copy_from_slice(&page.data);
    }

    // Truncate to commit size
    if commit > 0 {
        let final_size = commit as usize * page_size as usize;
        db_data.truncate(final_size);
    }

    Ok(())
}

/// Restore a database by downloading and applying all LTX files from a replica.
///
/// Downloads LTX files in order from the storage backend and applies them
/// to build a complete database. The `on_progress` callback is invoked with
/// `(file_index, total_files, cumulative_bytes_downloaded, total_bytes)` as
/// chunks arrive, giving consumers smooth byte-level progress.
///
/// Ported from: litestream/replica.go Restore
pub async fn restore_from_replica<F>(
    client: &dyn ritestream_storage::ReplicaClient,
    output: &Path,
    page_size: u32,
    on_progress: F,
) -> crate::db::Result<()>
where
    F: Fn(usize, usize, u64, u64) + Send + Sync,
{
    // List all L0 files
    let files = client
        .ltx_files(0, 0, false)
        .await
        .map_err(Error::Storage)?;

    if files.is_empty() {
        return Err(Error::Other("no LTX files found on replica".to_string()));
    }

    let total_bytes: u64 = files.iter().map(|f| f.size).sum();
    on_progress(0, files.len(), 0, total_bytes);

    let mut db_data = Vec::new();
    let cumulative_downloaded = std::sync::atomic::AtomicU64::new(0);

    // Apply each LTX file in order
    for (i, file) in files.iter().enumerate() {
        let ltx_data = client
            .open_ltx_file_streaming(file.level, file.min_txid, file.max_txid, &|chunk_bytes| {
                let new = cumulative_downloaded
                    .fetch_add(chunk_bytes as u64, std::sync::atomic::Ordering::Relaxed)
                    + chunk_bytes as u64;
                on_progress(i, files.len(), new, total_bytes);
            })
            .await
            .map_err(Error::Storage)?;

        // Detect page size from first LTX file if not provided
        let ps = if page_size > 0 {
            page_size
        } else if ltx_data.len() >= ritestream_ltx::LTX_HEADER_SIZE {
            let mut hdr_buf = [0u8; ritestream_ltx::LTX_HEADER_SIZE];
            hdr_buf.copy_from_slice(&ltx_data[..ritestream_ltx::LTX_HEADER_SIZE]);
            match ritestream_ltx::LtxHeader::from_bytes(&hdr_buf) {
                Ok(h) => h.page_size,
                Err(_) => 4096, // fallback
            }
        } else {
            4096
        };

        apply_ltx_to_db(&ltx_data, &mut db_data, ps)?;
    }

    // Write restored database to output path
    tokio::fs::write(output, &db_data)
        .await
        .map_err(Error::Io)?;

    tracing::info!(
        output = %output.display(),
        files = files.len(),
        size = db_data.len(),
        "database restored from replica"
    );

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Create a minimal valid WAL with committed frames.
    fn make_wal(page_size: u32, frames: &[(u32, u32, u8)]) -> Vec<u8> {
        let magic = ritestream_sqlite::WAL_MAGIC_LE;
        let salt1 = 0xDEAD_BEEF_u32;
        let salt2 = 0xCAFE_BABE_u32;

        let mut buf = Vec::new();
        let mut hdr = [0u8; ritestream_sqlite::WAL_HEADER_SIZE];
        hdr[0..4].copy_from_slice(&magic.to_be_bytes());
        hdr[4..8].copy_from_slice(&ritestream_sqlite::WAL_VERSION.to_be_bytes());
        hdr[8..12].copy_from_slice(&page_size.to_be_bytes());
        hdr[12..16].copy_from_slice(&0u32.to_be_bytes());
        hdr[16..20].copy_from_slice(&salt1.to_be_bytes());
        hdr[20..24].copy_from_slice(&salt2.to_be_bytes());

        let (ck0, ck1) = ritestream_sqlite::wal_checksum(&hdr[..24], 0, 0, true);
        hdr[24..28].copy_from_slice(&ck0.to_be_bytes());
        hdr[28..32].copy_from_slice(&ck1.to_be_bytes());
        buf.extend_from_slice(&hdr);

        let mut running_ck = (ck0, ck1);

        for &(page_no, commit, fill) in frames {
            let mut frame_hdr = [0u8; ritestream_sqlite::WAL_FRAME_HEADER_SIZE];
            frame_hdr[0..4].copy_from_slice(&page_no.to_be_bytes());
            frame_hdr[4..8].copy_from_slice(&commit.to_be_bytes());
            frame_hdr[8..12].copy_from_slice(&salt1.to_be_bytes());
            frame_hdr[12..16].copy_from_slice(&salt2.to_be_bytes());

            let page_data = vec![fill; page_size as usize];

            let (s0, s1) =
                ritestream_sqlite::wal_checksum(&frame_hdr[..8], running_ck.0, running_ck.1, true);
            let (s0, s1) = ritestream_sqlite::wal_checksum(&page_data, s0, s1, true);
            frame_hdr[16..20].copy_from_slice(&s0.to_be_bytes());
            frame_hdr[20..24].copy_from_slice(&s1.to_be_bytes());
            running_ck = (s0, s1);

            buf.extend_from_slice(&frame_hdr);
            buf.extend_from_slice(&page_data);
        }

        buf
    }

    #[test]
    fn test_generate_ltx_from_wal_simple() {
        // WAL with two pages, committed together
        let wal = make_wal(512, &[(1, 0, 0xAA), (2, 2, 0xBB)]);
        let result = generate_ltx_from_wal(&wal, 1, 512, 1000).unwrap().unwrap();

        assert_eq!(result.txid, 1);
        assert_eq!(result.page_count, 2);
        assert_eq!(result.commit, 2);

        // Verify LTX content
        let mut reader = ritestream_ltx::LtxReader::new(result.ltx_data.as_slice()).unwrap();
        assert_eq!(reader.header().min_txid, 1);
        assert_eq!(reader.header().max_txid, 1);
        assert_eq!(reader.header().commit, 2);

        let p1 = reader.read_page().unwrap().unwrap();
        assert_eq!(p1.page_no, 1);
        assert_eq!(p1.data[0], 0xAA);

        let p2 = reader.read_page().unwrap().unwrap();
        assert_eq!(p2.page_no, 2);
        assert_eq!(p2.data[0], 0xBB);

        assert!(reader.read_page().unwrap().is_none());
    }

    #[test]
    fn test_generate_ltx_from_wal_no_commit() {
        // WAL with uncommitted frames (commit=0)
        let wal = make_wal(512, &[(1, 0, 0xAA), (2, 0, 0xBB)]);
        let result = generate_ltx_from_wal(&wal, 1, 512, 1000).unwrap();
        assert!(result.is_none()); // No committed data
    }

    #[test]
    fn test_generate_ltx_from_wal_deduplicates() {
        // Same page written twice in WAL, committed together
        let wal = make_wal(512, &[(1, 0, 0xAA), (1, 0, 0xBB), (2, 2, 0xCC)]);
        let result = generate_ltx_from_wal(&wal, 1, 512, 1000).unwrap().unwrap();

        assert_eq!(result.page_count, 2);

        let mut reader = ritestream_ltx::LtxReader::new(result.ltx_data.as_slice()).unwrap();
        let p1 = reader.read_page().unwrap().unwrap();
        assert_eq!(p1.page_no, 1);
        assert_eq!(p1.data[0], 0xBB); // Latest version wins
    }

    #[test]
    fn test_generate_ltx_from_db() {
        let page_size = 512u32;
        let mut db_data = vec![0u8; (page_size * 3) as usize];
        // Fill pages with distinct data
        for i in 0..page_size as usize {
            db_data[i] = 0x11;
            db_data[page_size as usize + i] = 0x22;
            db_data[2 * page_size as usize + i] = 0x33;
        }

        let result = generate_ltx_from_db(&db_data, page_size, 1, 1000)
            .unwrap()
            .unwrap();

        assert_eq!(result.txid, 1);
        assert_eq!(result.commit, 3);

        let mut reader = ritestream_ltx::LtxReader::new(result.ltx_data.as_slice()).unwrap();
        let p1 = reader.read_page().unwrap().unwrap();
        assert_eq!(p1.page_no, 1);
        assert_eq!(p1.data[0], 0x11);

        let p2 = reader.read_page().unwrap().unwrap();
        assert_eq!(p2.page_no, 2);
        assert_eq!(p2.data[0], 0x22);

        let p3 = reader.read_page().unwrap().unwrap();
        assert_eq!(p3.page_no, 3);
        assert_eq!(p3.data[0], 0x33);

        assert!(reader.read_page().unwrap().is_none());
    }

    #[test]
    fn test_generate_ltx_from_empty_db() {
        let result = generate_ltx_from_db(&[], 512, 1, 1000).unwrap();
        assert!(result.is_none());
    }

    #[test]
    fn test_apply_ltx_to_db() {
        let page_size = 512u32;

        // Create an LTX file with 2 pages
        let header = LtxHeader {
            magic: LTX_MAGIC,
            flags: 0,
            page_size,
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
        let mut ltx_buf = Vec::new();
        let mut writer = LtxWriter::new(&mut ltx_buf, header).unwrap();
        writer
            .write_page(1, &vec![0xAA; page_size as usize])
            .unwrap();
        writer
            .write_page(2, &vec![0xBB; page_size as usize])
            .unwrap();
        writer.finish(0).unwrap();

        // Apply to empty database
        let mut db_data = Vec::new();
        apply_ltx_to_db(&ltx_buf, &mut db_data, page_size).unwrap();

        assert_eq!(db_data.len(), (page_size * 2) as usize);
        assert_eq!(db_data[0], 0xAA);
        assert_eq!(db_data[page_size as usize], 0xBB);
    }

    #[test]
    fn test_apply_ltx_truncates() {
        let page_size = 512u32;

        // Start with a 4-page database
        let mut db_data = vec![0xFF; (page_size * 4) as usize];

        // Apply LTX that commits only 2 pages
        let header = LtxHeader {
            magic: LTX_MAGIC,
            flags: 0,
            page_size,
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
        let mut ltx_buf = Vec::new();
        let mut writer = LtxWriter::new(&mut ltx_buf, header).unwrap();
        writer
            .write_page(1, &vec![0xAA; page_size as usize])
            .unwrap();
        writer.finish(0).unwrap();

        apply_ltx_to_db(&ltx_buf, &mut db_data, page_size).unwrap();

        // Database should be truncated to 2 pages
        assert_eq!(db_data.len(), (page_size * 2) as usize);
        assert_eq!(db_data[0], 0xAA); // Page 1 updated
        assert_eq!(db_data[page_size as usize], 0xFF); // Page 2 unchanged
    }

    #[test]
    fn test_apply_multiple_ltx_files() {
        let page_size = 512u32;
        let mut db_data = Vec::new();

        // First LTX: pages 1 and 2
        let header1 = LtxHeader {
            magic: LTX_MAGIC,
            flags: 0,
            page_size,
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
        let mut ltx1 = Vec::new();
        let mut w1 = LtxWriter::new(&mut ltx1, header1).unwrap();
        w1.write_page(1, &vec![0x11; page_size as usize]).unwrap();
        w1.write_page(2, &vec![0x22; page_size as usize]).unwrap();
        w1.finish(0).unwrap();

        apply_ltx_to_db(&ltx1, &mut db_data, page_size).unwrap();
        assert_eq!(db_data.len(), (page_size * 2) as usize);

        // Second LTX: update page 2, add page 3
        let header2 = LtxHeader {
            magic: LTX_MAGIC,
            flags: 0,
            page_size,
            commit: 3,
            min_txid: 2,
            max_txid: 2,
            timestamp: 2000,
            pre_apply_checksum: 0,
            wal_offset: 0,
            wal_size: 0,
            wal_salt1: 0,
            wal_salt2: 0,
            node_id: 0,
        };
        let mut ltx2 = Vec::new();
        let mut w2 = LtxWriter::new(&mut ltx2, header2).unwrap();
        w2.write_page(2, &vec![0xBB; page_size as usize]).unwrap();
        w2.write_page(3, &vec![0x33; page_size as usize]).unwrap();
        w2.finish(0).unwrap();

        apply_ltx_to_db(&ltx2, &mut db_data, page_size).unwrap();
        assert_eq!(db_data.len(), (page_size * 3) as usize);
        assert_eq!(db_data[0], 0x11); // Page 1 unchanged
        assert_eq!(db_data[page_size as usize], 0xBB); // Page 2 updated
        assert_eq!(db_data[2 * page_size as usize], 0x33); // Page 3 new
    }
}
