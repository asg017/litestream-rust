#![no_main]

use libfuzzer_sys::fuzz_target;
use litestream_ltx::{LtxHeader, LTX_HEADER_SIZE};

fuzz_target!(|data: &[u8]| {
    // Try to parse arbitrary bytes as an LTX header.
    // Must never panic regardless of input.
    if data.len() < LTX_HEADER_SIZE {
        return;
    }
    let buf: &[u8; LTX_HEADER_SIZE] = data[..LTX_HEADER_SIZE].try_into().unwrap();
    if let Ok(header) = LtxHeader::from_bytes(buf) {
        // Roundtrip: to_bytes -> from_bytes should be consistent
        let bytes = header.to_bytes();
        let reparsed = LtxHeader::from_bytes(&bytes).unwrap();
        assert_eq!(header.magic, reparsed.magic);
        assert_eq!(header.page_size, reparsed.page_size);
        assert_eq!(header.min_txid, reparsed.min_txid);
        assert_eq!(header.max_txid, reparsed.max_txid);
    }
});
