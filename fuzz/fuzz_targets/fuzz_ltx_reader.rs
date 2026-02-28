#![no_main]

use libfuzzer_sys::fuzz_target;
use litestream_ltx::LtxReader;

fuzz_target!(|data: &[u8]| {
    // Try to parse arbitrary bytes as an LTX file.
    // Must never panic regardless of input.
    if let Ok(mut reader) = LtxReader::new(data) {
        // Drain all pages
        while let Ok(Some(_page)) = reader.read_page() {}
        // Try to verify (may fail, that's fine)
        let _ = reader.verify();
    }
});
