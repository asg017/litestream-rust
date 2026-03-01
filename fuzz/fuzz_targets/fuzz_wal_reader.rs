#![no_main]

use libfuzzer_sys::fuzz_target;
use ritestream_wal::WalReader;
use std::io::Cursor;

fuzz_target!(|data: &[u8]| {
    // Try to parse arbitrary bytes as a WAL file.
    // Must never panic regardless of input.
    if let Ok(mut reader) = WalReader::new(Cursor::new(data)) {
        // Drain all frames
        while let Ok(Some(_frame)) = reader.read_frame() {}
    }
});
