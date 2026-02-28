#![no_main]

use libfuzzer_sys::fuzz_target;
use litestream_ltx::{compact, LtxReader};

fuzz_target!(|data: &[u8]| {
    // Split the input into two halves and try to compact them.
    // Must never panic regardless of input.
    if data.len() < 200 {
        return;
    }
    let mid = data.len() / 2;
    let (a, b) = data.split_at(mid);

    let reader_a = match LtxReader::new(a) {
        Ok(r) => r,
        Err(_) => return,
    };
    let reader_b = match LtxReader::new(b) {
        Ok(r) => r,
        Err(_) => return,
    };

    let mut output = Vec::new();
    let _ = compact(&mut [reader_a, reader_b], &mut output);
});
