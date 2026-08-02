#![no_main]

use std::fs::write;

use libfuzzer_sys::fuzz_target;
use ultra_kv::infrastructure::disk::{BitcaskDiskRepository, BitcaskOptions};

fuzz_target!(|data: &[u8]| {
    let Ok(dir) = tempfile::tempdir() else {
        return;
    };
    let logical_path = dir.path().join("fuzz.log");
    let segment_path = dir.path().join("fuzz.log.segment.00000000000000000001");
    if write(segment_path, data).is_err() {
        return;
    }
    let options = BitcaskOptions {
        max_key_bytes: 256,
        max_value_bytes: 4_096,
        ..BitcaskOptions::default()
    };
    let _ = BitcaskDiskRepository::open_with_options(&logical_path, options);
});
