#![no_main]

use libfuzzer_sys::fuzz_target;
use ultra_kv::infrastructure::protocol::decode;
use ultra_kv::interfaces::dto::messages::{BorrowedRequest, Response};

fuzz_target!(|data: &[u8]| {
    let _ = decode::<BorrowedRequest<'_>>(data);
    let _ = decode::<Response>(data);
});
