#![no_main]

use libfuzzer_sys::fuzz_target;
use ultra_kv::infrastructure::protocol::{decode, decode_v2_envelope};
use ultra_kv::{BorrowedEngineRequest, EngineResponse};

fuzz_target!(|data: &[u8]| {
    if let Ok(envelope) = decode_v2_envelope(data) {
        let _ = decode::<BorrowedEngineRequest<'_>>(envelope.payload);
        let _ = decode::<EngineResponse>(envelope.payload);
    }
});
