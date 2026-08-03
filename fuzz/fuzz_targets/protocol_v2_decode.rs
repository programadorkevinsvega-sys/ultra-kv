#![no_main]

use libfuzzer_sys::fuzz_target;
use ultra_kv::EngineTarget;
use ultra_kv::infrastructure::protocol::{
    V2Opcode, V2RequestMode, parse_v2_set_payload, try_decode_v2_request_header,
    try_decode_v2_response_header,
};

fuzz_target!(|data: &[u8]| {
    for mode in [
        V2RequestMode::Direct,
        V2RequestMode::Gateway(EngineTarget::Hot),
    ] {
        if let Ok(Some(header)) = try_decode_v2_request_header(data, mode)
            && header.frame_len <= data.len()
            && header.opcode == V2Opcode::Set
        {
            let payload = &data[mode.header_bytes()..header.frame_len];
            let _ = parse_v2_set_payload(payload);
        }
    }
    let _ = try_decode_v2_response_header(data);
});
