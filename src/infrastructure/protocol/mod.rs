pub mod bincode_codec;
pub mod v1_envelope;
pub mod v2;

pub use bincode_codec::{
    MAX_PROTOCOL_FRAME_BYTES, PROTOCOL_ENVELOPE_RESERVE_BYTES, decode, encode, encode_into,
};
pub use v1_envelope::{
    V1_HEADER_BYTES, V1_MAGIC, V1_MAX_PAYLOAD_BYTES, V1_MAX_PIPELINE_BYTES, V1_MAX_PIPELINE_OPS,
    V1_VERSION, V1EnvelopeRef, decode_v1_envelope, encode_v1_envelope, is_v1_envelope,
};
pub use v2::{
    V2_DIRECT_REQUEST_HEADER_BYTES, V2_GATEWAY_REQUEST_HEADER_BYTES, V2_MAX_PIPELINE_BYTES,
    V2_MAX_PIPELINE_OPS, V2_RESPONSE_HEADER_BYTES, V2_SET_PREFIX_BYTES, V2Opcode, V2RequestHeader,
    V2RequestMode, V2ResponseHeader, V2Status, append_v2_request_header, append_v2_response_header,
    append_v2_set_payload, parse_v2_set_payload, try_decode_v2_request_header,
    try_decode_v2_response_header,
};
