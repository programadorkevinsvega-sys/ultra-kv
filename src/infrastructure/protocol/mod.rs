pub mod bincode_codec;
pub mod v2_envelope;

pub use bincode_codec::{
    MAX_PROTOCOL_FRAME_BYTES, PROTOCOL_ENVELOPE_RESERVE_BYTES, decode, encode, encode_into,
};
pub use v2_envelope::{
    V2_HEADER_BYTES, V2_MAGIC, V2_MAX_PAYLOAD_BYTES, V2_MAX_PIPELINE_BYTES, V2_MAX_PIPELINE_OPS,
    V2_VERSION, V2EnvelopeRef, decode_v2_envelope, encode_v2_envelope, is_v2_envelope,
};
