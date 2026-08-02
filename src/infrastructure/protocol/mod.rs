pub mod bincode_codec;
pub mod v1_envelope;

pub use bincode_codec::{
    MAX_PROTOCOL_FRAME_BYTES, PROTOCOL_ENVELOPE_RESERVE_BYTES, decode, encode, encode_into,
};
pub use v1_envelope::{
    V1_HEADER_BYTES, V1_MAGIC, V1_MAX_PAYLOAD_BYTES, V1_MAX_PIPELINE_BYTES, V1_MAX_PIPELINE_OPS,
    V1_VERSION, V1EnvelopeRef, decode_v1_envelope, encode_v1_envelope, is_v1_envelope,
};
