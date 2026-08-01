use bytes::BytesMut;

use crate::infrastructure::protocol::MAX_PROTOCOL_FRAME_BYTES;
use crate::shared::engine_target::EngineTarget;
use crate::shared::error::{KvError, KvResult};

pub const V2_MAGIC: [u8; 4] = *b"UKV2";
pub const V2_VERSION: u8 = 2;
pub const V2_HEADER_BYTES: usize = 24;
pub const V2_MAX_PAYLOAD_BYTES: usize = MAX_PROTOCOL_FRAME_BYTES - V2_HEADER_BYTES;
pub const V2_MAX_PIPELINE_OPS: usize = 4_096;
pub const V2_MAX_PIPELINE_BYTES: usize = 16 * 1024 * 1024;

const MAGIC_RANGE: std::ops::Range<usize> = 0..4;
const VERSION_INDEX: usize = 4;
const TARGET_INDEX: usize = 5;
const FLAGS_RANGE: std::ops::Range<usize> = 6..8;
const REQUEST_ID_RANGE: std::ops::Range<usize> = 8..16;
const PAYLOAD_LENGTH_RANGE: std::ops::Range<usize> = 16..20;
const PAYLOAD_CRC_RANGE: std::ops::Range<usize> = 20..24;
const SUPPORTED_FLAGS: u16 = 0;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct V2EnvelopeRef<'frame> {
    pub target: EngineTarget,
    pub request_id: u64,
    pub flags: u16,
    pub payload: &'frame [u8],
}

pub fn is_v2_envelope(frame: &[u8]) -> bool {
    frame.starts_with(&V2_MAGIC)
}

pub fn encode_v2_envelope(
    target: EngineTarget,
    request_id: u64,
    flags: u16,
    payload: &[u8],
    output: &mut BytesMut,
) -> KvResult<()> {
    validate_request_id(request_id)?;
    validate_flags(flags)?;
    if payload.len() > V2_MAX_PAYLOAD_BYTES {
        return Err(KvError::ProtocolPayloadTooLarge {
            actual: payload.len(),
            maximum: V2_MAX_PAYLOAD_BYTES,
        });
    }
    let payload_length = payload.len() as u32;
    let payload_crc = crc32fast::hash(payload);

    output.clear();
    output.reserve(V2_HEADER_BYTES.saturating_add(payload.len()));
    output.extend_from_slice(&V2_MAGIC);
    output.extend_from_slice(&[V2_VERSION, target.as_u8()]);
    output.extend_from_slice(&flags.to_le_bytes());
    output.extend_from_slice(&request_id.to_le_bytes());
    output.extend_from_slice(&payload_length.to_le_bytes());
    output.extend_from_slice(&payload_crc.to_le_bytes());
    output.extend_from_slice(payload);
    Ok(())
}

pub fn decode_v2_envelope(frame: &[u8]) -> KvResult<V2EnvelopeRef<'_>> {
    if frame.len() > MAX_PROTOCOL_FRAME_BYTES {
        return Err(KvError::ProtocolPayloadTooLarge {
            actual: frame.len(),
            maximum: MAX_PROTOCOL_FRAME_BYTES,
        });
    }
    if frame.len() < V2_HEADER_BYTES {
        return Err(KvError::ProtocolFrameTooShort {
            actual: frame.len(),
            minimum: V2_HEADER_BYTES,
        });
    }
    if frame[MAGIC_RANGE] != V2_MAGIC {
        return Err(KvError::Protocol("invalid protocol v2 magic"));
    }

    let version = frame[VERSION_INDEX];
    if version != V2_VERSION {
        return Err(KvError::UnsupportedProtocolVersion { version });
    }
    let target_id = frame[TARGET_INDEX];
    let target =
        EngineTarget::from_u8(target_id).ok_or(KvError::UnknownEngineTarget { target_id })?;
    let flags = read_u16(frame, FLAGS_RANGE);
    validate_flags(flags)?;
    let request_id = read_u64(frame, REQUEST_ID_RANGE);
    validate_request_id(request_id)?;

    let declared_length = read_u32(frame, PAYLOAD_LENGTH_RANGE) as usize;
    let actual_length = frame.len().saturating_sub(V2_HEADER_BYTES);
    if declared_length != actual_length {
        return Err(KvError::ProtocolPayloadLengthMismatch {
            declared: declared_length,
            actual: actual_length,
        });
    }
    let expected_crc = read_u32(frame, PAYLOAD_CRC_RANGE);
    let payload = &frame[V2_HEADER_BYTES..];
    let actual_crc = crc32fast::hash(payload);
    if expected_crc != actual_crc {
        return Err(KvError::ProtocolChecksumMismatch {
            expected: expected_crc,
            actual: actual_crc,
        });
    }

    Ok(V2EnvelopeRef {
        target,
        request_id,
        flags,
        payload,
    })
}

fn validate_request_id(request_id: u64) -> KvResult<()> {
    if request_id == 0 {
        return Err(KvError::ProtocolRequestIdZero);
    }
    Ok(())
}

fn validate_flags(flags: u16) -> KvResult<()> {
    if flags != SUPPORTED_FLAGS {
        return Err(KvError::UnsupportedProtocolFlags { flags });
    }
    Ok(())
}

fn read_u16(frame: &[u8], range: std::ops::Range<usize>) -> u16 {
    u16::from_le_bytes([frame[range.start], frame[range.start + 1]])
}

fn read_u32(frame: &[u8], range: std::ops::Range<usize>) -> u32 {
    u32::from_le_bytes([
        frame[range.start],
        frame[range.start + 1],
        frame[range.start + 2],
        frame[range.start + 3],
    ])
}

fn read_u64(frame: &[u8], range: std::ops::Range<usize>) -> u64 {
    u64::from_le_bytes([
        frame[range.start],
        frame[range.start + 1],
        frame[range.start + 2],
        frame[range.start + 3],
        frame[range.start + 4],
        frame[range.start + 5],
        frame[range.start + 6],
        frame[range.start + 7],
    ])
}

#[cfg(test)]
mod tests {
    use bytes::BytesMut;
    #[cfg(not(miri))]
    use proptest::prelude::*;

    use super::{
        MAX_PROTOCOL_FRAME_BYTES, V2_HEADER_BYTES, V2_MAGIC, V2_MAX_PAYLOAD_BYTES, V2_VERSION,
        decode_v2_envelope, encode_v2_envelope, is_v2_envelope,
    };
    use crate::shared::engine_target::EngineTarget;
    use crate::shared::error::KvError;

    #[test]
    fn v2_envelope_roundtrip_preserves_borrowed_payload_and_stable_header() {
        assert_eq!(
            V2_MAX_PAYLOAD_BYTES,
            MAX_PROTOCOL_FRAME_BYTES - V2_HEADER_BYTES
        );
        assert_eq!(EngineTarget::Warm.as_str(), "warm");
        assert_eq!(EngineTarget::Warm.to_string(), "warm");
        assert!(!is_v2_envelope(b"UKV1"));

        let mut encoded = BytesMut::new();
        encode_v2_envelope(
            EngineTarget::Warm,
            0x0102_0304_0506_0708,
            0,
            b"payload",
            &mut encoded,
        )
        .expect("encode v2 envelope");

        assert!(is_v2_envelope(encoded.as_ref()));
        assert_eq!(&encoded[..4], &V2_MAGIC);
        assert_eq!(encoded[4], V2_VERSION);
        assert_eq!(encoded[5], EngineTarget::Warm.as_u8());
        assert_eq!(encoded.len(), V2_HEADER_BYTES + b"payload".len());

        let decoded = decode_v2_envelope(encoded.as_ref()).expect("decode v2 envelope");
        assert_eq!(decoded.target, EngineTarget::Warm);
        assert_eq!(decoded.request_id, 0x0102_0304_0506_0708);
        assert_eq!(decoded.flags, 0);
        assert_eq!(decoded.payload, b"payload");
        assert_eq!(
            decoded.payload.as_ptr(),
            encoded[V2_HEADER_BYTES..].as_ptr()
        );

        let mut header_only = BytesMut::new();
        encode_v2_envelope(EngineTarget::Hot, 1, 0, b"", &mut header_only)
            .expect("empty payload envelope");
        assert_eq!(header_only.len(), V2_HEADER_BYTES);
        assert_eq!(
            decode_v2_envelope(&header_only)
                .expect("header-only v2 frame must be accepted")
                .payload,
            b""
        );
    }

    #[test]
    fn v2_encoder_rejects_invalid_fields_without_leaving_stale_output() {
        let mut output = BytesMut::from(&b"unchanged"[..]);
        assert!(matches!(
            encode_v2_envelope(EngineTarget::Hot, 0, 0, b"value", &mut output),
            Err(KvError::ProtocolRequestIdZero)
        ));
        assert_eq!(output.as_ref(), b"unchanged");
        assert!(matches!(
            encode_v2_envelope(EngineTarget::Hot, 1, 1, b"value", &mut output),
            Err(KvError::UnsupportedProtocolFlags { flags: 1 })
        ));
        assert_eq!(output.as_ref(), b"unchanged");

        let maximum = vec![0_u8; V2_MAX_PAYLOAD_BYTES];
        let mut maximum_frame = BytesMut::new();
        encode_v2_envelope(EngineTarget::Hot, 1, 0, &maximum, &mut maximum_frame)
            .expect("maximum v2 payload must be accepted");
        assert_eq!(maximum_frame.len(), MAX_PROTOCOL_FRAME_BYTES);
        assert_eq!(
            decode_v2_envelope(&maximum_frame)
                .expect("maximum v2 frame must be accepted")
                .payload
                .len(),
            V2_MAX_PAYLOAD_BYTES
        );

        let oversized = vec![0_u8; V2_MAX_PAYLOAD_BYTES + 1];
        assert!(matches!(
            encode_v2_envelope(EngineTarget::Hot, 1, 0, &oversized, &mut output),
            Err(KvError::ProtocolPayloadTooLarge {
                actual,
                maximum
            }) if actual == V2_MAX_PAYLOAD_BYTES + 1 && maximum == V2_MAX_PAYLOAD_BYTES
        ));
        let oversized_frame = vec![0_u8; MAX_PROTOCOL_FRAME_BYTES + 1];
        assert!(matches!(
            decode_v2_envelope(&oversized_frame),
            Err(KvError::ProtocolPayloadTooLarge {
                actual,
                maximum
            }) if actual == MAX_PROTOCOL_FRAME_BYTES + 1 && maximum == MAX_PROTOCOL_FRAME_BYTES
        ));
        assert_eq!(output.as_ref(), b"unchanged");
    }

    #[test]
    fn v2_decoder_rejects_every_header_and_integrity_boundary() {
        assert!(!is_v2_envelope(b"UKV"));
        assert!(matches!(
            decode_v2_envelope(b"UKV"),
            Err(KvError::ProtocolFrameTooShort { .. })
        ));

        let mut valid = BytesMut::new();
        encode_v2_envelope(EngineTarget::Cold, 9, 0, b"value", &mut valid).expect("valid envelope");

        let mut invalid_magic = valid.clone();
        invalid_magic[0] ^= 1;
        assert!(matches!(
            decode_v2_envelope(&invalid_magic),
            Err(KvError::Protocol("invalid protocol v2 magic"))
        ));

        let mut invalid_version = valid.clone();
        invalid_version[4] = V2_VERSION + 1;
        assert!(matches!(
            decode_v2_envelope(&invalid_version),
            Err(KvError::UnsupportedProtocolVersion { .. })
        ));

        let mut invalid_target = valid.clone();
        invalid_target[5] = 0;
        assert!(matches!(
            decode_v2_envelope(&invalid_target),
            Err(KvError::UnknownEngineTarget { target_id: 0 })
        ));

        let mut invalid_flags = valid.clone();
        invalid_flags[7] = 1;
        assert!(matches!(
            decode_v2_envelope(&invalid_flags),
            Err(KvError::UnsupportedProtocolFlags { flags: 0x0100 })
        ));

        let mut zero_request = valid.clone();
        zero_request[8..16].fill(0);
        assert!(matches!(
            decode_v2_envelope(&zero_request),
            Err(KvError::ProtocolRequestIdZero)
        ));

        let mut short_payload = valid.clone();
        short_payload.truncate(short_payload.len() - 1);
        assert!(matches!(
            decode_v2_envelope(&short_payload),
            Err(KvError::ProtocolPayloadLengthMismatch { .. })
        ));

        let mut corrupt_payload = valid.clone();
        *corrupt_payload.last_mut().expect("payload byte") ^= 1;
        assert!(matches!(
            decode_v2_envelope(&corrupt_payload),
            Err(KvError::ProtocolChecksumMismatch { .. })
        ));
    }

    #[cfg(not(miri))]
    proptest! {
        #[test]
        fn arbitrary_v2_frames_never_panic(frame in proptest::collection::vec(any::<u8>(), 0..4096)) {
            drop(decode_v2_envelope(&frame));
        }
    }

    #[cfg(miri)]
    #[test]
    fn arbitrary_v2_frames_never_panic_miri_smoke() {
        drop(decode_v2_envelope(&[0_u8; V2_HEADER_BYTES]));
    }
}
