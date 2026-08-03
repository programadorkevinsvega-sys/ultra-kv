use bytes::{BufMut, BytesMut};

use crate::infrastructure::protocol::MAX_PROTOCOL_FRAME_BYTES;
use crate::shared::engine_target::EngineTarget;
use crate::shared::error::{KvError, KvResult};

pub const V2_DIRECT_REQUEST_HEADER_BYTES: usize = 13;
pub const V2_GATEWAY_REQUEST_HEADER_BYTES: usize = 14;
pub const V2_RESPONSE_HEADER_BYTES: usize = 13;
pub const V2_MAX_PIPELINE_OPS: usize = 4_096;
pub const V2_MAX_PIPELINE_BYTES: usize = 16 * 1024 * 1024;
pub const V2_SET_PREFIX_BYTES: usize = 13;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum V2Opcode {
    Get = 0x01,
    Set = 0x02,
    Del = 0x03,
    Exists = 0x04,
    Ping = 0x05,
    Stats = 0x06,
    DetailedStats = 0x07,
}

impl V2Opcode {
    pub const fn from_u8(value: u8) -> Option<Self> {
        match value {
            0x01 => Some(Self::Get),
            0x02 => Some(Self::Set),
            0x03 => Some(Self::Del),
            0x04 => Some(Self::Exists),
            0x05 => Some(Self::Ping),
            0x06 => Some(Self::Stats),
            0x07 => Some(Self::DetailedStats),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum V2Status {
    Ok = 0x00,
    NotFound = 0x01,
    Value = 0x02,
    False = 0x03,
    True = 0x04,
    Stats = 0x05,
    DetailedStats = 0x06,
    Error = 0xff,
}

impl V2Status {
    pub const fn from_u8(value: u8) -> Option<Self> {
        match value {
            0x00 => Some(Self::Ok),
            0x01 => Some(Self::NotFound),
            0x02 => Some(Self::Value),
            0x03 => Some(Self::False),
            0x04 => Some(Self::True),
            0x05 => Some(Self::Stats),
            0x06 => Some(Self::DetailedStats),
            0xff => Some(Self::Error),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum V2RequestMode {
    Direct,
    Gateway(EngineTarget),
}

impl V2RequestMode {
    pub const fn header_bytes(self) -> usize {
        match self {
            Self::Direct => V2_DIRECT_REQUEST_HEADER_BYTES,
            Self::Gateway(_) => V2_GATEWAY_REQUEST_HEADER_BYTES,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct V2RequestHeader {
    pub target: Option<EngineTarget>,
    pub opcode: V2Opcode,
    pub request_id: u64,
    pub payload_len: usize,
    pub frame_len: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct V2ResponseHeader {
    pub request_id: u64,
    pub status: V2Status,
    pub payload_len: usize,
    pub frame_len: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct V2SetPayload<'payload> {
    pub key: &'payload [u8],
    pub value: &'payload [u8],
    pub ttl_ms: Option<u64>,
}

pub fn append_v2_request_header(
    output: &mut BytesMut,
    mode: V2RequestMode,
    opcode: V2Opcode,
    request_id: u64,
    payload_len: usize,
) -> KvResult<()> {
    validate_request_id(request_id)?;
    validate_frame_len(mode.header_bytes(), payload_len)?;
    let payload_len = u32::try_from(payload_len).map_err(|_| KvError::ProtocolPayloadTooLarge {
        actual: payload_len,
        maximum: u32::MAX as usize,
    })?;

    output.reserve(mode.header_bytes());
    if let V2RequestMode::Gateway(target) = mode {
        output.put_u8(target.as_u8());
    }
    output.put_u8(opcode as u8);
    output.put_u64_le(request_id);
    output.put_u32_le(payload_len);
    Ok(())
}

pub fn append_v2_response_header(
    output: &mut BytesMut,
    request_id: u64,
    status: V2Status,
    payload_len: usize,
) -> KvResult<()> {
    validate_request_id(request_id)?;
    validate_frame_len(V2_RESPONSE_HEADER_BYTES, payload_len)?;
    let payload_len = u32::try_from(payload_len).map_err(|_| KvError::ProtocolPayloadTooLarge {
        actual: payload_len,
        maximum: u32::MAX as usize,
    })?;

    output.reserve(V2_RESPONSE_HEADER_BYTES);
    output.put_u64_le(request_id);
    output.put_u8(status as u8);
    output.put_u32_le(payload_len);
    Ok(())
}

pub fn try_decode_v2_request_header(
    frame: &[u8],
    mode: V2RequestMode,
) -> KvResult<Option<V2RequestHeader>> {
    let header_len = mode.header_bytes();
    if frame.len() < header_len {
        return Ok(None);
    }

    let (target, opcode_offset) = match mode {
        V2RequestMode::Direct => (None, 0),
        V2RequestMode::Gateway(_) => {
            let target_id = frame[0];
            let target = EngineTarget::from_u8(target_id)
                .ok_or(KvError::UnknownEngineTarget { target_id })?;
            (Some(target), 1)
        }
    };
    let opcode = V2Opcode::from_u8(frame[opcode_offset])
        .ok_or(KvError::Protocol("unknown native v2 opcode"))?;
    let request_id = read_u64(frame, opcode_offset + 1);
    validate_request_id(request_id)?;
    let payload_len = read_u32(frame, opcode_offset + 9) as usize;
    let frame_len = validate_frame_len(header_len, payload_len)?;
    Ok(Some(V2RequestHeader {
        target,
        opcode,
        request_id,
        payload_len,
        frame_len,
    }))
}

pub fn try_decode_v2_response_header(frame: &[u8]) -> KvResult<Option<V2ResponseHeader>> {
    if frame.len() < V2_RESPONSE_HEADER_BYTES {
        return Ok(None);
    }

    let request_id = read_u64(frame, 0);
    validate_request_id(request_id)?;
    let status = V2Status::from_u8(frame[8])
        .ok_or(KvError::Protocol("unknown native v2 response status"))?;
    let payload_len = read_u32(frame, 9) as usize;
    let frame_len = validate_frame_len(V2_RESPONSE_HEADER_BYTES, payload_len)?;
    Ok(Some(V2ResponseHeader {
        request_id,
        status,
        payload_len,
        frame_len,
    }))
}

pub fn append_v2_set_payload(
    output: &mut BytesMut,
    key: &[u8],
    value: &[u8],
    ttl_ms: Option<u64>,
) -> KvResult<usize> {
    let key_len = u32::try_from(key.len()).map_err(|_| KvError::ProtocolPayloadTooLarge {
        actual: key.len(),
        maximum: u32::MAX as usize,
    })?;
    let payload_len = V2_SET_PREFIX_BYTES
        .checked_add(key.len())
        .and_then(|len| len.checked_add(value.len()))
        .ok_or(KvError::Protocol("native v2 SET payload length overflow"))?;
    validate_frame_len(V2_DIRECT_REQUEST_HEADER_BYTES, payload_len)?;

    output.reserve(payload_len);
    output.put_u32_le(key_len);
    output.put_u8(u8::from(ttl_ms.is_some()));
    output.put_u64_le(ttl_ms.unwrap_or_default());
    output.extend_from_slice(key);
    output.extend_from_slice(value);
    Ok(payload_len)
}

pub fn parse_v2_set_payload(payload: &[u8]) -> KvResult<V2SetPayload<'_>> {
    if payload.len() < V2_SET_PREFIX_BYTES {
        return Err(KvError::Protocol("native v2 SET payload is too short"));
    }
    let key_len = read_u32(payload, 0) as usize;
    let key_end = V2_SET_PREFIX_BYTES
        .checked_add(key_len)
        .ok_or(KvError::Protocol("native v2 SET key length overflow"))?;
    if key_end > payload.len() {
        return Err(KvError::Protocol(
            "native v2 SET key length exceeds payload",
        ));
    }
    let ttl_ms = match payload[4] {
        0 => None,
        1 => Some(read_u64(payload, 5)),
        _ => {
            return Err(KvError::Protocol(
                "native v2 SET TTL presence flag must be 0 or 1",
            ));
        }
    };
    Ok(V2SetPayload {
        key: &payload[V2_SET_PREFIX_BYTES..key_end],
        value: &payload[key_end..],
        ttl_ms,
    })
}

fn validate_request_id(request_id: u64) -> KvResult<()> {
    if request_id == 0 {
        return Err(KvError::ProtocolRequestIdZero);
    }
    Ok(())
}

fn validate_frame_len(header_len: usize, payload_len: usize) -> KvResult<usize> {
    let frame_len = header_len
        .checked_add(payload_len)
        .ok_or(KvError::Protocol("native v2 frame length overflow"))?;
    if frame_len > MAX_PROTOCOL_FRAME_BYTES {
        return Err(KvError::ProtocolPayloadTooLarge {
            actual: frame_len,
            maximum: MAX_PROTOCOL_FRAME_BYTES,
        });
    }
    Ok(frame_len)
}

fn read_u32(frame: &[u8], offset: usize) -> u32 {
    u32::from_le_bytes(
        frame[offset..offset + 4]
            .try_into()
            .expect("checked v2 header"),
    )
}

fn read_u64(frame: &[u8], offset: usize) -> u64 {
    u64::from_le_bytes(
        frame[offset..offset + 8]
            .try_into()
            .expect("checked v2 header"),
    )
}

#[cfg(test)]
mod tests {
    use bytes::BytesMut;

    use super::{
        V2_DIRECT_REQUEST_HEADER_BYTES, V2_GATEWAY_REQUEST_HEADER_BYTES, V2_RESPONSE_HEADER_BYTES,
        V2_SET_PREFIX_BYTES, V2Opcode, V2RequestMode, V2Status, append_v2_request_header,
        append_v2_response_header, append_v2_set_payload, parse_v2_set_payload,
        try_decode_v2_request_header, try_decode_v2_response_header,
    };
    use crate::infrastructure::protocol::MAX_PROTOCOL_FRAME_BYTES;
    use crate::shared::engine_target::EngineTarget;
    use crate::shared::error::KvError;

    #[test]
    fn direct_and_gateway_headers_are_stable_and_self_delimiting() {
        let mut direct = BytesMut::new();
        append_v2_request_header(&mut direct, V2RequestMode::Direct, V2Opcode::Get, 7, 3)
            .expect("direct header");
        direct.extend_from_slice(b"key");
        assert_eq!(direct[0], 0x01);
        let decoded = try_decode_v2_request_header(&direct, V2RequestMode::Direct)
            .expect("decode direct")
            .expect("complete header");
        assert_eq!(decoded.target, None);
        assert_eq!(decoded.opcode, V2Opcode::Get);
        assert_eq!(decoded.request_id, 7);
        assert_eq!(decoded.payload_len, 3);
        assert_eq!(decoded.frame_len, V2_DIRECT_REQUEST_HEADER_BYTES + 3);

        let mut gateway = BytesMut::new();
        append_v2_request_header(
            &mut gateway,
            V2RequestMode::Gateway(EngineTarget::Warm),
            V2Opcode::Ping,
            9,
            0,
        )
        .expect("gateway header");
        assert_eq!(gateway[0], EngineTarget::Warm.as_u8());
        assert_eq!(gateway[1], V2Opcode::Ping as u8);
        let decoded =
            try_decode_v2_request_header(&gateway, V2RequestMode::Gateway(EngineTarget::Hot))
                .expect("decode gateway")
                .expect("complete gateway header");
        assert_eq!(decoded.target, Some(EngineTarget::Warm));
        assert_eq!(decoded.frame_len, V2_GATEWAY_REQUEST_HEADER_BYTES);
    }

    #[test]
    fn response_header_roundtrip_preserves_request_status_and_length() {
        let mut response = BytesMut::new();
        append_v2_response_header(&mut response, 11, V2Status::Value, 5).expect("response header");
        response.extend_from_slice(b"value");
        let decoded = try_decode_v2_response_header(&response)
            .expect("decode response")
            .expect("complete response");
        assert_eq!(decoded.request_id, 11);
        assert_eq!(decoded.status, V2Status::Value);
        assert_eq!(decoded.payload_len, 5);
        assert_eq!(decoded.frame_len, V2_RESPONSE_HEADER_BYTES + 5);
    }

    #[test]
    fn set_payload_borrows_key_and_value_and_preserves_optional_zero_ttl() {
        let mut payload = BytesMut::new();
        let len =
            append_v2_set_payload(&mut payload, b"key", b"value", Some(42)).expect("SET payload");
        assert_eq!(len, V2_SET_PREFIX_BYTES + 8);
        let decoded = parse_v2_set_payload(&payload).expect("decode SET payload");
        assert_eq!(decoded.key, b"key");
        assert_eq!(decoded.value, b"value");
        assert_eq!(decoded.ttl_ms, Some(42));
        assert_eq!(
            decoded.key.as_ptr(),
            payload[V2_SET_PREFIX_BYTES..].as_ptr()
        );

        payload.clear();
        append_v2_set_payload(&mut payload, b"k", b"", Some(0)).expect("SET with zero TTL");
        assert_eq!(
            parse_v2_set_payload(&payload)
                .expect("decode zero TTL")
                .ttl_ms,
            Some(0)
        );

        payload.clear();
        append_v2_set_payload(&mut payload, b"k", b"", None).expect("SET without TTL");
        assert_eq!(
            parse_v2_set_payload(&payload)
                .expect("decode no TTL")
                .ttl_ms,
            None
        );
    }

    #[test]
    fn malformed_or_oversized_v2_frames_fail_closed() {
        assert!(
            try_decode_v2_request_header(&[0; 12], V2RequestMode::Direct)
                .expect("partial")
                .is_none()
        );
        assert!(
            try_decode_v2_response_header(&[0; 12])
                .expect("partial response")
                .is_none()
        );

        let mut bad = [0_u8; V2_DIRECT_REQUEST_HEADER_BYTES];
        bad[0] = 0xfe;
        bad[1] = 1;
        assert!(matches!(
            try_decode_v2_request_header(&bad, V2RequestMode::Direct),
            Err(KvError::Protocol("unknown native v2 opcode"))
        ));
        bad[0] = V2Opcode::Get as u8;
        bad[1..9].fill(0);
        assert!(matches!(
            try_decode_v2_request_header(&bad, V2RequestMode::Direct),
            Err(KvError::ProtocolRequestIdZero)
        ));

        let mut oversized = BytesMut::new();
        assert!(matches!(
            append_v2_request_header(
                &mut oversized,
                V2RequestMode::Direct,
                V2Opcode::Get,
                1,
                MAX_PROTOCOL_FRAME_BYTES
            ),
            Err(KvError::ProtocolPayloadTooLarge { .. })
        ));
        assert!(parse_v2_set_payload(&[0; V2_SET_PREFIX_BYTES - 1]).is_err());
        let mut invalid_set = [0_u8; V2_SET_PREFIX_BYTES];
        invalid_set[..4].copy_from_slice(&1_u32.to_le_bytes());
        assert!(parse_v2_set_payload(&invalid_set).is_err());
        invalid_set[..4].fill(0);
        invalid_set[4] = 2;
        assert!(matches!(
            parse_v2_set_payload(&invalid_set),
            Err(KvError::Protocol(
                "native v2 SET TTL presence flag must be 0 or 1"
            ))
        ));

        let mut unknown_status = [0_u8; V2_RESPONSE_HEADER_BYTES];
        unknown_status[..8].copy_from_slice(&1_u64.to_le_bytes());
        unknown_status[8] = 0x80;
        assert!(matches!(
            try_decode_v2_response_header(&unknown_status),
            Err(KvError::Protocol("unknown native v2 response status"))
        ));

        let mut invalid_target = [0_u8; V2_GATEWAY_REQUEST_HEADER_BYTES];
        invalid_target[0] = 0;
        invalid_target[1] = V2Opcode::Ping as u8;
        invalid_target[2..10].copy_from_slice(&1_u64.to_le_bytes());
        assert!(matches!(
            try_decode_v2_request_header(
                &invalid_target,
                V2RequestMode::Gateway(EngineTarget::Hot)
            ),
            Err(KvError::UnknownEngineTarget { target_id: 0 })
        ));
    }

    #[test]
    fn every_opcode_and_status_has_a_stable_wire_value() {
        for (value, opcode) in [
            V2Opcode::Get,
            V2Opcode::Set,
            V2Opcode::Del,
            V2Opcode::Exists,
            V2Opcode::Ping,
            V2Opcode::Stats,
            V2Opcode::DetailedStats,
        ]
        .into_iter()
        .enumerate()
        {
            let value = u8::try_from(value + 1).expect("small opcode");
            assert_eq!(opcode as u8, value);
            assert_eq!(V2Opcode::from_u8(value), Some(opcode));
        }
        assert_eq!(V2Opcode::from_u8(0), None);

        for (value, status) in [
            V2Status::Ok,
            V2Status::NotFound,
            V2Status::Value,
            V2Status::False,
            V2Status::True,
            V2Status::Stats,
            V2Status::DetailedStats,
        ]
        .into_iter()
        .enumerate()
        {
            let value = u8::try_from(value).expect("small status");
            assert_eq!(status as u8, value);
            assert_eq!(V2Status::from_u8(value), Some(status));
        }
        assert_eq!(V2Status::from_u8(0xff), Some(V2Status::Error));
        assert_eq!(V2Status::from_u8(0x80), None);
    }
}
