use std::borrow::Cow;

use bytes::{BufMut, BytesMut};

use crate::infrastructure::protocol::{V2Status, append_v2_response_header};
use crate::interfaces::dto::engine_messages::EngineErrorCode;
use crate::interfaces::dto::messages::DetailedEngineStats;
use crate::shared::error::{KvError, KvResult};

pub const V2_STATS_PAYLOAD_BYTES: usize = 24;
pub const V2_DETAILED_STATS_FIELDS: usize = 32;
pub const V2_DETAILED_STATS_PAYLOAD_BYTES: usize = V2_DETAILED_STATS_FIELDS * 8;
const V2_ERROR_CODE_BYTES: usize = 2;

pub fn append_v2_response(
    output: &mut BytesMut,
    request_id: u64,
    status: V2Status,
    payload: &[u8],
) -> KvResult<usize> {
    let start = output.len();
    append_v2_response_header(output, request_id, status, payload.len())?;
    output.extend_from_slice(payload);
    Ok(output.len() - start)
}

pub fn append_v2_empty_response(
    output: &mut BytesMut,
    request_id: u64,
    status: V2Status,
) -> KvResult<usize> {
    append_v2_response(output, request_id, status, &[])
}

pub fn append_v2_stats_response(
    output: &mut BytesMut,
    request_id: u64,
    hits: u64,
    misses: u64,
    items: usize,
) -> KvResult<usize> {
    let start = output.len();
    append_v2_response_header(output, request_id, V2Status::Stats, V2_STATS_PAYLOAD_BYTES)?;
    output.put_u64_le(hits);
    output.put_u64_le(misses);
    output.put_u64_le(items as u64);
    Ok(output.len() - start)
}

pub fn decode_v2_stats_payload(payload: &[u8]) -> KvResult<(u64, u64, usize)> {
    if payload.len() != V2_STATS_PAYLOAD_BYTES {
        return Err(KvError::Protocol("invalid native v2 stats payload length"));
    }
    Ok((
        read_u64(payload, 0),
        read_u64(payload, 8),
        usize::try_from(read_u64(payload, 16))
            .map_err(|_| KvError::Protocol("native v2 item count exceeds usize"))?,
    ))
}

pub fn append_v2_detailed_stats_response(
    output: &mut BytesMut,
    request_id: u64,
    stats: &DetailedEngineStats,
) -> KvResult<usize> {
    let start = output.len();
    append_v2_response_header(
        output,
        request_id,
        V2Status::DetailedStats,
        V2_DETAILED_STATS_PAYLOAD_BYTES,
    )?;
    for value in detailed_stats_values(stats) {
        output.put_u64_le(value);
    }
    Ok(output.len() - start)
}

pub fn decode_v2_detailed_stats_payload(payload: &[u8]) -> KvResult<DetailedEngineStats> {
    if payload.len() != V2_DETAILED_STATS_PAYLOAD_BYTES {
        return Err(KvError::Protocol(
            "invalid native v2 detailed stats payload length",
        ));
    }
    let mut offset = 0;
    let mut next = || {
        let value = read_u64(payload, offset);
        offset += 8;
        value
    };
    Ok(DetailedEngineStats {
        hits: next(),
        misses: next(),
        evictions: next(),
        promotions: next(),
        eviction_failures: next(),
        promotion_failures: next(),
        ttl_sweep_removals: next(),
        disk_reads: next(),
        disk_writes: next(),
        bytes_read: next(),
        bytes_written: next(),
        disk_queue_depth_max: next(),
        wal_flush_count: next(),
        wal_flush_time_total_us: next(),
        wal_flush_time_max_us: next(),
        wal_pending_writes: next(),
        durable_write_count: next(),
        wal_sync_failure_count: next(),
        recovery_truncation_count: next(),
        compaction_count: next(),
        compaction_failure_count: next(),
        segment_count: next(),
        segment_total_bytes: next(),
        promotion_latency_count: next(),
        promotion_latency_total_us: next(),
        promotion_latency_max_us: next(),
        eviction_latency_count: next(),
        eviction_latency_total_us: next(),
        eviction_latency_max_us: next(),
        cache_items: to_usize(next())?,
        disk_items: to_usize(next())?,
        items: to_usize(next())?,
    })
}

pub fn append_v2_error_response(
    output: &mut BytesMut,
    request_id: u64,
    error: &KvError,
) -> KvResult<usize> {
    let (code, message) = engine_error_parts(error);
    let payload_len = V2_ERROR_CODE_BYTES
        .checked_add(message.len())
        .ok_or(KvError::Protocol("native v2 error payload length overflow"))?;
    let start = output.len();
    append_v2_response_header(output, request_id, V2Status::Error, payload_len)?;
    output.put_u16_le(code.as_u16());
    output.extend_from_slice(message.as_bytes());
    Ok(output.len() - start)
}

pub fn decode_v2_error_payload(payload: &[u8]) -> KvResult<KvError> {
    if payload.len() < V2_ERROR_CODE_BYTES {
        return Err(KvError::Protocol("native v2 error payload is too short"));
    }
    let code = u16::from_le_bytes([payload[0], payload[1]]);
    let message = std::str::from_utf8(&payload[V2_ERROR_CODE_BYTES..])
        .map_err(|_| KvError::Protocol("native v2 error message is not UTF-8"))?;
    Ok(KvError::RemoteEngine {
        code,
        message: message.to_owned(),
    })
}

fn engine_error_parts(error: &KvError) -> (EngineErrorCode, Cow<'_, str>) {
    match error {
        KvError::InvalidRequest(message) => (
            EngineErrorCode::INVALID_REQUEST,
            Cow::Owned(format!("invalid request: {message}")),
        ),
        KvError::WarmQueueFull { .. }
        | KvError::WarmEnqueueTimeout { .. }
        | KvError::WarmPipelineDegraded
        | KvError::DirectIoBufferPoolExhausted
        | KvError::DirectIoBufferAcquireTimeout { .. }
        | KvError::CacheCapacityExhausted { .. }
        | KvError::CacheMemoryCapacityExhausted { .. }
        | KvError::ClientPoolSaturated { .. } => (
            EngineErrorCode::BACKPRESSURE,
            Cow::Borrowed("engine is saturated"),
        ),
        KvError::Closed | KvError::WarmPipelineClosed => (
            EngineErrorCode::ENGINE_UNAVAILABLE,
            Cow::Borrowed("engine is unavailable"),
        ),
        KvError::RemoteEngine { code, message } => (
            EngineErrorCode::from_u16(*code).unwrap_or(EngineErrorCode::INTERNAL),
            Cow::Borrowed(message),
        ),
        KvError::Protocol(_)
        | KvError::ProtocolFrameTooShort { .. }
        | KvError::ProtocolPayloadTooLarge { .. }
        | KvError::ProtocolPipelineTooLarge { .. }
        | KvError::UnsupportedProtocolVersion { .. }
        | KvError::UnknownEngineTarget { .. }
        | KvError::ProtocolRequestIdZero
        | KvError::ProtocolRequestIdExhausted
        | KvError::UnsupportedProtocolFlags { .. }
        | KvError::ProtocolPayloadLengthMismatch { .. }
        | KvError::ProtocolChecksumMismatch { .. }
        | KvError::ProtocolResponseTargetMismatch { .. }
        | KvError::ProtocolResponseRequestIdMismatch { .. } => {
            (EngineErrorCode::PROTOCOL, Cow::Owned(error.to_string()))
        }
        _ => (
            EngineErrorCode::INTERNAL,
            Cow::Borrowed("engine request failed"),
        ),
    }
}

fn detailed_stats_values(stats: &DetailedEngineStats) -> [u64; V2_DETAILED_STATS_FIELDS] {
    [
        stats.hits,
        stats.misses,
        stats.evictions,
        stats.promotions,
        stats.eviction_failures,
        stats.promotion_failures,
        stats.ttl_sweep_removals,
        stats.disk_reads,
        stats.disk_writes,
        stats.bytes_read,
        stats.bytes_written,
        stats.disk_queue_depth_max,
        stats.wal_flush_count,
        stats.wal_flush_time_total_us,
        stats.wal_flush_time_max_us,
        stats.wal_pending_writes,
        stats.durable_write_count,
        stats.wal_sync_failure_count,
        stats.recovery_truncation_count,
        stats.compaction_count,
        stats.compaction_failure_count,
        stats.segment_count,
        stats.segment_total_bytes,
        stats.promotion_latency_count,
        stats.promotion_latency_total_us,
        stats.promotion_latency_max_us,
        stats.eviction_latency_count,
        stats.eviction_latency_total_us,
        stats.eviction_latency_max_us,
        stats.cache_items as u64,
        stats.disk_items as u64,
        stats.items as u64,
    ]
}

fn to_usize(value: u64) -> KvResult<usize> {
    usize::try_from(value).map_err(|_| KvError::Protocol("native v2 count exceeds usize"))
}

fn read_u64(payload: &[u8], offset: usize) -> u64 {
    u64::from_le_bytes(
        payload[offset..offset + 8]
            .try_into()
            .expect("checked native v2 payload"),
    )
}

#[cfg(test)]
mod tests {
    use bytes::BytesMut;

    use super::{
        V2_DETAILED_STATS_PAYLOAD_BYTES, append_v2_detailed_stats_response,
        append_v2_error_response, append_v2_stats_response, decode_v2_detailed_stats_payload,
        decode_v2_error_payload, decode_v2_stats_payload,
    };
    use crate::infrastructure::protocol::{
        V2_RESPONSE_HEADER_BYTES, try_decode_v2_response_header,
    };
    use crate::interfaces::dto::messages::DetailedEngineStats;
    use crate::shared::error::KvError;

    #[test]
    fn stats_and_detailed_stats_use_fixed_binary_payloads() {
        let mut output = BytesMut::new();
        append_v2_stats_response(&mut output, 1, 2, 3, 4).expect("stats response");
        let header = try_decode_v2_response_header(&output)
            .expect("stats header")
            .expect("complete stats header");
        assert_eq!(
            decode_v2_stats_payload(&output[V2_RESPONSE_HEADER_BYTES..]).expect("stats payload"),
            (2, 3, 4)
        );
        assert_eq!(header.frame_len, output.len());

        output.clear();
        let stats = DetailedEngineStats {
            hits: 1,
            misses: 2,
            cache_items: 30,
            disk_items: 31,
            items: 32,
            ..DetailedEngineStats::default()
        };
        append_v2_detailed_stats_response(&mut output, 2, &stats).expect("detailed response");
        assert_eq!(
            output.len(),
            V2_RESPONSE_HEADER_BYTES + V2_DETAILED_STATS_PAYLOAD_BYTES
        );
        assert_eq!(
            decode_v2_detailed_stats_payload(&output[V2_RESPONSE_HEADER_BYTES..])
                .expect("detailed payload"),
            stats
        );
    }

    #[test]
    fn error_payload_preserves_stable_code_and_message() {
        let mut output = BytesMut::new();
        append_v2_error_response(&mut output, 1, &KvError::Closed).expect("error response");
        assert!(matches!(
            decode_v2_error_payload(&output[V2_RESPONSE_HEADER_BYTES..]),
            Ok(KvError::RemoteEngine { code: 2, ref message }) if message == "engine is unavailable"
        ));
        assert!(decode_v2_error_payload(&[]).is_err());
        assert!(decode_v2_error_payload(&[1, 0, 0xff]).is_err());
        assert!(decode_v2_stats_payload(&[]).is_err());
        assert!(decode_v2_detailed_stats_payload(&[]).is_err());

        output.clear();
        append_v2_error_response(
            &mut output,
            2,
            &KvError::Protocol("malformed operation payload"),
        )
        .expect("protocol error response");
        assert!(matches!(
            decode_v2_error_payload(&output[V2_RESPONSE_HEADER_BYTES..]),
            Ok(KvError::RemoteEngine { code: 7, ref message })
                if message == "protocol error: malformed operation payload"
        ));
    }
}
