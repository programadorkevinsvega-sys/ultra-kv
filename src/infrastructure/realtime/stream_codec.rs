use serde::{Deserialize, Serialize};

use crate::domain::entities::realtime::{RealtimeEvent, SubscriptionTarget};
use crate::shared::error::{KvError, KvResult};

/// Real-time control and streaming wire frames.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RealtimeFrame {
    /// Client requests a new subscription target.
    Subscribe {
        session_id: String,
        target: SubscriptionTarget,
    },
    /// Client cancels a subscription target.
    Unsubscribe {
        session_id: String,
        target: SubscriptionTarget,
    },
    /// Client sends a heartbeat ping.
    Heartbeat {
        session_id: String,
        timestamp_ms: u64,
    },
    /// Client reconnects with last acknowledged sequence checkpoint.
    Reconnect {
        session_id: String,
        last_sequence: u64,
    },
    /// Server pushes a real-time event to the client.
    EventPush {
        event: RealtimeEvent,
    },
    /// Server returns an error (e.g. backpressure, authorization failure).
    Error {
        code: u16,
        message: String,
    },
}

/// Encodes a RealtimeFrame into binary bytes.
pub fn encode_realtime_frame(frame: &RealtimeFrame) -> KvResult<Vec<u8>> {
    bincode::serialize(frame).map_err(|err| KvError::Message(err.to_string()))
}

/// Decodes a RealtimeFrame from binary bytes.
pub fn decode_realtime_frame(bytes: &[u8]) -> KvResult<RealtimeFrame> {
    if bytes.is_empty() {
        return Err(KvError::Protocol("realtime frame is empty"));
    }
    bincode::deserialize(bytes).map_err(|err| KvError::Message(err.to_string()))
}


#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]

    use super::*;
    use crate::domain::entities::realtime::RealtimeOpcode;
    use crate::domain::entities::storage::StorageClass;

    #[test]
    fn frame_encoding_decoding_roundtrip() {
        let event = RealtimeEvent {
            sequence: 42,
            event_id: "evt-42".into(),
            collection: "invoices".into(),
            document_id: b"inv-900".to_vec(),
            version: 1,
            logical_timestamp: 1000,
            opcode: RealtimeOpcode::Update,
            payload: Some(b"total=500".to_vec()),
            storage_class: StorageClass::Hot,
        };

        let frame = RealtimeFrame::EventPush { event };
        let encoded = encode_realtime_frame(&frame).expect("encode frame");
        let decoded = decode_realtime_frame(&encoded).expect("decode frame");

        assert_eq!(frame, decoded);
    }
}
