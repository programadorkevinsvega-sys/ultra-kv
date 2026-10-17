use serde::{Deserialize, Serialize};

use crate::domain::entities::storage::StorageClass;
use crate::shared::error::{KvError, KvResult};

/// Operation type for real-time document and key-value events.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[repr(u8)]
pub enum RealtimeOpcode {
    Insert = 1,
    Update = 2,
    Delete = 3,
}

impl RealtimeOpcode {
    pub const fn from_u8(value: u8) -> Option<Self> {
        match value {
            1 => Some(Self::Insert),
            2 => Some(Self::Update),
            3 => Some(Self::Delete),
            _ => None,
        }
    }
}

/// Immutable event emitted upon confirmed write completion.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RealtimeEvent {
    pub sequence: u64,
    pub event_id: String,
    pub collection: String,
    pub document_id: Vec<u8>,
    pub version: u64,
    pub logical_timestamp: u64,
    pub opcode: RealtimeOpcode,
    pub payload: Option<Vec<u8>>,
    pub storage_class: StorageClass,
}

impl RealtimeEvent {
    pub fn validate(&self) -> KvResult<()> {
        if self.sequence == 0 {
            return Err(KvError::InvalidData("event sequence must be non-zero"));
        }
        if self.event_id.is_empty() {
            return Err(KvError::InvalidData("event_id must not be empty"));
        }
        if self.collection.is_empty() {
            return Err(KvError::InvalidData("collection must not be empty"));
        }
        if self.document_id.is_empty() {
            return Err(KvError::InvalidData("document_id must not be empty"));
        }
        Ok(())
    }
}

/// Target selector for real-time client subscriptions.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum SubscriptionTarget {
    /// Watch a specific document in a collection.
    Document {
        collection: String,
        document_id: Vec<u8>,
    },
    /// Watch all writes in a collection.
    Collection { collection: String },
    /// Watch writes in a collection matching a key/value predicate filter.
    Query {
        collection: String,
        filter_key: String,
        filter_value: Vec<u8>,
    },
}

impl SubscriptionTarget {
    pub fn collection(&self) -> &str {
        match self {
            Self::Document { collection, .. } => collection,
            Self::Collection { collection } => collection,
            Self::Query { collection, .. } => collection,
        }
    }

    /// Evaluates whether an event matches this subscription target.
    pub fn matches(&self, event: &RealtimeEvent) -> bool {
        if self.collection() != event.collection {
            return false;
        }

        match self {
            Self::Document { document_id, .. } => document_id == &event.document_id,
            Self::Collection { .. } => true,
            Self::Query {
                filter_key,
                filter_value,
                ..
            } => {
                // If filter matches payload content or document id
                if filter_key == "document_id" {
                    &event.document_id == filter_value
                } else if let Some(ref payload) = event.payload {
                    payload
                        .windows(filter_value.len())
                        .any(|w| w == filter_value.as_slice())
                } else {
                    false
                }
            }
        }
    }
}

/// State of a real-time client connection session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SessionState {
    Active,
    Reconnecting,
    Expired,
}

/// Presence and heartbeat metadata for a real-time subscriber session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionPresence {
    pub session_id: String,
    pub user_id: String,
    pub state: SessionState,
    pub connected_at_ms: u64,
    pub last_heartbeat_ms: u64,
    pub metadata: String,
}

impl SessionPresence {
    pub fn new(session_id: String, user_id: String, now_ms: u64, metadata: String) -> Self {
        Self {
            session_id,
            user_id,
            state: SessionState::Active,
            connected_at_ms: now_ms,
            last_heartbeat_ms: now_ms,
            metadata,
        }
    }

    pub fn is_expired(&self, now_ms: u64, timeout_ms: u64) -> bool {
        now_ms.saturating_sub(self.last_heartbeat_ms) >= timeout_ms
    }

    pub fn touch_heartbeat(&mut self, now_ms: u64) {
        self.last_heartbeat_ms = now_ms;
        self.state = SessionState::Active;
    }
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]

    use super::*;

    fn sample_event() -> RealtimeEvent {
        RealtimeEvent {
            sequence: 1,
            event_id: "evt-001".into(),
            collection: "users".into(),
            document_id: b"usr-100".to_vec(),
            version: 1,
            logical_timestamp: 1000,
            opcode: RealtimeOpcode::Insert,
            payload: Some(b"role=admin".to_vec()),
            storage_class: StorageClass::Hot,
        }
    }

    #[test]
    fn realtime_event_validation() {
        let valid = sample_event();
        assert!(valid.validate().is_ok());

        let mut invalid = valid.clone();
        invalid.sequence = 0;
        assert!(invalid.validate().is_err());
    }

    #[test]
    fn subscription_target_matching() {
        let event = sample_event();

        let doc_target = SubscriptionTarget::Document {
            collection: "users".into(),
            document_id: b"usr-100".to_vec(),
        };
        assert!(doc_target.matches(&event));

        let wrong_doc = SubscriptionTarget::Document {
            collection: "users".into(),
            document_id: b"usr-999".to_vec(),
        };
        assert!(!wrong_doc.matches(&event));

        let col_target = SubscriptionTarget::Collection {
            collection: "users".into(),
        };
        assert!(col_target.matches(&event));

        let query_target = SubscriptionTarget::Query {
            collection: "users".into(),
            filter_key: "role".into(),
            filter_value: b"admin".to_vec(),
        };
        assert!(query_target.matches(&event));
    }

    #[test]
    fn session_presence_heartbeat_and_expiration() {
        let mut presence = SessionPresence::new(
            "sess-123".into(),
            "usr-100".into(),
            1000,
            "agent=rust".into(),
        );

        assert!(!presence.is_expired(2000, 5000));
        assert!(presence.is_expired(7000, 5000));

        presence.touch_heartbeat(7000);
        assert!(!presence.is_expired(7000, 5000));
    }
}
