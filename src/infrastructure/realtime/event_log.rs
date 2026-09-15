use std::collections::VecDeque;
use std::sync::RwLock;

use crate::domain::entities::realtime::RealtimeEvent;
use crate::shared::error::{KvError, KvResult};

struct EventLogInner {
    events: VecDeque<RealtimeEvent>,
    capacity: usize,
    first_available_sequence: u64,
    last_available_sequence: u64,
}

/// Thread-safe durable event log for replaying missed events upon client reconnection.
pub struct DurableEventLog {
    inner: RwLock<EventLogInner>,
}

impl DurableEventLog {
    pub fn new(capacity: usize) -> Self {
        Self {
            inner: RwLock::new(EventLogInner {
                events: VecDeque::with_capacity(capacity.max(100)),
                capacity: capacity.max(100),
                first_available_sequence: 0,
                last_available_sequence: 0,
            }),
        }
    }

    /// Appends a confirmed real-time event to the durable log.
    pub fn append(&self, event: RealtimeEvent) -> KvResult<()> {
        event.validate()?;

        let mut inner = self
            .inner
            .write()
            .map_err(|_| KvError::Message("event log lock poisoned".into()))?;

        if inner.first_available_sequence == 0 {
            inner.first_available_sequence = event.sequence;
        }

        if inner.events.len() >= inner.capacity {
            let popped = inner.events.pop_front();
            if let Some(popped_event) = popped {
                inner.first_available_sequence = popped_event.sequence + 1;
            }
        }

        inner.last_available_sequence = event.sequence;
        inner.events.push_back(event);
        Ok(())
    }

    /// Replays events with sequence numbers strictly greater than `last_sequence`.
    pub fn replay_events_since(
        &self,
        last_sequence: u64,
        limit: usize,
    ) -> KvResult<Vec<RealtimeEvent>> {
        let inner = self
            .inner
            .read()
            .map_err(|_| KvError::Message("event log lock poisoned".into()))?;

        let limit = limit.max(1);
        let mut replayed = Vec::new();

        for event in inner.events.iter() {
            if event.sequence > last_sequence {
                replayed.push(event.clone());
                if replayed.len() >= limit {
                    break;
                }
            }
        }

        Ok(replayed)
    }

    /// Returns the sequence range currently retained in the log `(first, last)`.
    pub fn sequence_range(&self) -> KvResult<(u64, u64)> {
        let inner = self
            .inner
            .read()
            .map_err(|_| KvError::Message("event log lock poisoned".into()))?;

        Ok((
            inner.first_available_sequence,
            inner.last_available_sequence,
        ))
    }

    /// Returns the number of events currently retained.
    pub fn len(&self) -> usize {
        self.inner
            .read()
            .map(|inner| inner.events.len())
            .unwrap_or(0)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]

    use super::*;
    use crate::domain::entities::realtime::RealtimeOpcode;
    use crate::domain::entities::storage::StorageClass;

    fn create_event(sequence: u64) -> RealtimeEvent {
        RealtimeEvent {
            sequence,
            event_id: format!("evt-{sequence}"),
            collection: "orders".into(),
            document_id: format!("doc-{sequence}").into_bytes(),
            version: 1,
            logical_timestamp: 1000 + sequence,
            opcode: RealtimeOpcode::Insert,
            payload: Some(b"amount=100".to_vec()),
            storage_class: StorageClass::Hot,
        }
    }

    #[test]
    fn event_log_append_and_replay() {
        let log = DurableEventLog::new(10);
        for seq in 1..=5 {
            log.append(create_event(seq)).unwrap();
        }

        assert_eq!(log.len(), 5);
        let (first, last) = log.sequence_range().unwrap();
        assert_eq!(first, 1);
        assert_eq!(last, 5);

        let replayed = log.replay_events_since(2, 10).unwrap();
        assert_eq!(replayed.len(), 3);
        assert_eq!(replayed[0].sequence, 3);
        assert_eq!(replayed[2].sequence, 5);
    }

    #[test]
    fn event_log_ring_buffer_eviction() {
        let log = DurableEventLog::new(100);
        for seq in 1..=150 {
            log.append(create_event(seq)).unwrap();
        }

        assert_eq!(log.len(), 100);
        let (first, last) = log.sequence_range().unwrap();
        assert_eq!(first, 51);
        assert_eq!(last, 150);
    }
}
