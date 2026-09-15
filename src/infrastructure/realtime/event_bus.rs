use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use tokio::sync::broadcast;

use crate::domain::entities::realtime::RealtimeEvent;
use crate::infrastructure::realtime::event_log::DurableEventLog;
use crate::shared::error::KvResult;

/// In-memory Event Bus distributing confirmed write events to real-time subscribers.
pub struct RealtimeEventBus {
    sequence_counter: AtomicU64,
    sender: broadcast::Sender<RealtimeEvent>,
    event_log: Arc<DurableEventLog>,
}

impl RealtimeEventBus {
    pub fn new(capacity: usize, event_log: Arc<DurableEventLog>) -> Self {
        let (sender, _) = broadcast::channel(capacity.max(256));
        Self {
            sequence_counter: AtomicU64::new(1),
            sender,
            event_log,
        }
    }

    /// Generates the next monotonic event sequence.
    pub fn next_sequence(&self) -> u64 {
        self.sequence_counter.fetch_add(1, Ordering::SeqCst)
    }

    /// Publishes a confirmed write event to the durable log and active subscriber channels.
    pub fn publish(&self, mut event: RealtimeEvent) -> KvResult<RealtimeEvent> {
        if event.sequence == 0 {
            event.sequence = self.next_sequence();
        }

        event.validate()?;

        // 1. Append to durable replay log
        self.event_log.append(event.clone())?;

        // 2. Broadcast to active realtime subscribers (ignore error if no receivers exist)
        self.sender.send(event.clone()).unwrap_or(0);

        Ok(event)
    }

    /// Subscribes to the broadcast event stream.
    pub fn subscribe(&self) -> broadcast::Receiver<RealtimeEvent> {
        self.sender.subscribe()
    }

    /// Returns a reference to the underlying durable event log.
    pub fn event_log(&self) -> &DurableEventLog {
        self.event_log.as_ref()
    }

    /// Returns the current subscriber count on the broadcast channel.
    pub fn receiver_count(&self) -> usize {
        self.sender.receiver_count()
    }
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]

    use super::*;
    use crate::domain::entities::realtime::RealtimeOpcode;
    use crate::domain::entities::storage::StorageClass;

    #[tokio::test]
    async fn publish_appends_to_log_and_broadcasts_to_subscribers() {
        let log = Arc::new(DurableEventLog::new(100));
        let bus = RealtimeEventBus::new(100, log.clone());

        let mut rx = bus.subscribe();
        assert_eq!(bus.receiver_count(), 1);

        let event = RealtimeEvent {
            sequence: 0, // Auto-assigned by bus
            event_id: "evt-test-1".into(),
            collection: "products".into(),
            document_id: b"prod-55".to_vec(),
            version: 1,
            logical_timestamp: 1000,
            opcode: RealtimeOpcode::Insert,
            payload: Some(b"price=99".to_vec()),
            storage_class: StorageClass::Hot,
        };

        let published = bus.publish(event).unwrap();
        assert_eq!(published.sequence, 1);

        let received = rx.recv().await.unwrap();
        assert_eq!(received.sequence, 1);
        assert_eq!(received.collection, "products");

        let (first, last) = log.sequence_range().unwrap();
        assert_eq!(first, 1);
        assert_eq!(last, 1);
    }
}
