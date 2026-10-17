use dashmap::DashMap;
use tokio::sync::mpsc;

use crate::domain::entities::realtime::{RealtimeEvent, SubscriptionTarget};
use crate::shared::error::KvResult;

struct RegisteredSubscription {
    session_id: String,
    target: SubscriptionTarget,
    sender: mpsc::Sender<RealtimeEvent>,
}

/// Engine managing active subscriptions and matching live events.
pub struct SubscriptionEngine {
    subscriptions_by_collection: DashMap<String, Vec<RegisteredSubscription>>,
    session_subscriptions: DashMap<String, Vec<SubscriptionTarget>>,
}

impl SubscriptionEngine {
    pub fn new() -> Self {
        Self {
            subscriptions_by_collection: DashMap::new(),
            session_subscriptions: DashMap::new(),
        }
    }

    /// Registers a new real-time subscription for a client session.
    pub fn register_subscription(
        &self,
        session_id: String,
        target: SubscriptionTarget,
        sender: mpsc::Sender<RealtimeEvent>,
    ) -> KvResult<()> {
        let collection = target.collection().to_string();

        let mut sub_list = self
            .subscriptions_by_collection
            .entry(collection.clone())
            .or_default();
        sub_list.push(RegisteredSubscription {
            session_id: session_id.clone(),
            target: target.clone(),
            sender,
        });

        let mut sess_list = self.session_subscriptions.entry(session_id).or_default();
        sess_list.push(target);

        Ok(())
    }

    /// Unregisters all subscriptions associated with a client session.
    pub fn unregister_session(&self, session_id: &str) {
        if let Some((_, targets)) = self.session_subscriptions.remove(session_id) {
            for target in targets {
                let collection = target.collection();
                if let Some(mut sub_list) = self.subscriptions_by_collection.get_mut(collection) {
                    sub_list.retain(|s| s.session_id != session_id);
                }
            }
        }
    }

    /// Evaluates an event against registered subscriptions and routes it to matching sessions.
    ///
    /// Slow sessions whose channel buffers are full are identified for backpressure eviction.
    pub fn process_event(&self, event: &RealtimeEvent) -> Vec<String> {
        let mut slow_sessions = Vec::new();

        if let Some(sub_list) = self
            .subscriptions_by_collection
            .get(event.collection.as_str())
        {
            for sub in sub_list.iter() {
                if sub.target.matches(event) {
                    match sub.sender.try_send(event.clone()) {
                        Ok(()) => {}
                        Err(mpsc::error::TrySendError::Full(_)) => {
                            // Channel buffer overflow: identify slow client session for eviction
                            slow_sessions.push(sub.session_id.clone());
                        }
                        Err(mpsc::error::TrySendError::Closed(_)) => {
                            slow_sessions.push(sub.session_id.clone());
                        }
                    }
                }
            }
        }

        slow_sessions
    }

    /// Returns the total active subscription count.
    pub fn active_subscriptions_count(&self) -> usize {
        self.subscriptions_by_collection
            .iter()
            .map(|entry| entry.value().len())
            .sum()
    }
}

impl Default for SubscriptionEngine {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]

    use super::*;
    use crate::domain::entities::realtime::RealtimeOpcode;
    use crate::domain::entities::storage::StorageClass;

    #[tokio::test]
    async fn register_process_and_unregister_subscriptions() {
        let engine = SubscriptionEngine::new();
        let (tx, mut rx) = mpsc::channel(10);

        let target = SubscriptionTarget::Document {
            collection: "orders".into(),
            document_id: b"ord-100".to_vec(),
        };

        engine
            .register_subscription("sess-1".into(), target, tx)
            .unwrap();
        assert_eq!(engine.active_subscriptions_count(), 1);

        let event = RealtimeEvent {
            sequence: 1,
            event_id: "evt-1".into(),
            collection: "orders".into(),
            document_id: b"ord-100".to_vec(),
            version: 1,
            logical_timestamp: 1000,
            opcode: RealtimeOpcode::Insert,
            payload: Some(b"status=pending".to_vec()),
            storage_class: StorageClass::Hot,
        };

        let slow = engine.process_event(&event);
        assert!(slow.is_empty());

        let received = rx.recv().await.unwrap();
        assert_eq!(received.document_id, b"ord-100");

        engine.unregister_session("sess-1");
        assert_eq!(engine.active_subscriptions_count(), 0);
    }
}
