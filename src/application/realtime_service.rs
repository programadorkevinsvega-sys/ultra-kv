use std::sync::Arc;

use tokio::sync::mpsc;

use crate::domain::entities::realtime::{RealtimeEvent, SessionPresence, SubscriptionTarget};
use crate::infrastructure::realtime::event_bus::RealtimeEventBus;
use crate::infrastructure::realtime::event_log::DurableEventLog;
use crate::infrastructure::realtime::session_manager::SessionManager;
use crate::infrastructure::realtime::subscription_engine::SubscriptionEngine;
use crate::shared::error::KvResult;

/// Unified real-time service orchestrating event publishing, live subscription routing,
/// session presence, and durable reconnection replay.
pub struct RealtimeService {
    event_bus: Arc<RealtimeEventBus>,
    subscription_engine: Arc<SubscriptionEngine>,
    session_manager: Arc<SessionManager>,
}

impl RealtimeService {
    pub fn new(log_capacity: usize, broadcast_capacity: usize, session_timeout_ms: u64) -> Self {
        let event_log = Arc::new(DurableEventLog::new(log_capacity));
        let event_bus = Arc::new(RealtimeEventBus::new(broadcast_capacity, event_log));
        let subscription_engine = Arc::new(SubscriptionEngine::new());
        let session_manager = Arc::new(SessionManager::new(
            subscription_engine.clone(),
            session_timeout_ms,
        ));

        Self {
            event_bus,
            subscription_engine,
            session_manager,
        }
    }

    /// Publishes a confirmed write event, routing it to subscribers and evicting slow clients.
    pub fn publish_write_event(&self, event: RealtimeEvent) -> KvResult<()> {
        let event = self.event_bus.publish(event)?;

        // Process live query and subscription targets, getting slow client session IDs
        let slow_sessions = self.subscription_engine.process_event(&event);

        for session_id in slow_sessions {
            self.session_manager.terminate_slow_client(&session_id);
        }

        Ok(())
    }

    /// Registers a new active client session.
    pub fn create_session(
        &self,
        session_id: String,
        user_id: String,
        now_ms: u64,
        metadata: String,
    ) -> KvResult<SessionPresence> {
        self.session_manager
            .create_session(session_id, user_id, now_ms, metadata)
    }

    /// Subscribes a session to a target selector.
    pub fn subscribe(
        &self,
        session_id: String,
        target: SubscriptionTarget,
        sender: mpsc::Sender<RealtimeEvent>,
    ) -> KvResult<()> {
        self.subscription_engine
            .register_subscription(session_id, target, sender)
    }

    /// Unregisters all subscriptions for a session.
    pub fn unsubscribe(&self, session_id: &str) {
        self.subscription_engine.unregister_session(session_id);
    }

    /// Replays missed events for a reconnecting client session.
    pub fn reconnect_session(
        &self,
        last_sequence: u64,
        limit: usize,
    ) -> KvResult<Vec<RealtimeEvent>> {
        self.event_bus
            .event_log()
            .replay_events_since(last_sequence, limit)
    }

    /// Updates heartbeat timestamp for an active session.
    pub fn touch_heartbeat(&self, session_id: &str, now_ms: u64) -> KvResult<()> {
        self.session_manager.touch_heartbeat(session_id, now_ms)
    }

    /// Sweeps and evicts idle sessions whose heartbeats have expired.
    pub fn sweep_expired_sessions(&self, now_ms: u64) -> Vec<String> {
        self.session_manager.sweep_expired_sessions(now_ms)
    }

    pub fn active_session_count(&self) -> usize {
        self.session_manager.active_session_count()
    }

    pub fn active_subscriptions_count(&self) -> usize {
        self.subscription_engine.active_subscriptions_count()
    }
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]

    use super::*;
    use crate::domain::entities::realtime::RealtimeOpcode;
    use crate::domain::entities::storage::StorageClass;

    #[tokio::test]
    async fn realtime_service_full_write_subscribe_and_replay_flow() {
        let service = RealtimeService::new(100, 100, 5000);
        let (tx, mut rx) = mpsc::channel(10);

        service
            .create_session("sess-abc".into(), "usr-1".into(), 1000, "agent".into())
            .unwrap();

        let target = SubscriptionTarget::Collection {
            collection: "accounts".into(),
        };

        service.subscribe("sess-abc".into(), target, tx).unwrap();

        let event1 = RealtimeEvent {
            sequence: 0,
            event_id: "evt-1".into(),
            collection: "accounts".into(),
            document_id: b"acc-01".to_vec(),
            version: 1,
            logical_timestamp: 1000,
            opcode: RealtimeOpcode::Insert,
            payload: Some(b"balance=500".to_vec()),
            storage_class: StorageClass::Hot,
        };

        service.publish_write_event(event1).unwrap();

        let received = rx.recv().await.unwrap();
        assert_eq!(received.sequence, 1);

        // Reconnect replay
        let replayed = service.reconnect_session(0, 10).unwrap();
        assert_eq!(replayed.len(), 1);
        assert_eq!(replayed[0].event_id, "evt-1");
    }
}
