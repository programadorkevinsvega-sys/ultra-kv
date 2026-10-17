use std::sync::Arc;

use dashmap::DashMap;

use crate::domain::entities::realtime::{SessionPresence, SessionState};
use crate::infrastructure::realtime::subscription_engine::SubscriptionEngine;
use crate::shared::error::{KvError, KvResult};

/// Manages active real-time client sessions, presence tracking, heartbeats, and backpressure eviction.
pub struct SessionManager {
    sessions: DashMap<String, SessionPresence>,
    subscription_engine: Arc<SubscriptionEngine>,
    session_timeout_ms: u64,
}

impl SessionManager {
    pub fn new(subscription_engine: Arc<SubscriptionEngine>, session_timeout_ms: u64) -> Self {
        Self {
            sessions: DashMap::new(),
            subscription_engine,
            session_timeout_ms: session_timeout_ms.max(1000),
        }
    }

    /// Registers a new active subscriber session.
    pub fn create_session(
        &self,
        session_id: String,
        user_id: String,
        now_ms: u64,
        metadata: String,
    ) -> KvResult<SessionPresence> {
        let presence = SessionPresence::new(session_id.clone(), user_id, now_ms, metadata);
        self.sessions.insert(session_id, presence.clone());
        Ok(presence)
    }

    /// Updates heartbeat timestamp for an active session.
    pub fn touch_heartbeat(&self, session_id: &str, now_ms: u64) -> KvResult<()> {
        let mut entry = self
            .sessions
            .get_mut(session_id)
            .ok_or_else(|| KvError::Message(format!("session {session_id} not found")))?;
        entry.touch_heartbeat(now_ms);
        Ok(())
    }

    /// Returns the presence metadata for a session.
    pub fn get_presence(&self, session_id: &str) -> Option<SessionPresence> {
        self.sessions.get(session_id).map(|p| p.clone())
    }

    /// Terminates a session cleanly due to slow client buffer overflow (backpressure eviction).
    pub fn terminate_slow_client(&self, session_id: &str) {
        if let Some((_, mut presence)) = self.sessions.remove(session_id) {
            presence.state = SessionState::Expired;
            self.subscription_engine.unregister_session(session_id);
        }
    }

    /// Sweeps and evicts sessions whose heartbeats have expired.
    pub fn sweep_expired_sessions(&self, now_ms: u64) -> Vec<String> {
        let mut expired_ids = Vec::new();

        for entry in self.sessions.iter() {
            if entry.value().is_expired(now_ms, self.session_timeout_ms) {
                expired_ids.push(entry.key().clone());
            }
        }

        for id in &expired_ids {
            self.terminate_slow_client(id);
        }

        expired_ids
    }

    /// Returns the count of active sessions.
    pub fn active_session_count(&self) -> usize {
        self.sessions.len()
    }
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]

    use super::*;

    #[test]
    fn session_lifecycle_heartbeat_and_expiration() {
        let sub_engine = Arc::new(SubscriptionEngine::new());
        let manager = SessionManager::new(sub_engine, 5000);

        let presence = manager
            .create_session("sess-1".into(), "user-1".into(), 1000, "agent".into())
            .unwrap();
        assert_eq!(presence.state, SessionState::Active);
        assert_eq!(manager.active_session_count(), 1);

        manager.touch_heartbeat("sess-1", 3000).unwrap();
        assert_eq!(
            manager.get_presence("sess-1").unwrap().last_heartbeat_ms,
            3000
        );

        // Sweep before timeout
        let evicted_none = manager.sweep_expired_sessions(4000);
        assert!(evicted_none.is_empty());
        assert_eq!(manager.active_session_count(), 1);

        // Sweep after timeout
        let evicted = manager.sweep_expired_sessions(9000);
        assert_eq!(evicted, vec!["sess-1"]);
        assert_eq!(manager.active_session_count(), 0);
    }
}
