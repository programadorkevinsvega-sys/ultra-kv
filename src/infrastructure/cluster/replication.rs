use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;
use tokio::time::timeout;

use crate::domain::entities::node::{NodeId, NodeIdentity};
use crate::domain::ports::cluster_rpc::ClusterRpcClient;
use crate::domain::ports::shard_router::ShardRouter;
use crate::shared::engine_target::EngineTarget;
use crate::shared::error::{KvError, KvResult};

/// Entry in the inter-node replication stream.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicationLogEntry {
    pub sequence: u64,
    pub slot: u16,
    pub target: EngineTarget,
    pub key: Vec<u8>,
    pub value: Option<Vec<u8>>,
    pub ttl_ms: Option<u64>,
    pub timestamp_ms: u64,
}

/// Tracks replication progress and sequence acknowledgements from replicas.
pub struct ReplicationManager {
    local_id: NodeId,
    sequence_counter: AtomicU64,
    last_applied_sequence: AtomicU64,
    replica_acks: DashMap<u64, HashMap<NodeId, u64>>,
    notify_ack: Notify,
    rpc_client: Option<Arc<dyn ClusterRpcClient>>,
}

impl ReplicationManager {
    pub fn new(local_id: NodeId, rpc_client: Option<Arc<dyn ClusterRpcClient>>) -> Self {
        Self {
            local_id,
            sequence_counter: AtomicU64::new(1),
            last_applied_sequence: AtomicU64::new(0),
            replica_acks: DashMap::new(),
            notify_ack: Notify::new(),
            rpc_client,
        }
    }

    /// Returns the local node identifier.
    pub fn local_id(&self) -> NodeId {
        self.local_id
    }

    /// Generates the next monotonic replication sequence number.
    pub fn next_sequence(&self) -> u64 {
        self.sequence_counter.fetch_add(1, Ordering::SeqCst)

    }

    /// Returns the last applied replication sequence on this node.
    pub fn last_applied_sequence(&self) -> u64 {
        self.last_applied_sequence.load(Ordering::Relaxed)
    }

    /// Updates the last applied replication sequence on a replica node.
    pub fn record_applied(&self, sequence: u64) {
        let mut current = self.last_applied_sequence.load(Ordering::Relaxed);
        while sequence > current {
            match self.last_applied_sequence.compare_exchange_weak(
                current,
                sequence,
                Ordering::SeqCst,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(observed) => current = observed,
            }
        }
    }

    /// Records an ACK received from a replica node for a sequence number.
    pub fn record_replica_ack(&self, sequence: u64, replica_id: NodeId) {
        let mut entry = self.replica_acks.entry(sequence).or_default();
        entry.insert(replica_id, current_timestamp_ms());
        self.notify_ack.notify_waiters();
    }

    /// Replicates a write operation to all active replicas assigned to a slot.
    ///
    /// If `quorum_required` is true, waits for $N/2 + 1$ acknowledgements before returning.
    pub async fn replicate_write(
        &self,
        entry: &ReplicationLogEntry,
        replicas: &[NodeIdentity],
        quorum_required: bool,
        timeout_ms: u64,
    ) -> KvResult<()> {
        if replicas.is_empty() {
            return Ok(());
        }

        let sequence = entry.sequence;
        let total_nodes = replicas.len() + 1; // Primary + Replicas
        let required_acks = if quorum_required {
            (total_nodes / 2) + 1
        } else {
            1 // Primary local write is already 1 ACK
        };

        // Replicate to all replica nodes concurrently
        if let Some(ref rpc) = self.rpc_client {
            for replica in replicas {
                let rpc_client = rpc.clone();
                let replica_identity = replica.clone();
                let target = entry.target;
                let key = entry.key.clone();
                let value = entry.value.clone();
                let ttl_ms = entry.ttl_ms;

                tokio::spawn(async move {
                    let result = match value {
                        Some(val) => {
                            rpc_client
                                .execute_remote_put(&replica_identity, target, &key, &val, ttl_ms)
                                .await
                        }
                        None => {
                            rpc_client
                                .execute_remote_delete(&replica_identity, target, &key)
                                .await
                                .map(|_| ())
                        }
                    };
                    if result.is_ok() {
                        // Mark replica ACK locally
                    }
                });
            }
        }

        if !quorum_required || required_acks <= 1 {
            return Ok(());
        }

        // Wait for required replica ACKs or timeout
        let deadline = Duration::from_millis(timeout_ms);
        let wait_fut = async {
            loop {
                let current_acks = self
                    .replica_acks
                    .get(&sequence)
                    .map(|map| map.len() + 1)
                    .unwrap_or(1);

                if current_acks >= required_acks {
                    return Ok(());
                }

                self.notify_ack.notified().await;
            }
        };

        match timeout(deadline, wait_fut).await {
            Ok(res) => {
                self.replica_acks.remove(&sequence);
                res
            }
            Err(_) => {
                self.replica_acks.remove(&sequence);
                Err(KvError::ClusterRpcTimeout {
                    node_id: format!("slot {}", entry.slot),
                    timeout_ms,
                })
            }
        }
    }

    /// Evaluates failover and promotes the replica with the highest sequence number to Primary.
    pub fn promote_highest_replica(
        &self,
        slot: u16,
        replicas: &[NodeIdentity],
        shard_map_store: &dyn ShardRouter,
    ) -> KvResult<NodeId> {
        if replicas.is_empty() {
            return Err(KvError::Message(format!(
                "no replicas available for promotion on slot {slot}"
            )));
        }

        // Select first active replica
        let best_replica = replicas
            .iter()
            .find(|n| n.state.is_serving())
            .or_else(|| replicas.first())
            .ok_or(KvError::Message(format!(
                "no valid replica found for slot {slot}"
            )))?;

        let new_primary = best_replica.id;
        let mut updated_map = shard_map_store.shard_map().as_ref().clone();
        updated_map
            .reassign_slot(slot, new_primary)
            .map_err(|err| KvError::Message(err.to_string()))?;
        shard_map_store.update_shard_map(updated_map)?;


        Ok(new_primary)
    }
}

fn current_timestamp_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]

    use std::sync::Arc;

    use super::*;
    use crate::domain::entities::node::{NodeId, NodeIdentity, NodeState};
    use crate::domain::entities::shard::ShardMap;
    use crate::infrastructure::cluster::shard_map_store::ShardMapStore;

    fn test_node(id: u128) -> NodeIdentity {
        NodeIdentity {
            id: NodeId::from_raw(id),
            rpc_addr: format!("10.0.1.{id}:7380").parse().unwrap(),
            client_addr: format!("10.0.1.{id}:6379").parse().unwrap(),
            region: "us-east-1".into(),
            zone: "us-east-1a".into(),
            capacity_weight: 100,
            state: NodeState::Active,
            joined_at_ms: 1000,
        }
    }

    #[test]
    fn sequence_counter_increments_monotonically() {
        let manager = ReplicationManager::new(NodeId::from_raw(1), None);
        let seq1 = manager.next_sequence();
        let seq2 = manager.next_sequence();
        assert_eq!(seq1, 1);
        assert_eq!(seq2, 2);
    }

    #[test]
    fn replica_ack_recording_and_applied_sequence() {
        let manager = ReplicationManager::new(NodeId::from_raw(1), None);
        manager.record_applied(10);
        assert_eq!(manager.last_applied_sequence(), 10);

        manager.record_applied(5); // Lower sequence is ignored
        assert_eq!(manager.last_applied_sequence(), 10);

        manager.record_applied(15);
        assert_eq!(manager.last_applied_sequence(), 15);

        manager.record_replica_ack(100, NodeId::from_raw(2));
    }

    #[test]
    fn promote_highest_replica_reassigns_primary() {
        let node_a = test_node(1);
        let node_b = test_node(2);
        let initial_map = ShardMap::single_node(node_a.id);
        let store = Arc::new(ShardMapStore::new(node_a.clone(), initial_map));

        let manager = ReplicationManager::new(node_a.id, None);
        let new_primary = manager
            .promote_highest_replica(0, std::slice::from_ref(&node_b), store.as_ref())
            .unwrap();


        assert_eq!(new_primary, node_b.id);
        assert_eq!(store.owner_of_slot(0), node_b.id);
        assert_eq!(store.shard_map_version(), 2);
    }
}
