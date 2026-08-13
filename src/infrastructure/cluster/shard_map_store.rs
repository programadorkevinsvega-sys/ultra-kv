use std::sync::Arc;

use arc_swap::ArcSwap;
use dashmap::DashMap;

use crate::domain::entities::node::{NodeId, NodeIdentity, NodeState};
use crate::domain::entities::shard::ShardMap;
use crate::domain::ports::cluster_membership::ClusterMembership;
use crate::domain::ports::shard_router::ShardRouter;
use crate::infrastructure::cluster::slot_hash::key_to_slot;
use crate::shared::error::{KvError, KvResult};

/// In-memory implementation of the shard map and cluster membership.
///
/// The shard map is stored behind `ArcSwap` for lock-free reads that never
/// block the data path. Writes swap atomically and are serialized externally
/// by the Raft consensus layer (Milestone 3). Membership is tracked in a
/// `DashMap` for concurrent access from heartbeat, RPC, and routing threads.
pub struct ShardMapStore {
    local_id: NodeId,
    local_identity: NodeIdentity,
    shard_map: ArcSwap<ShardMap>,
    members: DashMap<NodeId, NodeIdentity>,
}

impl ShardMapStore {
    /// Creates a new store with the given local identity and initial shard map.
    pub fn new(local_identity: NodeIdentity, initial_map: ShardMap) -> Self {
        let local_id = local_identity.id;
        let members = DashMap::new();
        members.insert(local_id, local_identity.clone());
        Self {
            local_id,
            local_identity,
            shard_map: ArcSwap::from_pointee(initial_map),
            members,
        }
    }

    /// Returns the current shard map version without cloning the map.
    pub fn current_version(&self) -> u64 {
        self.shard_map.load().version()
    }
}

impl ShardRouter for ShardMapStore {
    fn slot_for_key(&self, key: &[u8]) -> u16 {
        key_to_slot(key)
    }

    fn owner_of_slot(&self, slot: u16) -> NodeId {
        self.shard_map.load().primary_of(slot)
    }

    fn is_local(&self, slot: u16) -> bool {
        self.shard_map.load().primary_of(slot) == self.local_id
    }

    fn shard_map_version(&self) -> u64 {
        self.shard_map.load().version()
    }

    fn shard_map(&self) -> Arc<ShardMap> {
        Arc::clone(&self.shard_map.load())
    }

    fn update_shard_map(&self, map: ShardMap) -> KvResult<()> {
        let current_version = self.shard_map.load().version();
        if map.version() <= current_version {
            return Err(KvError::ClusterShardMapStale {
                local_version: current_version,
                remote_version: map.version(),
            });
        }
        self.shard_map.store(Arc::new(map));
        Ok(())
    }
}

impl ClusterMembership for ShardMapStore {
    fn local_node(&self) -> &NodeIdentity {
        &self.local_identity
    }

    fn active_nodes(&self) -> Vec<NodeIdentity> {
        self.members
            .iter()
            .map(|entry| entry.value().clone())
            .collect()
    }

    fn node_by_id(&self, id: &NodeId) -> Option<NodeIdentity> {
        self.members.get(id).map(|entry| entry.value().clone())
    }

    fn update_node_state(&self, id: &NodeId, state: NodeState) -> KvResult<()> {
        match self.members.get_mut(id) {
            Some(mut entry) => {
                entry.value_mut().state = state;
                Ok(())
            }
            None => Err(KvError::ClusterNodeUnreachable {
                node_id: format!("{id}"),
            }),
        }
    }

    fn add_node(&self, identity: NodeIdentity) -> KvResult<()> {
        let node_id = identity.id;
        if self.members.contains_key(&node_id) {
            return Err(KvError::Message(format!(
                "node {node_id} is already a cluster member"
            )));
        }
        self.members.insert(node_id, identity);
        Ok(())
    }

    fn remove_node(&self, id: &NodeId) -> KvResult<()> {
        if *id == self.local_id {
            return Err(KvError::Message(
                "cannot remove the local node from membership".into(),
            ));
        }
        match self.members.remove(id) {
            Some((_removed_id, _removed_identity)) => Ok(()),
            None => Err(KvError::ClusterNodeUnreachable {
                node_id: format!("{id}"),
            }),
        }
    }

    fn node_count(&self) -> usize {
        self.members.len()
    }
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]

    use super::ShardMapStore;
    use crate::domain::entities::node::{NodeId, NodeIdentity, NodeState};
    use crate::domain::entities::shard::{HASH_SLOT_COUNT, ShardMap};
    use crate::domain::ports::cluster_membership::ClusterMembership;
    use crate::domain::ports::shard_router::ShardRouter;

    fn test_identity(id: u128, port: u16) -> NodeIdentity {
        NodeIdentity {
            id: NodeId::from_raw(id),
            rpc_addr: format!("10.0.1.{id}:{port}").parse().unwrap(),
            client_addr: format!("10.0.1.{id}:6379").parse().unwrap(),
            region: "us-east-1".into(),
            zone: "us-east-1a".into(),
            capacity_weight: 100,
            state: NodeState::Active,
            joined_at_ms: 1000,
        }
    }

    #[test]
    fn single_node_store_routes_all_slots_locally() {
        let identity = test_identity(1, 7380);
        let map = ShardMap::single_node(identity.id);
        let store = ShardMapStore::new(identity.clone(), map);

        for slot in 0..HASH_SLOT_COUNT {
            assert!(store.is_local(slot));
            assert_eq!(store.owner_of_slot(slot), identity.id);
        }
        assert_eq!(store.shard_map_version(), 1);
    }

    #[test]
    fn distributed_store_identifies_local_and_remote_slots() {
        let node_a = NodeId::from_raw(1);
        let node_b = NodeId::from_raw(2);
        let map = ShardMap::distributed(&[node_a, node_b]).unwrap();
        let identity = test_identity(1, 7380);
        let store = ShardMapStore::new(identity, map);

        let mut local_count: u32 = 0;
        let mut remote_count: u32 = 0;
        for slot in 0..HASH_SLOT_COUNT {
            if store.is_local(slot) {
                local_count += 1;
            } else {
                remote_count += 1;
            }
        }
        assert!(local_count > 0, "local node should own some slots");
        assert!(remote_count > 0, "remote node should own some slots");
        assert_eq!(
            local_count + remote_count,
            u32::from(HASH_SLOT_COUNT),
            "all slots must be accounted for"
        );
    }

    #[test]
    fn slot_for_key_is_deterministic_and_bounded() {
        let identity = test_identity(1, 7380);
        let map = ShardMap::single_node(identity.id);
        let store = ShardMapStore::new(identity, map);

        let slot = store.slot_for_key(b"test-key");
        assert!(slot < HASH_SLOT_COUNT);
        assert_eq!(store.slot_for_key(b"test-key"), slot);
    }

    #[test]
    fn update_shard_map_accepts_newer_version_and_rejects_stale() {
        let identity = test_identity(1, 7380);
        let node_a = identity.id;
        let node_b = NodeId::from_raw(2);
        let initial_map = ShardMap::single_node(node_a);
        let store = ShardMapStore::new(identity, initial_map);
        assert_eq!(store.shard_map_version(), 1);

        // New version with higher number succeeds.
        let mut updated_map = ShardMap::single_node(node_a);
        updated_map.reassign_slot(0, node_b).unwrap();
        assert_eq!(updated_map.version(), 2);
        assert!(store.update_shard_map(updated_map).is_ok());
        assert_eq!(store.shard_map_version(), 2);
        assert_eq!(store.owner_of_slot(0), node_b);

        // Same or older version is rejected.
        let stale_map = ShardMap::single_node(node_a);
        let stale_result = store.update_shard_map(stale_map);
        assert!(stale_result.is_err());
        let error_message = stale_result.unwrap_err().to_string();
        assert!(
            error_message.contains("stale"),
            "error should mention stale: {error_message}"
        );
    }

    #[test]
    fn shard_map_snapshot_returns_current_state() {
        let identity = test_identity(1, 7380);
        let map = ShardMap::single_node(identity.id);
        let store = ShardMapStore::new(identity.clone(), map);

        let snapshot = store.shard_map();
        assert_eq!(snapshot.version(), 1);
        assert_eq!(snapshot.slots_owned_by(identity.id), HASH_SLOT_COUNT);
    }

    #[test]
    fn membership_tracks_local_node_at_creation() {
        let identity = test_identity(1, 7380);
        let map = ShardMap::single_node(identity.id);
        let store = ShardMapStore::new(identity.clone(), map);

        assert_eq!(store.node_count(), 1);
        assert_eq!(store.local_node().id, identity.id);
        assert!(store.node_by_id(&identity.id).is_some());
    }

    #[test]
    fn membership_add_and_remove_nodes() {
        let local = test_identity(1, 7380);
        let remote = test_identity(2, 7381);
        let map = ShardMap::single_node(local.id);
        let store = ShardMapStore::new(local.clone(), map);

        // Add remote node.
        store.add_node(remote.clone()).unwrap();
        assert_eq!(store.node_count(), 2);
        let found = store.node_by_id(&remote.id).unwrap();
        assert_eq!(found.rpc_addr, remote.rpc_addr);

        // Remove remote node.
        store.remove_node(&remote.id).unwrap();
        assert_eq!(store.node_count(), 1);
        assert!(store.node_by_id(&remote.id).is_none());
    }

    #[test]
    fn membership_rejects_duplicate_add() {
        let local = test_identity(1, 7380);
        let duplicate = test_identity(1, 7381);
        let map = ShardMap::single_node(local.id);
        let store = ShardMapStore::new(local, map);

        let result = store.add_node(duplicate);
        assert!(result.is_err());
    }

    #[test]
    fn membership_rejects_removing_local_node() {
        let local = test_identity(1, 7380);
        let map = ShardMap::single_node(local.id);
        let store = ShardMapStore::new(local.clone(), map);

        let result = store.remove_node(&local.id);
        assert!(result.is_err());
        let error_message = result.unwrap_err().to_string();
        assert!(error_message.contains("local node"));
    }

    #[test]
    fn membership_rejects_removing_unknown_node() {
        let local = test_identity(1, 7380);
        let unknown_id = NodeId::from_raw(99);
        let map = ShardMap::single_node(local.id);
        let store = ShardMapStore::new(local, map);

        let result = store.remove_node(&unknown_id);
        assert!(result.is_err());
    }

    #[test]
    fn membership_update_node_state() {
        let local = test_identity(1, 7380);
        let remote = test_identity(2, 7381);
        let map = ShardMap::single_node(local.id);
        let store = ShardMapStore::new(local, map);
        store.add_node(remote.clone()).unwrap();

        store
            .update_node_state(&remote.id, NodeState::Down)
            .unwrap();
        let updated = store.node_by_id(&remote.id).unwrap();
        assert_eq!(updated.state, NodeState::Down);
    }

    #[test]
    fn membership_update_unknown_node_fails() {
        let local = test_identity(1, 7380);
        let unknown = NodeId::from_raw(99);
        let map = ShardMap::single_node(local.id);
        let store = ShardMapStore::new(local, map);

        let result = store.update_node_state(&unknown, NodeState::Active);
        assert!(result.is_err());
    }

    #[test]
    fn active_nodes_returns_all_members() {
        let local = test_identity(1, 7380);
        let remote_a = test_identity(2, 7381);
        let remote_b = test_identity(3, 7382);
        let map = ShardMap::single_node(local.id);
        let store = ShardMapStore::new(local, map);
        store.add_node(remote_a).unwrap();
        store.add_node(remote_b).unwrap();

        let nodes = store.active_nodes();
        assert_eq!(nodes.len(), 3);
    }
}
