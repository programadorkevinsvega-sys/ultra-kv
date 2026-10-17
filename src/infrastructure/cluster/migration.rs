use std::sync::Arc;

use crc32fast::Hasher;
use serde::{Deserialize, Serialize};

use crate::domain::entities::node::NodeId;
use crate::domain::ports::shard_router::ShardRouter;
use crate::shared::engine_target::EngineTarget;
use crate::shared::error::{KvError, KvResult};

/// Payload containing a chunk of key-value records during live slot migration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SlotMigrationChunk {
    pub slot: u16,
    pub chunk_index: u32,
    pub total_chunks: u32,
    pub target: EngineTarget,
    pub keys: Vec<Vec<u8>>,
    pub values: Vec<Vec<u8>>,
    pub ttls_ms: Vec<Option<u64>>,
    pub checksum: u32,
}

impl SlotMigrationChunk {
    /// Computes the CRC32 checksum over the chunk keys and values.
    pub fn compute_checksum(keys: &[Vec<u8>], values: &[Vec<u8>]) -> u32 {
        let mut hasher = Hasher::new();
        for key in keys {
            hasher.update(key);
        }
        for val in values {
            hasher.update(val);
        }
        hasher.finalize()
    }

    /// Creates a new migration chunk with auto-calculated CRC32 checksum.
    pub fn new(
        slot: u16,
        chunk_index: u32,
        total_chunks: u32,
        target: EngineTarget,
        keys: Vec<Vec<u8>>,
        values: Vec<Vec<u8>>,
        ttls_ms: Vec<Option<u64>>,
    ) -> Self {
        let checksum = Self::compute_checksum(&keys, &values);
        Self {
            slot,
            chunk_index,
            total_chunks,
            target,
            keys,
            values,
            ttls_ms,
            checksum,
        }
    }

    /// Verifies that the chunk payload matches its declared CRC32 checksum.
    pub fn verify_checksum(&self) -> bool {
        Self::compute_checksum(&self.keys, &self.values) == self.checksum
    }
}

/// Redirection decision for client requests targeting migrating or reassigned slots.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RedirectionDecision {
    /// Client should retry request at target node with `ASK <slot> <ip:port>`.
    Ask { slot: u16, target_addr: String },
    /// Client should update its slot map and retry at `MOVED <slot> <ip:port>`.
    Moved { slot: u16, owner_addr: String },
}

/// Manager handling online slot rebalancing and chunk migration.
pub struct SlotMigrationManager {
    shard_router: Arc<dyn ShardRouter>,
}

impl SlotMigrationManager {
    pub fn new(shard_router: Arc<dyn ShardRouter>) -> Self {
        Self { shard_router }
    }

    /// Begins migration of a slot from source node `from` to destination node `to`.
    pub fn begin_migration(&self, slot: u16, from: NodeId, to: NodeId) -> KvResult<()> {
        let mut map = self.shard_router.shard_map().as_ref().clone();
        map.begin_migration(slot, from, to)
            .map_err(|err| KvError::Message(err.to_string()))?;
        self.shard_router.update_shard_map(map)?;
        Ok(())
    }

    /// Completes migration of a slot to destination node `to`.
    pub fn complete_migration(&self, slot: u16, to: NodeId) -> KvResult<()> {
        let mut map = self.shard_router.shard_map().as_ref().clone();
        map.complete_migration(slot, to)
            .map_err(|err| KvError::Message(err.to_string()))?;
        self.shard_router.update_shard_map(map)?;
        Ok(())
    }

    /// Validates an incoming migration chunk payload.
    pub fn validate_chunk(&self, chunk: &SlotMigrationChunk) -> KvResult<()> {
        if !chunk.verify_checksum() {
            return Err(KvError::ProtocolChecksumMismatch {
                expected: chunk.checksum,
                actual: SlotMigrationChunk::compute_checksum(&chunk.keys, &chunk.values),
            });
        }
        if chunk.keys.len() != chunk.values.len() || chunk.keys.len() != chunk.ttls_ms.len() {
            return Err(KvError::InvalidData(
                "migration chunk field length mismatch",
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]

    use super::*;
    use crate::domain::entities::node::{NodeId, NodeIdentity, NodeState};
    use crate::domain::entities::shard::{ShardMap, SlotState};
    use crate::domain::ports::shard_router::ShardRouter;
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
    fn chunk_checksum_validation() {
        let keys = vec![b"key1".to_vec(), b"key2".to_vec()];
        let values = vec![b"val1".to_vec(), b"val2".to_vec()];
        let ttls = vec![None, Some(5000)];

        let chunk = SlotMigrationChunk::new(10, 0, 1, EngineTarget::Hot, keys, values, ttls);
        assert!(chunk.verify_checksum());

        let mut corrupted = chunk.clone();
        corrupted.checksum ^= 0xFFFF_FFFF;
        assert!(!corrupted.verify_checksum());
    }

    #[test]
    fn migration_manager_lifecycle() {
        let node_a = test_node(1);
        let node_b = test_node(2);
        let initial_map = ShardMap::single_node(node_a.id);
        let store = Arc::new(ShardMapStore::new(node_a.clone(), initial_map));

        let manager = SlotMigrationManager::new(store.clone());

        // Begin migration
        manager.begin_migration(42, node_a.id, node_b.id).unwrap();
        assert_eq!(store.shard_map_version(), 2);
        match store.shard_map().assignment(42).state {
            SlotState::Migrating { from, to } => {
                assert_eq!(from, node_a.id);
                assert_eq!(to, node_b.id);
            }
            _ => panic!("expected Migrating state"),
        }

        // Complete migration
        manager.complete_migration(42, node_b.id).unwrap();
        assert_eq!(store.shard_map_version(), 3);
        assert_eq!(store.owner_of_slot(42), node_b.id);
        assert_eq!(store.shard_map().assignment(42).state, SlotState::Stable);
    }
}
