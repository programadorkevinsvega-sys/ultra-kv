use std::sync::Arc;
use std::time::Instant;

use dashmap::DashMap;

use crate::domain::entities::node::NodeId;
use crate::domain::ports::shard_router::ShardRouter;
use crate::infrastructure::cluster::slot_hash::key_to_slot;

/// Cached hot-key read value across cluster peer nodes.
#[derive(Debug, Clone)]
pub struct HotKeyReadEntry {
    pub value: Vec<u8>,
    pub cached_at: Instant,
    pub ttl_ms: u64,
}

impl HotKeyReadEntry {
    pub fn is_expired(&self, now: Instant) -> bool {
        now.duration_since(self.cached_at).as_millis() as u64 >= self.ttl_ms
    }
}

/// Unified Memory Fabric providing global key space resolution and hot-key read caching.
pub struct GlobalKeySpace {
    shard_router: Arc<dyn ShardRouter>,
    hot_key_cache: DashMap<Vec<u8>, HotKeyReadEntry>,
    max_hot_keys: usize,
}

impl GlobalKeySpace {
    pub fn new(shard_router: Arc<dyn ShardRouter>, max_hot_keys: usize) -> Self {
        Self {
            shard_router,
            hot_key_cache: DashMap::new(),
            max_hot_keys: max_hot_keys.max(100),
        }
    }

    /// Resolves the primary owner node for any key in the global space.
    pub fn owner_of_key(&self, key: &[u8]) -> NodeId {
        let slot = key_to_slot(key);
        self.shard_router.owner_of_slot(slot)
    }

    /// Returns true if two keys are guaranteed to be co-located on the same slot/node.
    pub fn is_colocated(&self, key1: &[u8], key2: &[u8]) -> bool {
        key_to_slot(key1) == key_to_slot(key2)
    }

    /// Caches a hot read-only key value locally for peer-node acceleration.
    pub fn cache_hot_read(&self, key: &[u8], value: Vec<u8>, ttl_ms: u64) {
        if self.hot_key_cache.len() >= self.max_hot_keys {
            // Evict oldest or expired entries
            let now = Instant::now();
            self.hot_key_cache.retain(|_, entry| !entry.is_expired(now));
        }

        self.hot_key_cache.insert(
            key.to_vec(),
            HotKeyReadEntry {
                value,
                cached_at: Instant::now(),
                ttl_ms,
            },
        );
    }

    /// Fetches a hot key read value if cached and not expired.
    pub fn get_hot_read(&self, key: &[u8]) -> Option<Vec<u8>> {
        let now = Instant::now();
        self.hot_key_cache
            .get(key)
            .filter(|entry| !entry.is_expired(now))
            .map(|entry| entry.value.clone())
    }


    /// Invalidates a cached hot key read value on write or delete.
    pub fn invalidate_hot_read(&self, key: &[u8]) {
        self.hot_key_cache.remove(key);
    }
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
    fn global_keyspace_colocation_and_ownership() {
        let node_a = test_node(1);
        let map = ShardMap::single_node(node_a.id);
        let store = Arc::new(ShardMapStore::new(node_a.clone(), map));

        let fabric = GlobalKeySpace::new(store.clone(), 500);

        let key1 = b"{user:1001}:profile";
        let key2 = b"{user:1001}:orders";
        let key3 = b"{other:2002}:profile";

        assert_eq!(fabric.owner_of_key(key1), node_a.id);
        assert!(fabric.is_colocated(key1, key2));

        let slot1 = key_to_slot(key1);
        let slot3 = key_to_slot(key3);
        if slot1 == slot3 {
            assert!(fabric.is_colocated(key1, key3));
        } else {
            assert!(!fabric.is_colocated(key1, key3));
        }
    }

    #[test]
    fn hot_key_read_caching_and_invalidation() {
        let node_a = test_node(1);
        let map = ShardMap::single_node(node_a.id);
        let store = Arc::new(ShardMapStore::new(node_a.clone(), map));

        let fabric = GlobalKeySpace::new(store, 500);

        fabric.cache_hot_read(b"hot_key", b"hot_val".to_vec(), 1000);
        let cached = fabric.get_hot_read(b"hot_key").unwrap();
        assert_eq!(cached, b"hot_val");

        fabric.invalidate_hot_read(b"hot_key");
        assert!(fabric.get_hot_read(b"hot_key").is_none());
    }
}
