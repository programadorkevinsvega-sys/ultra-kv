use std::sync::Arc;

use crate::domain::entities::node::NodeId;
use crate::domain::entities::shard::ShardMap;
use crate::shared::error::KvResult;

/// Port for shard-based key routing.
///
/// Implementations map keys to hash slots and resolve slot ownership to cluster
/// nodes. The shard map is versioned and can be updated atomically.
pub trait ShardRouter: Send + Sync {
    /// Computes the hash slot for a key (0..16383).
    fn slot_for_key(&self, key: &[u8]) -> u16;

    /// Returns the primary owner of the given slot.
    fn owner_of_slot(&self, slot: u16) -> NodeId;

    /// Returns true if the given slot is owned by the local node.
    fn is_local(&self, slot: u16) -> bool;

    /// Returns the current shard map version.
    fn shard_map_version(&self) -> u64;

    /// Returns a snapshot of the current shard map.
    fn shard_map(&self) -> Arc<ShardMap>;

    /// Replaces the shard map. Returns an error if the new version is not
    /// strictly greater than the current version.
    fn update_shard_map(&self, map: ShardMap) -> KvResult<()>;
}
