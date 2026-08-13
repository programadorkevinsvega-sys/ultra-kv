use serde::{Deserialize, Serialize};
use smallvec::SmallVec;

use super::node::NodeId;

/// Number of hash slots in the cluster. Matches Redis Cluster for familiarity.
pub const HASH_SLOT_COUNT: u16 = 16384;

/// Assignment of a single hash slot to a primary node and its replicas.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SlotAssignment {
    pub primary: NodeId,
    pub replicas: SmallVec<[NodeId; 2]>,
    pub state: SlotState,
}

/// State of a hash slot during normal operation or migration.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SlotState {
    /// Slot is stable and owned by the assigned primary.
    Stable,
    /// Slot is being migrated from one node to another.
    Migrating { from: NodeId, to: NodeId },
    /// Slot is being imported into this node from another.
    Importing { from: NodeId },
}

impl SlotState {
    pub const fn is_stable(self) -> bool {
        matches!(self, Self::Stable)
    }
}

/// Global mapping of all 16384 hash slots to cluster nodes.
///
/// The version increases monotonically with every update. Stale versions
/// (lower than the current) must be rejected.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShardMap {
    version: u64,
    slots: Vec<SlotAssignment>,
}

impl ShardMap {
    /// Creates a new shard map assigning all slots to a single node.
    pub fn single_node(node: NodeId) -> Self {
        let assignment = SlotAssignment {
            primary: node,
            replicas: SmallVec::new(),
            state: SlotState::Stable,
        };
        Self {
            version: 1,
            slots: vec![assignment; HASH_SLOT_COUNT as usize],
        }
    }

    /// Creates a shard map distributing slots evenly across the given nodes.
    ///
    /// Returns `None` if the node list is empty.
    pub fn distributed(nodes: &[NodeId]) -> Option<Self> {
        if nodes.is_empty() {
            return None;
        }
        let count = nodes.len();
        let slots = (0..HASH_SLOT_COUNT as usize)
            .map(|slot_index| SlotAssignment {
                primary: nodes[slot_index % count],
                replicas: SmallVec::new(),
                state: SlotState::Stable,
            })
            .collect();
        Some(Self { version: 1, slots })
    }

    pub fn version(&self) -> u64 {
        self.version
    }

    /// Returns the slot assignment for the given slot index.
    ///
    /// Panics if `slot >= HASH_SLOT_COUNT`.
    pub fn assignment(&self, slot: u16) -> &SlotAssignment {
        &self.slots[slot as usize]
    }

    /// Returns the primary node for the given slot.
    pub fn primary_of(&self, slot: u16) -> NodeId {
        self.slots[slot as usize].primary
    }

    /// Returns true if the given node is the primary of the slot.
    pub fn is_primary(&self, slot: u16, node: NodeId) -> bool {
        self.slots[slot as usize].primary == node
    }

    /// Returns the total number of slots.
    pub fn slot_count(&self) -> u16 {
        HASH_SLOT_COUNT
    }

    /// Counts how many slots are assigned to the given node as primary.
    pub fn slots_owned_by(&self, node: NodeId) -> u16 {
        self.slots
            .iter()
            .filter(|assignment| assignment.primary == node)
            .count() as u16
    }

    /// Lists all unique primary node IDs in the shard map.
    pub fn primary_nodes(&self) -> Vec<NodeId> {
        let mut nodes: Vec<NodeId> = self
            .slots
            .iter()
            .map(|assignment| assignment.primary)
            .collect();
        nodes.sort();
        nodes.dedup();
        nodes
    }

    /// Reassigns a slot to a new primary. Increments the map version.
    ///
    /// Returns an error if the slot index is out of range.
    pub fn reassign_slot(
        &mut self,
        slot: u16,
        new_primary: NodeId,
    ) -> Result<(), &'static str> {
        let entry = self
            .slots
            .get_mut(slot as usize)
            .ok_or("slot index out of range")?;
        entry.primary = new_primary;
        entry.state = SlotState::Stable;
        self.version += 1;
        Ok(())
    }

    /// Marks a slot as migrating from one node to another. Increments version.
    pub fn begin_migration(
        &mut self,
        slot: u16,
        from: NodeId,
        to: NodeId,
    ) -> Result<(), &'static str> {
        let entry = self
            .slots
            .get_mut(slot as usize)
            .ok_or("slot index out of range")?;
        if entry.primary != from {
            return Err("migration source must be the current primary");
        }
        entry.state = SlotState::Migrating { from, to };
        self.version += 1;
        Ok(())
    }

    /// Completes a migration by assigning the slot to the destination node.
    pub fn complete_migration(&mut self, slot: u16, to: NodeId) -> Result<(), &'static str> {
        let entry = self
            .slots
            .get_mut(slot as usize)
            .ok_or("slot index out of range")?;
        match entry.state {
            SlotState::Migrating { to: expected, .. } if expected == to => {
                entry.primary = to;
                entry.state = SlotState::Stable;
                self.version += 1;
                Ok(())
            }
            SlotState::Migrating { .. } => Err("migration destination mismatch"),
            _ => Err("slot is not in migration state"),
        }
    }

    /// Returns true if all slots are in `Stable` state.
    pub fn is_fully_stable(&self) -> bool {
        self.slots.iter().all(|slot| slot.state.is_stable())
    }

    /// Returns the raw slot assignments slice.
    pub fn slots(&self) -> &[SlotAssignment] {
        &self.slots
    }
}

impl PartialEq for ShardMap {
    fn eq(&self, other: &Self) -> bool {
        self.version == other.version && self.slots == other.slots
    }
}

impl Eq for ShardMap {}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]

    use smallvec::SmallVec;

    use super::{HASH_SLOT_COUNT, ShardMap, SlotAssignment, SlotState};
    use crate::domain::entities::node::NodeId;

    fn test_node(raw: u128) -> NodeId {
        NodeId::from_raw(raw)
    }

    #[test]
    fn single_node_map_assigns_all_slots_to_one_node() {
        let node = test_node(1);
        let map = ShardMap::single_node(node);
        assert_eq!(map.version(), 1);
        assert_eq!(map.slot_count(), HASH_SLOT_COUNT);
        assert_eq!(map.slots_owned_by(node), HASH_SLOT_COUNT);
        assert!(map.is_fully_stable());
        for slot in 0..HASH_SLOT_COUNT {
            assert_eq!(map.primary_of(slot), node);
            assert!(map.is_primary(slot, node));
        }
    }

    #[test]
    fn distributed_map_covers_all_slots_and_distributes_evenly() {
        let nodes = vec![test_node(1), test_node(2), test_node(3)];
        let map = ShardMap::distributed(&nodes).unwrap();

        // All slots assigned
        assert_eq!(map.slot_count(), HASH_SLOT_COUNT);
        assert!(map.is_fully_stable());

        // Distribution is approximately even
        for &node in &nodes {
            let owned = map.slots_owned_by(node);
            let expected = HASH_SLOT_COUNT / 3;
            assert!(
                owned >= expected && owned <= expected + 1,
                "node {node} owns {owned} slots, expected ~{expected}"
            );
        }

        // Primary nodes list
        let mut primaries = map.primary_nodes();
        primaries.sort();
        let mut expected = nodes.clone();
        expected.sort();
        assert_eq!(primaries, expected);
    }

    #[test]
    fn distributed_returns_none_for_empty_nodes() {
        assert!(ShardMap::distributed(&[]).is_none());
    }

    #[test]
    fn reassign_slot_changes_primary_and_increments_version() {
        let node_a = test_node(1);
        let node_b = test_node(2);
        let mut map = ShardMap::single_node(node_a);
        assert_eq!(map.version(), 1);

        map.reassign_slot(100, node_b).unwrap();
        assert_eq!(map.version(), 2);
        assert_eq!(map.primary_of(100), node_b);
        assert!(map.is_primary(100, node_b));
        assert!(!map.is_primary(100, node_a));
    }

    #[test]
    fn migration_lifecycle_transitions_correctly() {
        let from = test_node(1);
        let to = test_node(2);
        let mut map = ShardMap::single_node(from);

        // Begin migration
        map.begin_migration(42, from, to).unwrap();
        assert_eq!(map.version(), 2);
        assert!(!map.is_fully_stable());
        assert_eq!(
            map.assignment(42).state,
            SlotState::Migrating { from, to }
        );

        // Complete migration
        map.complete_migration(42, to).unwrap();
        assert_eq!(map.version(), 3);
        assert_eq!(map.primary_of(42), to);
        assert_eq!(map.assignment(42).state, SlotState::Stable);
    }

    #[test]
    fn begin_migration_rejects_wrong_source() {
        let node_a = test_node(1);
        let node_b = test_node(2);
        let node_c = test_node(3);
        let mut map = ShardMap::single_node(node_a);

        assert_eq!(
            map.begin_migration(0, node_b, node_c),
            Err("migration source must be the current primary")
        );
    }

    #[test]
    fn complete_migration_rejects_wrong_destination_and_non_migrating() {
        let from = test_node(1);
        let to = test_node(2);
        let wrong = test_node(3);
        let mut map = ShardMap::single_node(from);

        // Not migrating
        assert_eq!(
            map.complete_migration(0, to),
            Err("slot is not in migration state")
        );

        // Wrong destination
        map.begin_migration(0, from, to).unwrap();
        assert_eq!(
            map.complete_migration(0, wrong),
            Err("migration destination mismatch")
        );
    }

    #[test]
    fn slot_state_is_stable_predicate() {
        assert!(SlotState::Stable.is_stable());
        assert!(!SlotState::Migrating {
            from: test_node(1),
            to: test_node(2),
        }
        .is_stable());
        assert!(!SlotState::Importing {
            from: test_node(1),
        }
        .is_stable());
    }

    #[test]
    fn slot_assignment_clone_and_equality() {
        let assignment = SlotAssignment {
            primary: test_node(1),
            replicas: SmallVec::from_slice(&[test_node(2)]),
            state: SlotState::Stable,
        };
        let cloned = assignment.clone();
        assert_eq!(assignment, cloned);
    }
}
