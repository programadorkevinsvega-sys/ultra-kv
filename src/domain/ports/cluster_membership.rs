use crate::domain::entities::node::{NodeId, NodeIdentity, NodeState};
use crate::shared::error::KvResult;

/// Port for cluster membership management.
///
/// Implementations track the set of nodes in the cluster, their state, and
/// provide lookup by ID. The local node identity is always available.
pub trait ClusterMembership: Send + Sync {
    /// Returns the identity of this node.
    fn local_node(&self) -> &NodeIdentity;

    /// Returns all nodes currently tracked by the membership layer.
    fn active_nodes(&self) -> Vec<NodeIdentity>;

    /// Looks up a node by its unique identifier.
    fn node_by_id(&self, id: &NodeId) -> Option<NodeIdentity>;

    /// Updates the state of a known node. Returns an error if the node is not
    /// tracked.
    fn update_node_state(&self, id: &NodeId, state: NodeState) -> KvResult<()>;

    /// Registers a new node in the membership. Returns an error if the node ID
    /// already exists.
    fn add_node(&self, identity: NodeIdentity) -> KvResult<()>;

    /// Removes a node from the membership tracking. Returns an error if the
    /// node is not tracked.
    fn remove_node(&self, id: &NodeId) -> KvResult<()>;

    /// Returns the number of tracked nodes.
    fn node_count(&self) -> usize;
}
