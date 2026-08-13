use std::fmt;
use std::net::SocketAddr;

use serde::{Deserialize, Serialize};

/// Unique cluster node identifier generated from a random `u128`.
///
/// The value is immutable for the lifetime of the node and persists across
/// restarts. Ordering is arbitrary but stable.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct NodeId(u128);

impl NodeId {
    /// Creates a `NodeId` from a raw 128-bit value.
    pub const fn from_raw(raw: u128) -> Self {
        Self(raw)
    }

    /// Returns the raw 128-bit value.
    pub const fn as_raw(self) -> u128 {
        self.0
    }

    /// Generates a new random `NodeId`.
    pub fn generate() -> Self {
        Self(rand::random())
    }
}

impl fmt::Debug for NodeId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "NodeId({:032x})", self.0)
    }
}

impl fmt::Display for NodeId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{:032x}", self.0)
    }
}

/// Lifecycle state of a cluster node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum NodeState {
    /// Node is connecting to the cluster and syncing shard map.
    Joining,
    /// Node is fully operational and serving traffic.
    Active,
    /// Node is draining traffic before leaving the cluster.
    Leaving,
    /// Node is unreachable and pending failover.
    Down,
}

impl NodeState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Joining => "joining",
            Self::Active => "active",
            Self::Leaving => "leaving",
            Self::Down => "down",
        }
    }

    pub const fn is_serving(self) -> bool {
        matches!(self, Self::Active)
    }
}

impl fmt::Display for NodeState {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Full identity and metadata of a cluster node.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeIdentity {
    pub id: NodeId,
    /// VPC-private address for inter-node RPC. Must not be publicly routable.
    pub rpc_addr: SocketAddr,
    /// Client-facing address for MOVED/ASK redirections.
    pub client_addr: SocketAddr,
    pub region: String,
    pub zone: String,
    /// Relative capacity weight (1-1000). Higher means the node can own more
    /// slots during rebalancing.
    pub capacity_weight: u16,
    pub state: NodeState,
    /// Millisecond timestamp when the node first joined the cluster.
    pub joined_at_ms: u64,
}

impl NodeIdentity {
    /// Validates that the node identity meets minimum cluster requirements.
    pub fn validate(&self) -> Result<(), &'static str> {
        if self.capacity_weight == 0 {
            return Err("capacity_weight must be at least 1");
        }
        if self.capacity_weight > 1000 {
            return Err("capacity_weight must not exceed 1000");
        }
        if self.region.is_empty() {
            return Err("region must not be empty");
        }
        if self.zone.is_empty() {
            return Err("zone must not be empty");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]

    use std::collections::HashSet;

    use super::{NodeId, NodeIdentity, NodeState};

    #[test]
    fn node_id_generate_produces_distinct_values() {
        let ids: HashSet<u128> = (0..100).map(|_| NodeId::generate().as_raw()).collect();
        assert_eq!(ids.len(), 100);
    }

    #[test]
    fn node_id_roundtrips_through_raw() {
        let raw = 0xdead_beef_cafe_babe_1234_5678_9abc_def0_u128;
        let id = NodeId::from_raw(raw);
        assert_eq!(id.as_raw(), raw);
        assert_eq!(format!("{id}"), "deadbeefcafebabe123456789abcdef0");
        assert_eq!(
            format!("{id:?}"),
            "NodeId(deadbeefcafebabe123456789abcdef0)"
        );
    }

    #[test]
    fn node_state_string_representation_is_stable() {
        assert_eq!(NodeState::Joining.as_str(), "joining");
        assert_eq!(NodeState::Active.as_str(), "active");
        assert_eq!(NodeState::Leaving.as_str(), "leaving");
        assert_eq!(NodeState::Down.as_str(), "down");
        assert!(NodeState::Active.is_serving());
        assert!(!NodeState::Joining.is_serving());
        assert!(!NodeState::Leaving.is_serving());
        assert!(!NodeState::Down.is_serving());
    }

    #[test]
    fn node_identity_validates_capacity_weight_and_required_fields() {
        let valid = NodeIdentity {
            id: NodeId::generate(),
            rpc_addr: "10.0.1.1:7380".parse().unwrap(),
            client_addr: "10.0.1.1:6379".parse().unwrap(),
            region: "us-east-1".into(),
            zone: "us-east-1a".into(),
            capacity_weight: 100,
            state: NodeState::Active,
            joined_at_ms: 1000,
        };
        assert!(valid.validate().is_ok());

        let mut zero_weight = valid.clone();
        zero_weight.capacity_weight = 0;
        assert_eq!(
            zero_weight.validate(),
            Err("capacity_weight must be at least 1")
        );

        let mut over_weight = valid.clone();
        over_weight.capacity_weight = 1001;
        assert_eq!(
            over_weight.validate(),
            Err("capacity_weight must not exceed 1000")
        );

        let mut empty_region = valid.clone();
        empty_region.region = String::new();
        assert_eq!(
            empty_region.validate(),
            Err("region must not be empty")
        );

        let mut empty_zone = valid.clone();
        empty_zone.zone = String::new();
        assert_eq!(
            empty_zone.validate(),
            Err("zone must not be empty")
        );
    }

    #[test]
    fn node_id_ordering_is_deterministic() {
        let a = NodeId::from_raw(1);
        let b = NodeId::from_raw(2);
        assert!(a < b);
        assert_eq!(a, NodeId::from_raw(1));
    }
}
