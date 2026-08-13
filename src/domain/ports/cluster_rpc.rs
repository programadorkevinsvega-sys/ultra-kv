use async_trait::async_trait;

use crate::domain::entities::node::NodeIdentity;
use crate::domain::entities::shard::ShardMap;
use crate::shared::engine_target::EngineTarget;
use crate::shared::error::KvResult;

/// Opcodes for inter-node binary RPC protocol over private VPC.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum RpcOpcode {
    Heartbeat = 0x01,
    Get = 0x02,
    Put = 0x03,
    Delete = 0x04,
    ShardMapSync = 0x05,
}

impl RpcOpcode {
    pub const fn from_u8(value: u8) -> Option<Self> {
        match value {
            0x01 => Some(Self::Heartbeat),
            0x02 => Some(Self::Get),
            0x03 => Some(Self::Put),
            0x04 => Some(Self::Delete),
            0x05 => Some(Self::ShardMapSync),
            _ => None,
        }
    }
}

/// Incoming or outgoing inter-node RPC request payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClusterRpcRequest {
    Heartbeat {
        sender: NodeIdentity,
    },
    Get {
        target: EngineTarget,
        key: Vec<u8>,
    },
    Put {
        target: EngineTarget,
        key: Vec<u8>,
        value: Vec<u8>,
        ttl_ms: Option<u64>,
    },
    Delete {
        target: EngineTarget,
        key: Vec<u8>,
    },
    ShardMapSync {
        map: ShardMap,
    },
}

impl ClusterRpcRequest {
    pub fn opcode(&self) -> RpcOpcode {
        match self {
            Self::Heartbeat { .. } => RpcOpcode::Heartbeat,
            Self::Get { .. } => RpcOpcode::Get,
            Self::Put { .. } => RpcOpcode::Put,
            Self::Delete { .. } => RpcOpcode::Delete,
            Self::ShardMapSync { .. } => RpcOpcode::ShardMapSync,
        }
    }
}

/// Response returned from a remote cluster node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClusterRpcResponse {
    OkValue(Option<Vec<u8>>),
    OkSuccess,
    OkDeleted(bool),
    ErrSlotNotOwned { slot: u16, owner_addr: String },
    ErrNodeUnreachable { node_id: String },
    ErrMessage(String),
}

/// Port for remote inter-node RPC invocation.
#[async_trait]
pub trait ClusterRpcClient: Send + Sync {
    /// Executes a remote GET request on the specified target node.
    async fn execute_remote_get(
        &self,
        target_node: &NodeIdentity,
        engine_target: EngineTarget,
        key: &[u8],
    ) -> KvResult<Option<Vec<u8>>>;

    /// Executes a remote PUT request on the specified target node.
    async fn execute_remote_put(
        &self,
        target_node: &NodeIdentity,
        engine_target: EngineTarget,
        key: &[u8],
        value: &[u8],
        ttl_ms: Option<u64>,
    ) -> KvResult<()>;

    /// Executes a remote DELETE request on the specified target node.
    async fn execute_remote_delete(
        &self,
        target_node: &NodeIdentity,
        engine_target: EngineTarget,
        key: &[u8],
    ) -> KvResult<bool>;

    /// Sends a heartbeat to a remote node to maintain active state.
    async fn send_heartbeat(
        &self,
        target_node: &NodeIdentity,
        local_identity: &NodeIdentity,
    ) -> KvResult<()>;
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]

    use super::*;
    use crate::domain::entities::node::{NodeId, NodeState};

    #[test]
    fn rpc_opcode_conversions() {
        assert_eq!(RpcOpcode::from_u8(0x01), Some(RpcOpcode::Heartbeat));
        assert_eq!(RpcOpcode::from_u8(0x02), Some(RpcOpcode::Get));
        assert_eq!(RpcOpcode::from_u8(0x03), Some(RpcOpcode::Put));
        assert_eq!(RpcOpcode::from_u8(0x04), Some(RpcOpcode::Delete));
        assert_eq!(RpcOpcode::from_u8(0x05), Some(RpcOpcode::ShardMapSync));
        assert_eq!(RpcOpcode::from_u8(0x00), None);
        assert_eq!(RpcOpcode::from_u8(0xFF), None);
    }

    #[test]
    fn cluster_rpc_request_opcodes() {
        let identity = NodeIdentity {
            id: NodeId::from_raw(1),
            rpc_addr: "10.0.1.1:7380".parse().unwrap(),
            client_addr: "10.0.1.1:6379".parse().unwrap(),
            region: "us-east-1".into(),
            zone: "us-east-1a".into(),
            capacity_weight: 100,
            state: NodeState::Active,
            joined_at_ms: 1000,
        };

        let req_hb = ClusterRpcRequest::Heartbeat {
            sender: identity.clone(),
        };
        assert_eq!(req_hb.opcode(), RpcOpcode::Heartbeat);

        let req_get = ClusterRpcRequest::Get {
            target: EngineTarget::Hot,
            key: b"k".to_vec(),
        };
        assert_eq!(req_get.opcode(), RpcOpcode::Get);

        let req_put = ClusterRpcRequest::Put {
            target: EngineTarget::Hot,
            key: b"k".to_vec(),
            value: b"v".to_vec(),
            ttl_ms: None,
        };
        assert_eq!(req_put.opcode(), RpcOpcode::Put);

        let req_del = ClusterRpcRequest::Delete {
            target: EngineTarget::Hot,
            key: b"k".to_vec(),
        };
        assert_eq!(req_del.opcode(), RpcOpcode::Delete);

        let req_sync = ClusterRpcRequest::ShardMapSync {
            map: ShardMap::single_node(identity.id),
        };
        assert_eq!(req_sync.opcode(), RpcOpcode::ShardMapSync);
    }
}
