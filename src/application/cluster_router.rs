use std::sync::Arc;

use crate::application::engine::KvEngine;
use crate::domain::entities::node::NodeIdentity;
use crate::domain::entities::shard::SlotState;
use crate::domain::entities::storage::StorageClass;
use crate::domain::ports::cluster_membership::ClusterMembership;
use crate::domain::ports::cluster_rpc::ClusterRpcClient;
use crate::domain::ports::shard_router::ShardRouter;
use crate::shared::engine_target::EngineTarget;
use crate::shared::error::{KvError, KvResult};

/// Result of routing a key to its owning node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RouteDecision {
    /// The key belongs to a slot owned by this node. Execute locally.
    Local,
    /// The key belongs to a slot owned by a remote node.
    Remote { owner: NodeIdentity, slot: u16 },
    /// The slot is being migrated. The caller must handle ASK semantics.
    Migrating {
        source: NodeIdentity,
        destination: NodeIdentity,
        slot: u16,
    },
}

/// Central cluster routing service that resolves key ownership and forwards operations.
///
/// In single-node mode (`ULTRA_KV_CLUSTER_ENABLED=false`), this type is not
/// instantiated at all. When active, it wraps the shard router, membership, and RPC client
/// to produce deterministic `RouteDecision` values and execute remote operations.
pub struct ClusterRouter {
    router: Arc<dyn ShardRouter>,
    membership: Arc<dyn ClusterMembership>,
    rpc_client: Option<Arc<dyn ClusterRpcClient>>,
}

impl ClusterRouter {
    /// Creates a new cluster router backed by the given shard router and
    /// membership implementations without an RPC client.
    pub fn new(router: Arc<dyn ShardRouter>, membership: Arc<dyn ClusterMembership>) -> Self {
        Self {
            router,
            membership,
            rpc_client: None,
        }
    }

    /// Creates a new cluster router with an RPC client for transparent remote forwarding.
    pub fn with_rpc_client(
        router: Arc<dyn ShardRouter>,
        membership: Arc<dyn ClusterMembership>,
        rpc_client: Arc<dyn ClusterRpcClient>,
    ) -> Self {
        Self {
            router,
            membership,
            rpc_client: Some(rpc_client),
        }
    }

    /// Determines whether a key should be handled locally or forwarded.
    pub fn route_key(&self, key: &[u8]) -> KvResult<RouteDecision> {
        let slot = self.router.slot_for_key(key);
        let map = self.router.shard_map();
        let assignment = map.assignment(slot);

        match assignment.state {
            SlotState::Stable => {
                if self.router.is_local(slot) {
                    Ok(RouteDecision::Local)
                } else {
                    let owner = self.membership.node_by_id(&assignment.primary).ok_or(
                        KvError::ClusterNodeUnreachable {
                            node_id: format!("{}", assignment.primary),
                        },
                    )?;
                    Ok(RouteDecision::Remote { owner, slot })
                }
            }
            SlotState::Migrating { from, to } => {
                let source =
                    self.membership
                        .node_by_id(&from)
                        .ok_or(KvError::ClusterNodeUnreachable {
                            node_id: format!("{from}"),
                        })?;
                let destination =
                    self.membership
                        .node_by_id(&to)
                        .ok_or(KvError::ClusterNodeUnreachable {
                            node_id: format!("{to}"),
                        })?;
                Ok(RouteDecision::Migrating {
                    source,
                    destination,
                    slot,
                })
            }
            SlotState::Importing { from } => {
                if self.router.is_local(slot) {
                    Ok(RouteDecision::Local)
                } else {
                    let owner = self.membership.node_by_id(&from).ok_or(
                        KvError::ClusterNodeUnreachable {
                            node_id: format!("{from}"),
                        },
                    )?;
                    Ok(RouteDecision::Remote { owner, slot })
                }
            }
        }
    }

    /// Executes a GET operation, performing local evaluation or forwarding to the owner node.
    pub async fn execute_get<E: KvEngine>(
        &self,
        target: EngineTarget,
        key: &[u8],
        local_engine: &mut E,
    ) -> KvResult<Option<Vec<u8>>> {
        match self.route_key(key)? {
            RouteDecision::Local => {
                let val = local_engine.get(key).await?;
                Ok(val.map(|bytes| bytes.as_ref().to_vec()))
            }
            RouteDecision::Remote { owner, slot } => {
                if let Some(ref rpc) = self.rpc_client {
                    rpc.execute_remote_get(&owner, target, key).await
                } else {
                    Err(KvError::ClusterSlotNotOwned {
                        slot,
                        owner_addr: owner.client_addr.to_string(),
                    })
                }
            }
            RouteDecision::Migrating {
                destination, slot, ..
            } => {
                if let Some(ref rpc) = self.rpc_client {
                    rpc.execute_remote_get(&destination, target, key).await
                } else {
                    Err(KvError::ClusterMigrationInProgress { slot })
                }
            }
        }
    }

    /// Executes a PUT operation, performing local evaluation or forwarding to the owner node.
    pub async fn execute_put<E: KvEngine>(
        &self,
        target: EngineTarget,
        key: &[u8],
        value: &[u8],
        ttl_ms: Option<u64>,
        local_engine: &mut E,
    ) -> KvResult<()> {
        match self.route_key(key)? {
            RouteDecision::Local => {
                local_engine
                    .set(key, value, ttl_ms, StorageClass::Hot)
                    .await
            }
            RouteDecision::Remote { owner, slot } => {
                if let Some(ref rpc) = self.rpc_client {
                    rpc.execute_remote_put(&owner, target, key, value, ttl_ms)
                        .await
                } else {
                    Err(KvError::ClusterSlotNotOwned {
                        slot,
                        owner_addr: owner.client_addr.to_string(),
                    })
                }
            }
            RouteDecision::Migrating {
                destination, slot, ..
            } => {
                if let Some(ref rpc) = self.rpc_client {
                    rpc.execute_remote_put(&destination, target, key, value, ttl_ms)
                        .await
                } else {
                    Err(KvError::ClusterMigrationInProgress { slot })
                }
            }
        }
    }

    /// Executes a DELETE operation, performing local evaluation or forwarding to the owner node.
    pub async fn execute_delete<E: KvEngine>(
        &self,
        target: EngineTarget,
        key: &[u8],
        local_engine: &mut E,
    ) -> KvResult<bool> {
        match self.route_key(key)? {
            RouteDecision::Local => local_engine.delete(key).await,
            RouteDecision::Remote { owner, slot } => {
                if let Some(ref rpc) = self.rpc_client {
                    rpc.execute_remote_delete(&owner, target, key).await
                } else {
                    Err(KvError::ClusterSlotNotOwned {
                        slot,
                        owner_addr: owner.client_addr.to_string(),
                    })
                }
            }
            RouteDecision::Migrating {
                destination, slot, ..
            } => {
                if let Some(ref rpc) = self.rpc_client {
                    rpc.execute_remote_delete(&destination, target, key).await
                } else {
                    Err(KvError::ClusterMigrationInProgress { slot })
                }
            }
        }
    }

    /// Returns the slot number for a key without resolving ownership.
    pub fn slot_for_key(&self, key: &[u8]) -> u16 {
        self.router.slot_for_key(key)
    }

    /// Returns the current shard map version.
    pub fn shard_map_version(&self) -> u64 {
        self.router.shard_map_version()
    }

    /// Returns a reference to the underlying membership.
    pub fn membership(&self) -> &dyn ClusterMembership {
        self.membership.as_ref()
    }

    /// Returns a reference to the underlying shard router.
    pub fn shard_router(&self) -> &dyn ShardRouter {
        self.router.as_ref()
    }
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]

    use std::sync::Arc;

    use super::{ClusterRouter, RouteDecision};
    use crate::domain::entities::node::{NodeId, NodeIdentity, NodeState};
    use crate::domain::entities::shard::ShardMap;
    use crate::domain::ports::local_ram_engine::LocalRamEngineConfig;
    use crate::infrastructure::cluster::shard_map_store::ShardMapStore;
    use crate::infrastructure::memory::HotEngine;
    use crate::shared::engine_target::EngineTarget;

    fn test_hot_engine_config() -> LocalRamEngineConfig {
        LocalRamEngineConfig {
            max_key_bytes: 64,
            max_value_bytes: 1024,
            max_ttl_ms: 60000,
            max_entries: 1000,
            max_memory_bytes: 1 << 20,
            metrics_enabled: false,
        }
    }

    fn test_identity(raw: u128, port: u16) -> NodeIdentity {
        NodeIdentity {
            id: NodeId::from_raw(raw),
            rpc_addr: format!("10.0.1.{raw}:{port}").parse().unwrap(),
            client_addr: format!("10.0.1.{raw}:6379").parse().unwrap(),
            region: "us-east-1".into(),
            zone: "us-east-1a".into(),
            capacity_weight: 100,
            state: NodeState::Active,
            joined_at_ms: 1000,
        }
    }

    #[test]
    fn single_node_routes_all_keys_locally() {
        let local = test_identity(1, 7380);
        let map = ShardMap::single_node(local.id);
        let store = Arc::new(ShardMapStore::new(local, map));
        let router = ClusterRouter::new(store.clone(), store);

        for key in [b"key1".as_slice(), b"user:123", b"session:abc"] {
            let decision = router.route_key(key).unwrap();
            assert_eq!(
                decision,
                RouteDecision::Local,
                "key {:?} should be local",
                key
            );
        }
    }

    #[tokio::test]
    async fn execute_get_put_delete_local_on_single_node() {
        let local = test_identity(1, 7380);
        let map = ShardMap::single_node(local.id);
        let store = Arc::new(ShardMapStore::new(local, map));
        let router = ClusterRouter::new(store.clone(), store);
        let mut engine = HotEngine::new(test_hot_engine_config()).expect("hot engine");

        router
            .execute_put(EngineTarget::Hot, b"k1", b"v1", None, &mut engine)
            .await
            .unwrap();

        let val = router
            .execute_get(EngineTarget::Hot, b"k1", &mut engine)
            .await
            .unwrap();
        assert_eq!(val, Some(b"v1".to_vec()));

        let deleted = router
            .execute_delete(EngineTarget::Hot, b"k1", &mut engine)
            .await
            .unwrap();
        assert!(deleted);

        let val_after = router
            .execute_get(EngineTarget::Hot, b"k1", &mut engine)
            .await
            .unwrap();
        assert_eq!(val_after, None);
    }
}
