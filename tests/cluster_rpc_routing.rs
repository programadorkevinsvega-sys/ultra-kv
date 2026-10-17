use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::watch;

use ultra_kv::{
    ClusterMembership, ClusterRouter, ClusterRpcClient, ClusterRpcServer, EngineProvider,
    EngineTarget, HotEngine, KvEngine, KvError, KvResult, NodeId, NodeIdentity, NodeState,
    RpcConnectionPool, ShardMap, ShardMapStore, ShardRouter, key_to_slot,
};

struct TestEngineProvider {
    hot_engine: HotEngine,
}

#[async_trait]
impl EngineProvider for TestEngineProvider {
    async fn execute_get(&self, target: EngineTarget, key: &[u8]) -> KvResult<Option<Vec<u8>>> {
        if target == EngineTarget::Hot {
            let mut engine = self.hot_engine.clone();
            let val = engine.get(key).await?;
            Ok(val.map(|v| v.as_ref().to_vec()))
        } else {
            Err(KvError::Message("unsupported engine target".into()))
        }
    }

    async fn execute_put(
        &self,
        target: EngineTarget,
        key: &[u8],
        value: &[u8],
        ttl_ms: Option<u64>,
    ) -> KvResult<()> {
        if target == EngineTarget::Hot {
            let mut engine = self.hot_engine.clone();
            engine
                .set(
                    key,
                    value,
                    ttl_ms,
                    ultra_kv::domain::entities::storage::StorageClass::Hot,
                )
                .await
        } else {
            Err(KvError::Message("unsupported engine target".into()))
        }
    }

    async fn execute_delete(&self, target: EngineTarget, key: &[u8]) -> KvResult<bool> {
        if target == EngineTarget::Hot {
            let mut engine = self.hot_engine.clone();
            engine.delete(key).await
        } else {
            Err(KvError::Message("unsupported engine target".into()))
        }
    }
}

use ultra_kv::domain::ports::local_ram_engine::LocalRamEngineConfig;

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

fn create_node_identity(id_raw: u128, rpc_port: u16) -> NodeIdentity {
    NodeIdentity {
        id: NodeId::from_raw(id_raw),
        rpc_addr: format!("127.0.0.1:{rpc_port}").parse().unwrap(),
        client_addr: format!("127.0.0.1:{}", rpc_port + 1000).parse().unwrap(),
        region: "us-east-1".into(),
        zone: "us-east-1a".into(),
        capacity_weight: 100,
        state: NodeState::Active,
        joined_at_ms: 1000,
    }
}

#[tokio::test]
async fn multi_node_cluster_rpc_forwarding_and_routing() {
    let node_a_id = NodeId::from_raw(1);
    let node_b_id = NodeId::from_raw(2);

    let identity_a = create_node_identity(1, 18380);
    let identity_b = create_node_identity(2, 18381);

    let shard_map = ShardMap::distributed(&[node_a_id, node_b_id]).expect("valid map");

    // Node A store & engines
    let store_a = Arc::new(ShardMapStore::new(identity_a.clone(), shard_map.clone()));
    store_a.add_node(identity_b.clone()).unwrap();
    let mut hot_engine_a = HotEngine::new(test_hot_engine_config()).expect("valid hot engine");
    let provider_a = Arc::new(TestEngineProvider {
        hot_engine: hot_engine_a.clone(),
    });

    // Node B store & engines
    let store_b = Arc::new(ShardMapStore::new(identity_b.clone(), shard_map.clone()));
    store_b.add_node(identity_a.clone()).unwrap();
    let mut hot_engine_b = HotEngine::new(test_hot_engine_config()).expect("valid hot engine");

    let provider_b = Arc::new(TestEngineProvider {
        hot_engine: hot_engine_b.clone(),
    });

    // Start Node A RPC server
    let server_a = ClusterRpcServer::new(
        identity_a.rpc_addr,
        store_a.clone(),
        store_a.clone(),
        provider_a,
    );
    let (shutdown_a_tx, shutdown_a_rx) = watch::channel(false);
    tokio::spawn(async move {
        server_a.run(shutdown_a_rx).await.unwrap();
    });

    // Start Node B RPC server
    let server_b = ClusterRpcServer::new(
        identity_b.rpc_addr,
        store_b.clone(),
        store_b.clone(),
        provider_b,
    );
    let (shutdown_b_tx, shutdown_b_rx) = watch::channel(false);
    tokio::spawn(async move {
        server_b.run(shutdown_b_rx).await.unwrap();
    });

    tokio::time::sleep(Duration::from_millis(50)).await;

    // Shared RPC pool
    let rpc_pool = Arc::new(RpcConnectionPool::new(4, 2000));
    let router_a =
        ClusterRouter::with_rpc_client(store_a.clone(), store_a.clone(), rpc_pool.clone());

    // Find keys that map to Node A and Node B
    let mut local_key = Vec::new();
    let mut remote_key = Vec::new();

    for i in 0_u32..500 {
        let key = format!("cluster_test_key_{i}").into_bytes();
        let slot = key_to_slot(&key);
        if store_a.is_local(slot) && local_key.is_empty() {
            local_key = key;
        } else if !store_a.is_local(slot) && remote_key.is_empty() {
            remote_key = key;
        }
        if !local_key.is_empty() && !remote_key.is_empty() {
            break;
        }
    }

    assert!(!local_key.is_empty(), "found local key");
    assert!(!remote_key.is_empty(), "found remote key");

    // 1. Local operation on Node A
    router_a
        .execute_put(
            EngineTarget::Hot,
            &local_key,
            b"local-val",
            None,
            &mut hot_engine_a,
        )
        .await
        .unwrap();

    let val_local = router_a
        .execute_get(EngineTarget::Hot, &local_key, &mut hot_engine_a)
        .await
        .unwrap();
    assert_eq!(val_local, Some(b"local-val".to_vec()));
    assert_eq!(
        hot_engine_b.get(&local_key).await.unwrap(),
        None,
        "Node B must NOT store Node A's key"
    );

    // 2. Remote operation from Node A -> Node B
    router_a
        .execute_put(
            EngineTarget::Hot,
            &remote_key,
            b"remote-val",
            None,
            &mut hot_engine_a,
        )
        .await
        .unwrap();

    // Verify Node B actually holds the data locally in hot_engine_b
    let val_on_b = hot_engine_b.get(&remote_key).await.unwrap();
    assert_eq!(val_on_b.as_deref(), Some(b"remote-val".as_slice()));

    // Verify Node A fetches it transparently via RPC
    let val_remote_via_a = router_a
        .execute_get(EngineTarget::Hot, &remote_key, &mut hot_engine_a)
        .await
        .unwrap();
    assert_eq!(val_remote_via_a, Some(b"remote-val".to_vec()));

    // 3. Remote DELETE from Node A -> Node B
    let deleted_remote = router_a
        .execute_delete(EngineTarget::Hot, &remote_key, &mut hot_engine_a)
        .await
        .unwrap();
    assert!(deleted_remote);

    let val_remote_after_del = router_a
        .execute_get(EngineTarget::Hot, &remote_key, &mut hot_engine_a)
        .await
        .unwrap();
    assert_eq!(val_remote_after_del, None);

    // 4. Heartbeat propagation
    rpc_pool
        .send_heartbeat(&identity_b, &identity_a)
        .await
        .unwrap();

    // Clean shutdown
    shutdown_a_tx.send(true).unwrap();
    shutdown_b_tx.send(true).unwrap();
}

#[tokio::test]
async fn rpc_forwarding_fails_when_target_node_is_down() {
    let node_a_id = NodeId::from_raw(1);
    let node_b_id = NodeId::from_raw(2);

    let identity_a = create_node_identity(1, 18480);
    let identity_b = create_node_identity(2, 18481); // Not running server

    let shard_map = ShardMap::distributed(&[node_a_id, node_b_id]).expect("valid map");
    let store_a = Arc::new(ShardMapStore::new(identity_a.clone(), shard_map));
    store_a.add_node(identity_b.clone()).unwrap();

    let rpc_pool = Arc::new(RpcConnectionPool::new(2, 200));
    let router_a = ClusterRouter::with_rpc_client(store_a.clone(), store_a.clone(), rpc_pool);
    let mut hot_engine_a = HotEngine::new(test_hot_engine_config()).expect("valid hot engine");

    // Find remote key
    let mut remote_key = Vec::new();
    for i in 0_u32..500 {
        let key = format!("dead_node_key_{i}").into_bytes();
        let slot = key_to_slot(&key);
        if !store_a.is_local(slot) {
            remote_key = key;
            break;
        }
    }

    let result = router_a
        .execute_get(EngineTarget::Hot, &remote_key, &mut hot_engine_a)
        .await;

    assert!(result.is_err());
    let err_msg = result.unwrap_err().to_string();
    assert!(
        err_msg.contains("unreachable")
            || err_msg.contains("refused")
            || err_msg.contains("timed out"),
        "expected unreachable error: {err_msg}"
    );
}
