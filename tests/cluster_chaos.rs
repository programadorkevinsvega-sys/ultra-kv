use std::sync::Arc;

use ultra_kv::{
    ClusterMembership, EngineTarget, NodeId, NodeIdentity, NodeState, ReplicationLogEntry,
    ReplicationManager, ShardMap, ShardMapStore, ShardRouter, SlotMigrationChunk,
    SlotMigrationManager,
};

fn test_identity(id_raw: u128, port: u16) -> NodeIdentity {
    NodeIdentity {
        id: NodeId::from_raw(id_raw),
        rpc_addr: format!("127.0.0.1:{port}").parse().unwrap(),
        client_addr: format!("127.0.0.1:{}", port + 1000).parse().unwrap(),
        region: "us-east-1".into(),
        zone: "us-east-1a".into(),
        capacity_weight: 100,
        state: NodeState::Active,
        joined_at_ms: 1000,
    }
}

#[tokio::test]
async fn primary_crash_triggers_replica_promotion() {
    let node_a = test_identity(1, 19380);
    let node_b = test_identity(2, 19381);

    let map = ShardMap::single_node(node_a.id);
    let store_b = Arc::new(ShardMapStore::new(node_b.clone(), map));
    store_b.add_node(node_a.clone()).unwrap();

    let repl_manager_b = ReplicationManager::new(node_b.id, None);

    // Primary Node A crashes (marked Down)
    store_b
        .update_node_state(&node_a.id, NodeState::Down)
        .unwrap();
    assert_eq!(
        store_b.node_by_id(&node_a.id).unwrap().state,
        NodeState::Down
    );

    // Promote Node B to primary for slot 0
    let promoted_primary = repl_manager_b
        .promote_highest_replica(0, std::slice::from_ref(&node_b), store_b.as_ref())
        .expect("promotion succeeds");

    assert_eq!(promoted_primary, node_b.id);
    assert_eq!(store_b.owner_of_slot(0), node_b.id);
    assert_eq!(store_b.shard_map_version(), 2);
}

#[tokio::test]
async fn online_slot_migration_and_checksum_verification() {
    let node_a = test_node(1);
    let node_b = test_node(2);

    let map = ShardMap::single_node(node_a.id);
    let store = Arc::new(ShardMapStore::new(node_a.clone(), map));

    let migration_mgr = SlotMigrationManager::new(store.clone());

    // Begin slot migration
    migration_mgr
        .begin_migration(100, node_a.id, node_b.id)
        .unwrap();
    assert_eq!(store.shard_map_version(), 2);

    // Prepare migration chunk
    let keys = vec![b"user:1001".to_vec(), b"user:1002".to_vec()];
    let values = vec![b"data1".to_vec(), b"data2".to_vec()];
    let ttls = vec![None, Some(60000)];

    let chunk = SlotMigrationChunk::new(100, 0, 1, EngineTarget::Hot, keys, values, ttls);
    migration_mgr.validate_chunk(&chunk).expect("valid chunk");

    // Complete migration
    migration_mgr.complete_migration(100, node_b.id).unwrap();
    assert_eq!(store.shard_map_version(), 3);
    assert_eq!(store.owner_of_slot(100), node_b.id);
}

#[tokio::test]
async fn network_partition_quorum_write_times_out_safely() {
    let node_a = test_identity(1, 19480);
    let node_b = test_identity(2, 19481);

    let repl_manager = ReplicationManager::new(node_a.id, None);

    let entry = ReplicationLogEntry {
        sequence: 1,
        slot: 5,
        target: EngineTarget::Hot,
        key: b"partition_key".to_vec(),
        value: Some(b"partition_val".to_vec()),
        ttl_ms: None,
        timestamp_ms: 1000,
    };

    // Attempt quorum replication requiring 2 ACKs when Node B is unreachable
    let result = repl_manager
        .replicate_write(&entry, &[node_b], true, 100)
        .await;

    assert!(result.is_err());
    let err_msg = result.unwrap_err().to_string();
    assert!(err_msg.contains("timed out") || err_msg.contains("slot 5"));
}

fn test_node(id: u128) -> NodeIdentity {
    test_identity(id, 19580 + id as u16)
}
