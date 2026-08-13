use std::sync::Arc;

use ultra_kv::{
    ClusterConfig, ClusterMembership, ClusterRouter, HASH_SLOT_COUNT, NodeId, NodeIdentity,
    NodeState, RouteDecision, ShardMap, ShardMapStore, ShardRouter, key_to_slot,
};


fn create_test_identity(id_raw: u128, port: u16) -> NodeIdentity {
    NodeIdentity {
        id: NodeId::from_raw(id_raw),
        rpc_addr: format!("10.0.1.{id_raw}:{port}").parse().unwrap(),
        client_addr: format!("10.0.1.{id_raw}:6379").parse().unwrap(),
        region: "us-east-1".into(),
        zone: "us-east-1a".into(),
        capacity_weight: 100,
        state: NodeState::Active,
        joined_at_ms: 1000,
    }
}

#[test]
fn slot_assignment_covers_all_16384_slots() {
    let node_a = NodeId::from_raw(1);
    let node_b = NodeId::from_raw(2);
    let node_c = NodeId::from_raw(3);

    let shard_map = ShardMap::distributed(&[node_a, node_b, node_c]).expect("valid nodes");
    assert_eq!(shard_map.slot_count(), HASH_SLOT_COUNT);

    let mut total_assigned = 0;
    for slot_idx in 0..HASH_SLOT_COUNT {
        let assignment = shard_map.assignment(slot_idx);
        assert!(assignment.state.is_stable());
        assert!([node_a, node_b, node_c].contains(&assignment.primary));
        total_assigned += 1;
    }
    assert_eq!(total_assigned, HASH_SLOT_COUNT as usize);
}

#[test]
fn key_to_slot_is_deterministic_and_bounded() {
    let keys = vec![
        b"user:1001".as_slice(),
        b"orders:2026:item:42".as_slice(),
        b"session:abcdef123456".as_slice(),
        b"".as_slice(),
    ];

    for key in keys {
        let slot1 = key_to_slot(key);
        let slot2 = key_to_slot(key);
        assert_eq!(slot1, slot2);
        assert!(slot1 < HASH_SLOT_COUNT);
    }
}

#[test]
fn hash_tag_collocates_related_keys() {
    let key1 = b"{user:1001}:profile";
    let key2 = b"{user:1001}:orders";
    let key3 = b"{user:1001}:settings";

    let slot1 = key_to_slot(key1);
    let slot2 = key_to_slot(key2);
    let slot3 = key_to_slot(key3);

    assert_eq!(slot1, slot2);
    assert_eq!(slot2, slot3);
}

#[test]
fn shard_map_version_monotonically_increases() {
    let node_a = NodeId::from_raw(1);
    let node_b = NodeId::from_raw(2);

    let mut map = ShardMap::single_node(node_a);
    let v1 = map.version();
    assert_eq!(v1, 1);

    map.reassign_slot(0, node_b).expect("reassign slot");
    let v2 = map.version();
    assert_eq!(v2, 2);

    map.begin_migration(1, node_a, node_b)
        .expect("begin migration");
    let v3 = map.version();
    assert_eq!(v3, 3);

    map.complete_migration(1, node_b)
        .expect("complete migration");
    let v4 = map.version();
    assert_eq!(v4, 4);
}

#[test]
fn update_shard_map_rejects_stale_version() {
    let identity = create_test_identity(1, 7380);
    let initial_map = ShardMap::single_node(identity.id);
    let store = ShardMapStore::new(identity, initial_map);

    let mut newer_map = store.shard_map().as_ref().clone();
    newer_map
        .reassign_slot(0, NodeId::from_raw(99))
        .expect("reassign");
    assert!(store.update_shard_map(newer_map).is_ok());
    assert_eq!(store.shard_map_version(), 2);

    // Stale version (version 1)
    let stale_map = ShardMap::single_node(NodeId::from_raw(1));
    let err = store
        .update_shard_map(stale_map)
        .expect_err("should reject stale map");
    assert!(err.to_string().contains("stale"));
}

#[test]
fn route_decision_is_local_for_owned_slot() {
    let identity = create_test_identity(1, 7380);
    let map = ShardMap::single_node(identity.id);
    let store = Arc::new(ShardMapStore::new(identity, map));
    let router = ClusterRouter::new(store.clone(), store);

    let decision = router.route_key(b"any_key").expect("route decision");
    assert_eq!(decision, RouteDecision::Local);
}

#[test]
fn route_decision_is_remote_for_unowned_slot() {
    let node_a = NodeId::from_raw(1);
    let node_b = NodeId::from_raw(2);

    let identity_a = create_test_identity(1, 7380);
    let identity_b = create_test_identity(2, 7381);

    let mut map = ShardMap::single_node(node_a);
    let slot = key_to_slot(b"remote_key");
    map.reassign_slot(slot, node_b).expect("reassign slot");

    let store = Arc::new(ShardMapStore::new(identity_a, map));
    store.add_node(identity_b.clone()).expect("add remote node");

    let router = ClusterRouter::new(store.clone(), store);

    let decision = router.route_key(b"remote_key").expect("route decision");
    match decision {
        RouteDecision::Remote { owner, slot: s } => {
            assert_eq!(owner.id, identity_b.id);
            assert_eq!(s, slot);
        }
        _ => panic!("Expected RouteDecision::Remote"),
    }
}

#[test]
fn node_identity_validates_private_addr() {
    let mut identity = create_test_identity(1, 7380);
    assert!(identity.validate().is_ok());

    identity.capacity_weight = 0;
    assert!(identity.validate().is_err());

    identity.capacity_weight = 100;
    identity.region = "".into();
    assert!(identity.validate().is_err());
}

#[test]
fn cluster_config_rejects_invalid_values() {
    let mut config = ClusterConfig::from_env().expect("config from env");
    assert!(!config.enabled); // Default disabled in single-node mode
    assert!(config.validate().is_ok());

    config.enabled = true;
    config.capacity_weight = 1500; // Out of bounds 1..1000
    assert!(config.validate().is_err());
}
