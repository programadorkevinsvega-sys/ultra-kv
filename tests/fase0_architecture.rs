use ultra_kv::domain::entities::record::ValueRecord;
use ultra_kv::domain::entities::storage::{StorageClass, StoragePlacement};
use ultra_kv::domain::services::{DefaultStoragePolicy, StoragePolicy};

#[test]
fn storage_class_binary_ids_are_stable() {
    let cases = [
        (StorageClass::Hot, 1),
        (StorageClass::Warm, 2),
        (StorageClass::Cold, 3),
        (StorageClass::Persistent, 4),
    ];

    for (class, id) in cases {
        assert_eq!(class.as_u8(), id);
        assert_eq!(StorageClass::from_u8(id), Some(class));
    }
}

#[test]
fn storage_class_rejects_unknown_binary_ids() {
    for id in [0, 5, u8::MAX] {
        assert_eq!(StorageClass::from_u8(id), None);
    }
}

#[test]
fn default_storage_policy_is_deterministic() {
    let policy = DefaultStoragePolicy;
    let cases = [
        (StorageClass::Hot, StoragePlacement::RamOnly),
        (StorageClass::Warm, StoragePlacement::RamAndDisk),
        (StorageClass::Cold, StoragePlacement::DiskOnly),
        (StorageClass::Persistent, StoragePlacement::Durable),
    ];

    for (class, expected) in cases {
        assert_eq!(policy.placement_for(class), expected);
    }
}

#[test]
fn value_record_expiration_boundary_is_inclusive() {
    let record = ValueRecord {
        value: bytes::Bytes::from_static(b"value"),
        class: StorageClass::Hot,
        expires_at_ms: Some(100),
    };

    assert!(!record.is_expired(99));
    assert!(record.is_expired(100));
    assert!(record.is_expired(101));
}
