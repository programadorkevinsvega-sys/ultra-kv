use std::sync::Arc;

use ultra_kv::domain::entities::policy::{
    Acknowledgement, DeletePolicy, EvictionPolicy, PromotionPolicy, StoragePolicyDecision,
    WritePath,
};
use ultra_kv::domain::entities::storage::{StorageClass, StoragePlacement};
use ultra_kv::domain::services::{DefaultStoragePolicy, StoragePolicy};
use ultra_kv::{KvResult, WarmPipelineConfig};

#[test]
fn default_policy_declares_the_complete_contract_for_every_class() {
    let policy = DefaultStoragePolicy;
    let expected = [
        (
            StorageClass::Hot,
            StoragePolicyDecision {
                class: StorageClass::Hot,
                placement: StoragePlacement::RamOnly,
                write_path: WritePath::MemoryOnly,
                acknowledgement: Acknowledgement::MemoryPublished,
                promotion: PromotionPolicy::Never,
                eviction: EvictionPolicy::RejectAtCapacity,
                delete: DeletePolicy::MemoryOnly,
            },
        ),
        (
            StorageClass::Warm,
            StoragePolicyDecision {
                class: StorageClass::Warm,
                placement: StoragePlacement::RamAndDisk,
                write_path: WritePath::MemoryAndDeferredDisk,
                acknowledgement: Acknowledgement::QueueAccepted,
                promotion: PromotionPolicy::Immediate,
                eviction: EvictionPolicy::PersistBeforeRemove,
                delete: DeletePolicy::OrderedQueue,
            },
        ),
        (
            StorageClass::Cold,
            StoragePolicyDecision {
                class: StorageClass::Cold,
                placement: StoragePlacement::DiskOnly,
                write_path: WritePath::DiskAppend,
                acknowledgement: Acknowledgement::DiskAppended,
                promotion: PromotionPolicy::ReadThreshold,
                eviction: EvictionPolicy::DropCacheCopy,
                delete: DeletePolicy::DurableTombstone,
            },
        ),
        (
            StorageClass::Persistent,
            StoragePolicyDecision {
                class: StorageClass::Persistent,
                placement: StoragePlacement::Durable,
                write_path: WritePath::DiskSync,
                acknowledgement: Acknowledgement::DiskSynced,
                promotion: PromotionPolicy::ReadThreshold,
                eviction: EvictionPolicy::DropCacheCopy,
                delete: DeletePolicy::DurableTombstone,
            },
        ),
    ];

    assert!(policy.validate().is_ok());
    for (class, expected_decision) in expected {
        let actual = policy.decision_for(class);
        assert_eq!(actual, expected_decision);
        assert_eq!(policy.placement_for(class), expected_decision.placement);
    }
}

#[derive(Debug)]
struct InvalidPolicy;

impl StoragePolicy for InvalidPolicy {
    fn decision_for(&self, class: StorageClass) -> StoragePolicyDecision {
        let mut decision = DefaultStoragePolicy.decision_for(class);
        if class == StorageClass::Hot {
            decision.acknowledgement = Acknowledgement::DiskSynced;
        }
        decision
    }
}

#[derive(Debug)]
struct MismatchedPolicy;

impl StoragePolicy for MismatchedPolicy {
    fn decision_for(&self, class: StorageClass) -> StoragePolicyDecision {
        let mut decision = DefaultStoragePolicy.decision_for(class);
        decision.class = match class {
            StorageClass::Hot => StorageClass::Warm,
            _ => class,
        };
        decision
    }
}

#[test]
fn incompatible_policy_guarantees_are_rejected() {
    let policy: Arc<dyn StoragePolicy> = Arc::new(InvalidPolicy);
    let result: KvResult<()> = policy.validate();

    assert!(result.is_err());

    let mismatched: Arc<dyn StoragePolicy> = Arc::new(MismatchedPolicy);
    assert!(mismatched.validate().is_err());
}

#[test]
fn default_warm_pipeline_configuration_fits_default_request_limits() {
    let validated = WarmPipelineConfig::default().validate(64 * 1024, 4 * 1024 * 1024);

    assert!(validated.is_ok());
}
