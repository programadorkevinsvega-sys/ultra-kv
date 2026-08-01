use crate::domain::entities::policy::{
    Acknowledgement, DeletePolicy, EvictionPolicy, PromotionPolicy, StoragePolicyDecision,
    WritePath,
};
use crate::domain::entities::storage::{StorageClass, StoragePlacement};
use crate::domain::services::storage_policy::StoragePolicy;

#[derive(Default, Debug, Clone, Copy)]
pub struct DefaultStoragePolicy;

impl StoragePolicy for DefaultStoragePolicy {
    fn decision_for(&self, class: StorageClass) -> StoragePolicyDecision {
        match class {
            StorageClass::Hot => StoragePolicyDecision {
                class,
                placement: StoragePlacement::RamOnly,
                write_path: WritePath::MemoryOnly,
                acknowledgement: Acknowledgement::MemoryPublished,
                promotion: PromotionPolicy::Never,
                eviction: EvictionPolicy::RejectAtCapacity,
                delete: DeletePolicy::MemoryOnly,
            },
            StorageClass::Warm => StoragePolicyDecision {
                class,
                placement: StoragePlacement::RamAndDisk,
                write_path: WritePath::MemoryAndDeferredDisk,
                acknowledgement: Acknowledgement::QueueAccepted,
                promotion: PromotionPolicy::Immediate,
                eviction: EvictionPolicy::PersistBeforeRemove,
                delete: DeletePolicy::OrderedQueue,
            },
            StorageClass::Cold => StoragePolicyDecision {
                class,
                placement: StoragePlacement::DiskOnly,
                write_path: WritePath::DiskAppend,
                acknowledgement: Acknowledgement::DiskAppended,
                promotion: PromotionPolicy::ReadThreshold,
                eviction: EvictionPolicy::DropCacheCopy,
                delete: DeletePolicy::DurableTombstone,
            },
            StorageClass::Persistent => StoragePolicyDecision {
                class,
                placement: StoragePlacement::Durable,
                write_path: WritePath::DiskSync,
                acknowledgement: Acknowledgement::DiskSynced,
                promotion: PromotionPolicy::ReadThreshold,
                eviction: EvictionPolicy::DropCacheCopy,
                delete: DeletePolicy::DurableTombstone,
            },
        }
    }
}
