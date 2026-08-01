use crate::domain::entities::storage::{StorageClass, StoragePlacement};
use crate::shared::error::{KvError, KvResult};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WritePath {
    MemoryOnly,
    MemoryAndDeferredDisk,
    DiskAppend,
    DiskSync,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Acknowledgement {
    MemoryPublished,
    QueueAccepted,
    DiskAppended,
    DiskSynced,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PromotionPolicy {
    Never,
    Immediate,
    ReadThreshold,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EvictionPolicy {
    RejectAtCapacity,
    PersistBeforeRemove,
    DropCacheCopy,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeletePolicy {
    MemoryOnly,
    OrderedQueue,
    DurableTombstone,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StoragePolicyDecision {
    pub class: StorageClass,
    pub placement: StoragePlacement,
    pub write_path: WritePath,
    pub acknowledgement: Acknowledgement,
    pub promotion: PromotionPolicy,
    pub eviction: EvictionPolicy,
    pub delete: DeletePolicy,
}

impl StoragePolicyDecision {
    pub fn validate(self) -> KvResult<Self> {
        let compatible = matches!(
            (
                self.class,
                self.placement,
                self.write_path,
                self.acknowledgement,
                self.promotion,
                self.eviction,
                self.delete,
            ),
            (
                StorageClass::Hot,
                StoragePlacement::RamOnly,
                WritePath::MemoryOnly,
                Acknowledgement::MemoryPublished,
                PromotionPolicy::Never,
                EvictionPolicy::RejectAtCapacity,
                DeletePolicy::MemoryOnly,
            ) | (
                StorageClass::Warm,
                StoragePlacement::RamAndDisk,
                WritePath::MemoryAndDeferredDisk,
                Acknowledgement::QueueAccepted,
                PromotionPolicy::Immediate,
                EvictionPolicy::PersistBeforeRemove,
                DeletePolicy::OrderedQueue,
            ) | (
                StorageClass::Cold,
                StoragePlacement::DiskOnly,
                WritePath::DiskAppend,
                Acknowledgement::DiskAppended,
                PromotionPolicy::ReadThreshold,
                EvictionPolicy::DropCacheCopy,
                DeletePolicy::DurableTombstone,
            ) | (
                StorageClass::Persistent,
                StoragePlacement::Durable,
                WritePath::DiskSync,
                Acknowledgement::DiskSynced,
                PromotionPolicy::ReadThreshold,
                EvictionPolicy::DropCacheCopy,
                DeletePolicy::DurableTombstone,
            )
        );

        if !compatible {
            return Err(KvError::InvalidConfig(
                "storage policy decision contains incompatible guarantees",
            ));
        }
        Ok(self)
    }
}
