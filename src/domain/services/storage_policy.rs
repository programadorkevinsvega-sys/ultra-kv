use crate::domain::entities::policy::StoragePolicyDecision;
use crate::domain::entities::storage::{StorageClass, StoragePlacement};
use crate::shared::error::KvResult;

pub trait StoragePolicy: Send + Sync {
    fn decision_for(&self, class: StorageClass) -> StoragePolicyDecision;

    fn placement_for(&self, class: StorageClass) -> StoragePlacement {
        self.decision_for(class).placement
    }

    fn validate(&self) -> KvResult<()> {
        for class in [
            StorageClass::Hot,
            StorageClass::Warm,
            StorageClass::Cold,
            StorageClass::Persistent,
        ] {
            let decision = self.decision_for(class);
            if decision.class != class {
                return Err(crate::shared::error::KvError::InvalidConfig(
                    "storage policy decision class does not match lookup class",
                ));
            }
            decision.validate()?;
        }
        Ok(())
    }
}
