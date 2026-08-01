use bytes::Bytes;

use crate::domain::entities::storage::StorageClass;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValueRecord {
    pub value: Bytes,
    pub class: StorageClass,
    pub expires_at_ms: Option<u64>,
}

impl ValueRecord {
    pub fn is_expired(&self, now_ms: u64) -> bool {
        match self.expires_at_ms {
            Some(expires) => now_ms >= expires,
            None => false,
        }
    }
}
