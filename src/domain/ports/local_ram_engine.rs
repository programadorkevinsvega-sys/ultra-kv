use bytes::Bytes;

use crate::domain::entities::storage::StorageClass;
use crate::shared::error::{KvError, KvResult};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LocalRamEngineConfig {
    pub max_key_bytes: usize,
    pub max_value_bytes: usize,
    pub max_ttl_ms: u64,
    pub max_entries: usize,
    pub max_memory_bytes: u64,
    pub metrics_enabled: bool,
}

impl LocalRamEngineConfig {
    pub fn validate(self) -> KvResult<Self> {
        if self.max_key_bytes == 0
            || self.max_value_bytes == 0
            || self.max_ttl_ms == 0
            || self.max_entries == 0
            || self.max_memory_bytes == 0
        {
            return Err(KvError::InvalidConfig(
                "local RAM engine limits must all be greater than zero",
            ));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LocalRamEngineStats {
    pub hits: u64,
    pub misses: u64,
    pub ttl_sweep_removals: u64,
    pub resident_bytes: u64,
    pub memory_limit_bytes: u64,
    pub items: usize,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LocalRamMemoryUsage {
    pub resident_bytes: u64,
    pub limit_bytes: u64,
}

pub trait LocalRamEngine {
    fn get(&mut self, key: &[u8], now_ms: u64) -> KvResult<Option<Bytes>>;
    fn set(
        &mut self,
        key: &[u8],
        value: &[u8],
        ttl_ms: Option<u64>,
        class: StorageClass,
        now_ms: u64,
    ) -> KvResult<()>;
    fn delete(&mut self, key: &[u8], now_ms: u64) -> KvResult<bool>;
    fn set_policy(&mut self, key: &[u8], class: StorageClass, now_ms: u64) -> KvResult<bool>;
    fn sweep_expired(&mut self, now_ms: u64, limit: usize) -> usize;
    fn stats(&mut self, now_ms: u64) -> LocalRamEngineStats;
    fn memory_usage(&self) -> LocalRamMemoryUsage;
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]

    use super::LocalRamEngineConfig;

    #[test]
    fn local_ram_engine_config_rejects_each_zero_resource() {
        let valid = LocalRamEngineConfig {
            max_key_bytes: 1,
            max_value_bytes: 1,
            max_ttl_ms: 1,
            max_entries: 1,
            max_memory_bytes: 1,
            metrics_enabled: false,
        };
        assert_eq!(valid.validate().expect("valid config"), valid);
        for candidate in [
            LocalRamEngineConfig {
                max_key_bytes: 0,
                ..valid
            },
            LocalRamEngineConfig {
                max_value_bytes: 0,
                ..valid
            },
            LocalRamEngineConfig {
                max_ttl_ms: 0,
                ..valid
            },
            LocalRamEngineConfig {
                max_entries: 0,
                ..valid
            },
            LocalRamEngineConfig {
                max_memory_bytes: 0,
                ..valid
            },
        ] {
            assert!(candidate.validate().is_err());
        }
    }
}
