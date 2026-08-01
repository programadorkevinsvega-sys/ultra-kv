use std::collections::HashMap;
use std::future::Future;
use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;

use crate::application::engine::{EngineValue, KvEngine};
use crate::application::use_cases::EngineStats;
use crate::domain::entities::storage::StorageClass;
use crate::domain::ports::local_ram_engine::{
    LocalRamEngine, LocalRamEngineConfig, LocalRamEngineStats, LocalRamMemoryUsage,
};
use crate::shared::capacity::estimated_cache_entry_bytes;
use crate::shared::error::{KvError, KvResult};

#[derive(Debug, Default)]
struct SharedNothingMetrics {
    hits: u64,
    misses: u64,
    ttl_sweep_removals: u64,
}

#[derive(Debug)]
struct SharedNothingRecord {
    value: Bytes,
    expires_at_ms: Option<u64>,
}

impl SharedNothingRecord {
    fn is_expired(&self, now_ms: u64) -> bool {
        self.expires_at_ms
            .is_some_and(|expires_at| now_ms >= expires_at)
    }
}

pub struct SharedNothingEngine {
    records: HashMap<Bytes, SharedNothingRecord>,
    metrics: Option<SharedNothingMetrics>,
    config: LocalRamEngineConfig,
    resident_bytes: u64,
}

impl SharedNothingEngine {
    pub fn new(config: LocalRamEngineConfig) -> KvResult<Self> {
        let config = config.validate()?;
        Ok(Self {
            records: HashMap::with_capacity(config.max_entries.min(16_384)),
            metrics: config.metrics_enabled.then(SharedNothingMetrics::default),
            config,
            resident_bytes: 0,
        })
    }
}

impl LocalRamEngine for SharedNothingEngine {
    fn get(&mut self, key: &[u8], now_ms: u64) -> KvResult<Option<Bytes>> {
        self.validate_key(key)?;
        if self
            .records
            .get(key)
            .is_some_and(|record| record.is_expired(now_ms))
        {
            self.remove_record(key);
            self.record_expiration();
        }
        let value = self.records.get(key).map(|record| record.value.clone());
        if let Some(metrics) = &mut self.metrics {
            if value.is_some() {
                metrics.hits = metrics.hits.saturating_add(1);
            } else {
                metrics.misses = metrics.misses.saturating_add(1);
            }
        }
        Ok(value)
    }

    fn set(
        &mut self,
        key: &[u8],
        value: &[u8],
        ttl_ms: Option<u64>,
        class: StorageClass,
        now_ms: u64,
    ) -> KvResult<()> {
        self.require_hot(class)?;
        self.validate_key(key)?;
        self.validate_value(value)?;
        self.validate_ttl(ttl_ms)?;

        let previous_bytes = self
            .records
            .get(key)
            .map_or(0, |record| Self::entry_bytes(key, record));
        let replacement = SharedNothingRecord {
            value: Bytes::copy_from_slice(value),
            expires_at_ms: ttl_ms.map(|ttl| now_ms.saturating_add(ttl)),
        };
        let replacement_bytes = Self::entry_bytes(key, &replacement);
        let memory_growth = replacement_bytes.saturating_sub(previous_bytes);

        if (!self.records.contains_key(key) && self.records.len() >= self.config.max_entries)
            || self
                .resident_bytes
                .saturating_add(memory_growth)
                .gt(&self.config.max_memory_bytes)
        {
            self.remove_expired(now_ms, usize::MAX);
        }
        if !self.records.contains_key(key) && self.records.len() >= self.config.max_entries {
            return Err(KvError::CacheCapacityExhausted {
                max_entries: self.config.max_entries,
            });
        }
        let previous_bytes = self
            .records
            .get(key)
            .map_or(0, |record| Self::entry_bytes(key, record));
        let memory_growth = replacement_bytes.saturating_sub(previous_bytes);
        if self
            .resident_bytes
            .saturating_add(memory_growth)
            .gt(&self.config.max_memory_bytes)
        {
            return Err(KvError::CacheMemoryCapacityExhausted {
                max_bytes: self.config.max_memory_bytes,
            });
        }
        self.records
            .insert(Bytes::copy_from_slice(key), replacement);
        self.replace_resident_bytes(previous_bytes, replacement_bytes);
        Ok(())
    }

    fn delete(&mut self, key: &[u8], now_ms: u64) -> KvResult<bool> {
        self.validate_key(key)?;
        let existed = self
            .records
            .get(key)
            .is_some_and(|record| !record.is_expired(now_ms));
        let expired = self.remove_record(key).is_some() && !existed;
        if expired {
            self.record_expiration();
        }
        Ok(existed)
    }

    fn set_policy(&mut self, key: &[u8], class: StorageClass, now_ms: u64) -> KvResult<bool> {
        self.require_hot(class)?;
        self.exists_at(key, now_ms)
    }

    fn sweep_expired(&mut self, now_ms: u64, limit: usize) -> usize {
        self.remove_expired(now_ms, limit)
    }

    fn stats(&mut self, now_ms: u64) -> LocalRamEngineStats {
        self.remove_expired(now_ms, usize::MAX);
        let metrics = self.metrics.as_ref();
        LocalRamEngineStats {
            hits: metrics.map_or(0, |value| value.hits),
            misses: metrics.map_or(0, |value| value.misses),
            ttl_sweep_removals: metrics.map_or(0, |value| value.ttl_sweep_removals),
            resident_bytes: self.resident_bytes,
            memory_limit_bytes: self.config.max_memory_bytes,
            items: self.records.len(),
        }
    }

    fn memory_usage(&self) -> LocalRamMemoryUsage {
        LocalRamMemoryUsage {
            resident_bytes: self.resident_bytes,
            limit_bytes: self.config.max_memory_bytes,
        }
    }
}

impl SharedNothingEngine {
    fn exists_at(&mut self, key: &[u8], now_ms: u64) -> KvResult<bool> {
        self.validate_key(key)?;
        if self
            .records
            .get(key)
            .is_some_and(|record| record.is_expired(now_ms))
        {
            self.remove_record(key);
            self.record_expiration();
        }
        Ok(self.records.contains_key(key))
    }

    fn remove_expired(&mut self, now_ms: u64, limit: usize) -> usize {
        if limit == 0 {
            return 0;
        }
        let expired = self
            .records
            .iter()
            .filter(|(_, record)| record.is_expired(now_ms))
            .take(limit)
            .map(|(key, _)| key.clone())
            .collect::<Vec<_>>();
        for key in &expired {
            self.remove_record(key);
        }
        if let Some(metrics) = &mut self.metrics {
            metrics.ttl_sweep_removals = metrics
                .ttl_sweep_removals
                .saturating_add(expired.len() as u64);
        }
        expired.len()
    }

    fn record_expiration(&mut self) {
        if let Some(metrics) = &mut self.metrics {
            metrics.ttl_sweep_removals = metrics.ttl_sweep_removals.saturating_add(1);
        }
    }

    fn entry_bytes(key: &[u8], record: &SharedNothingRecord) -> u64 {
        estimated_cache_entry_bytes(key.len(), record.value.len())
    }

    fn replace_resident_bytes(&mut self, previous: u64, replacement: u64) {
        self.resident_bytes = self
            .resident_bytes
            .saturating_sub(previous)
            .saturating_add(replacement);
    }

    fn remove_record(&mut self, key: &[u8]) -> Option<SharedNothingRecord> {
        let record = self.records.remove(key)?;
        self.resident_bytes = self
            .resident_bytes
            .saturating_sub(Self::entry_bytes(key, &record));
        Some(record)
    }

    fn require_hot(&self, class: StorageClass) -> KvResult<()> {
        if class == StorageClass::Hot {
            return Ok(());
        }
        Err(KvError::InvalidRequest(
            "shared-nothing RAM engine supports only HOT records",
        ))
    }

    fn validate_key(&self, key: &[u8]) -> KvResult<()> {
        if key.is_empty() {
            return Err(KvError::InvalidRequest("key must not be empty"));
        }
        if key.len() > self.config.max_key_bytes {
            return Err(KvError::InvalidRequest("key exceeds configured limit"));
        }
        Ok(())
    }

    fn validate_value(&self, value: &[u8]) -> KvResult<()> {
        if value.len() > self.config.max_value_bytes {
            return Err(KvError::InvalidRequest("value exceeds configured limit"));
        }
        Ok(())
    }

    fn validate_ttl(&self, ttl_ms: Option<u64>) -> KvResult<()> {
        if ttl_ms.is_some_and(|ttl| ttl > self.config.max_ttl_ms) {
            return Err(KvError::InvalidRequest("ttl exceeds configured limit"));
        }
        Ok(())
    }
}

impl KvEngine for SharedNothingEngine {
    fn get<'operation>(
        &'operation mut self,
        key: &'operation [u8],
    ) -> impl Future<Output = KvResult<Option<EngineValue>>> + Send + 'operation {
        std::future::ready(
            LocalRamEngine::get(self, key, now_ms()).map(|value| value.map(Into::into)),
        )
    }

    fn set<'operation>(
        &'operation mut self,
        key: &'operation [u8],
        value: &'operation [u8],
        ttl_ms: Option<u64>,
        class: StorageClass,
    ) -> impl Future<Output = KvResult<()>> + Send + 'operation {
        std::future::ready(LocalRamEngine::set(
            self,
            key,
            value,
            ttl_ms,
            class,
            now_ms(),
        ))
    }

    fn delete<'operation>(
        &'operation mut self,
        key: &'operation [u8],
    ) -> impl Future<Output = KvResult<bool>> + Send + 'operation {
        std::future::ready(LocalRamEngine::delete(self, key, now_ms()))
    }

    fn exists<'operation>(
        &'operation mut self,
        key: &'operation [u8],
    ) -> impl Future<Output = KvResult<bool>> + Send + 'operation {
        std::future::ready(self.exists_at(key, now_ms()))
    }

    fn set_policy<'operation>(
        &'operation mut self,
        key: &'operation [u8],
        class: StorageClass,
    ) -> impl Future<Output = KvResult<bool>> + Send + 'operation {
        std::future::ready(LocalRamEngine::set_policy(self, key, class, now_ms()))
    }

    fn stats(&mut self) -> EngineStats {
        let stats = LocalRamEngine::stats(self, now_ms());
        EngineStats {
            hits: stats.hits,
            misses: stats.misses,
            ttl_sweep_removals: stats.ttl_sweep_removals,
            cache_memory_bytes: stats.resident_bytes,
            cache_memory_limit_bytes: stats.memory_limit_bytes,
            cache_items: stats.items,
            items: stats.items,
            ..EngineStats::default()
        }
    }
}

fn now_ms() -> u64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(duration) => duration.as_millis().min(u128::from(u64::MAX)) as u64,
        Err(_) => 0,
    }
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]

    use super::SharedNothingEngine;
    use crate::domain::entities::storage::StorageClass;
    use crate::domain::ports::local_ram_engine::{
        LocalRamEngine, LocalRamEngineConfig, LocalRamMemoryUsage,
    };
    use crate::shared::error::KvError;

    fn config() -> LocalRamEngineConfig {
        LocalRamEngineConfig {
            max_key_bytes: 8,
            max_value_bytes: 16,
            max_ttl_ms: 1_000,
            max_entries: 2,
            max_memory_bytes: 1_024,
            metrics_enabled: true,
        }
    }

    #[test]
    fn hot_crud_ttl_capacity_and_stats_follow_the_declared_contract() {
        let mut engine = SharedNothingEngine::new(config()).expect("valid engine");
        engine
            .set(b"one", b"value", None, StorageClass::Hot, 10)
            .expect("set one");
        engine
            .set(b"two", b"value", Some(5), StorageClass::Hot, 10)
            .expect("set two");
        assert_eq!(
            engine.get(b"one", 10).expect("get one").as_deref(),
            Some(b"value".as_slice())
        );
        assert_eq!(engine.get(b"two", 15).expect("expire two"), None);
        engine
            .set(b"three", b"value", None, StorageClass::Hot, 15)
            .expect("expired capacity reclaimed");
        assert!(engine.set_policy(b"three", StorageClass::Hot, 15).unwrap());
        assert!(engine.delete(b"three", 15).expect("delete three"));
        assert!(!engine.delete(b"three", 15).expect("delete missing"));

        let stats = engine.stats(15);
        assert_eq!(stats.hits, 1);
        assert_eq!(stats.misses, 1);
        assert_eq!(stats.ttl_sweep_removals, 1);
        assert_eq!(stats.items, 1);
    }

    #[test]
    fn invalid_limits_requests_classes_and_capacity_fail_closed() {
        let mut invalid = config();
        invalid.max_entries = 0;
        assert!(SharedNothingEngine::new(invalid).is_err());
        let mut invalid = config();
        invalid.max_memory_bytes = 0;
        assert!(SharedNothingEngine::new(invalid).is_err());

        let mut engine = SharedNothingEngine::new(config()).expect("valid engine");
        assert!(engine.get(b"", 0).is_err());
        assert!(engine.get(b"123456789", 0).is_err());
        assert!(
            engine
                .set(b"key", b"0123456789abcdefg", None, StorageClass::Hot, 0)
                .is_err()
        );
        assert!(
            engine
                .set(b"key", b"value", Some(1_001), StorageClass::Hot, 0)
                .is_err()
        );
        assert!(
            engine
                .set(b"key", b"value", None, StorageClass::Warm, 0)
                .is_err()
        );
        assert!(
            engine
                .set_policy(b"key", StorageClass::Persistent, 0)
                .is_err()
        );

        engine
            .set(b"one", b"value", None, StorageClass::Hot, 0)
            .unwrap();
        engine
            .set(b"two", b"value", None, StorageClass::Hot, 0)
            .unwrap();
        assert!(
            engine
                .set(b"three", b"value", None, StorageClass::Hot, 0)
                .is_err()
        );
        assert_eq!(engine.sweep_expired(0, 0), 0);
    }

    #[test]
    fn memory_budget_replaces_fixed_entry_capacity_and_is_reclaimed() {
        let mut config = config();
        config.max_entries = usize::MAX;
        config.max_memory_bytes = 136;
        let mut engine = SharedNothingEngine::new(config).expect("valid memory-limited engine");
        engine
            .set(b"one", b"value", None, StorageClass::Hot, 0)
            .expect("first entry fits exactly");
        assert!(matches!(
            engine.set(b"two", b"value", None, StorageClass::Hot, 0),
            Err(KvError::CacheMemoryCapacityExhausted { max_bytes: 136 })
        ));
        let stats = engine.stats(0);
        assert_eq!(stats.resident_bytes, 136);
        assert_eq!(stats.memory_limit_bytes, 136);
        assert_eq!(
            engine.memory_usage(),
            LocalRamMemoryUsage {
                resident_bytes: 136,
                limit_bytes: 136,
            }
        );
        assert!(engine.delete(b"one", 0).expect("delete existing"));
        assert_eq!(engine.stats(0).resident_bytes, 0);
        engine
            .set(b"two", b"value", None, StorageClass::Hot, 0)
            .expect("delete reclaims memory");
    }

    #[test]
    fn expiration_removal_is_bounded_and_metrics_are_optional() {
        let mut candidate = config();
        candidate.metrics_enabled = false;
        let mut engine = SharedNothingEngine::new(candidate).expect("valid engine");
        engine
            .set(b"one", b"value", Some(0), StorageClass::Hot, 1)
            .unwrap();
        engine
            .set(b"two", b"value", Some(0), StorageClass::Hot, 1)
            .unwrap();
        assert_eq!(engine.sweep_expired(1, 1), 1);
        let stats = engine.stats(1);
        assert_eq!(stats.hits, 0);
        assert_eq!(stats.misses, 0);
        assert_eq!(stats.ttl_sweep_removals, 0);
        assert_eq!(stats.items, 0);
    }
}
