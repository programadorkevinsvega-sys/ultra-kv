use std::future::Future;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::application::engine::{EngineValue, KvEngine};
use crate::application::use_cases::EngineStats;
use crate::domain::entities::storage::StorageClass;
use crate::domain::ports::local_ram_engine::LocalRamEngineConfig;
use crate::infrastructure::memory::dashmap_hot_store::{
    DashMapHotStore, HotAdmissionLimit, HotLookup, build_hot_entry,
};
use crate::shared::atomic::AlignedAtomicU64;
use crate::shared::error::{KvError, KvResult};

#[repr(align(64))]
struct HotMetrics {
    hits: AlignedAtomicU64,
    misses: AlignedAtomicU64,
    ttl_sweep_removals: AlignedAtomicU64,
}

impl HotMetrics {
    fn new() -> Self {
        Self {
            hits: AlignedAtomicU64::new(0),
            misses: AlignedAtomicU64::new(0),
            ttl_sweep_removals: AlignedAtomicU64::new(0),
        }
    }
}

/// Autonomous DashMap-backed HOT engine.
///
/// The type owns only RAM state and admission metadata. It has no disk,
/// pipeline, promotion, eviction-to-disk or cross-engine dependency.
#[derive(Clone)]
pub struct HotEngine {
    cache: Arc<DashMapHotStore>,
    metrics: Option<Arc<HotMetrics>>,
    config: LocalRamEngineConfig,
}

impl HotEngine {
    pub fn new(config: LocalRamEngineConfig) -> KvResult<Self> {
        let config = config.validate()?;
        if config.max_key_bytes > u32::MAX as usize {
            return Err(KvError::InvalidConfig(
                "HOT max key bytes must fit in 32 bits",
            ));
        }
        if config.max_value_bytes > u32::MAX as usize {
            return Err(KvError::InvalidConfig(
                "HOT max value bytes must fit in 32 bits",
            ));
        }
        Ok(Self {
            cache: Arc::new(DashMapHotStore::new()),
            metrics: config.metrics_enabled.then(|| Arc::new(HotMetrics::new())),
            config,
        })
    }

    pub fn sweep_expired(&self, limit: usize) -> usize {
        let removed = self.cache.sweep_expired(now_ms(), limit);
        self.record_expirations(removed);
        removed
    }

    #[inline(always)]
    pub fn get_now(&self, key: &[u8]) -> KvResult<Option<EngineValue>> {
        self.lookup(key, true)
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

    fn require_hot(class: StorageClass) -> KvResult<()> {
        if class == StorageClass::Hot {
            Ok(())
        } else {
            Err(KvError::InvalidRequest(
                "DashMap HOT engine supports only HOT records",
            ))
        }
    }

    #[inline(always)]
    fn lookup(&self, key: &[u8], count_request: bool) -> KvResult<Option<EngineValue>> {
        self.validate_key(key)?;
        match self.cache.lookup(key, now_ms) {
            HotLookup::Hit(value) => {
                if count_request {
                    self.record_hit();
                }
                Ok(Some(EngineValue::from_packed_hot(value)))
            }
            HotLookup::Expired(record) => {
                if self.cache.remove_if_record(key, &record) {
                    self.record_expirations(1);
                }
                if count_request {
                    self.record_miss();
                }
                Ok(None)
            }
            HotLookup::Miss => {
                if count_request {
                    self.record_miss();
                }
                Ok(None)
            }
        }
    }

    #[inline(always)]
    fn lookup_borrowed<R>(
        &self,
        key: &[u8],
        count_request: bool,
        consume: impl FnOnce(Option<&[u8]>) -> R,
    ) -> KvResult<R> {
        self.validate_key(key)?;
        let mut consume = Some(consume);
        match self.cache.lookup_with(key, now_ms, |record| {
            let Some(consume) = consume.take() else {
                return Err(KvError::InvalidData(
                    "HOT borrowed lookup consumer was already used",
                ));
            };
            Ok(consume(Some(record.value())))
        }) {
            HotLookup::Hit(result) => {
                if count_request {
                    self.record_hit();
                }
                result
            }
            HotLookup::Expired(record) => {
                if self.cache.remove_if_record(key, &record) {
                    self.record_expirations(1);
                }
                if count_request {
                    self.record_miss();
                }
                let Some(consume) = consume.take() else {
                    return Err(KvError::InvalidData(
                        "HOT borrowed miss consumer was already used",
                    ));
                };
                Ok(consume(None))
            }
            HotLookup::Miss => {
                if count_request {
                    self.record_miss();
                }
                let Some(consume) = consume.take() else {
                    return Err(KvError::InvalidData(
                        "HOT borrowed miss consumer was already used",
                    ));
                };
                Ok(consume(None))
            }
        }
    }

    fn set_hot(&self, key: &[u8], value: &[u8], ttl_ms: Option<u64>) -> KvResult<()> {
        self.validate_key(key)?;
        self.validate_value(value)?;
        self.validate_ttl(ttl_ms)?;

        let now = now_ms();
        let expires_at_ms = ttl_ms.map(|ttl| now.saturating_add(ttl));
        match self.try_store(key, value, expires_at_ms, now) {
            Ok(replaced_expired) => {
                self.record_expirations(usize::from(replaced_expired));
                Ok(())
            }
            Err(_) => {
                self.sweep_expired(usize::MAX);
                let replaced_expired = self
                    .try_store(key, value, expires_at_ms, now)
                    .map_err(|limit| self.capacity_error(limit))?;
                self.record_expirations(usize::from(replaced_expired));
                Ok(())
            }
        }
    }

    fn try_store(
        &self,
        key: &[u8],
        value: &[u8],
        expires_at_ms: Option<u64>,
        now_ms: u64,
    ) -> Result<bool, HotAdmissionLimit> {
        let record = build_hot_entry(key, value, expires_at_ms);
        self.cache.try_set(
            record,
            now_ms,
            self.config.max_entries,
            self.config.max_memory_bytes,
        )
    }

    fn capacity_error(&self, limit: HotAdmissionLimit) -> KvError {
        match limit {
            HotAdmissionLimit::Entries => KvError::CacheCapacityExhausted {
                max_entries: self.config.max_entries,
            },
            HotAdmissionLimit::Memory => KvError::CacheMemoryCapacityExhausted {
                max_bytes: self.config.max_memory_bytes,
            },
        }
    }

    fn set_operation(
        &self,
        key: &[u8],
        value: &[u8],
        ttl_ms: Option<u64>,
        class: StorageClass,
    ) -> KvResult<()> {
        Self::require_hot(class)?;
        self.set_hot(key, value, ttl_ms)
    }

    fn delete_hot(&self, key: &[u8]) -> KvResult<bool> {
        self.validate_key(key)?;
        match self.cache.lookup(key, now_ms) {
            HotLookup::Hit(_) => Ok(self.cache.delete(key)),
            HotLookup::Expired(record) => {
                if self.cache.remove_if_record(key, &record) {
                    self.record_expirations(1);
                }
                Ok(false)
            }
            HotLookup::Miss => Ok(false),
        }
    }

    fn record_hit(&self) {
        if let Some(metrics) = &self.metrics {
            metrics.hits.inc();
        }
    }

    fn record_miss(&self) {
        if let Some(metrics) = &self.metrics {
            metrics.misses.inc();
        }
    }

    fn record_expirations(&self, count: usize) {
        if let Some(metrics) = &self.metrics {
            metrics.ttl_sweep_removals.inc_by(count as u64);
        }
    }
}

impl KvEngine for HotEngine {
    const GET_FUTURES_CAN_YIELD: bool = false;
    const GET_HAS_IMMEDIATE_PATH: bool = true;
    const SET_FUTURES_CAN_YIELD: bool = false;
    const DELETE_FUTURES_CAN_YIELD: bool = false;
    const EXISTS_FUTURES_CAN_YIELD: bool = false;

    fn get<'operation>(
        &'operation mut self,
        key: &'operation [u8],
    ) -> impl Future<Output = KvResult<Option<EngineValue>>> + Send + 'operation {
        std::future::ready(self.get_now(key))
    }

    #[inline(always)]
    fn get_immediate(&mut self, key: &[u8]) -> KvResult<Option<EngineValue>> {
        self.get_now(key)
    }

    #[inline(always)]
    fn get_immediate_with_value<R>(
        &mut self,
        key: &[u8],
        consume: impl FnOnce(Option<&[u8]>) -> R,
    ) -> KvResult<R> {
        self.lookup_borrowed(key, true, consume)
    }

    fn set<'operation>(
        &'operation mut self,
        key: &'operation [u8],
        value: &'operation [u8],
        ttl_ms: Option<u64>,
        class: StorageClass,
    ) -> impl Future<Output = KvResult<()>> + Send + 'operation {
        std::future::ready(self.set_operation(key, value, ttl_ms, class))
    }

    fn delete<'operation>(
        &'operation mut self,
        key: &'operation [u8],
    ) -> impl Future<Output = KvResult<bool>> + Send + 'operation {
        std::future::ready(self.delete_hot(key))
    }

    fn exists<'operation>(
        &'operation mut self,
        key: &'operation [u8],
    ) -> impl Future<Output = KvResult<bool>> + Send + 'operation {
        std::future::ready(self.lookup(key, false).map(|value| value.is_some()))
    }

    fn set_policy<'operation>(
        &'operation mut self,
        key: &'operation [u8],
        class: StorageClass,
    ) -> impl Future<Output = KvResult<bool>> + Send + 'operation {
        let result = Self::require_hot(class)
            .and_then(|()| self.lookup(key, false).map(|value| value.is_some()));
        std::future::ready(result)
    }

    fn stats(&mut self) -> EngineStats {
        self.sweep_expired(usize::MAX);
        let metrics = self.metrics.as_deref();
        let items = self.cache.len();
        EngineStats {
            hits: metrics.map_or(0, |value| value.hits.get()),
            misses: metrics.map_or(0, |value| value.misses.get()),
            ttl_sweep_removals: metrics.map_or(0, |value| value.ttl_sweep_removals.get()),
            cache_memory_bytes: self.cache.resident_bytes(),
            cache_memory_limit_bytes: self.config.max_memory_bytes,
            cache_items: items,
            items,
            ..EngineStats::default()
        }
    }
}

const _: () = {
    assert!(!HotEngine::GET_FUTURES_CAN_YIELD);
    assert!(HotEngine::GET_HAS_IMMEDIATE_PATH);
    assert!(!HotEngine::SET_FUTURES_CAN_YIELD);
    assert!(!HotEngine::DELETE_FUTURES_CAN_YIELD);
    assert!(!HotEngine::EXISTS_FUTURES_CAN_YIELD);
};

fn now_ms() -> u64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(duration) => duration.as_millis().min(u128::from(u64::MAX)) as u64,
        Err(_) => 0,
    }
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]

    use crate::application::engine::KvEngine;
    use crate::domain::entities::storage::StorageClass;
    use crate::domain::ports::local_ram_engine::LocalRamEngineConfig;

    use super::HotEngine;

    fn config() -> LocalRamEngineConfig {
        LocalRamEngineConfig {
            max_key_bytes: 64,
            max_value_bytes: 1_024,
            max_ttl_ms: 60_000,
            max_entries: 16,
            max_memory_bytes: 1 << 20,
            metrics_enabled: true,
        }
    }

    #[tokio::test]
    async fn borrowed_immediate_get_preserves_hits_misses_and_binary_values() {
        let mut engine = HotEngine::new(config()).expect("valid HOT config");
        engine
            .set(b"key", b"binary\0value", None, StorageClass::Hot)
            .await
            .expect("set HOT value");

        let hit = engine
            .get_immediate_with_value(b"key", |value| value.map(<[u8]>::to_vec))
            .expect("borrowed HOT hit");
        assert_eq!(hit.as_deref(), Some(b"binary\0value".as_slice()));
        let miss = engine
            .get_immediate_with_value(b"missing", |value| value.map(<[u8]>::to_vec))
            .expect("borrowed HOT miss");
        assert_eq!(miss, None);

        let stats = engine.stats();
        assert_eq!(stats.hits, 1);
        assert_eq!(stats.misses, 1);
        assert_eq!(stats.items, 1);
    }

    #[test]
    fn borrowed_immediate_get_rejects_invalid_keys_before_consuming() {
        let mut engine = HotEngine::new(config()).expect("valid HOT config");
        let consumed = std::cell::Cell::new(false);
        let result = engine.get_immediate_with_value(b"", |_| consumed.set(true));
        assert!(result.is_err());
        assert!(!consumed.get());
    }
}
