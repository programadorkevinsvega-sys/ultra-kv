use std::collections::HashSet;
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use dashmap::DashMap;
use dashmap::mapref::entry::Entry;
use tokio::sync::Mutex;
use tracing::warn;

use crate::application::engine::{EngineValue, KvEngine};
use crate::application::use_cases::EngineStats;
use crate::application::warm_pipeline::{WarmPipeline, WarmWriteSequencer, stable_warm_partition};
use crate::domain::entities::record::ValueRecord;
use crate::domain::entities::storage::StorageClass;
use crate::domain::entities::warm_write::{
    WarmWriteCommand, WarmWriteOperation, WarmWriteSequence,
};
use crate::domain::ports::cache_repository::{CacheLookup, CacheRepository};
use crate::domain::ports::disk_repository::DiskRepository;
use crate::shared::atomic::AlignedAtomicU64;
use crate::shared::capacity::estimated_cache_entry_bytes;
use crate::shared::error::{KvError, KvResult};

const WARM_KEY_LOCK_PARTITIONS: usize = 256;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WarmEngineConfig {
    pub max_key_bytes: usize,
    pub max_value_bytes: usize,
    pub max_ttl_ms: u64,
    pub max_entries: usize,
    pub max_memory_bytes: u64,
    pub eviction_batch_size: usize,
    pub eviction_sample_size: usize,
    pub metrics_enabled: bool,
}

impl WarmEngineConfig {
    pub fn validate(self) -> KvResult<Self> {
        if self.max_key_bytes == 0
            || self.max_value_bytes == 0
            || self.max_ttl_ms == 0
            || self.max_entries == 0
            || self.max_memory_bytes == 0
            || self.eviction_batch_size == 0
            || self.eviction_sample_size == 0
        {
            return Err(KvError::InvalidConfig(
                "WARM engine limits must all be greater than zero",
            ));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WarmResidency {
    Pending(WarmWriteSequence),
    Persisted,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct WarmCacheVersion {
    residency: WarmResidency,
    record: ValueRecord,
}

#[repr(align(64))]
struct WarmMetrics {
    hits: AlignedAtomicU64,
    misses: AlignedAtomicU64,
    evictions: AlignedAtomicU64,
    eviction_failures: AlignedAtomicU64,
    ttl_sweep_removals: AlignedAtomicU64,
    disk_reads: AlignedAtomicU64,
    accepted_writes: AlignedAtomicU64,
}

impl WarmMetrics {
    fn new() -> Self {
        Self {
            hits: AlignedAtomicU64::new(0),
            misses: AlignedAtomicU64::new(0),
            evictions: AlignedAtomicU64::new(0),
            eviction_failures: AlignedAtomicU64::new(0),
            ttl_sweep_removals: AlignedAtomicU64::new(0),
            disk_reads: AlignedAtomicU64::new(0),
            accepted_writes: AlignedAtomicU64::new(0),
        }
    }
}

struct WarmEngineState {
    cache: Arc<dyn CacheRepository>,
    disk: Arc<dyn DiskRepository>,
    pipeline: Arc<WarmPipeline>,
    config: WarmEngineConfig,
    sequencer: WarmWriteSequencer,
    cache_versions: DashMap<Bytes, WarmCacheVersion>,
    pending_sequences: DashMap<Bytes, WarmWriteSequence>,
    tombstones: DashMap<Bytes, WarmWriteSequence>,
    key_locks: Vec<Mutex<()>>,
    capacity_guard: Mutex<()>,
    metrics: Option<WarmMetrics>,
}

/// Autonomous WARM engine with private RAM, queue and Bitcask state.
///
/// It does not invoke HOT, Shared-Nothing, COLD, PERSISTENT or the legacy
/// hybrid use case. The shared ports are storage-neutral infrastructure.
#[derive(Clone)]
pub struct WarmEngine {
    state: Arc<WarmEngineState>,
}

impl WarmEngine {
    pub fn new(
        cache: Arc<dyn CacheRepository>,
        disk: Arc<dyn DiskRepository>,
        pipeline: Arc<WarmPipeline>,
        config: WarmEngineConfig,
    ) -> KvResult<Self> {
        let config = config.validate()?;
        let key_locks = (0..WARM_KEY_LOCK_PARTITIONS)
            .map(|partition| {
                debug_assert!(partition < WARM_KEY_LOCK_PARTITIONS);
                Mutex::new(())
            })
            .collect();
        Ok(Self {
            state: Arc::new(WarmEngineState {
                cache,
                disk,
                pipeline,
                config,
                sequencer: WarmWriteSequencer::new(),
                cache_versions: DashMap::new(),
                pending_sequences: DashMap::new(),
                tombstones: DashMap::new(),
                key_locks,
                capacity_guard: Mutex::new(()),
                metrics: config.metrics_enabled.then(WarmMetrics::new),
            }),
        })
    }

    pub async fn shutdown(&self, timeout: Duration) -> KvResult<()> {
        self.state.pipeline.close_admission();
        self.state.pipeline.wait_until_idle(timeout).await?;
        self.state.pipeline.sync_backend().await?;
        self.state.pipeline.stop_workers(timeout).await
    }

    pub async fn sync(&self) -> KvResult<()> {
        self.state.pipeline.sync_backend().await
    }

    pub async fn sweep_expired_once(&self, limit: usize) -> usize {
        if limit == 0 {
            return 0;
        }
        let now = now_ms();
        let mut keys = HashSet::with_capacity(limit);
        for (key, record) in self.state.cache.expired_records(now, limit) {
            if record.is_expired(now) {
                keys.insert(key);
            }
        }
        if keys.len() < limit {
            for key in self.state.disk.expired_keys(now, limit - keys.len()) {
                keys.insert(key);
            }
        }

        let mut removed = 0usize;
        for key in keys {
            match self.expire_key(&key, now).await {
                Ok(true) => removed = removed.saturating_add(1),
                Ok(false) => {}
                Err(error) => warn!(error = %error, "WARM TTL expiration deferred"),
            }
        }
        self.record_metrics(|metrics| metrics.ttl_sweep_removals.inc_by(removed as u64));
        removed
    }

    async fn get_operation(&self, key: &[u8]) -> KvResult<Option<EngineValue>> {
        self.validate_key(key)?;
        let partition = self.key_partition(key)?;
        let key_guard = self.state.key_locks[partition].lock().await;
        let result = self
            .get_locked(key, now_ms())
            .await
            .map(|value| value.map(Into::into));
        drop(key_guard);
        result
    }

    async fn get_locked(&self, key: &[u8], now: u64) -> KvResult<Option<Bytes>> {
        self.refresh_persistence_state(key);
        match self.state.cache.lookup(key, now) {
            CacheLookup::Hit(record) => {
                self.record_metrics(|metrics| metrics.hits.inc());
                return Ok(Some(record.value));
            }
            CacheLookup::Expired(record) => {
                self.delete_record_locked(key, &record).await?;
                self.record_metrics(|metrics| metrics.misses.inc());
                return Ok(None);
            }
            CacheLookup::Miss => {}
        }

        if self.state.tombstones.contains_key(key) {
            self.record_metrics(|metrics| metrics.misses.inc());
            return Ok(None);
        }

        let Some(record) = self.state.disk.get_record(key).await? else {
            self.record_metrics(|metrics| metrics.misses.inc());
            return Ok(None);
        };
        self.require_record_class(&record)?;
        self.record_metrics(|metrics| metrics.disk_reads.inc());
        if record.is_expired(now) {
            self.delete_record_locked(key, &record).await?;
            self.record_metrics(|metrics| metrics.misses.inc());
            return Ok(None);
        }

        self.promote_persisted_record(key, &record, now).await;
        self.record_metrics(|metrics| metrics.hits.inc());
        Ok(Some(record.value))
    }

    async fn set_operation(
        &self,
        key: &[u8],
        value: &[u8],
        ttl_ms: Option<u64>,
        class: StorageClass,
    ) -> KvResult<()> {
        self.require_class(class)?;
        self.validate_key(key)?;
        self.validate_value(value)?;
        self.validate_ttl(ttl_ms)?;
        let partition = self.key_partition(key)?;
        let key_guard = self.state.key_locks[partition].lock().await;
        let result = self.set_locked(key, value, ttl_ms).await;
        drop(key_guard);
        result
    }

    async fn set_locked(&self, key: &[u8], value: &[u8], ttl_ms: Option<u64>) -> KvResult<()> {
        let owned_key = Bytes::copy_from_slice(key);
        let record = ValueRecord {
            value: Bytes::copy_from_slice(value),
            class: StorageClass::Warm,
            expires_at_ms: ttl_ms.map(|ttl| now_ms().saturating_add(ttl)),
        };
        let sequence = self.state.sequencer.next_sequence()?;
        let command = WarmWriteCommand::new(
            sequence,
            owned_key.clone(),
            WarmWriteOperation::Upsert(record.clone()),
        )?;
        let permit = self.state.pipeline.reserve(key).await?;
        let previous_record = self
            .publish_record(owned_key.clone(), record.clone())
            .await?;
        let previous_version = self.state.cache_versions.insert(
            owned_key.clone(),
            WarmCacheVersion {
                residency: WarmResidency::Pending(sequence),
                record: record.clone(),
            },
        );

        if let Err(error) = permit.send(command) {
            self.restore_publication(key, &record, previous_record, sequence, previous_version);
            return Err(error);
        }

        self.state
            .pending_sequences
            .insert(owned_key.clone(), sequence);
        self.state.tombstones.remove(&owned_key);
        self.record_metrics(|metrics| metrics.accepted_writes.inc());
        Ok(())
    }

    async fn delete_operation(&self, key: &[u8]) -> KvResult<bool> {
        self.validate_key(key)?;
        let partition = self.key_partition(key)?;
        let key_guard = self.state.key_locks[partition].lock().await;
        let now = now_ms();
        let current = self.current_record_locked(key).await?;
        let result = match current {
            Some(record) => {
                let live = !record.is_expired(now);
                self.delete_record_locked(key, &record).await?;
                Ok(live)
            }
            None => Ok(false),
        };
        drop(key_guard);
        result
    }

    async fn exists_operation(&self, key: &[u8]) -> KvResult<bool> {
        self.get_operation(key).await.map(|value| value.is_some())
    }

    async fn set_policy_operation(&self, key: &[u8], class: StorageClass) -> KvResult<bool> {
        self.require_class(class)?;
        self.exists_operation(key).await
    }

    async fn current_record_locked(&self, key: &[u8]) -> KvResult<Option<ValueRecord>> {
        self.refresh_persistence_state(key);
        if let Some(record) = self.state.cache.peek(key) {
            return Ok(Some(record));
        }
        if self.state.tombstones.contains_key(key) {
            return Ok(None);
        }
        let record = self.state.disk.get_record(key).await?;
        if let Some(record) = record.as_ref() {
            self.require_record_class(record)?;
        }
        Ok(record)
    }

    async fn delete_record_locked(&self, key: &[u8], record: &ValueRecord) -> KvResult<()> {
        let owned_key = Bytes::copy_from_slice(key);
        let sequence = self.state.sequencer.next_sequence()?;
        let command =
            WarmWriteCommand::new(sequence, owned_key.clone(), WarmWriteOperation::Delete)?;
        let permit = self.state.pipeline.reserve(key).await?;
        let previous_cache = self.state.cache.peek(key);
        if previous_cache.as_ref() == Some(record) {
            self.state.cache.remove_if_record(key, record);
        }
        let previous_version = self.state.cache_versions.remove(key).map(|entry| entry.1);
        let previous_tombstone = self.state.tombstones.insert(owned_key.clone(), sequence);

        if let Err(error) = permit.send(command) {
            if let Some(previous) = previous_cache {
                self.state.cache.set(owned_key.clone(), previous);
            }
            self.restore_version(key, previous_version);
            self.restore_sequence(&self.state.tombstones, key, previous_tombstone);
            return Err(error);
        }

        self.state.pending_sequences.insert(owned_key, sequence);
        self.record_metrics(|metrics| metrics.accepted_writes.inc());
        Ok(())
    }

    async fn expire_key(&self, key: &[u8], now: u64) -> KvResult<bool> {
        let partition = self.key_partition(key)?;
        let key_guard = self.state.key_locks[partition].lock().await;
        let current = self.current_record_locked(key).await?;
        let result = match current {
            Some(record) if record.is_expired(now) => {
                self.delete_record_locked(key, &record).await?;
                Ok(true)
            }
            Some(_) | None => Ok(false),
        };
        drop(key_guard);
        result
    }

    async fn publish_record(
        &self,
        key: Bytes,
        record: ValueRecord,
    ) -> KvResult<Option<ValueRecord>> {
        let capacity_guard = self.state.capacity_guard.lock().await;
        let previous = self.state.cache.peek(&key);
        self.make_room(&key, previous.as_ref(), &record, now_ms())?;
        self.state.cache.set(key, record);
        drop(capacity_guard);
        Ok(previous)
    }

    async fn promote_persisted_record(&self, key: &[u8], record: &ValueRecord, now: u64) {
        let capacity_guard = self.state.capacity_guard.lock().await;
        if self.state.cache.peek(key).is_some() {
            drop(capacity_guard);
            return;
        }
        if self.make_room(key, None, record, now).is_ok() {
            let owned_key = Bytes::copy_from_slice(key);
            self.state.cache.set(owned_key.clone(), record.clone());
            self.state.cache_versions.insert(
                owned_key,
                WarmCacheVersion {
                    residency: WarmResidency::Persisted,
                    record: record.clone(),
                },
            );
        }
        drop(capacity_guard);
    }

    fn make_room(
        &self,
        protected_key: &[u8],
        previous: Option<&ValueRecord>,
        replacement: &ValueRecord,
        now: u64,
    ) -> KvResult<()> {
        let previous_bytes = previous.map_or(0, |record| entry_bytes(protected_key, record));
        let replacement_bytes = entry_bytes(protected_key, replacement);
        let memory_growth = replacement_bytes.saturating_sub(previous_bytes);
        let entry_growth = usize::from(previous.is_none());

        for attempt in 0..=self.state.config.eviction_batch_size {
            let entries_fit = self.state.cache.len().saturating_add(entry_growth)
                <= self.state.config.max_entries;
            let memory_fits = self
                .state
                .cache
                .resident_bytes()
                .saturating_add(memory_growth)
                <= self.state.config.max_memory_bytes;
            if entries_fit && memory_fits {
                return Ok(());
            }
            if attempt == self.state.config.eviction_batch_size
                || !self.evict_one(protected_key, now)
            {
                break;
            }
        }

        self.record_metrics(|metrics| metrics.eviction_failures.inc());
        if self
            .state
            .cache
            .resident_bytes()
            .saturating_add(memory_growth)
            > self.state.config.max_memory_bytes
        {
            return Err(KvError::CacheMemoryCapacityExhausted {
                max_bytes: self.state.config.max_memory_bytes,
            });
        }
        Err(KvError::CacheCapacityExhausted {
            max_entries: self.state.config.max_entries,
        })
    }

    fn evict_one(&self, protected_key: &[u8], now: u64) -> bool {
        let eligible = |key: &[u8], record: &ValueRecord| {
            key != protected_key && self.is_evictable(key, record, now)
        };
        let Some((key, record)) = self.state.cache.eviction_candidate_matching(
            now,
            self.state.config.eviction_sample_size,
            &eligible,
        ) else {
            return false;
        };
        if !self.state.cache.remove_if_record(&key, &record) {
            return false;
        }
        self.state
            .cache_versions
            .remove_if(&key, |current_key, version| {
                current_key.as_ref() == key.as_ref() && version.record == record
            });
        self.record_metrics(|metrics| metrics.evictions.inc());
        true
    }

    fn is_evictable(&self, key: &[u8], record: &ValueRecord, now: u64) -> bool {
        if record.is_expired(now) {
            return true;
        }
        self.state.cache_versions.get(key).is_some_and(|version| {
            version.record == *record
                && match version.residency {
                    WarmResidency::Persisted => true,
                    WarmResidency::Pending(sequence) => {
                        self.state.pipeline.is_persisted(key, sequence)
                    }
                }
        })
    }

    fn refresh_persistence_state(&self, key: &[u8]) {
        if let Entry::Occupied(mut entry) =
            self.state.cache_versions.entry(Bytes::copy_from_slice(key))
        {
            let version = entry.get_mut();
            if let WarmResidency::Pending(sequence) = version.residency
                && self.state.pipeline.is_persisted(key, sequence)
            {
                version.residency = WarmResidency::Persisted;
            }
        }
        if let Some(sequence) = self.state.pending_sequences.get(key).map(|entry| *entry)
            && self.state.pipeline.is_persisted(key, sequence)
        {
            self.state
                .pending_sequences
                .remove_if(key, |current_key, current| {
                    current_key == key && *current == sequence
                });
        }
        if let Some(sequence) = self.state.tombstones.get(key).map(|entry| *entry)
            && self.state.pipeline.is_persisted(key, sequence)
        {
            self.state
                .tombstones
                .remove_if(key, |current_key, current| {
                    current_key == key && *current == sequence
                });
        }
    }

    fn restore_publication(
        &self,
        key: &[u8],
        published: &ValueRecord,
        previous_record: Option<ValueRecord>,
        sequence: WarmWriteSequence,
        previous_version: Option<WarmCacheVersion>,
    ) {
        match previous_record {
            Some(previous) => {
                self.state.cache.replace_if_record(key, published, previous);
            }
            None => {
                self.state.cache.remove_if_record(key, published);
            }
        }

        let Entry::Occupied(mut entry) =
            self.state.cache_versions.entry(Bytes::copy_from_slice(key))
        else {
            return;
        };
        if entry.get().residency != WarmResidency::Pending(sequence) {
            return;
        }
        match previous_version {
            Some(previous) => {
                entry.insert(previous);
            }
            None => {
                entry.remove();
            }
        }
    }

    fn restore_version(&self, key: &[u8], previous: Option<WarmCacheVersion>) {
        match previous {
            Some(version) => {
                self.state
                    .cache_versions
                    .insert(Bytes::copy_from_slice(key), version);
            }
            None => {
                self.state.cache_versions.remove(key);
            }
        }
    }

    fn restore_sequence(
        &self,
        map: &DashMap<Bytes, WarmWriteSequence>,
        key: &[u8],
        previous: Option<WarmWriteSequence>,
    ) {
        match previous {
            Some(sequence) => {
                map.insert(Bytes::copy_from_slice(key), sequence);
            }
            None => {
                map.remove(key);
            }
        }
    }

    fn stats_snapshot(&self) -> EngineStats {
        let now = now_ms();
        let telemetry = self.state.disk.telemetry();
        let cache_keys = self.state.cache.live_keys(now);
        let cache_only_items = cache_keys
            .iter()
            .filter(|key| !self.state.disk.contains_key_at(key, now))
            .count();
        let hidden_disk_items = self
            .state
            .tombstones
            .iter()
            .filter(|entry| self.state.disk.contains_key_at(entry.key(), now))
            .count();
        let disk_items = self.state.disk.live_len(now);
        let items = disk_items
            .saturating_sub(hidden_disk_items)
            .saturating_add(cache_only_items);
        let metrics = self.state.metrics.as_ref();
        EngineStats {
            hits: metrics.map_or(0, |value| value.hits.get()),
            misses: metrics.map_or(0, |value| value.misses.get()),
            evictions: metrics.map_or(0, |value| value.evictions.get()),
            eviction_failures: metrics.map_or(0, |value| value.eviction_failures.get()),
            ttl_sweep_removals: metrics.map_or(0, |value| value.ttl_sweep_removals.get()),
            disk_reads: metrics.map_or(0, |value| value.disk_reads.get()),
            disk_writes: metrics.map_or(0, |value| value.accepted_writes.get()),
            bytes_read: telemetry.bytes_read,
            bytes_written: telemetry.bytes_written,
            disk_queue_depth_max: telemetry.disk_queue_depth_max,
            wal_flush_count: telemetry.wal_flush_count,
            wal_flush_time_total_us: telemetry.wal_flush_time_total_us,
            wal_flush_time_max_us: telemetry.wal_flush_time_max_us,
            wal_pending_writes: telemetry.wal_pending_writes,
            durable_write_count: telemetry.durable_write_count,
            wal_sync_failure_count: telemetry.wal_sync_failure_count,
            recovery_truncation_count: telemetry.recovery_truncation_count,
            compaction_count: telemetry.compaction_count,
            compaction_failure_count: telemetry.compaction_failure_count,
            segment_count: telemetry.segment_count,
            segment_total_bytes: telemetry.segment_total_bytes,
            cache_memory_bytes: self.state.cache.resident_bytes(),
            cache_memory_limit_bytes: self.state.config.max_memory_bytes,
            cache_items: cache_keys.len(),
            disk_items,
            items,
            ..EngineStats::default()
        }
    }

    fn validate_key(&self, key: &[u8]) -> KvResult<()> {
        if key.is_empty() {
            return Err(KvError::InvalidRequest("key must not be empty"));
        }
        if key.len() > self.state.config.max_key_bytes {
            return Err(KvError::InvalidRequest("key exceeds configured limit"));
        }
        Ok(())
    }

    fn validate_value(&self, value: &[u8]) -> KvResult<()> {
        if value.len() > self.state.config.max_value_bytes {
            return Err(KvError::InvalidRequest("value exceeds configured limit"));
        }
        Ok(())
    }

    fn validate_ttl(&self, ttl_ms: Option<u64>) -> KvResult<()> {
        if ttl_ms.is_some_and(|ttl| ttl > self.state.config.max_ttl_ms) {
            return Err(KvError::InvalidRequest("ttl exceeds configured limit"));
        }
        Ok(())
    }

    fn require_class(&self, class: StorageClass) -> KvResult<()> {
        if class == StorageClass::Warm {
            Ok(())
        } else {
            Err(KvError::InvalidRequest(
                "WARM engine accepts only WARM requests",
            ))
        }
    }

    fn require_record_class(&self, record: &ValueRecord) -> KvResult<()> {
        if record.class == StorageClass::Warm {
            Ok(())
        } else {
            Err(KvError::InvalidData(
                "WARM data directory contains a record from another engine",
            ))
        }
    }

    fn key_partition(&self, key: &[u8]) -> KvResult<usize> {
        stable_warm_partition(key, self.state.key_locks.len())
    }

    fn record_metrics(&self, operation: impl FnOnce(&WarmMetrics)) {
        if let Some(metrics) = self.state.metrics.as_ref() {
            operation(metrics);
        }
    }
}

impl KvEngine for WarmEngine {
    fn get<'operation>(
        &'operation mut self,
        key: &'operation [u8],
    ) -> impl Future<Output = KvResult<Option<EngineValue>>> + Send + 'operation {
        self.get_operation(key)
    }

    fn set<'operation>(
        &'operation mut self,
        key: &'operation [u8],
        value: &'operation [u8],
        ttl_ms: Option<u64>,
        class: StorageClass,
    ) -> impl Future<Output = KvResult<()>> + Send + 'operation {
        self.set_operation(key, value, ttl_ms, class)
    }

    fn delete<'operation>(
        &'operation mut self,
        key: &'operation [u8],
    ) -> impl Future<Output = KvResult<bool>> + Send + 'operation {
        self.delete_operation(key)
    }

    fn exists<'operation>(
        &'operation mut self,
        key: &'operation [u8],
    ) -> impl Future<Output = KvResult<bool>> + Send + 'operation {
        self.exists_operation(key)
    }

    fn set_policy<'operation>(
        &'operation mut self,
        key: &'operation [u8],
        class: StorageClass,
    ) -> impl Future<Output = KvResult<bool>> + Send + 'operation {
        self.set_policy_operation(key, class)
    }

    fn stats(&mut self) -> EngineStats {
        self.stats_snapshot()
    }
}

fn entry_bytes(key: &[u8], record: &ValueRecord) -> u64 {
    estimated_cache_entry_bytes(key.len(), record.value.len())
}

fn now_ms() -> u64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(duration) => duration.as_millis().min(u128::from(u64::MAX)) as u64,
        Err(error) => {
            warn!(error = %error, "system clock is before UNIX epoch");
            0
        }
    }
}
