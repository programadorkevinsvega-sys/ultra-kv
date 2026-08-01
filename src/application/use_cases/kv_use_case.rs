use std::collections::HashSet;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use dashmap::DashMap;
use dashmap::mapref::entry::Entry;
use tokio::sync::Mutex as AsyncMutex;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

use crate::application::observability::{
    EngineObservabilitySnapshot, PolicyMetricsSnapshot, PolicyObservability,
};
use crate::application::warm_pipeline::{
    WarmPipeline, WarmPipelineMetricsSnapshot, WarmWriteSequencer, stable_warm_partition,
};
use crate::domain::entities::policy::{EvictionPolicy, PromotionPolicy, WritePath};
use crate::domain::entities::record::ValueRecord;
use crate::domain::entities::storage::StorageClass;
use crate::domain::entities::warm_write::{
    WarmAdmission, WarmWriteCommand, WarmWriteOperation, WarmWriteSequence,
};
use crate::domain::ports::cache_repository::{CacheLookup, CacheRepository};
use crate::domain::ports::disk_repository::DiskRepository;
use crate::domain::services::StoragePolicy;
use crate::shared::atomic::AlignedAtomicU64;
use crate::shared::capacity::estimated_cache_entry_bytes;
use crate::shared::error::{KvError, KvResult};

#[derive(Debug, Clone, Copy)]
pub struct HybridCacheConfig {
    pub cache_max_entries: usize,
    pub cache_memory_limit_bytes: u64,
    pub eviction_batch_size: usize,
    pub eviction_sample_size: usize,
    pub promotion_read_threshold: u32,
}

#[derive(Debug, Clone, Copy)]
pub struct KvLimits {
    pub max_key_bytes: usize,
    pub max_value_bytes: usize,
    pub max_ttl_ms: u64,
}

impl Default for KvLimits {
    fn default() -> Self {
        Self {
            max_key_bytes: 64 * 1024,
            max_value_bytes: 4 * 1024 * 1024,
            max_ttl_ms: 365 * 24 * 60 * 60 * 1_000,
        }
    }
}

impl KvLimits {
    pub fn validate(self) -> KvResult<Self> {
        if self.max_key_bytes == 0 {
            return Err(KvError::InvalidConfig("max_key_bytes must be > 0"));
        }
        if self.max_value_bytes == 0 {
            return Err(KvError::InvalidConfig("max_value_bytes must be > 0"));
        }
        if self.max_ttl_ms == 0 {
            return Err(KvError::InvalidConfig("max_ttl_ms must be > 0"));
        }
        Ok(self)
    }

    pub fn validate_key(&self, key: &[u8]) -> KvResult<()> {
        if key.is_empty() {
            return Err(KvError::InvalidRequest("key must not be empty"));
        }
        if key.len() > self.max_key_bytes {
            return Err(KvError::InvalidRequest("key exceeds configured limit"));
        }
        Ok(())
    }

    pub fn validate_value(&self, value: &[u8]) -> KvResult<()> {
        if value.len() > self.max_value_bytes {
            return Err(KvError::InvalidRequest("value exceeds configured limit"));
        }
        Ok(())
    }

    pub fn validate_ttl(&self, ttl_ms: Option<u64>) -> KvResult<()> {
        if ttl_ms.is_some_and(|ttl| ttl > self.max_ttl_ms) {
            return Err(KvError::InvalidRequest("ttl exceeds configured limit"));
        }
        Ok(())
    }
}

impl Default for HybridCacheConfig {
    fn default() -> Self {
        Self {
            cache_max_entries: 250_000,
            cache_memory_limit_bytes: u64::MAX,
            eviction_batch_size: 64,
            eviction_sample_size: 64,
            promotion_read_threshold: 3,
        }
    }
}

impl HybridCacheConfig {
    pub fn validate(self) -> KvResult<Self> {
        if self.cache_max_entries == 0 {
            return Err(KvError::InvalidConfig("cache_max_entries must be > 0"));
        }
        if self.cache_memory_limit_bytes == 0 {
            return Err(KvError::InvalidConfig(
                "cache_memory_limit_bytes must be > 0",
            ));
        }
        if self.eviction_batch_size == 0 {
            return Err(KvError::InvalidConfig("eviction_batch_size must be > 0"));
        }
        if self.eviction_sample_size == 0 {
            return Err(KvError::InvalidConfig("eviction_sample_size must be > 0"));
        }
        if self.promotion_read_threshold == 0 {
            return Err(KvError::InvalidConfig(
                "promotion_read_threshold must be > 0",
            ));
        }
        Ok(self)
    }
}

#[repr(align(64))]
struct AlignedPromotionMap(DashMap<Bytes, u32>);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WarmPersistence {
    Pending(WarmWriteSequence),
    Persisted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RemovalCause {
    Delete,
    Expiration,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct WarmCacheVersion {
    persistence: WarmPersistence,
    record: ValueRecord,
}

#[repr(align(64))]
struct AlignedWarmVersionMap(DashMap<Bytes, WarmCacheVersion>);

#[repr(align(64))]
struct AlignedWarmSequenceMap(DashMap<Bytes, WarmWriteSequence>);

#[repr(align(64))]
struct AlignedKeyOperationLock(AsyncMutex<()>);

const KEY_OPERATION_PARTITIONS: usize = 256;

#[derive(Debug, Clone, Default)]
pub struct EngineStats {
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
    pub promotions: u64,
    pub eviction_failures: u64,
    pub promotion_failures: u64,
    pub ttl_sweep_removals: u64,
    pub disk_reads: u64,
    pub disk_writes: u64,
    pub bytes_read: u64,
    pub bytes_written: u64,
    pub disk_queue_depth_max: u64,
    pub wal_flush_count: u64,
    pub wal_flush_time_total_us: u64,
    pub wal_flush_time_max_us: u64,
    pub wal_pending_writes: u64,
    pub durable_write_count: u64,
    pub wal_sync_failure_count: u64,
    pub recovery_truncation_count: u64,
    pub compaction_count: u64,
    pub compaction_failure_count: u64,
    pub segment_count: u64,
    pub segment_total_bytes: u64,
    pub promotion_latency_count: u64,
    pub promotion_latency_total_us: u64,
    pub promotion_latency_max_us: u64,
    pub eviction_latency_count: u64,
    pub eviction_latency_total_us: u64,
    pub eviction_latency_max_us: u64,
    pub cache_memory_bytes: u64,
    pub cache_memory_limit_bytes: u64,
    pub cache_items: usize,
    pub disk_items: usize,
    pub items: usize,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EngineRuntimeMetricsSnapshot {
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
    pub promotions: u64,
    pub eviction_failures: u64,
    pub promotion_failures: u64,
    pub ttl_sweep_removals: u64,
    pub disk_reads: u64,
    pub disk_writes: u64,
    pub cache_memory_bytes: u64,
    pub cache_memory_limit_bytes: u64,
    pub cache_items: usize,
    pub disk_items: usize,
}

pub struct KvUseCase {
    cache: Arc<dyn CacheRepository>,
    disk: Arc<dyn DiskRepository>,
    policy: Arc<dyn StoragePolicy>,
    hybrid: HybridCacheConfig,
    limits: KvLimits,
    warm_pipeline: Option<Arc<WarmPipeline>>,
    warm_sequencer: WarmWriteSequencer,
    warm_versions: AlignedWarmVersionMap,
    last_warm_sequences: AlignedWarmSequenceMap,
    logical_tombstones: AlignedWarmSequenceMap,
    key_operation_locks: Vec<AlignedKeyOperationLock>,
    disk_read_counter: AlignedPromotionMap,
    capacity_guard: AsyncMutex<()>,
    metrics: Option<Box<KvMetrics>>,
}

struct KvMetrics {
    hits: AlignedAtomicU64,
    misses: AlignedAtomicU64,
    evictions: AlignedAtomicU64,
    promotions: AlignedAtomicU64,
    eviction_failures: AlignedAtomicU64,
    promotion_failures: AlignedAtomicU64,
    ttl_sweep_removals: AlignedAtomicU64,
    disk_reads: AlignedAtomicU64,
    disk_writes: AlignedAtomicU64,
    promotion_latency_count: AlignedAtomicU64,
    promotion_latency_total_us: AlignedAtomicU64,
    promotion_latency_max_us: AlignedAtomicU64,
    eviction_latency_count: AlignedAtomicU64,
    eviction_latency_total_us: AlignedAtomicU64,
    eviction_latency_max_us: AlignedAtomicU64,
    policy_observability: PolicyObservability,
}

impl KvMetrics {
    fn new() -> Self {
        Self {
            hits: AlignedAtomicU64::new(0),
            misses: AlignedAtomicU64::new(0),
            evictions: AlignedAtomicU64::new(0),
            promotions: AlignedAtomicU64::new(0),
            eviction_failures: AlignedAtomicU64::new(0),
            promotion_failures: AlignedAtomicU64::new(0),
            ttl_sweep_removals: AlignedAtomicU64::new(0),
            disk_reads: AlignedAtomicU64::new(0),
            disk_writes: AlignedAtomicU64::new(0),
            promotion_latency_count: AlignedAtomicU64::new(0),
            promotion_latency_total_us: AlignedAtomicU64::new(0),
            promotion_latency_max_us: AlignedAtomicU64::new(0),
            eviction_latency_count: AlignedAtomicU64::new(0),
            eviction_latency_total_us: AlignedAtomicU64::new(0),
            eviction_latency_max_us: AlignedAtomicU64::new(0),
            policy_observability: PolicyObservability::new(),
        }
    }
}

impl KvUseCase {
    pub fn new(
        cache: Arc<dyn CacheRepository>,
        disk: Arc<dyn DiskRepository>,
        policy: Arc<dyn StoragePolicy>,
    ) -> KvResult<Self> {
        policy.validate()?;
        Ok(Self::from_validated_config(
            cache,
            disk,
            policy,
            HybridCacheConfig::default(),
            KvLimits::default(),
            None,
        ))
    }

    pub fn new_with_config(
        cache: Arc<dyn CacheRepository>,
        disk: Arc<dyn DiskRepository>,
        policy: Arc<dyn StoragePolicy>,
        hybrid: HybridCacheConfig,
    ) -> KvResult<Self> {
        Self::new_with_config_and_limits(cache, disk, policy, hybrid, KvLimits::default())
    }

    pub fn new_with_warm_pipeline(
        cache: Arc<dyn CacheRepository>,
        disk: Arc<dyn DiskRepository>,
        policy: Arc<dyn StoragePolicy>,
        warm_pipeline: Arc<WarmPipeline>,
    ) -> KvResult<Self> {
        Self::new_with_config_and_limits_and_pipeline(
            cache,
            disk,
            policy,
            HybridCacheConfig::default(),
            KvLimits::default(),
            warm_pipeline,
        )
    }

    pub fn new_with_config_and_pipeline(
        cache: Arc<dyn CacheRepository>,
        disk: Arc<dyn DiskRepository>,
        policy: Arc<dyn StoragePolicy>,
        hybrid: HybridCacheConfig,
        warm_pipeline: Arc<WarmPipeline>,
    ) -> KvResult<Self> {
        Self::new_with_config_and_limits_and_pipeline(
            cache,
            disk,
            policy,
            hybrid,
            KvLimits::default(),
            warm_pipeline,
        )
    }

    pub fn new_with_config_and_limits(
        cache: Arc<dyn CacheRepository>,
        disk: Arc<dyn DiskRepository>,
        policy: Arc<dyn StoragePolicy>,
        hybrid: HybridCacheConfig,
        limits: KvLimits,
    ) -> KvResult<Self> {
        let hybrid = hybrid.validate()?;
        let limits = limits.validate()?;
        policy.validate()?;
        Ok(Self::from_validated_config(
            cache, disk, policy, hybrid, limits, None,
        ))
    }

    pub fn new_with_config_and_limits_and_pipeline(
        cache: Arc<dyn CacheRepository>,
        disk: Arc<dyn DiskRepository>,
        policy: Arc<dyn StoragePolicy>,
        hybrid: HybridCacheConfig,
        limits: KvLimits,
        warm_pipeline: Arc<WarmPipeline>,
    ) -> KvResult<Self> {
        let hybrid = hybrid.validate()?;
        let limits = limits.validate()?;
        policy.validate()?;
        Ok(Self::from_validated_config(
            cache,
            disk,
            policy,
            hybrid,
            limits,
            Some(warm_pipeline),
        ))
    }

    pub(crate) fn from_validated_config(
        cache: Arc<dyn CacheRepository>,
        disk: Arc<dyn DiskRepository>,
        policy: Arc<dyn StoragePolicy>,
        hybrid: HybridCacheConfig,
        limits: KvLimits,
        warm_pipeline: Option<Arc<WarmPipeline>>,
    ) -> Self {
        Self::from_validated_config_with_metrics(
            cache,
            disk,
            policy,
            hybrid,
            limits,
            warm_pipeline,
            true,
        )
    }

    pub(crate) fn from_validated_config_with_metrics(
        cache: Arc<dyn CacheRepository>,
        disk: Arc<dyn DiskRepository>,
        policy: Arc<dyn StoragePolicy>,
        hybrid: HybridCacheConfig,
        limits: KvLimits,
        warm_pipeline: Option<Arc<WarmPipeline>>,
        metrics_enabled: bool,
    ) -> Self {
        Self {
            cache,
            disk,
            policy,
            hybrid,
            limits,
            warm_pipeline,
            warm_sequencer: WarmWriteSequencer::new(),
            warm_versions: AlignedWarmVersionMap(DashMap::new()),
            last_warm_sequences: AlignedWarmSequenceMap(DashMap::new()),
            logical_tombstones: AlignedWarmSequenceMap(DashMap::new()),
            key_operation_locks: (0..KEY_OPERATION_PARTITIONS)
                .map(|_| AlignedKeyOperationLock(AsyncMutex::new(())))
                .collect(),
            disk_read_counter: AlignedPromotionMap(DashMap::new()),
            capacity_guard: AsyncMutex::new(()),
            metrics: metrics_enabled.then(|| Box::new(KvMetrics::new())),
        }
    }

    pub fn metrics_enabled(&self) -> bool {
        self.metrics.is_some()
    }

    #[inline]
    fn record_metrics(&self, record: impl FnOnce(&KvMetrics)) {
        if let Some(metrics) = self.metrics.as_deref() {
            record(metrics);
        }
    }

    pub fn start_ttl_sweeper_until(
        self: Arc<Self>,
        interval: Duration,
        chunk_size: usize,
        shutdown: CancellationToken,
    ) -> JoinHandle<()> {
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            loop {
                tokio::select! {
                    _ = shutdown.cancelled() => break,
                    _ = ticker.tick() => {}
                }
                let removed = self.sweep_expired_once(now_ms(), chunk_size).await;
                if removed > 0 {
                    report_ttl_sweep_removal(removed);
                }
            }
        })
    }

    pub async fn sweep_expired_once(&self, now_ms: u64, chunk_size: usize) -> usize {
        if chunk_size == 0 {
            return 0;
        }
        let mut keys = HashSet::with_capacity(chunk_size);
        for (key, _) in self.cache.expired_records(now_ms, chunk_size) {
            keys.insert(key);
        }
        if keys.len() < chunk_size {
            // WARM may be present in both cache and WAL. Inspecting only the
            // remaining slots lets duplicates consume the disk-side budget.
            for key in self.disk.expired_keys(now_ms, chunk_size) {
                if keys.len() == chunk_size {
                    break;
                }
                keys.insert(key);
            }
        }

        let mut removed = 0usize;
        for key in keys {
            let partition = self.key_operation_partition(&key);
            let _operation_guard = self.key_operation_locks[partition].0.lock().await;
            match self.expire_current_locked(&key, now_ms).await {
                Ok(true) => removed = removed.saturating_add(1),
                Ok(false) => {}
                Err(err) => {
                    let error_message = err.to_string();
                    let key_len = key.len();
                    warn!(
                        error = %error_message,
                        key_len,
                        "class-aware TTL expiration deferred"
                    )
                }
            }
        }
        self.record_metrics(|metrics| metrics.ttl_sweep_removals.inc_by(removed as u64));
        removed
    }

    #[tracing::instrument(name = "kv.get", skip_all, fields(key_len = key.len()))]
    pub async fn get(&self, key: &[u8]) -> KvResult<Option<Bytes>> {
        self.limits.validate_key(key)?;
        let now = now_ms();

        match self.cache.lookup(key, now) {
            CacheLookup::Hit(record) => {
                self.limits.validate_value(&record.value)?;
                self.record_metrics(|metrics| metrics.hits.inc());
                return Ok(Some(record.value));
            }
            CacheLookup::Expired(record) => {
                self.expire_after_observation(key, &record, now).await;
                self.record_metrics(|metrics| metrics.misses.inc());
                return Ok(None);
            }
            CacheLookup::Miss => {}
        }

        if self.logical_tombstones.0.contains_key(key) {
            self.record_metrics(|metrics| metrics.misses.inc());
            self.clear_promotion_counter(key);
            return Ok(None);
        }

        if let Some(record) = self.disk.get_record(key).await? {
            if record.is_expired(now) {
                self.expire_after_observation(key, &record, now).await;
                self.record_metrics(|metrics| metrics.misses.inc());
                return Ok(None);
            }
            self.limits.validate_value(&record.value)?;
            self.record_metrics(|metrics| {
                metrics.disk_reads.inc();
                metrics.hits.inc();
            });

            let should_promote = self.should_promote_after_disk_read(key, record.class);
            if should_promote {
                let partition = self.key_operation_partition(key);
                let _operation_guard = self.key_operation_locks[partition].0.lock().await;
                let still_current = !self.logical_tombstones.0.contains_key(key)
                    && self.disk.get_record(key).await?.as_ref() == Some(&record);
                if !still_current {
                    return Ok(Some(record.value));
                }
                let promotion_started = Instant::now();
                match self
                    .publish_promotion(Bytes::copy_from_slice(key), record.clone(), now)
                    .await
                {
                    Ok(true) => {
                        if record.class == StorageClass::Warm {
                            self.warm_versions.0.insert(
                                Bytes::copy_from_slice(key),
                                WarmCacheVersion {
                                    persistence: WarmPersistence::Persisted,
                                    record: record.clone(),
                                },
                            );
                        }
                        self.record_metrics(|metrics| {
                            metrics.promotions.inc();
                            metrics.policy_observability.promoted(record.class);
                        });
                        self.observe_promotion_latency(
                            promotion_started.elapsed().as_micros() as u64
                        );
                    }
                    Ok(false) => {}
                    Err(err) => {
                        self.record_metrics(|metrics| metrics.promotion_failures.inc());
                        warn!(error = %err, "cache promotion rejected at capacity");
                    }
                }
            }

            return Ok(Some(record.value));
        }

        self.record_metrics(|metrics| metrics.misses.inc());
        self.clear_promotion_counter(key);
        Ok(None)
    }

    #[tracing::instrument(
        name = "kv.set",
        skip_all,
        fields(key_len = key.len(), value_len = value.len(), ?class, has_ttl = ttl_ms.is_some())
    )]
    pub async fn set(
        &self,
        key: Bytes,
        value: Bytes,
        ttl_ms: Option<u64>,
        class: StorageClass,
    ) -> KvResult<()> {
        let started = Instant::now();
        let result = async {
            self.limits.validate_key(&key)?;
            self.limits.validate_value(&value)?;
            self.limits.validate_ttl(ttl_ms)?;
            let expires_at_ms = ttl_ms.map(|ttl| now_ms().saturating_add(ttl));
            let record = ValueRecord {
                value,
                class,
                expires_at_ms,
            };
            let partition = self.key_operation_partition(&key);
            let _operation_guard = self.key_operation_locks[partition].0.lock().await;
            self.put_record_locked(key, record).await
        }
        .await;

        if result.is_ok() {
            self.record_metrics(|metrics| {
                metrics
                    .policy_observability
                    .accepted(class, elapsed_ns(started));
                if class == StorageClass::Persistent {
                    metrics.policy_observability.durable_ack(class);
                }
            });
        } else {
            self.record_metrics(|metrics| metrics.policy_observability.rejected(class));
        }
        result
    }

    #[tracing::instrument(name = "kv.delete", skip_all, fields(key_len = key.len()))]
    pub async fn delete(&self, key: &[u8]) -> KvResult<bool> {
        self.limits.validate_key(key)?;
        let started = Instant::now();
        let partition = self.key_operation_partition(key);
        let _operation_guard = self.key_operation_locks[partition].0.lock().await;
        match self.delete_locked(key, now_ms()).await {
            Ok(Some(class)) => {
                self.record_metrics(|metrics| {
                    metrics
                        .policy_observability
                        .accepted(class, elapsed_ns(started));
                    if matches!(class, StorageClass::Cold | StorageClass::Persistent) {
                        metrics.policy_observability.durable_ack(class);
                    }
                });
                Ok(true)
            }
            Ok(None) => Ok(false),
            Err(err) => Err(err),
        }
    }

    pub async fn sync_disk(&self) -> KvResult<()> {
        self.disk.sync().await
    }

    pub async fn shutdown_storage(&self, timeout: Duration) -> KvResult<()> {
        let started = Instant::now();
        if let Some(pipeline) = &self.warm_pipeline {
            pipeline.close_admission();
            let remaining = timeout.saturating_sub(started.elapsed());
            if let Err(err) = pipeline.wait_until_idle(remaining).await {
                pipeline.cancel_workers_now();
                return Err(err);
            }
            let remaining = timeout.saturating_sub(started.elapsed());
            let sync_result = tokio::time::timeout(remaining, pipeline.sync_backend())
                .await
                .map_err(|_| KvError::StorageShutdownTimeout {
                    stage: "warm-sync",
                    timeout_ms: timeout.as_millis().min(u128::from(u64::MAX)) as u64,
                })?;
            if let Err(err) = sync_result {
                pipeline.cancel_workers_now();
                return Err(err);
            }
        }
        let remaining = timeout.saturating_sub(started.elapsed());
        let sync_result = tokio::time::timeout(remaining, self.disk.sync())
            .await
            .map_err(|_| KvError::StorageShutdownTimeout {
                stage: "sync-data",
                timeout_ms: timeout.as_millis().min(u128::from(u64::MAX)) as u64,
            })?;
        if let Err(err) = sync_result {
            if let Some(pipeline) = &self.warm_pipeline {
                pipeline.cancel_workers_now();
            }
            return Err(err);
        }
        if let Some(pipeline) = &self.warm_pipeline {
            let remaining = timeout.saturating_sub(started.elapsed());
            return pipeline.stop_workers(remaining).await;
        }
        Ok(())
    }

    #[tracing::instrument(
        name = "kv.set_policy",
        skip_all,
        fields(key_len = key.len(), ?class)
    )]
    pub async fn set_policy(&self, key: &[u8], class: StorageClass) -> KvResult<bool> {
        let started = Instant::now();
        let mut source_class = None;
        let result = async {
            self.limits.validate_key(key)?;
            let partition = self.key_operation_partition(key);
            let _operation_guard = self.key_operation_locks[partition].0.lock().await;
            let Some(record_before) = self.current_record_locked(key, now_ms()).await? else {
                return Ok(false);
            };
            source_class = Some(record_before.class);
            let mut record = record_before.clone();
            record.class = class;
            self.apply_record_locked(Bytes::copy_from_slice(key), record, Some(record_before))
                .await?;
            Ok(true)
        }
        .await;

        if let Some(source) = source_class {
            self.record_metrics(|metrics| {
                metrics.policy_observability.transition(
                    source,
                    class,
                    elapsed_ns(started),
                    matches!(&result, Ok(true)),
                );
            });
        }
        match result {
            Ok(true) => {
                self.record_metrics(|metrics| {
                    metrics
                        .policy_observability
                        .accepted(class, elapsed_ns(started));
                    if class == StorageClass::Persistent {
                        metrics.policy_observability.durable_ack(class);
                    }
                });
                Ok(true)
            }
            Ok(false) => {
                self.record_metrics(|metrics| metrics.policy_observability.rejected(class));
                Ok(false)
            }
            Err(err) => {
                self.record_metrics(|metrics| metrics.policy_observability.rejected(class));
                Err(err)
            }
        }
    }

    pub fn stats(&self) -> EngineStats {
        let now = now_ms();
        let cache_keys = self.cache.live_keys(now);
        let cache_items = cache_keys.len();
        let physical_disk_items = self.disk.live_len(now);
        let mut hidden_disk_items = 0usize;
        let tombstone_keys: Vec<Bytes> = self
            .logical_tombstones
            .0
            .iter()
            .map(|entry| entry.key().clone())
            .collect();
        for key in tombstone_keys {
            if self.cache.peek(&key).is_none() && self.disk.contains_key_at(&key, now) {
                hidden_disk_items = hidden_disk_items.saturating_add(1);
            }
        }
        let disk_items = physical_disk_items.saturating_sub(hidden_disk_items);
        let duplicated_items = cache_keys
            .iter()
            .filter(|key| self.disk.contains_key_at(key, now))
            .count();
        let metrics = self.metrics.as_deref();
        let disk_telemetry = metrics.map_or_else(Default::default, |_| self.disk.telemetry());
        let warm_persisted_writes = metrics.map_or(0, |_| {
            self.warm_pipeline
                .as_ref()
                .map_or(0, |pipeline| pipeline.metrics().persisted_ops)
        });
        EngineStats {
            hits: metrics.map_or(0, |metrics| metrics.hits.get()),
            misses: metrics.map_or(0, |metrics| metrics.misses.get()),
            evictions: metrics.map_or(0, |metrics| metrics.evictions.get()),
            promotions: metrics.map_or(0, |metrics| metrics.promotions.get()),
            eviction_failures: metrics.map_or(0, |metrics| metrics.eviction_failures.get()),
            promotion_failures: metrics.map_or(0, |metrics| metrics.promotion_failures.get()),
            ttl_sweep_removals: metrics.map_or(0, |metrics| metrics.ttl_sweep_removals.get()),
            disk_reads: metrics.map_or(0, |metrics| metrics.disk_reads.get()),
            disk_writes: metrics
                .map_or(0, |metrics| metrics.disk_writes.get())
                .saturating_add(warm_persisted_writes),
            bytes_read: disk_telemetry.bytes_read,
            bytes_written: disk_telemetry.bytes_written,
            disk_queue_depth_max: disk_telemetry.disk_queue_depth_max,
            wal_flush_count: disk_telemetry.wal_flush_count,
            wal_flush_time_total_us: disk_telemetry.wal_flush_time_total_us,
            wal_flush_time_max_us: disk_telemetry.wal_flush_time_max_us,
            wal_pending_writes: disk_telemetry.wal_pending_writes,
            durable_write_count: disk_telemetry.durable_write_count,
            wal_sync_failure_count: disk_telemetry.wal_sync_failure_count,
            recovery_truncation_count: disk_telemetry.recovery_truncation_count,
            compaction_count: disk_telemetry.compaction_count,
            compaction_failure_count: disk_telemetry.compaction_failure_count,
            segment_count: disk_telemetry.segment_count,
            segment_total_bytes: disk_telemetry.segment_total_bytes,
            promotion_latency_count: metrics
                .map_or(0, |metrics| metrics.promotion_latency_count.get()),
            promotion_latency_total_us: metrics
                .map_or(0, |metrics| metrics.promotion_latency_total_us.get()),
            promotion_latency_max_us: metrics
                .map_or(0, |metrics| metrics.promotion_latency_max_us.get()),
            eviction_latency_count: metrics
                .map_or(0, |metrics| metrics.eviction_latency_count.get()),
            eviction_latency_total_us: metrics
                .map_or(0, |metrics| metrics.eviction_latency_total_us.get()),
            eviction_latency_max_us: metrics
                .map_or(0, |metrics| metrics.eviction_latency_max_us.get()),
            cache_memory_bytes: self.cache.resident_bytes(),
            cache_memory_limit_bytes: self.hybrid.cache_memory_limit_bytes,
            cache_items,
            disk_items,
            items: cache_items
                .saturating_add(disk_items)
                .saturating_sub(duplicated_items),
        }
    }

    pub fn runtime_metrics_snapshot(&self) -> EngineRuntimeMetricsSnapshot {
        let Some(metrics) = self.metrics.as_deref() else {
            return EngineRuntimeMetricsSnapshot::default();
        };
        let warm_persisted_writes = self
            .warm_pipeline
            .as_ref()
            .map_or(0, |pipeline| pipeline.metrics().persisted_ops);
        EngineRuntimeMetricsSnapshot {
            hits: metrics.hits.get(),
            misses: metrics.misses.get(),
            evictions: metrics.evictions.get(),
            promotions: metrics.promotions.get(),
            eviction_failures: metrics.eviction_failures.get(),
            promotion_failures: metrics.promotion_failures.get(),
            ttl_sweep_removals: metrics.ttl_sweep_removals.get(),
            disk_reads: metrics.disk_reads.get(),
            disk_writes: metrics
                .disk_writes
                .get()
                .saturating_add(warm_persisted_writes),
            cache_memory_bytes: self.cache.resident_bytes(),
            cache_memory_limit_bytes: self.hybrid.cache_memory_limit_bytes,
            cache_items: self.cache.len(),
            disk_items: self.disk.len(),
        }
    }

    pub fn warm_pipeline_metrics(&self) -> Option<WarmPipelineMetricsSnapshot> {
        self.metrics.as_ref()?;
        self.warm_pipeline
            .as_ref()
            .map(|pipeline| pipeline.metrics())
    }

    pub fn policy_metrics(&self) -> PolicyMetricsSnapshot {
        let Some(metrics) = self.metrics.as_deref() else {
            return PolicyObservability::empty_snapshot();
        };
        let warm_persisted_ops = self
            .warm_pipeline
            .as_ref()
            .map_or(0, |pipeline| pipeline.metrics().persisted_ops);
        metrics.policy_observability.snapshot(warm_persisted_ops)
    }

    pub fn observability_snapshot(&self) -> EngineObservabilitySnapshot {
        EngineObservabilitySnapshot {
            policy: self.policy_metrics(),
            warm_pipeline: self.warm_pipeline_metrics(),
            disk: self
                .metrics
                .as_ref()
                .map_or_else(Default::default, |_| self.disk.telemetry()),
        }
    }

    #[tracing::instrument(
        name = "kv.policy.put_record",
        skip_all,
        fields(target_class = ?record.class, source_class = tracing::field::Empty)
    )]
    async fn put_record_locked(&self, key: Bytes, record: ValueRecord) -> KvResult<()> {
        let started = Instant::now();
        self.limits.validate_key(&key)?;
        self.limits.validate_value(&record.value)?;
        let source = self.current_record_locked(&key, now_ms()).await?;
        if let Some(previous) = &source {
            tracing::Span::current().record("source_class", tracing::field::debug(previous.class));
        }
        let source_class = source.as_ref().map(|previous| previous.class);
        let target_class = record.class;
        let result = self.apply_record_locked(key, record, source).await;
        if let Some(source_class) = source_class {
            self.record_metrics(|metrics| {
                metrics.policy_observability.transition(
                    source_class,
                    target_class,
                    elapsed_ns(started),
                    result.is_ok(),
                );
            });
        }
        result
    }

    #[tracing::instrument(
        name = "kv.policy.apply",
        skip_all,
        fields(
            target_class = ?record.class,
            source_class = ?source.as_ref().map(|previous| previous.class)
        )
    )]
    async fn apply_record_locked(
        &self,
        key: Bytes,
        record: ValueRecord,
        source: Option<ValueRecord>,
    ) -> KvResult<()> {
        self.clear_promotion_counter(&key);

        let decision = self.policy.decision_for(record.class);
        match decision.write_path {
            WritePath::MemoryOnly => {
                self.put_hot_record_locked(key, record, source).await?;
            }
            WritePath::MemoryAndDeferredDisk => {
                self.put_warm_record_locked(key, record).await?;
            }
            WritePath::DiskAppend => {
                self.await_prior_warm_locked(&key).await?;
                self.disk.set(key.clone(), record).await?;
                self.record_metrics(|metrics| {
                    metrics.disk_writes.inc();
                    metrics.policy_observability.persisted(decision.class);
                });
                self.cache.delete(&key);
                self.clear_transition_metadata(&key);
            }
            WritePath::DiskSync => {
                self.await_prior_warm_locked(&key).await?;
                self.disk.set_durable(key.clone(), record).await?;
                self.record_metrics(|metrics| {
                    metrics.disk_writes.inc();
                    metrics.policy_observability.persisted(decision.class);
                });
                self.cache.delete(&key);
                self.clear_transition_metadata(&key);
            }
        }

        Ok(())
    }

    #[tracing::instrument(
        name = "kv.cache.publish",
        skip_all,
        fields(storage_class = "hot", key_len = key.len())
    )]
    async fn put_hot_record_locked(
        &self,
        key: Bytes,
        record: ValueRecord,
        source: Option<ValueRecord>,
    ) -> KvResult<()> {
        let requires_disk_cleanup = source
            .as_ref()
            .is_some_and(|previous| previous.class != StorageClass::Hot);
        let has_pending_warm = self.last_warm_sequences.0.contains_key(&key);
        if has_pending_warm {
            self.await_prior_warm_locked(&key).await?;
        }

        let previous_record = self
            .publish_cache_record(key.clone(), record.clone(), now_ms())
            .await?;
        if requires_disk_cleanup {
            if let Err(err) = self.disk.delete_durable(&key).await {
                self.rollback_cache_publication(&key, &record, previous_record, None);
                return Err(err);
            }
            self.record_metrics(|metrics| metrics.disk_writes.inc());
            self.clear_transition_metadata(&key);
        } else {
            self.clear_warm_version(&key);
        }
        Ok(())
    }

    #[tracing::instrument(
        name = "kv.warm.enqueue",
        skip_all,
        fields(
            storage_class = "warm",
            key_len = key.len(),
            sequence = tracing::field::Empty,
            partition = tracing::field::Empty
        )
    )]
    async fn put_warm_record_locked(&self, key: Bytes, record: ValueRecord) -> KvResult<()> {
        let pipeline = self
            .warm_pipeline
            .as_ref()
            .ok_or(KvError::WarmPipelineRequired)?;
        let sequence = self.warm_sequencer.next_sequence()?;
        tracing::Span::current().record("sequence", sequence.get());
        let command = WarmWriteCommand::new(
            sequence,
            key.clone(),
            WarmWriteOperation::Upsert(record.clone()),
        )?;
        let permit = pipeline.reserve(&key).await?;
        tracing::Span::current().record("partition", permit.partition());
        let mut admission = WarmAdmission::reserved(sequence);
        let now = now_ms();
        let previous_record = self
            .publish_cache_record(key.clone(), record.clone(), now)
            .await?;
        admission.publish_memory()?;
        let previous_version = self.warm_versions.0.insert(
            key.clone(),
            WarmCacheVersion {
                persistence: WarmPersistence::Pending(sequence),
                record: record.clone(),
            },
        );

        if let Err(err) = permit.send(command) {
            self.rollback_warm_publication(
                &key,
                &record,
                previous_record,
                sequence,
                previous_version,
            );
            admission.mark_enqueue_failed_and_rolled_back()?;
            warn!(
                error = %err,
                sequence = sequence.get(),
                "WARM admission rolled back after enqueue failure"
            );
            return Err(err);
        }

        admission.mark_enqueued()?;
        self.record_metrics(|metrics| {
            metrics.policy_observability.queued(StorageClass::Warm);
        });
        self.last_warm_sequences.0.insert(key.clone(), sequence);
        drop(self.logical_tombstones.0.remove(&key));
        debug_assert!(admission.can_ack());
        Ok(())
    }

    async fn delete_locked(&self, key: &[u8], now_ms: u64) -> KvResult<Option<StorageClass>> {
        let Some(record) = self.current_record_locked(key, now_ms).await? else {
            return Ok(None);
        };
        let class = record.class;
        let result = self
            .delete_record_locked(key, record, RemovalCause::Delete)
            .await;
        self.finish_delete_result(class, result)
    }

    fn finish_delete_result(
        &self,
        class: StorageClass,
        result: KvResult<bool>,
    ) -> KvResult<Option<StorageClass>> {
        match result {
            Ok(true) => Ok(Some(class)),
            Ok(false) => Ok(None),
            Err(err) => {
                self.record_metrics(|metrics| metrics.policy_observability.rejected(class));
                Err(err)
            }
        }
    }

    #[tracing::instrument(
        name = "kv.policy.remove",
        skip_all,
        fields(storage_class = ?record.class, ?cause, key_len = key.len())
    )]
    async fn delete_record_locked(
        &self,
        key: &[u8],
        record: ValueRecord,
        cause: RemovalCause,
    ) -> KvResult<bool> {
        let class = record.class;
        let result = match class {
            StorageClass::Hot => {
                let removed = self.cache.remove_if_record(key, &record);
                self.clear_promotion_counter(key);
                self.clear_warm_version(key);
                if removed {
                    Ok(true)
                } else if self.disk.contains_key(key) {
                    self.disk.delete_durable(key).await?;
                    self.record_metrics(|metrics| {
                        metrics.disk_writes.inc();
                        metrics.policy_observability.persisted(class);
                    });
                    self.clear_transition_metadata(key);
                    Ok(true)
                } else {
                    Ok(false)
                }
            }
            StorageClass::Warm => self.delete_warm_record_locked(key, &record).await,
            StorageClass::Cold | StorageClass::Persistent => {
                self.await_prior_warm_locked(key).await?;
                self.disk.delete_durable(key).await?;
                self.record_metrics(|metrics| {
                    metrics.disk_writes.inc();
                    metrics.policy_observability.persisted(class);
                });
                self.cache.remove_if_record(key, &record);
                self.clear_promotion_counter(key);
                self.clear_transition_metadata(key);
                Ok(true)
            }
        };
        if matches!(&result, Ok(true)) {
            self.record_metrics(|metrics| match cause {
                RemovalCause::Delete => metrics.policy_observability.deleted(class),
                RemovalCause::Expiration => metrics.policy_observability.expired(class),
            });
        }
        result
    }

    #[tracing::instrument(
        name = "kv.warm.enqueue_delete",
        skip_all,
        fields(
            storage_class = "warm",
            key_len = key.len(),
            sequence = tracing::field::Empty,
            partition = tracing::field::Empty
        )
    )]
    async fn delete_warm_record_locked(&self, key: &[u8], record: &ValueRecord) -> KvResult<bool> {
        let pipeline = self
            .warm_pipeline
            .as_ref()
            .ok_or(KvError::WarmPipelineRequired)?;
        let sequence = self.warm_sequencer.next_sequence()?;
        tracing::Span::current().record("sequence", sequence.get());
        let owned_key = Bytes::copy_from_slice(key);
        let command =
            WarmWriteCommand::new(sequence, owned_key.clone(), WarmWriteOperation::Delete)?;
        let permit = pipeline.reserve(key).await?;
        tracing::Span::current().record("partition", permit.partition());
        let previous_cache = self.cache.peek(key);
        if previous_cache.as_ref() == Some(record) {
            self.cache.remove_if_record(key, record);
        }
        let previous_version = self.warm_versions.0.remove(key).map(|(_, version)| version);
        let previous_tombstone = self
            .logical_tombstones
            .0
            .insert(owned_key.clone(), sequence);

        if let Err(err) = permit.send(command) {
            if let Some(previous) = previous_cache {
                self.cache.set(owned_key.clone(), previous);
            }
            self.restore_warm_version(key, previous_version);
            self.restore_sequence(&self.logical_tombstones, key, previous_tombstone);
            return Err(err);
        }

        self.last_warm_sequences.0.insert(owned_key, sequence);
        self.record_metrics(|metrics| {
            metrics.policy_observability.queued(StorageClass::Warm);
        });
        self.clear_promotion_counter(key);
        Ok(true)
    }

    async fn current_record_locked(
        &self,
        key: &[u8],
        now_ms: u64,
    ) -> KvResult<Option<ValueRecord>> {
        self.cleanup_confirmed_warm_metadata(key);
        if let Some(record) = self.cache.peek(key) {
            if record.is_expired(now_ms) {
                self.expire_record_if_current_locked(key, &record, now_ms)
                    .await?;
                return Ok(None);
            }
            return Ok(Some(record));
        }
        if self.logical_tombstones.0.contains_key(key) {
            return Ok(None);
        }
        let Some(record) = self.disk.get_record(key).await? else {
            return Ok(None);
        };
        if record.is_expired(now_ms) {
            self.expire_record_if_current_locked(key, &record, now_ms)
                .await?;
            return Ok(None);
        }
        Ok(Some(record))
    }

    async fn expire_current_locked(&self, key: &[u8], now_ms: u64) -> KvResult<bool> {
        let current = if let Some(record) = self.cache.peek(key) {
            Some(record)
        } else if self.logical_tombstones.0.contains_key(key) {
            None
        } else {
            self.disk.get_record(key).await?
        };
        let Some(record) = current else {
            return Ok(false);
        };
        self.expire_record_if_current_locked(key, &record, now_ms)
            .await
    }

    async fn expire_record_if_current_locked(
        &self,
        key: &[u8],
        expected: &ValueRecord,
        now_ms: u64,
    ) -> KvResult<bool> {
        if !expected.is_expired(now_ms) {
            return Ok(false);
        }
        let current = self.cache.peek(key).or(self.disk.get_record(key).await?);
        if current.as_ref() != Some(expected) {
            return Ok(false);
        }
        self.delete_record_locked(key, expected.clone(), RemovalCause::Expiration)
            .await
    }

    async fn expire_after_observation(&self, key: &[u8], expected: &ValueRecord, now_ms: u64) {
        let partition = self.key_operation_partition(key);
        let _operation_guard = self.key_operation_locks[partition].0.lock().await;
        if let Err(err) = self
            .expire_record_if_current_locked(key, expected, now_ms)
            .await
        {
            let error_message = err.to_string();
            let key_len = key.len();
            warn!(
                error = %error_message,
                key_len,
                "lazy TTL expiration deferred"
            );
        }
    }

    async fn await_prior_warm_locked(&self, key: &[u8]) -> KvResult<()> {
        let Some(sequence) = self.last_warm_sequences.0.get(key).map(|entry| *entry) else {
            return Ok(());
        };
        let pipeline = self
            .warm_pipeline
            .as_ref()
            .ok_or(KvError::WarmPipelineRequired)?;
        pipeline.wait_for_sequence(key, sequence).await?;
        // SET, DELETE and SET_POLICY retain this key lock while awaiting persistence,
        // so no newer sequence can replace these entries before cleanup.
        drop(self.last_warm_sequences.0.remove(key));
        drop(self.logical_tombstones.0.remove(key));
        Ok(())
    }

    fn cleanup_confirmed_warm_metadata(&self, key: &[u8]) {
        let Some(pipeline) = &self.warm_pipeline else {
            return;
        };
        if let Some(sequence) = self.last_warm_sequences.0.get(key).map(|entry| *entry)
            && pipeline.is_persisted(key, sequence)
        {
            drop(
                self.last_warm_sequences
                    .0
                    .remove_if(key, |_, current| *current == sequence),
            );
        }
        if let Some(sequence) = self.logical_tombstones.0.get(key).map(|entry| *entry)
            && pipeline.is_persisted(key, sequence)
        {
            drop(
                self.logical_tombstones
                    .0
                    .remove_if(key, |_, current| *current == sequence),
            );
        }
    }

    fn clear_transition_metadata(&self, key: &[u8]) {
        self.clear_warm_version(key);
        drop(self.last_warm_sequences.0.remove(key));
        drop(self.logical_tombstones.0.remove(key));
    }

    fn restore_warm_version(&self, key: &[u8], previous: Option<WarmCacheVersion>) {
        match previous {
            Some(previous) => {
                self.warm_versions
                    .0
                    .insert(Bytes::copy_from_slice(key), previous);
            }
            None => {
                drop(self.warm_versions.0.remove(key));
            }
        }
    }

    fn restore_sequence(
        &self,
        map: &AlignedWarmSequenceMap,
        key: &[u8],
        previous: Option<WarmWriteSequence>,
    ) {
        match previous {
            Some(previous) => {
                map.0.insert(Bytes::copy_from_slice(key), previous);
            }
            None => {
                drop(map.0.remove(key));
            }
        }
    }

    fn key_operation_partition(&self, key: &[u8]) -> usize {
        stable_warm_partition(key, KEY_OPERATION_PARTITIONS).map_or(0, |partition| partition)
    }

    #[tracing::instrument(
        name = "kv.cache.upsert",
        skip_all,
        fields(
            storage_class = ?record.class,
            key_len = key.len(),
            value_len = record.value.len()
        )
    )]
    async fn publish_cache_record(
        &self,
        key: Bytes,
        record: ValueRecord,
        now_ms: u64,
    ) -> KvResult<Option<ValueRecord>> {
        let _capacity_guard = self.capacity_guard.lock().await;
        let previous = self.cache.get(&key, now_ms);
        self.make_room_for_cache_record(&key, previous.as_ref(), &record, now_ms)?;
        self.cache.set(key, record);
        Ok(previous)
    }

    fn rollback_warm_publication(
        &self,
        key: &[u8],
        published: &ValueRecord,
        previous_record: Option<ValueRecord>,
        sequence: WarmWriteSequence,
        previous_version: Option<WarmCacheVersion>,
    ) {
        self.rollback_cache_publication(key, published, previous_record, Some(sequence));

        let Entry::Occupied(mut entry) = self.warm_versions.0.entry(Bytes::copy_from_slice(key))
        else {
            return;
        };
        if entry.get().persistence != WarmPersistence::Pending(sequence) {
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

    fn rollback_cache_publication(
        &self,
        key: &[u8],
        published: &ValueRecord,
        previous_record: Option<ValueRecord>,
        sequence: Option<WarmWriteSequence>,
    ) {
        let restored = match previous_record {
            Some(previous) => self.cache.replace_if_record(key, published, previous),
            None => self.cache.remove_if_record(key, published),
        };
        match restored {
            true => {}
            false => {
                let sequence_value = sequence.map_or(0, WarmWriteSequence::get);
                warn!(
                    sequence = sequence_value,
                    "WARM rollback found a newer cache version and left it intact"
                );
            }
        }
    }

    fn make_room_for_cache_record(
        &self,
        key: &[u8],
        previous: Option<&ValueRecord>,
        replacement: &ValueRecord,
        now_ms: u64,
    ) -> KvResult<()> {
        let previous_bytes = previous.map_or(0, |record| {
            estimated_cache_entry_bytes(key.len(), record.value.len())
        });
        let replacement_bytes = estimated_cache_entry_bytes(key.len(), replacement.value.len());
        let memory_growth = replacement_bytes.saturating_sub(previous_bytes);
        let needs_entry = usize::from(previous.is_none());

        for _ in 0..self.hybrid.eviction_batch_size {
            if self.cache.len().saturating_add(needs_entry) <= self.hybrid.cache_max_entries
                && self.cache.resident_bytes().saturating_add(memory_growth)
                    <= self.hybrid.cache_memory_limit_bytes
            {
                return Ok(());
            }
            self.evict_one_eligible_except(now_ms, key);
            if self.cache.len().saturating_add(needs_entry) <= self.hybrid.cache_max_entries
                && self.cache.resident_bytes().saturating_add(memory_growth)
                    <= self.hybrid.cache_memory_limit_bytes
            {
                return Ok(());
            }
        }
        self.record_metrics(|metrics| metrics.eviction_failures.inc());
        if self.cache.resident_bytes().saturating_add(memory_growth)
            > self.hybrid.cache_memory_limit_bytes
        {
            return Err(KvError::CacheMemoryCapacityExhausted {
                max_bytes: self.hybrid.cache_memory_limit_bytes,
            });
        }
        Err(KvError::CacheCapacityExhausted {
            max_entries: self.hybrid.cache_max_entries,
        })
    }

    async fn publish_promotion(
        &self,
        key: Bytes,
        record: ValueRecord,
        now_ms: u64,
    ) -> KvResult<bool> {
        let _capacity_guard = self.capacity_guard.lock().await;
        if self.cache.get(&key, now_ms).is_some() {
            return Ok(false);
        }
        self.make_room_for_cache_record(&key, None, &record, now_ms)?;
        Ok(self.cache.insert_if_absent(key, record, now_ms))
    }

    fn evict_one_eligible_except(&self, now_ms: u64, protected_key: &[u8]) {
        self.evict_one_eligible_matching(now_ms, &|key, _| key != protected_key);
    }

    #[cfg(test)]
    fn evict_one_eligible(&self, now_ms: u64) {
        self.evict_one_eligible_matching(now_ms, &|_, _| true);
    }

    fn evict_one_eligible_matching(
        &self,
        now_ms: u64,
        additional_eligibility: &(dyn Fn(&[u8], &ValueRecord) -> bool + Send + Sync),
    ) {
        let eviction_started = Instant::now();
        let eligibility = |key: &[u8], record: &ValueRecord| {
            additional_eligibility(key, record) && self.is_eviction_eligible(key, record, now_ms)
        };
        let candidate = self.cache.eviction_candidate_matching(
            now_ms,
            self.hybrid.eviction_sample_size,
            &eligibility,
        );
        let Some((evicted_key, evicted_record)) = candidate else {
            return;
        };
        self.finish_eviction_candidate(evicted_key, evicted_record, now_ms, eviction_started);
    }

    fn finish_eviction_candidate(
        &self,
        evicted_key: Bytes,
        evicted_record: ValueRecord,
        now_ms: u64,
        eviction_started: Instant,
    ) {
        if !self.cache.remove_if_record(&evicted_key, &evicted_record) {
            return;
        }

        if evicted_record.is_expired(now_ms) {
            self.record_metrics(|metrics| {
                metrics.ttl_sweep_removals.inc();
                metrics.policy_observability.expired(evicted_record.class);
            });
        } else {
            self.record_metrics(|metrics| {
                metrics.evictions.inc();
                metrics.policy_observability.demoted(evicted_record.class);
            });
            self.observe_eviction_latency(eviction_started.elapsed().as_micros() as u64);
        }
        self.clear_promotion_counter(&evicted_key);
        self.clear_warm_version_if_record(&evicted_key, &evicted_record);
    }

    fn is_eviction_eligible(&self, key: &[u8], record: &ValueRecord, now_ms: u64) -> bool {
        if record.is_expired(now_ms) {
            return true;
        }
        match self.policy.decision_for(record.class).eviction {
            EvictionPolicy::RejectAtCapacity => false,
            EvictionPolicy::DropCacheCopy => true,
            EvictionPolicy::PersistBeforeRemove => {
                let Some(version) = self.warm_versions.0.get(key) else {
                    return false;
                };
                if version.record != *record {
                    return false;
                }
                match version.persistence {
                    WarmPersistence::Persisted => true,
                    WarmPersistence::Pending(sequence) => self
                        .warm_pipeline
                        .as_ref()
                        .is_some_and(|pipeline| pipeline.is_persisted(key, sequence)),
                }
            }
        }
    }

    fn clear_warm_version(&self, key: &[u8]) {
        drop(self.warm_versions.0.remove(key));
    }

    fn clear_warm_version_if_record(&self, key: &[u8], record: &ValueRecord) {
        drop(
            self.warm_versions
                .0
                .remove_if(key, |_, version| version.record == *record),
        );
    }

    fn should_promote_after_disk_read(&self, key: &[u8], class: StorageClass) -> bool {
        match self.policy.decision_for(class).promotion {
            PromotionPolicy::Never => {
                self.clear_promotion_counter(key);
                false
            }
            PromotionPolicy::Immediate => {
                self.clear_promotion_counter(key);
                true
            }
            PromotionPolicy::ReadThreshold => {
                let owned_key = Bytes::copy_from_slice(key);
                match self.disk_read_counter.0.entry(owned_key) {
                    Entry::Occupied(mut entry) => {
                        let next = entry.get().saturating_add(1);
                        if next >= self.hybrid.promotion_read_threshold {
                            entry.remove();
                            true
                        } else {
                            *entry.get_mut() = next;
                            false
                        }
                    }
                    Entry::Vacant(entry) if self.hybrid.promotion_read_threshold > 1 => {
                        entry.insert(1);
                        false
                    }
                    Entry::Vacant(_) => true,
                }
            }
        }
    }

    fn clear_promotion_counter(&self, key: &[u8]) {
        drop(self.disk_read_counter.0.remove(key));
    }

    fn observe_promotion_latency(&self, elapsed_us: u64) {
        self.record_metrics(|metrics| {
            metrics.promotion_latency_count.inc();
            metrics.promotion_latency_total_us.inc_by(elapsed_us);
            metrics.promotion_latency_max_us.update_max(elapsed_us);
        });
    }

    fn observe_eviction_latency(&self, elapsed_us: u64) {
        self.record_metrics(|metrics| {
            metrics.eviction_latency_count.inc();
            metrics.eviction_latency_total_us.inc_by(elapsed_us);
            metrics.eviction_latency_max_us.update_max(elapsed_us);
        });
    }
}

fn elapsed_ns(started: Instant) -> u64 {
    started.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64
}

fn report_ttl_sweep_removal(removed: usize) {
    debug!(removed, "ttl sweeper applied class-aware expiration");
}

pub(crate) fn now_ms() -> u64 {
    unix_time_ms(SystemTime::now())
}

fn unix_time_ms(time: SystemTime) -> u64 {
    match time.duration_since(UNIX_EPOCH) {
        Ok(duration) => duration.as_millis() as u64,
        Err(_) => 0,
    }
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]
    use std::sync::Arc;
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    use async_trait::async_trait;
    use bytes::Bytes;
    use tempfile::TempDir;
    use tracing::instrument::WithSubscriber as _;

    use super::{
        HybridCacheConfig, KvLimits, KvUseCase, WarmCacheVersion, WarmPersistence,
        report_ttl_sweep_removal, unix_time_ms,
    };
    use crate::application::warm_pipeline::{WarmPipeline, WarmPipelineConfig};
    use crate::domain::entities::record::ValueRecord;
    use crate::domain::entities::storage::StorageClass;
    use crate::domain::entities::warm_write::{
        WarmWriteCommand, WarmWriteOperation, WarmWriteSequence,
    };
    use crate::domain::ports::cache_repository::CacheRepository;
    use crate::domain::ports::disk_repository::{DiskRepository, WriteDurability};
    use crate::domain::ports::warm_batch_sink::WarmBatchSink;
    use crate::domain::services::{DefaultStoragePolicy, StoragePolicy};
    use crate::infrastructure::disk::BitcaskDiskRepository;
    use crate::infrastructure::memory::DashMapCacheRepository;
    use crate::shared::error::{KvError, KvResult};

    #[cfg(not(miri))]
    use proptest::prelude::*;

    #[test]
    fn unix_time_conversion_is_bounded_before_and_after_the_epoch() {
        assert_eq!(
            unix_time_ms(UNIX_EPOCH + Duration::from_millis(1_234)),
            1_234
        );
        assert_eq!(unix_time_ms(UNIX_EPOCH - Duration::from_millis(1)), 0);
        assert!(unix_time_ms(SystemTime::now()) > 0);
    }

    struct ImmediateWarmSink;

    #[async_trait]
    impl WarmBatchSink for ImmediateWarmSink {
        async fn persist_batch(
            &self,
            _partition: usize,
            _commands: &[WarmWriteCommand],
        ) -> KvResult<()> {
            Ok(())
        }

        async fn sync(&self) -> KvResult<()> {
            Ok(())
        }

        fn backend_name(&self) -> &'static str {
            "immediate-unit-test"
        }
    }

    struct PendingSyncSink;

    #[async_trait]
    impl WarmBatchSink for PendingSyncSink {
        async fn persist_batch(
            &self,
            _partition: usize,
            _commands: &[WarmWriteCommand],
        ) -> KvResult<()> {
            Ok(())
        }

        async fn sync(&self) -> KvResult<()> {
            std::future::pending().await
        }

        fn backend_name(&self) -> &'static str {
            "pending-sync-unit-test"
        }
    }

    struct ConfigurableSyncDisk {
        pending_sync: bool,
        fail_sync: bool,
    }

    #[async_trait]
    impl DiskRepository for ConfigurableSyncDisk {
        async fn get(&self, _key: &[u8], _now_ms: u64) -> KvResult<Option<ValueRecord>> {
            Ok(None)
        }

        async fn set_with_durability(
            &self,
            _key: Bytes,
            _record: ValueRecord,
            _durability: WriteDurability,
        ) -> KvResult<()> {
            Ok(())
        }

        async fn delete_with_durability(
            &self,
            _key: &[u8],
            _durability: WriteDurability,
        ) -> KvResult<()> {
            Ok(())
        }

        async fn sync(&self) -> KvResult<()> {
            if self.pending_sync {
                std::future::pending().await
            } else if self.fail_sync {
                Err(KvError::Io(std::io::Error::other(
                    "injected disk sync failure",
                )))
            } else {
                Ok(())
            }
        }

        fn len(&self) -> usize {
            0
        }

        fn is_empty(&self) -> bool {
            true
        }
    }

    struct ErrorDeleteDisk;

    #[async_trait]
    impl DiskRepository for ErrorDeleteDisk {
        async fn get(&self, _key: &[u8], _now_ms: u64) -> KvResult<Option<ValueRecord>> {
            Ok(None)
        }

        async fn set_with_durability(
            &self,
            _key: Bytes,
            _record: ValueRecord,
            _durability: WriteDurability,
        ) -> KvResult<()> {
            Ok(())
        }

        async fn delete_with_durability(
            &self,
            _key: &[u8],
            _durability: WriteDurability,
        ) -> KvResult<()> {
            Err(KvError::Io(std::io::Error::other(
                "injected delete failure",
            )))
        }

        async fn sync(&self) -> KvResult<()> {
            Ok(())
        }

        fn len(&self) -> usize {
            0
        }

        fn is_empty(&self) -> bool {
            true
        }
    }

    struct ExpiredKeysDisk;

    #[async_trait]
    impl DiskRepository for ExpiredKeysDisk {
        async fn get(&self, _key: &[u8], _now_ms: u64) -> KvResult<Option<ValueRecord>> {
            Ok(None)
        }

        async fn set_with_durability(
            &self,
            _key: Bytes,
            _record: ValueRecord,
            _durability: WriteDurability,
        ) -> KvResult<()> {
            Ok(())
        }

        async fn delete_with_durability(
            &self,
            _key: &[u8],
            _durability: WriteDurability,
        ) -> KvResult<()> {
            Ok(())
        }

        async fn sync(&self) -> KvResult<()> {
            Ok(())
        }

        fn len(&self) -> usize {
            2
        }

        fn is_empty(&self) -> bool {
            false
        }

        fn expired_keys(&self, _now_ms: u64, _limit: usize) -> Vec<Bytes> {
            vec![
                Bytes::from_static(b"expired-disk-a"),
                Bytes::from_static(b"expired-disk-b"),
            ]
        }
    }

    struct ScriptedDisk {
        record: Option<ValueRecord>,
        fail_get: bool,
        fail_delete: bool,
    }

    #[async_trait]
    impl DiskRepository for ScriptedDisk {
        async fn get(&self, _key: &[u8], _now_ms: u64) -> KvResult<Option<ValueRecord>> {
            if self.fail_get {
                Err(KvError::Io(std::io::Error::other(
                    "injected disk get failure",
                )))
            } else {
                Ok(self.record.clone())
            }
        }

        async fn set_with_durability(
            &self,
            _key: Bytes,
            _record: ValueRecord,
            _durability: WriteDurability,
        ) -> KvResult<()> {
            Ok(())
        }

        async fn delete_with_durability(
            &self,
            _key: &[u8],
            _durability: WriteDurability,
        ) -> KvResult<()> {
            if self.fail_delete {
                Err(KvError::Io(std::io::Error::other(
                    "injected disk delete failure",
                )))
            } else {
                Ok(())
            }
        }

        async fn sync(&self) -> KvResult<()> {
            Ok(())
        }

        fn len(&self) -> usize {
            usize::from(self.record.is_some())
        }

        fn is_empty(&self) -> bool {
            self.record.is_none()
        }
    }

    struct InvalidPolicy;

    impl StoragePolicy for InvalidPolicy {
        fn decision_for(
            &self,
            class: StorageClass,
        ) -> crate::domain::entities::policy::StoragePolicyDecision {
            DefaultStoragePolicy.decision_for(class)
        }

        fn validate(&self) -> KvResult<()> {
            Err(KvError::InvalidConfig("injected invalid storage policy"))
        }
    }

    fn metadata_fixture() -> KvResult<(KvUseCase, Arc<WarmPipeline>, TempDir)> {
        let directory = tempfile::tempdir()?;
        let disk: Arc<dyn DiskRepository> = Arc::new(BitcaskDiskRepository::open(
            &directory.path().join("metadata.data"),
        )?);
        let pipeline = Arc::new(WarmPipeline::start(
            WarmPipelineConfig {
                worker_threads: 1,
                queue_capacity: 8,
                enqueue_timeout_ms: 100,
                persistence_timeout_ms: 100,
                batch_max_ops: 1,
                batch_max_bytes: 4 * 1024,
                batch_min_ms: 1,
                batch_max_ms: 1,
                max_retries: 0,
                retry_base_ms: 1,
                retry_max_ms: 1,
            },
            Arc::new(ImmediateWarmSink),
        )?);
        let policy: Arc<dyn StoragePolicy> = Arc::new(DefaultStoragePolicy);
        let use_case = KvUseCase::new_with_warm_pipeline(
            Arc::new(DashMapCacheRepository::new()),
            disk,
            policy,
            Arc::clone(&pipeline),
        )?;
        Ok((use_case, pipeline, directory))
    }

    #[test]
    fn limits_reject_invalid_configuration() {
        assert!(KvLimits::default().validate().is_ok());

        let limits = KvLimits {
            max_key_bytes: 0,
            ..KvLimits::default()
        };
        assert!(limits.validate().is_err());

        let limits = KvLimits {
            max_value_bytes: 0,
            ..KvLimits::default()
        };
        assert!(limits.validate().is_err());

        let limits = KvLimits {
            max_ttl_ms: 0,
            ..KvLimits::default()
        };
        assert!(limits.validate().is_err());
    }

    #[test]
    fn hybrid_cache_controls_reject_each_zero_boundary() {
        assert!(HybridCacheConfig::default().validate().is_ok());
        for config in [
            HybridCacheConfig {
                cache_max_entries: 0,
                ..HybridCacheConfig::default()
            },
            HybridCacheConfig {
                cache_memory_limit_bytes: 0,
                ..HybridCacheConfig::default()
            },
            HybridCacheConfig {
                eviction_batch_size: 0,
                ..HybridCacheConfig::default()
            },
            HybridCacheConfig {
                eviction_sample_size: 0,
                ..HybridCacheConfig::default()
            },
            HybridCacheConfig {
                promotion_read_threshold: 0,
                ..HybridCacheConfig::default()
            },
        ] {
            assert!(config.validate().is_err());
        }
    }

    #[tokio::test]
    async fn cache_memory_budget_is_exact_and_reclaimed_after_hot_delete() -> KvResult<()> {
        let cache = Arc::new(DashMapCacheRepository::new());
        let disk: Arc<dyn DiskRepository> = Arc::new(ConfigurableSyncDisk {
            pending_sync: false,
            fail_sync: false,
        });
        let use_case = KvUseCase::new_with_config_and_limits(
            cache.clone(),
            disk,
            Arc::new(DefaultStoragePolicy),
            HybridCacheConfig {
                cache_max_entries: usize::MAX,
                cache_memory_limit_bytes: 136,
                eviction_batch_size: 2,
                eviction_sample_size: 8,
                promotion_read_threshold: 1,
            },
            KvLimits::default(),
        )?;

        use_case
            .set(
                Bytes::from_static(b"one"),
                Bytes::from_static(b"value"),
                None,
                StorageClass::Hot,
            )
            .await?;
        assert_eq!(cache.resident_bytes(), 136);
        assert!(matches!(
            use_case
                .set(
                    Bytes::from_static(b"two"),
                    Bytes::from_static(b"value"),
                    None,
                    StorageClass::Hot,
                )
                .await,
            Err(KvError::CacheMemoryCapacityExhausted { max_bytes: 136 })
        ));
        assert!(use_case.delete(b"one").await?);
        assert_eq!(cache.resident_bytes(), 0);
        use_case
            .set(
                Bytes::from_static(b"two"),
                Bytes::from_static(b"value"),
                None,
                StorageClass::Hot,
            )
            .await?;
        Ok(())
    }

    #[tokio::test]
    async fn constructors_propagate_each_configuration_validation_failure() -> KvResult<()> {
        let cache = || Arc::new(DashMapCacheRepository::new()) as Arc<dyn CacheRepository>;
        let disk = || {
            Arc::new(ConfigurableSyncDisk {
                pending_sync: false,
                fail_sync: false,
            }) as Arc<dyn DiskRepository>
        };
        let invalid_hybrid = HybridCacheConfig {
            cache_max_entries: 0,
            ..HybridCacheConfig::default()
        };
        let invalid_limits = KvLimits {
            max_key_bytes: 0,
            ..KvLimits::default()
        };

        assert!(KvUseCase::new(cache(), disk(), Arc::new(InvalidPolicy)).is_err());
        assert!(
            KvUseCase::new_with_config_and_limits(
                cache(),
                disk(),
                Arc::new(DefaultStoragePolicy),
                invalid_hybrid,
                KvLimits::default(),
            )
            .is_err()
        );
        assert!(
            KvUseCase::new_with_config_and_limits(
                cache(),
                disk(),
                Arc::new(DefaultStoragePolicy),
                HybridCacheConfig::default(),
                invalid_limits,
            )
            .is_err()
        );
        assert!(
            KvUseCase::new_with_config_and_limits(
                cache(),
                disk(),
                Arc::new(InvalidPolicy),
                HybridCacheConfig::default(),
                KvLimits::default(),
            )
            .is_err()
        );

        let pipeline = Arc::new(WarmPipeline::start(
            WarmPipelineConfig {
                worker_threads: 1,
                queue_capacity: 2,
                enqueue_timeout_ms: 10,
                persistence_timeout_ms: 10,
                batch_max_ops: 1,
                batch_max_bytes: 128,
                batch_min_ms: 1,
                batch_max_ms: 1,
                max_retries: 0,
                retry_base_ms: 1,
                retry_max_ms: 1,
            },
            Arc::new(ImmediateWarmSink),
        )?);
        assert!(
            KvUseCase::new_with_config_and_limits_and_pipeline(
                cache(),
                disk(),
                Arc::new(DefaultStoragePolicy),
                invalid_hybrid,
                KvLimits::default(),
                Arc::clone(&pipeline),
            )
            .is_err()
        );
        assert!(
            KvUseCase::new_with_config_and_limits_and_pipeline(
                cache(),
                disk(),
                Arc::new(DefaultStoragePolicy),
                HybridCacheConfig::default(),
                invalid_limits,
                Arc::clone(&pipeline),
            )
            .is_err()
        );
        assert!(
            KvUseCase::new_with_config_and_limits_and_pipeline(
                cache(),
                disk(),
                Arc::new(InvalidPolicy),
                HybridCacheConfig::default(),
                KvLimits::default(),
                Arc::clone(&pipeline),
            )
            .is_err()
        );
        pipeline.close_admission();
        pipeline.wait_until_idle(Duration::from_secs(1)).await?;
        pipeline.stop_workers(Duration::from_secs(1)).await?;
        Ok(())
    }

    #[tokio::test]
    async fn shutdown_timeouts_identify_warm_and_data_sync_stages() -> KvResult<()> {
        let policy: Arc<dyn StoragePolicy> = Arc::new(DefaultStoragePolicy);
        let ready_disk: Arc<dyn DiskRepository> = Arc::new(ConfigurableSyncDisk {
            pending_sync: false,
            fail_sync: false,
        });
        let pipeline = Arc::new(WarmPipeline::start(
            WarmPipelineConfig {
                worker_threads: 1,
                queue_capacity: 2,
                enqueue_timeout_ms: 10,
                persistence_timeout_ms: 10,
                batch_max_ops: 1,
                batch_max_bytes: 128,
                batch_min_ms: 1,
                batch_max_ms: 1,
                max_retries: 0,
                retry_base_ms: 1,
                retry_max_ms: 1,
            },
            Arc::new(PendingSyncSink),
        )?);
        let warm_use_case = KvUseCase::new_with_warm_pipeline(
            Arc::new(DashMapCacheRepository::new()),
            ready_disk,
            Arc::clone(&policy),
            Arc::clone(&pipeline),
        )?;
        assert!(matches!(
            warm_use_case
                .shutdown_storage(Duration::from_millis(1))
                .await,
            Err(KvError::StorageShutdownTimeout {
                stage: "warm-sync",
                ..
            })
        ));
        pipeline.stop_workers(Duration::from_secs(1)).await?;

        let pending_disk: Arc<dyn DiskRepository> = Arc::new(ConfigurableSyncDisk {
            pending_sync: true,
            fail_sync: false,
        });
        let disk_use_case = KvUseCase::new(
            Arc::new(DashMapCacheRepository::new()),
            pending_disk,
            policy,
        )?;
        assert!(matches!(
            disk_use_case
                .shutdown_storage(Duration::from_millis(1))
                .await,
            Err(KvError::StorageShutdownTimeout {
                stage: "sync-data",
                ..
            })
        ));

        let pipeline = Arc::new(WarmPipeline::start(
            WarmPipelineConfig {
                worker_threads: 1,
                queue_capacity: 2,
                enqueue_timeout_ms: 10,
                persistence_timeout_ms: 10,
                batch_max_ops: 1,
                batch_max_bytes: 128,
                batch_min_ms: 1,
                batch_max_ms: 1,
                max_retries: 0,
                retry_base_ms: 1,
                retry_max_ms: 1,
            },
            Arc::new(ImmediateWarmSink),
        )?);
        let failing_disk: Arc<dyn DiskRepository> = Arc::new(ConfigurableSyncDisk {
            pending_sync: false,
            fail_sync: true,
        });
        let failing_use_case = KvUseCase::new_with_warm_pipeline(
            Arc::new(DashMapCacheRepository::new()),
            failing_disk,
            Arc::new(DefaultStoragePolicy),
            Arc::clone(&pipeline),
        )?;
        assert!(
            failing_use_case
                .shutdown_storage(Duration::from_secs(1))
                .await
                .expect_err("disk sync failure")
                .to_string()
                .contains("injected disk sync failure")
        );
        pipeline.stop_workers(Duration::from_secs(1)).await?;
        Ok(())
    }

    #[tokio::test]
    async fn ttl_sweeper_removes_records_and_clean_shutdown_stops_warm_workers() -> KvResult<()> {
        let cache = Arc::new(DashMapCacheRepository::new());
        let cache_port: Arc<dyn CacheRepository> = cache.clone();
        let disk: Arc<dyn DiskRepository> = Arc::new(ConfigurableSyncDisk {
            pending_sync: false,
            fail_sync: false,
        });
        let use_case = Arc::new(KvUseCase::new(
            cache_port,
            Arc::clone(&disk),
            Arc::new(DefaultStoragePolicy),
        )?);
        cache.set(
            Bytes::from_static(b"sweeper-expired"),
            ValueRecord {
                value: Bytes::from_static(b"value"),
                class: StorageClass::Hot,
                expires_at_ms: Some(1),
            },
        );

        let cancellation = tokio_util::sync::CancellationToken::new();
        let sweeper = Arc::clone(&use_case).start_ttl_sweeper_until(
            Duration::from_millis(1),
            1,
            cancellation.clone(),
        );
        tokio::time::timeout(Duration::from_secs(1), async {
            while cache.peek(b"sweeper-expired").is_some() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .map_err(|_| KvError::Message("TTL sweeper fixture timed out".into()))?;
        cancellation.cancel();
        sweeper
            .await
            .map_err(|error| KvError::Message(format!("TTL sweeper join failed: {error}")))?;

        let pipeline = Arc::new(WarmPipeline::start(
            WarmPipelineConfig {
                worker_threads: 1,
                queue_capacity: 2,
                enqueue_timeout_ms: 10,
                persistence_timeout_ms: 10,
                batch_max_ops: 1,
                batch_max_bytes: 128,
                batch_min_ms: 1,
                batch_max_ms: 1,
                max_retries: 0,
                retry_base_ms: 1,
                retry_max_ms: 1,
            },
            Arc::new(ImmediateWarmSink),
        )?);
        let warm_use_case = KvUseCase::new_with_warm_pipeline(
            Arc::new(DashMapCacheRepository::new()),
            disk,
            Arc::new(DefaultStoragePolicy),
            pipeline,
        )?;
        warm_use_case
            .shutdown_storage(Duration::from_secs(1))
            .await?;

        let ready_use_case = KvUseCase::new(
            Arc::new(DashMapCacheRepository::new()),
            Arc::new(ConfigurableSyncDisk {
                pending_sync: false,
                fail_sync: false,
            }),
            Arc::new(DefaultStoragePolicy),
        )?;
        ready_use_case
            .shutdown_storage(Duration::from_secs(1))
            .await?;
        Ok(())
    }

    #[tokio::test]
    async fn ttl_sweeper_never_exceeds_the_requested_disk_chunk_size() -> KvResult<()> {
        let use_case = KvUseCase::new(
            Arc::new(DashMapCacheRepository::new()),
            Arc::new(ExpiredKeysDisk),
            Arc::new(DefaultStoragePolicy),
        )?;

        assert_eq!(use_case.sweep_expired_once(1, 1).await, 0);
        Ok(())
    }

    #[test]
    fn ttl_limit_is_inclusive_at_the_configured_boundary() {
        let limits = KvLimits {
            max_key_bytes: 64,
            max_value_bytes: 128,
            max_ttl_ms: 1_000,
        };

        assert!(limits.validate_ttl(None).is_ok());
        assert!(limits.validate_ttl(Some(999)).is_ok());
        assert!(limits.validate_ttl(Some(1_000)).is_ok());
        assert!(limits.validate_ttl(Some(1_001)).is_err());
    }

    #[tokio::test]
    async fn confirmed_warm_metadata_is_removed_exactly_once() -> KvResult<()> {
        let (use_case, pipeline, _directory) = metadata_fixture()?;
        let key = Bytes::from_static(b"confirmed-metadata");
        let sequence = WarmWriteSequence::new(1)?;
        pipeline
            .enqueue(WarmWriteCommand::new(
                sequence,
                key.clone(),
                WarmWriteOperation::Delete,
            )?)
            .await?;
        pipeline.wait_for_sequence(&key, sequence).await?;
        use_case.last_warm_sequences.0.insert(key.clone(), sequence);
        use_case.logical_tombstones.0.insert(key.clone(), sequence);

        use_case.cleanup_confirmed_warm_metadata(&key);

        assert!(!use_case.last_warm_sequences.0.contains_key(&key));
        assert!(!use_case.logical_tombstones.0.contains_key(&key));
        pipeline.close_admission();
        pipeline.wait_until_idle(Duration::from_secs(1)).await?;
        pipeline.stop_workers(Duration::from_secs(1)).await?;
        Ok(())
    }

    #[tokio::test]
    async fn transition_cleanup_removes_every_per_key_metadata_entry() -> KvResult<()> {
        let (use_case, pipeline, _directory) = metadata_fixture()?;
        let key = Bytes::from_static(b"transition-cleanup");
        let sequence = WarmWriteSequence::new(1)?;
        let record = ValueRecord {
            value: Bytes::from_static(b"value"),
            class: StorageClass::Warm,
            expires_at_ms: None,
        };
        use_case.last_warm_sequences.0.insert(key.clone(), sequence);
        use_case.logical_tombstones.0.insert(key.clone(), sequence);
        use_case.warm_versions.0.insert(
            key.clone(),
            WarmCacheVersion {
                persistence: WarmPersistence::Pending(sequence),
                record,
            },
        );

        use_case.clear_transition_metadata(&key);

        assert!(!use_case.last_warm_sequences.0.contains_key(&key));
        assert!(!use_case.logical_tombstones.0.contains_key(&key));
        assert!(!use_case.warm_versions.0.contains_key(&key));
        pipeline.close_admission();
        pipeline.wait_until_idle(Duration::from_secs(1)).await?;
        pipeline.stop_workers(Duration::from_secs(1)).await?;
        Ok(())
    }

    #[tokio::test]
    async fn metadata_restore_eviction_and_sweep_helpers_cover_all_policy_states() -> KvResult<()> {
        let (use_case, pipeline, _directory) = metadata_fixture()?;
        let key = Bytes::from_static(b"metadata-helpers");
        let sequence = WarmWriteSequence::new(7)?;
        let warm = ValueRecord {
            value: Bytes::from_static(b"warm"),
            class: StorageClass::Warm,
            expires_at_ms: None,
        };
        let previous = WarmCacheVersion {
            persistence: WarmPersistence::Persisted,
            record: warm.clone(),
        };

        use_case.restore_warm_version(&key, Some(previous.clone()));
        assert_eq!(
            use_case
                .warm_versions
                .0
                .get(&key)
                .map(|entry| entry.clone()),
            Some(previous)
        );
        use_case.restore_warm_version(&key, None);
        assert!(!use_case.warm_versions.0.contains_key(&key));

        use_case.restore_sequence(&use_case.last_warm_sequences, &key, Some(sequence));
        assert_eq!(
            use_case.last_warm_sequences.0.get(&key).map(|entry| *entry),
            Some(sequence)
        );
        use_case.restore_sequence(&use_case.last_warm_sequences, &key, None);
        assert!(!use_case.last_warm_sequences.0.contains_key(&key));

        let hot = ValueRecord {
            value: Bytes::from_static(b"hot"),
            class: StorageClass::Hot,
            expires_at_ms: None,
        };
        assert!(!use_case.is_eviction_eligible(&key, &hot, 1));
        let expired_hot = ValueRecord {
            expires_at_ms: Some(1),
            ..hot.clone()
        };
        assert!(use_case.is_eviction_eligible(&key, &expired_hot, 1));

        assert!(!use_case.is_eviction_eligible(&key, &warm, 1));
        use_case.warm_versions.0.insert(
            key.clone(),
            WarmCacheVersion {
                persistence: WarmPersistence::Persisted,
                record: ValueRecord {
                    value: Bytes::from_static(b"different"),
                    ..warm.clone()
                },
            },
        );
        assert!(!use_case.is_eviction_eligible(&key, &warm, 1));
        use_case.warm_versions.0.insert(
            key.clone(),
            WarmCacheVersion {
                persistence: WarmPersistence::Persisted,
                record: warm.clone(),
            },
        );
        assert!(use_case.is_eviction_eligible(&key, &warm, 1));

        assert!(!use_case.should_promote_after_disk_read(&key, StorageClass::Hot));
        assert!(use_case.should_promote_after_disk_read(&key, StorageClass::Warm));
        assert!(!use_case.should_promote_after_disk_read(&key, StorageClass::Cold));

        use_case.cache.set(
            Bytes::from_static(b"expired-a"),
            ValueRecord {
                value: Bytes::from_static(b"a"),
                class: StorageClass::Hot,
                expires_at_ms: Some(1),
            },
        );
        use_case.cache.set(
            Bytes::from_static(b"expired-b"),
            ValueRecord {
                value: Bytes::from_static(b"b"),
                class: StorageClass::Hot,
                expires_at_ms: Some(1),
            },
        );
        assert_eq!(use_case.sweep_expired_once(1, 0).await, 0);
        assert_eq!(use_case.sweep_expired_once(1, 1).await, 1);

        pipeline.close_admission();
        pipeline.wait_until_idle(Duration::from_secs(1)).await?;
        pipeline.stop_workers(Duration::from_secs(1)).await?;
        Ok(())
    }

    #[tokio::test]
    async fn ttl_delete_rollback_and_eviction_failures_preserve_state_and_metrics() -> KvResult<()>
    {
        let cache = Arc::new(DashMapCacheRepository::new());
        let cache_port: Arc<dyn crate::domain::ports::cache_repository::CacheRepository> =
            cache.clone();
        let use_case = KvUseCase::new(
            cache_port,
            Arc::new(ErrorDeleteDisk),
            Arc::new(DefaultStoragePolicy),
        )?;

        assert_eq!(
            use_case.finish_delete_result(StorageClass::Hot, Ok(true))?,
            Some(StorageClass::Hot)
        );
        assert_eq!(
            use_case.finish_delete_result(StorageClass::Hot, Ok(false))?,
            None
        );
        assert!(
            use_case
                .finish_delete_result(
                    StorageClass::Persistent,
                    Err(KvError::Io(std::io::Error::other("delete result fixture"))),
                )
                .is_err()
        );

        let delete_key = Bytes::from_static(b"delete-error");
        cache.set(
            delete_key.clone(),
            ValueRecord {
                value: Bytes::from_static(b"value"),
                class: StorageClass::Persistent,
                expires_at_ms: None,
            },
        );
        assert!(use_case.delete_locked(&delete_key, 1).await.is_err());

        let expired = ValueRecord {
            value: Bytes::from_static(b"expired"),
            class: StorageClass::Persistent,
            expires_at_ms: Some(1),
        };
        let expired_key = Bytes::from_static(b"expired-error");
        cache.set(expired_key.clone(), expired.clone());
        let subscriber = tracing_subscriber::fmt()
            .with_test_writer()
            .with_max_level(tracing::Level::TRACE)
            .finish();
        assert_eq!(
            use_case
                .sweep_expired_once(1, 1)
                .with_subscriber(subscriber)
                .await,
            0
        );
        use_case
            .expire_after_observation(&expired_key, &expired, 1)
            .await;

        let stale = ValueRecord {
            value: Bytes::from_static(b"stale"),
            class: StorageClass::Hot,
            expires_at_ms: Some(1),
        };
        let mismatch_key = Bytes::from_static(b"mismatch");
        cache.set(
            mismatch_key.clone(),
            ValueRecord {
                value: Bytes::from_static(b"newer"),
                class: StorageClass::Hot,
                expires_at_ms: None,
            },
        );
        assert!(
            !use_case
                .expire_record_if_current_locked(&mismatch_key, &stale, 1)
                .await?
        );
        assert!(
            !use_case
                .expire_record_if_current_locked(
                    b"not-expired",
                    &ValueRecord {
                        expires_at_ms: None,
                        ..stale.clone()
                    },
                    1,
                )
                .await?
        );

        let expired_hot_key = Bytes::from_static(b"expired-hot");
        cache.set(expired_hot_key.clone(), stale.clone());
        assert_eq!(
            use_case.current_record_locked(&expired_hot_key, 1).await?,
            None
        );

        let published = ValueRecord {
            value: Bytes::from_static(b"published"),
            class: StorageClass::Warm,
            expires_at_ms: None,
        };
        let rollback_key = Bytes::from_static(b"rollback-newer");
        cache.set(
            rollback_key.clone(),
            ValueRecord {
                value: Bytes::from_static(b"newer"),
                ..published.clone()
            },
        );
        let subscriber = tracing_subscriber::fmt()
            .with_test_writer()
            .with_max_level(tracing::Level::TRACE)
            .finish();
        async {
            report_ttl_sweep_removal(1);
            use_case.rollback_cache_publication(
                &rollback_key,
                &published,
                None,
                Some(WarmWriteSequence::new(9).expect("rollback sequence")),
            );
        }
        .with_subscriber(subscriber)
        .await;
        let visible_tombstone = Bytes::from_static(b"visible-tombstone");
        cache.set(visible_tombstone.clone(), published.clone());
        use_case.logical_tombstones.0.insert(
            visible_tombstone,
            WarmWriteSequence::new(10).expect("tombstone sequence"),
        );
        let _stats = use_case.stats();
        use_case.rollback_warm_publication(
            b"rollback-without-version",
            &published,
            None,
            WarmWriteSequence::new(9)?,
            None,
        );
        let mismatch_sequence = WarmWriteSequence::new(10)?;
        let mismatch_rollback_key = Bytes::from_static(b"rollback-version-mismatch");
        use_case.warm_versions.0.insert(
            mismatch_rollback_key.clone(),
            WarmCacheVersion {
                persistence: WarmPersistence::Pending(mismatch_sequence),
                record: published.clone(),
            },
        );
        use_case.rollback_warm_publication(
            &mismatch_rollback_key,
            &published,
            None,
            WarmWriteSequence::new(9)?,
            None,
        );

        assert!(use_case.is_eviction_eligible(
            b"cold",
            &ValueRecord {
                value: Bytes::from_static(b"cold"),
                class: StorageClass::Cold,
                expires_at_ms: None,
            },
            1,
        ));

        let eviction_cache = Arc::new(DashMapCacheRepository::new());
        let eviction_cache_port: Arc<dyn crate::domain::ports::cache_repository::CacheRepository> =
            eviction_cache.clone();
        let eviction_use_case = KvUseCase::new(
            eviction_cache_port,
            Arc::new(ErrorDeleteDisk),
            Arc::new(DefaultStoragePolicy),
        )?;
        eviction_cache.set(Bytes::from_static(b"evict-expired"), stale);
        eviction_use_case.evict_one_eligible(1);
        assert!(eviction_cache.is_empty());
        assert_eq!(eviction_use_case.stats().ttl_sweep_removals, 1);

        let stale_candidate_key = Bytes::from_static(b"stale-eviction-candidate");
        let stale_candidate = ValueRecord {
            value: Bytes::from_static(b"stale"),
            class: StorageClass::Cold,
            expires_at_ms: None,
        };
        eviction_cache.set(
            stale_candidate_key.clone(),
            ValueRecord {
                value: Bytes::from_static(b"replacement"),
                ..stale_candidate.clone()
            },
        );
        eviction_use_case.finish_eviction_candidate(
            stale_candidate_key.clone(),
            stale_candidate,
            1,
            std::time::Instant::now(),
        );
        assert_eq!(
            eviction_cache
                .peek(&stale_candidate_key)
                .expect("replacement retained")
                .value,
            Bytes::from_static(b"replacement")
        );
        Ok(())
    }

    #[tokio::test]
    async fn disk_lookup_expiration_and_missing_pipeline_failures_are_propagated() -> KvResult<()> {
        let failing_get = KvUseCase::new(
            Arc::new(DashMapCacheRepository::new()),
            Arc::new(ScriptedDisk {
                record: None,
                fail_get: true,
                fail_delete: false,
            }),
            Arc::new(DefaultStoragePolicy),
        )?;
        assert!(failing_get.current_record_locked(b"get", 1).await.is_err());
        assert!(
            failing_get
                .set_policy(b"policy", StorageClass::Hot)
                .await
                .is_err()
        );
        assert!(failing_get.delete_locked(b"delete", 1).await.is_err());
        assert!(
            failing_get
                .expire_current_locked(b"expire", 1)
                .await
                .is_err()
        );
        assert!(
            failing_get
                .expire_record_if_current_locked(
                    b"expire-record",
                    &ValueRecord {
                        value: Bytes::from_static(b"value"),
                        class: StorageClass::Persistent,
                        expires_at_ms: Some(1),
                    },
                    1,
                )
                .await
                .is_err()
        );

        let expired = ValueRecord {
            value: Bytes::from_static(b"expired"),
            class: StorageClass::Persistent,
            expires_at_ms: Some(1),
        };
        let expired_disk = KvUseCase::new(
            Arc::new(DashMapCacheRepository::new()),
            Arc::new(ScriptedDisk {
                record: Some(expired.clone()),
                fail_get: false,
                fail_delete: true,
            }),
            Arc::new(DefaultStoragePolicy),
        )?;
        assert!(
            expired_disk
                .current_record_locked(b"expired-disk", 1)
                .await
                .is_err()
        );

        let cache = Arc::new(DashMapCacheRepository::new());
        cache.set(Bytes::from_static(b"expired-cache"), expired.clone());
        let expired_cache = KvUseCase::new(
            cache,
            Arc::new(ScriptedDisk {
                record: None,
                fail_get: false,
                fail_delete: true,
            }),
            Arc::new(DefaultStoragePolicy),
        )?;
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::WARN)
            .with_test_writer()
            .finish();
        assert!(
            expired_cache
                .current_record_locked(b"expired-cache", 1)
                .await
                .is_err()
        );
        expired_cache
            .expire_after_observation(b"expired-cache", &expired, 1)
            .with_subscriber(subscriber)
            .await;
        expired_cache
            .expire_after_observation(b"missing-cache-key", &expired, 1)
            .await;

        let missing_pipeline = KvUseCase::new(
            Arc::new(DashMapCacheRepository::new()),
            Arc::new(ScriptedDisk {
                record: None,
                fail_get: false,
                fail_delete: false,
            }),
            Arc::new(DefaultStoragePolicy),
        )?;
        let tombstone_key = Bytes::from_static(b"logical-tombstone");
        missing_pipeline
            .logical_tombstones
            .0
            .insert(tombstone_key.clone(), WarmWriteSequence::new(1)?);
        assert!(
            !missing_pipeline
                .expire_current_locked(&tombstone_key, 1)
                .await?
        );
        missing_pipeline.last_warm_sequences.0.insert(
            Bytes::from_static(b"orphan-sequence"),
            WarmWriteSequence::new(1)?,
        );
        assert!(matches!(
            missing_pipeline
                .await_prior_warm_locked(b"orphan-sequence")
                .await,
            Err(KvError::WarmPipelineRequired)
        ));

        let failing_shutdown = KvUseCase::new(
            Arc::new(DashMapCacheRepository::new()),
            Arc::new(ConfigurableSyncDisk {
                pending_sync: false,
                fail_sync: true,
            }),
            Arc::new(DefaultStoragePolicy),
        )?;
        assert!(
            failing_shutdown
                .shutdown_storage(Duration::from_secs(1))
                .await
                .is_err()
        );
        Ok(())
    }

    #[cfg(not(miri))]
    proptest! {
        #[test]
        fn key_validation_matches_configured_boundary(key in proptest::collection::vec(any::<u8>(), 0..=128)) {
            let limits = KvLimits {
                max_key_bytes: 64,
                max_value_bytes: 128,
                max_ttl_ms: 1_000,
            };
            prop_assert_eq!(
                limits.validate_key(&key).is_ok(),
                !key.is_empty() && key.len() <= 64
            );
        }

        #[test]
        fn value_validation_matches_configured_boundary(value in proptest::collection::vec(any::<u8>(), 0..=256)) {
            let limits = KvLimits {
                max_key_bytes: 64,
                max_value_bytes: 128,
                max_ttl_ms: 1_000,
            };
            prop_assert_eq!(limits.validate_value(&value).is_ok(), value.len() <= 128);
        }

        #[test]
        fn ttl_validation_matches_configured_boundary(ttl_ms in 0u64..=2_000) {
            let limits = KvLimits {
                max_key_bytes: 64,
                max_value_bytes: 128,
                max_ttl_ms: 1_000,
            };
            prop_assert_eq!(limits.validate_ttl(Some(ttl_ms)).is_ok(), ttl_ms <= 1_000);
            prop_assert!(limits.validate_ttl(None).is_ok());
        }
    }
}
