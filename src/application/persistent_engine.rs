use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use tokio::sync::Mutex;

use crate::application::engine::{EngineValue, KvEngine};
use crate::application::use_cases::EngineStats;
use crate::application::warm_pipeline::{WarmPipeline, WarmWriteSequencer, stable_warm_partition};
use crate::domain::entities::record::ValueRecord;
use crate::domain::entities::storage::StorageClass;
use crate::domain::entities::warm_write::{WarmWriteCommand, WarmWriteOperation};
use crate::domain::ports::disk_repository::DiskRepository;
use crate::shared::atomic::AlignedAtomicU64;
use crate::shared::error::{KvError, KvResult};

const PERSISTENT_KEY_LOCK_PARTITIONS: usize = 256;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PersistentEngineConfig {
    pub max_key_bytes: usize,
    pub max_value_bytes: usize,
    pub max_ttl_ms: u64,
    pub metrics_enabled: bool,
}

impl PersistentEngineConfig {
    pub fn validate(self) -> KvResult<Self> {
        if self.max_key_bytes == 0 || self.max_value_bytes == 0 || self.max_ttl_ms == 0 {
            return Err(KvError::InvalidConfig(
                "PERSISTENT engine limits must all be greater than zero",
            ));
        }
        Ok(self)
    }
}

#[repr(align(64))]
struct PersistentMetrics {
    hits: AlignedAtomicU64,
    misses: AlignedAtomicU64,
    disk_reads: AlignedAtomicU64,
    durable_writes: AlignedAtomicU64,
    ttl_sweep_removals: AlignedAtomicU64,
}

impl PersistentMetrics {
    fn new() -> Self {
        Self {
            hits: AlignedAtomicU64::new(0),
            misses: AlignedAtomicU64::new(0),
            disk_reads: AlignedAtomicU64::new(0),
            durable_writes: AlignedAtomicU64::new(0),
            ttl_sweep_removals: AlignedAtomicU64::new(0),
        }
    }
}

struct PersistentEngineState {
    disk: Arc<dyn DiskRepository>,
    write_pipeline: Arc<WarmPipeline>,
    sequencer: WarmWriteSequencer,
    key_locks: Vec<Mutex<()>>,
    config: PersistentEngineConfig,
    metrics: Option<PersistentMetrics>,
}

/// Autonomous disk-only engine with durable acknowledgements.
///
/// Every acknowledged mutation has crossed the durable batch sync boundary.
/// It owns no RAM value cache and cannot execute an eventual write.
#[derive(Clone)]
pub struct PersistentEngine {
    state: Arc<PersistentEngineState>,
}

impl PersistentEngine {
    pub fn new(
        disk: Arc<dyn DiskRepository>,
        write_pipeline: Arc<WarmPipeline>,
        config: PersistentEngineConfig,
    ) -> KvResult<Self> {
        let config = config.validate()?;
        let key_locks = (0..PERSISTENT_KEY_LOCK_PARTITIONS)
            .map(|partition| {
                debug_assert!(partition < PERSISTENT_KEY_LOCK_PARTITIONS);
                Mutex::new(())
            })
            .collect();
        Ok(Self {
            state: Arc::new(PersistentEngineState {
                disk,
                write_pipeline,
                sequencer: WarmWriteSequencer::new(),
                key_locks,
                config,
                metrics: config.metrics_enabled.then(PersistentMetrics::new),
            }),
        })
    }

    pub async fn shutdown(&self, timeout: Duration) -> KvResult<()> {
        self.state.write_pipeline.close_admission();
        self.state.write_pipeline.wait_until_idle(timeout).await?;
        self.state.write_pipeline.sync_backend().await?;
        self.state.write_pipeline.stop_workers(timeout).await
    }

    pub async fn sync(&self) -> KvResult<()> {
        self.state.write_pipeline.sync_backend().await
    }

    pub fn sweep_expired_once(&self, limit: usize) -> usize {
        let removed = self.state.disk.sweep_expired(now_ms(), limit);
        self.record_metrics(|metrics| metrics.ttl_sweep_removals.inc_by(removed as u64));
        removed
    }

    async fn get_operation(&self, key: &[u8]) -> KvResult<Option<EngineValue>> {
        self.validate_key(key)?;
        let partition = self.key_partition(key)?;
        let key_guard = self.state.key_locks[partition].lock().await;
        let record = self.state.disk.get(key, now_ms()).await?;
        if let Some(record) = record.as_ref() {
            self.require_record_class(record)?;
            self.validate_value(&record.value)?;
        }
        self.record_metrics(|metrics| {
            metrics.disk_reads.inc();
            if record.is_some() {
                metrics.hits.inc();
            } else {
                metrics.misses.inc();
            }
        });
        drop(key_guard);
        Ok(record.map(|value| value.value.into()))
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
        let sequence = self.state.sequencer.next_sequence()?;
        let owned_key = Bytes::copy_from_slice(key);
        let record = ValueRecord {
            value: Bytes::copy_from_slice(value),
            class: StorageClass::Persistent,
            expires_at_ms: ttl_ms.map(|ttl| now_ms().saturating_add(ttl)),
        };
        let command = WarmWriteCommand::new(
            sequence,
            owned_key.clone(),
            WarmWriteOperation::Upsert(record),
        )?;
        self.state.write_pipeline.enqueue(command).await?;
        self.state
            .write_pipeline
            .wait_for_sequence(&owned_key, sequence)
            .await?;
        self.record_metrics(|metrics| metrics.durable_writes.inc());
        drop(key_guard);
        Ok(())
    }

    async fn delete_operation(&self, key: &[u8]) -> KvResult<bool> {
        self.validate_key(key)?;
        let partition = self.key_partition(key)?;
        let key_guard = self.state.key_locks[partition].lock().await;
        let now = now_ms();
        let existed = self.state.disk.contains_key_at(key, now);
        if self.state.disk.contains_key(key) {
            let sequence = self.state.sequencer.next_sequence()?;
            let owned_key = Bytes::copy_from_slice(key);
            let command =
                WarmWriteCommand::new(sequence, owned_key.clone(), WarmWriteOperation::Delete)?;
            self.state.write_pipeline.enqueue(command).await?;
            self.state
                .write_pipeline
                .wait_for_sequence(&owned_key, sequence)
                .await?;
            self.record_metrics(|metrics| metrics.durable_writes.inc());
        }
        drop(key_guard);
        Ok(existed)
    }

    async fn exists_operation(&self, key: &[u8]) -> KvResult<bool> {
        self.validate_key(key)?;
        let partition = self.key_partition(key)?;
        let key_guard = self.state.key_locks[partition].lock().await;
        let exists = self.state.disk.contains_key_at(key, now_ms());
        drop(key_guard);
        Ok(exists)
    }

    async fn set_policy_operation(&self, key: &[u8], class: StorageClass) -> KvResult<bool> {
        self.require_class(class)?;
        self.exists_operation(key).await
    }

    fn stats_snapshot(&self) -> EngineStats {
        let telemetry = self.state.disk.telemetry();
        let disk_items = self.state.disk.live_len(now_ms());
        let metrics = self.state.metrics.as_ref();
        EngineStats {
            hits: metrics.map_or(0, |value| value.hits.get()),
            misses: metrics.map_or(0, |value| value.misses.get()),
            ttl_sweep_removals: metrics.map_or(0, |value| value.ttl_sweep_removals.get()),
            disk_reads: metrics.map_or(0, |value| value.disk_reads.get()),
            disk_writes: metrics.map_or(0, |value| value.durable_writes.get()),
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
            disk_items,
            items: disk_items,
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
        if class == StorageClass::Persistent {
            Ok(())
        } else {
            Err(KvError::InvalidRequest(
                "PERSISTENT engine accepts only PERSISTENT requests",
            ))
        }
    }

    fn require_record_class(&self, record: &ValueRecord) -> KvResult<()> {
        if record.class == StorageClass::Persistent {
            Ok(())
        } else {
            Err(KvError::InvalidData(
                "PERSISTENT data directory contains a record from another engine",
            ))
        }
    }

    fn key_partition(&self, key: &[u8]) -> KvResult<usize> {
        stable_warm_partition(key, self.state.key_locks.len())
    }

    fn record_metrics(&self, operation: impl FnOnce(&PersistentMetrics)) {
        if let Some(metrics) = self.state.metrics.as_ref() {
            operation(metrics);
        }
    }
}

impl KvEngine for PersistentEngine {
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

fn now_ms() -> u64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(duration) => duration.as_millis().min(u128::from(u64::MAX)) as u64,
        Err(error) => {
            tracing::warn!(error = %error, "system clock is before UNIX epoch");
            0
        }
    }
}
