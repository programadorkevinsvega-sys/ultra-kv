use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use tracing::{Instrument, info_span};

use crate::application::engine::{EngineValue, KvEngine};
use crate::application::use_cases::EngineStats;
use crate::application::warm_pipeline::{WarmPipeline, WarmWriteSequencer};
use crate::domain::entities::record::ValueRecord;
use crate::domain::entities::storage::StorageClass;
use crate::domain::entities::warm_write::{WarmWriteCommand, WarmWriteOperation};
use crate::domain::ports::disk_repository::{DiskRepository, WriteDurability};
use crate::shared::atomic::AlignedAtomicU64;
use crate::shared::error::{KvError, KvResult};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BitcaskEngineDurability {
    Eventual,
    Durable,
}

impl BitcaskEngineDurability {
    pub fn parse(value: &str) -> KvResult<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "eventual" => Ok(Self::Eventual),
            "durable" => Ok(Self::Durable),
            _ => Err(KvError::InvalidConfig(
                "ULTRA_KV_BITCASK_ENGINE_DURABILITY must be eventual or durable",
            )),
        }
    }

    pub fn storage_class(self) -> StorageClass {
        match self {
            Self::Eventual => StorageClass::Cold,
            Self::Durable => StorageClass::Persistent,
        }
    }

    pub const fn write_durability(self) -> WriteDurability {
        match self {
            Self::Eventual => WriteDurability::Eventual,
            Self::Durable => WriteDurability::Durable,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BitcaskEngineConfig {
    pub durability: BitcaskEngineDurability,
    pub max_key_bytes: usize,
    pub max_value_bytes: usize,
    pub max_ttl_ms: u64,
    pub metrics_enabled: bool,
}

impl BitcaskEngineConfig {
    pub fn validate(self) -> KvResult<Self> {
        if self.max_key_bytes == 0 || self.max_value_bytes == 0 || self.max_ttl_ms == 0 {
            return Err(KvError::InvalidConfig(
                "BitcaskEngine key, value and TTL limits must be greater than zero",
            ));
        }
        Ok(self)
    }
}

#[repr(align(64))]
struct BitcaskEngineMetrics {
    hits: AlignedAtomicU64,
    misses: AlignedAtomicU64,
    disk_reads: AlignedAtomicU64,
    disk_writes: AlignedAtomicU64,
    ttl_sweep_removals: AlignedAtomicU64,
}

impl BitcaskEngineMetrics {
    fn new() -> Self {
        Self {
            hits: AlignedAtomicU64::new(0),
            misses: AlignedAtomicU64::new(0),
            disk_reads: AlignedAtomicU64::new(0),
            disk_writes: AlignedAtomicU64::new(0),
            ttl_sweep_removals: AlignedAtomicU64::new(0),
        }
    }
}

#[derive(Clone)]
pub struct BitcaskEngine {
    disk: Arc<dyn DiskRepository>,
    config: BitcaskEngineConfig,
    metrics: Option<Arc<BitcaskEngineMetrics>>,
    write_pipeline: Option<Arc<WarmPipeline>>,
    sequencer: Arc<WarmWriteSequencer>,
}

impl BitcaskEngine {
    pub fn new(disk: Arc<dyn DiskRepository>, config: BitcaskEngineConfig) -> KvResult<Self> {
        let config = config.validate()?;
        Ok(Self {
            disk,
            config,
            metrics: config
                .metrics_enabled
                .then(|| Arc::new(BitcaskEngineMetrics::new())),
            write_pipeline: None,
            sequencer: Arc::new(WarmWriteSequencer::new()),
        })
    }

    pub fn new_with_pipeline(
        disk: Arc<dyn DiskRepository>,
        config: BitcaskEngineConfig,
        write_pipeline: Arc<WarmPipeline>,
    ) -> KvResult<Self> {
        let mut engine = Self::new(disk, config)?;
        engine.write_pipeline = Some(write_pipeline);
        Ok(engine)
    }

    pub fn durability(&self) -> BitcaskEngineDurability {
        self.config.durability
    }

    pub fn storage_class(&self) -> StorageClass {
        self.config.durability.storage_class()
    }

    pub fn sweep_expired_once(&self, now_ms: u64, limit: usize) -> usize {
        let removed = self.disk.sweep_expired(now_ms, limit);
        if let Some(metrics) = &self.metrics {
            metrics.ttl_sweep_removals.inc_by(removed as u64);
        }
        removed
    }

    pub async fn sync(&self) -> KvResult<()> {
        self.disk.sync().await
    }

    pub async fn shutdown(&self, timeout: Duration) -> KvResult<()> {
        if let Some(pipeline) = &self.write_pipeline {
            pipeline.close_admission();
            pipeline.wait_until_idle(timeout).await?;
            pipeline.sync_backend().await?;
            pipeline.stop_workers(timeout).await?;
        }
        tokio::time::timeout(timeout, self.disk.sync())
            .await
            .map_err(|_| KvError::StorageShutdownTimeout {
                stage: "bitcask-engine-sync",
                timeout_ms: timeout.as_millis().min(u128::from(u64::MAX)) as u64,
            })?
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

    fn require_class(&self, class: StorageClass) -> KvResult<()> {
        if class == self.storage_class() {
            return Ok(());
        }
        Err(KvError::InvalidRequest(
            "storage class is incompatible with BitcaskEngine durability",
        ))
    }

    fn record_read(&self, hit: bool) {
        if let Some(metrics) = &self.metrics {
            metrics.disk_reads.inc();
            if hit {
                metrics.hits.inc();
            } else {
                metrics.misses.inc();
            }
        }
    }

    fn record_write(&self) {
        if let Some(metrics) = &self.metrics {
            metrics.disk_writes.inc();
        }
    }

    fn stats_snapshot(&self) -> EngineStats {
        let now = now_ms();
        let telemetry = self
            .metrics
            .as_ref()
            .map_or_else(Default::default, |_| self.disk.telemetry());
        let disk_items = self.disk.live_len(now);
        let metrics = self.metrics.as_deref();
        EngineStats {
            hits: metrics.map_or(0, |value| value.hits.get()),
            misses: metrics.map_or(0, |value| value.misses.get()),
            ttl_sweep_removals: metrics.map_or(0, |value| value.ttl_sweep_removals.get()),
            disk_reads: metrics.map_or(0, |value| value.disk_reads.get()),
            disk_writes: metrics.map_or(0, |value| value.disk_writes.get()),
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
}

// The trait requires an explicit `Send` future; native async trait methods
// cannot express that bound without weakening multithreaded server spawning.
#[allow(clippy::manual_async_fn)]
impl KvEngine for BitcaskEngine {
    fn get<'operation>(
        &'operation mut self,
        key: &'operation [u8],
    ) -> impl Future<Output = KvResult<Option<EngineValue>>> + Send + 'operation {
        let span = info_span!("bitcask_engine.get", key_len = key.len());
        async move {
            self.validate_key(key)?;
            let record = self.disk.get(key, now_ms()).await?;
            self.record_read(record.is_some());
            Ok(record.map(|value| value.value.into()))
        }
        .instrument(span)
    }

    fn set<'operation>(
        &'operation mut self,
        key: &'operation [u8],
        value: &'operation [u8],
        ttl_ms: Option<u64>,
        class: StorageClass,
    ) -> impl Future<Output = KvResult<()>> + Send + 'operation {
        let span = info_span!(
            "bitcask_engine.set",
            key_len = key.len(),
            value_len = value.len(),
            ?class
        );
        async move {
            self.require_class(class)?;
            self.validate_key(key)?;
            self.validate_value(value)?;
            self.validate_ttl(ttl_ms)?;
            let record = ValueRecord {
                value: Bytes::copy_from_slice(value),
                class,
                expires_at_ms: ttl_ms.map(|ttl| now_ms().saturating_add(ttl)),
            };
            let owned_key = Bytes::copy_from_slice(key);
            if let Some(pipeline) = &self.write_pipeline {
                let sequence = self.sequencer.next_sequence()?;
                let command = WarmWriteCommand::new(
                    sequence,
                    owned_key.clone(),
                    WarmWriteOperation::Upsert(record),
                )?;
                pipeline.enqueue(command).await?;
                pipeline.wait_for_sequence(&owned_key, sequence).await?;
            } else {
                self.disk
                    .set_with_durability(
                        owned_key,
                        record,
                        self.config.durability.write_durability(),
                    )
                    .await?;
            }
            self.record_write();
            Ok(())
        }
        .instrument(span)
    }

    fn delete<'operation>(
        &'operation mut self,
        key: &'operation [u8],
    ) -> impl Future<Output = KvResult<bool>> + Send + 'operation {
        let span = info_span!("bitcask_engine.delete", key_len = key.len());
        async move {
            self.validate_key(key)?;
            let now = now_ms();
            let existed = self.disk.contains_key_at(key, now);
            if self.disk.contains_key(key) {
                self.disk
                    .delete_with_durability(key, WriteDurability::Durable)
                    .await?;
                self.record_write();
            }
            Ok(existed)
        }
        .instrument(span)
    }

    fn exists<'operation>(
        &'operation mut self,
        key: &'operation [u8],
    ) -> impl Future<Output = KvResult<bool>> + Send + 'operation {
        async move {
            self.validate_key(key)?;
            Ok(self.disk.contains_key_at(key, now_ms()))
        }
    }

    fn set_policy<'operation>(
        &'operation mut self,
        key: &'operation [u8],
        class: StorageClass,
    ) -> impl Future<Output = KvResult<bool>> + Send + 'operation {
        async move {
            self.require_class(class)?;
            self.validate_key(key)?;
            Ok(self.disk.contains_key_at(key, now_ms()))
        }
    }

    fn stats(&mut self) -> EngineStats {
        self.stats_snapshot()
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

    use std::sync::Arc;
    use std::time::Duration;

    use async_trait::async_trait;
    use bytes::Bytes;

    use super::{BitcaskEngine, BitcaskEngineConfig, BitcaskEngineDurability};
    use crate::application::engine::KvEngine;
    use crate::domain::entities::record::ValueRecord;
    use crate::domain::entities::storage::StorageClass;
    use crate::domain::ports::disk_repository::{DiskRepository, DiskTelemetry, WriteDurability};
    use crate::shared::error::{KvError, KvResult};

    struct FailingDisk {
        pending_sync: bool,
    }

    #[async_trait]
    impl DiskRepository for FailingDisk {
        async fn get(&self, _key: &[u8], _now_ms: u64) -> KvResult<Option<ValueRecord>> {
            Err(KvError::Io(std::io::Error::other("injected read failure")))
        }

        async fn set_with_durability(
            &self,
            _key: Bytes,
            _record: ValueRecord,
            _durability: WriteDurability,
        ) -> KvResult<()> {
            Err(KvError::Io(std::io::Error::other("injected write failure")))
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
            if self.pending_sync {
                std::future::pending().await
            } else {
                Err(KvError::Io(std::io::Error::other("injected sync failure")))
            }
        }

        fn contains_key(&self, _key: &[u8]) -> bool {
            true
        }

        fn contains_key_at(&self, _key: &[u8], _now_ms: u64) -> bool {
            true
        }

        fn len(&self) -> usize {
            1
        }

        fn live_len(&self, _now_ms: u64) -> usize {
            1
        }

        fn is_empty(&self) -> bool {
            false
        }

        fn sweep_expired(&self, _now_ms: u64, limit: usize) -> usize {
            limit.min(2)
        }

        fn telemetry(&self) -> DiskTelemetry {
            DiskTelemetry {
                bytes_read: 11,
                bytes_written: 13,
                ..DiskTelemetry::default()
            }
        }
    }

    fn config(metrics_enabled: bool) -> BitcaskEngineConfig {
        BitcaskEngineConfig {
            durability: BitcaskEngineDurability::Eventual,
            max_key_bytes: 8,
            max_value_bytes: 16,
            max_ttl_ms: 1_000,
            metrics_enabled,
        }
    }

    #[tokio::test]
    async fn disk_failures_and_disabled_metrics_are_propagated_without_false_success() {
        let disk: Arc<dyn DiskRepository> = Arc::new(FailingDisk {
            pending_sync: false,
        });
        let mut engine = BitcaskEngine::new(disk, config(false)).expect("valid engine");

        assert!(engine.get(b"key").await.is_err());
        assert!(
            engine
                .set(b"key", b"value", None, StorageClass::Cold)
                .await
                .is_err()
        );
        assert!(engine.delete(b"key").await.is_err());
        assert!(engine.sync().await.is_err());
        assert!(engine.shutdown(Duration::from_secs(1)).await.is_err());
        assert!(engine.get(b"").await.is_err());
        assert!(engine.exists(b"").await.is_err());
        assert!(engine.delete(b"").await.is_err());

        let stats = engine.stats();
        assert_eq!(stats.items, 1);
        assert_eq!(stats.hits, 0);
        assert_eq!(stats.bytes_read, 0);
        assert_eq!(engine.sweep_expired_once(u64::MAX, 2), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_timeout_is_typed_and_identifies_the_bitcask_stage() {
        let disk: Arc<dyn DiskRepository> = Arc::new(FailingDisk { pending_sync: true });
        let engine = BitcaskEngine::new(disk, config(true)).expect("valid engine");
        let error = engine
            .shutdown(Duration::from_millis(1))
            .await
            .expect_err("pending sync must time out");
        assert!(matches!(
            error,
            KvError::StorageShutdownTimeout {
                stage: "bitcask-engine-sync",
                timeout_ms: 1
            }
        ));
    }
}
