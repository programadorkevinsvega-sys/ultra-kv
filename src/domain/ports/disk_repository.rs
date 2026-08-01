use async_trait::async_trait;
use bytes::Bytes;

use crate::domain::entities::record::ValueRecord;
use crate::domain::entities::warm_write::{WarmWriteCommand, WarmWriteOperation};
use crate::shared::error::KvResult;
use crate::shared::metrics::PercentileSnapshot;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteDurability {
    Eventual,
    Durable,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DiskTelemetry {
    pub bytes_read: u64,
    pub bytes_written: u64,
    pub disk_queue_depth_current: u64,
    pub disk_queue_depth_max: u64,
    pub wal_flush_count: u64,
    pub wal_flush_time_total_us: u64,
    pub wal_flush_time_max_us: u64,
    pub wal_flush_latency_ns: PercentileSnapshot,
    pub wal_pending_writes: u64,
    pub durable_write_count: u64,
    pub wal_sync_failure_count: u64,
    pub recovery_truncation_count: u64,
    pub compaction_count: u64,
    pub compaction_failure_count: u64,
    pub segment_count: u64,
    pub segment_total_bytes: u64,
    pub direct_io_submissions: u64,
    pub direct_io_completions: u64,
    pub direct_io_submitted_bytes: u64,
    pub direct_io_logical_bytes: u64,
    pub direct_io_short_writes: u64,
    pub direct_io_eagain_retries: u64,
    pub direct_io_queue_full: u64,
    pub direct_io_cqe_errors: u64,
    pub direct_io_cancellations: u64,
    pub direct_io_syncs: u64,
    pub direct_io_buffers_total: u64,
    pub direct_io_buffers_free: u64,
    pub direct_io_buffers_in_use_max: u64,
    pub direct_io_in_flight: u64,
    pub direct_io_in_flight_max: u64,
    pub direct_io_submit_latency_ns: PercentileSnapshot,
    pub direct_io_completion_latency_ns: PercentileSnapshot,
    pub direct_io_fallback_activations: u64,
}

#[async_trait]
pub trait DiskRepository: Send + Sync {
    async fn get(&self, key: &[u8], now_ms: u64) -> KvResult<Option<ValueRecord>>;
    async fn get_record(&self, key: &[u8]) -> KvResult<Option<ValueRecord>> {
        self.get(key, 0).await
    }
    async fn set_with_durability(
        &self,
        key: Bytes,
        record: ValueRecord,
        durability: WriteDurability,
    ) -> KvResult<()>;
    async fn delete_with_durability(&self, key: &[u8], durability: WriteDurability)
    -> KvResult<()>;
    async fn sync(&self) -> KvResult<()>;
    async fn compact_if_needed(&self) -> KvResult<bool> {
        Ok(false)
    }

    async fn persist_warm_batch(
        &self,
        partition: usize,
        commands: &[WarmWriteCommand],
    ) -> KvResult<()> {
        self.persist_batch_with_durability(partition, commands, WriteDurability::Eventual)
            .await
    }

    async fn persist_batch_with_durability(
        &self,
        _partition: usize,
        commands: &[WarmWriteCommand],
        durability: WriteDurability,
    ) -> KvResult<()> {
        for command in commands {
            match &command.operation {
                WarmWriteOperation::Upsert(record) => {
                    self.set_with_durability(command.key.clone(), record.clone(), durability)
                        .await?;
                }
                WarmWriteOperation::Delete => {
                    self.delete_with_durability(&command.key, durability)
                        .await?;
                }
            }
        }
        Ok(())
    }

    fn backend_name(&self) -> &'static str {
        "posix-bitcask"
    }

    async fn set(&self, key: Bytes, record: ValueRecord) -> KvResult<()> {
        self.set_with_durability(key, record, WriteDurability::Eventual)
            .await
    }

    async fn set_durable(&self, key: Bytes, record: ValueRecord) -> KvResult<()> {
        self.set_with_durability(key, record, WriteDurability::Durable)
            .await
    }

    async fn delete(&self, key: &[u8]) -> KvResult<()> {
        self.delete_with_durability(key, WriteDurability::Eventual)
            .await
    }

    async fn delete_durable(&self, key: &[u8]) -> KvResult<()> {
        self.delete_with_durability(key, WriteDurability::Durable)
            .await
    }

    fn contains_key(&self, _key: &[u8]) -> bool {
        false
    }
    fn contains_key_at(&self, key: &[u8], _now_ms: u64) -> bool {
        self.contains_key(key)
    }
    fn len(&self) -> usize;
    fn live_len(&self, _now_ms: u64) -> usize {
        self.len()
    }
    fn is_empty(&self) -> bool;
    fn expired_keys(&self, _now_ms: u64, _limit: usize) -> Vec<Bytes> {
        Vec::new()
    }
    fn sweep_expired(&self, _now_ms: u64, _limit: usize) -> usize {
        0
    }

    fn telemetry(&self) -> DiskTelemetry {
        DiskTelemetry::default()
    }
}
