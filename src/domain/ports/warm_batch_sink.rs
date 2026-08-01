use async_trait::async_trait;

use crate::domain::entities::warm_write::WarmWriteCommand;
use crate::shared::error::KvResult;
use crate::shared::metrics::PercentileSnapshot;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WarmSinkMetricsSnapshot {
    pub submissions: u64,
    pub completions: u64,
    pub submitted_bytes: u64,
    pub logical_bytes: u64,
    pub short_writes: u64,
    pub eagain_retries: u64,
    pub queue_full: u64,
    pub cqe_errors: u64,
    pub cancellations: u64,
    pub syncs: u64,
    pub buffers_total: u64,
    pub buffers_free: u64,
    pub buffers_in_use_max: u64,
    pub in_flight: u64,
    pub in_flight_max: u64,
    pub submit_latency_ns: PercentileSnapshot,
    pub completion_latency_ns: PercentileSnapshot,
    pub fallback_activations: u64,
}

#[async_trait]
pub trait WarmBatchSink: Send + Sync {
    async fn persist_batch(&self, partition: usize, commands: &[WarmWriteCommand]) -> KvResult<()>;

    async fn sync(&self) -> KvResult<()>;

    fn backend_name(&self) -> &'static str;

    fn metrics(&self) -> WarmSinkMetricsSnapshot {
        WarmSinkMetricsSnapshot::default()
    }
}
