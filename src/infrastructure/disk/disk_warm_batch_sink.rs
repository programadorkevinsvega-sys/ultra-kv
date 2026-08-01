use std::sync::Arc;

use async_trait::async_trait;

use crate::domain::entities::warm_write::WarmWriteCommand;
use crate::domain::ports::disk_repository::{DiskRepository, WriteDurability};
use crate::domain::ports::warm_batch_sink::{WarmBatchSink, WarmSinkMetricsSnapshot};
use crate::shared::error::KvResult;

pub struct DiskWarmBatchSink {
    disk: Arc<dyn DiskRepository>,
    durability: WriteDurability,
}

impl DiskWarmBatchSink {
    pub fn new(disk: Arc<dyn DiskRepository>) -> Self {
        Self::with_durability(disk, WriteDurability::Eventual)
    }

    pub fn with_durability(disk: Arc<dyn DiskRepository>, durability: WriteDurability) -> Self {
        Self { disk, durability }
    }
}

#[async_trait]
impl WarmBatchSink for DiskWarmBatchSink {
    #[tracing::instrument(
        name = "warm.disk.persist_batch",
        skip_all,
        fields(partition, batch_ops = commands.len(), backend = self.backend_name())
    )]
    async fn persist_batch(&self, partition: usize, commands: &[WarmWriteCommand]) -> KvResult<()> {
        self.disk
            .persist_batch_with_durability(partition, commands, self.durability)
            .await
    }

    async fn sync(&self) -> KvResult<()> {
        self.disk.sync().await
    }

    fn backend_name(&self) -> &'static str {
        self.disk.backend_name()
    }

    fn metrics(&self) -> WarmSinkMetricsSnapshot {
        let telemetry = self.disk.telemetry();
        WarmSinkMetricsSnapshot {
            submissions: telemetry.direct_io_submissions,
            completions: telemetry.direct_io_completions,
            submitted_bytes: telemetry.direct_io_submitted_bytes,
            logical_bytes: telemetry.direct_io_logical_bytes,
            short_writes: telemetry.direct_io_short_writes,
            eagain_retries: telemetry.direct_io_eagain_retries,
            queue_full: telemetry.direct_io_queue_full,
            cqe_errors: telemetry.direct_io_cqe_errors,
            cancellations: telemetry.direct_io_cancellations,
            syncs: telemetry.direct_io_syncs,
            buffers_total: telemetry.direct_io_buffers_total,
            buffers_free: telemetry.direct_io_buffers_free,
            buffers_in_use_max: telemetry.direct_io_buffers_in_use_max,
            in_flight: telemetry.direct_io_in_flight,
            in_flight_max: telemetry.direct_io_in_flight_max,
            submit_latency_ns: telemetry.direct_io_submit_latency_ns,
            completion_latency_ns: telemetry.direct_io_completion_latency_ns,
            fallback_activations: telemetry.direct_io_fallback_activations,
        }
    }
}
