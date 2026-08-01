use std::collections::HashSet;

use bytes::Bytes;

use crate::domain::entities::storage::StorageClass;
use crate::interfaces::dto::messages::DetailedEngineStats;
use crate::sdk::client::{EngineStatsResponse, KvClient};
use crate::shared::error::{KvError, KvResult};
use crate::shared::sharding::stable_shard_index;

pub struct ShardedKvClient {
    clients: Vec<KvClient>,
}

impl ShardedKvClient {
    pub async fn connect<I, S>(endpoints: I) -> KvResult<Self>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let endpoints = endpoints
            .into_iter()
            .map(|endpoint| endpoint.as_ref().to_string())
            .collect::<Vec<_>>();
        if endpoints.is_empty() {
            return Err(KvError::InvalidConfig(
                "shared-nothing client requires at least one endpoint",
            ));
        }
        if endpoints.iter().any(|endpoint| endpoint.trim().is_empty()) {
            return Err(KvError::InvalidConfig(
                "shared-nothing client endpoints must not be empty",
            ));
        }
        let unique = endpoints.iter().collect::<HashSet<_>>();
        if unique.len() != endpoints.len() {
            return Err(KvError::InvalidConfig(
                "shared-nothing client endpoints must be unique",
            ));
        }

        let mut clients = Vec::with_capacity(endpoints.len());
        for endpoint in endpoints {
            clients.push(KvClient::connect(&endpoint).await?);
        }
        Ok(Self { clients })
    }

    pub fn shard_count(&self) -> usize {
        self.clients.len()
    }

    pub fn shard_for_key(&self, key: &[u8]) -> usize {
        stable_shard_index(key, self.clients.len()).unwrap_or_default()
    }

    pub async fn ping(&mut self) -> KvResult<()> {
        for client in &mut self.clients {
            client.ping().await?;
        }
        Ok(())
    }

    pub async fn set(
        &mut self,
        key: Bytes,
        value: Bytes,
        ttl_ms: Option<u64>,
        class: StorageClass,
    ) -> KvResult<()> {
        require_hot(class)?;
        self.client_for_key(&key)?
            .set(key, value, ttl_ms, class)
            .await
    }

    pub async fn get(&mut self, key: Bytes) -> KvResult<Option<Bytes>> {
        self.client_for_key(&key)?.get(key).await
    }

    pub async fn del(&mut self, key: Bytes) -> KvResult<bool> {
        self.client_for_key(&key)?.del(key).await
    }

    pub async fn set_policy(&mut self, key: Bytes, class: StorageClass) -> KvResult<()> {
        require_hot(class)?;
        self.client_for_key(&key)?.set_policy(key, class).await
    }

    pub async fn stats(&mut self) -> KvResult<EngineStatsResponse> {
        let mut aggregate = EngineStatsResponse::default();
        for client in &mut self.clients {
            let stats = client.stats().await?;
            aggregate.hits = aggregate.hits.saturating_add(stats.hits);
            aggregate.misses = aggregate.misses.saturating_add(stats.misses);
            aggregate.evictions = aggregate.evictions.saturating_add(stats.evictions);
            aggregate.promotions = aggregate.promotions.saturating_add(stats.promotions);
            aggregate.disk_reads = aggregate.disk_reads.saturating_add(stats.disk_reads);
            aggregate.disk_writes = aggregate.disk_writes.saturating_add(stats.disk_writes);
            aggregate.items = aggregate.items.saturating_add(stats.items);
        }
        Ok(aggregate)
    }

    pub async fn detailed_stats(&mut self) -> KvResult<DetailedEngineStats> {
        let mut aggregate = DetailedEngineStats::default();
        for client in &mut self.clients {
            accumulate_detailed_stats(&mut aggregate, client.detailed_stats().await?);
        }
        Ok(aggregate)
    }

    fn client_for_key(&mut self, key: &[u8]) -> KvResult<&mut KvClient> {
        let index = stable_shard_index(key, self.clients.len()).ok_or(KvError::InvalidConfig(
            "shared-nothing client has no shard endpoints",
        ))?;
        Ok(&mut self.clients[index])
    }
}

fn require_hot(class: StorageClass) -> KvResult<()> {
    if class == StorageClass::Hot {
        return Ok(());
    }
    Err(KvError::InvalidRequest(
        "shared-nothing RAM engine supports only HOT records",
    ))
}

pub(crate) fn accumulate_detailed_stats(
    aggregate: &mut DetailedEngineStats,
    value: DetailedEngineStats,
) {
    aggregate.hits = aggregate.hits.saturating_add(value.hits);
    aggregate.misses = aggregate.misses.saturating_add(value.misses);
    aggregate.evictions = aggregate.evictions.saturating_add(value.evictions);
    aggregate.promotions = aggregate.promotions.saturating_add(value.promotions);
    aggregate.eviction_failures = aggregate
        .eviction_failures
        .saturating_add(value.eviction_failures);
    aggregate.promotion_failures = aggregate
        .promotion_failures
        .saturating_add(value.promotion_failures);
    aggregate.ttl_sweep_removals = aggregate
        .ttl_sweep_removals
        .saturating_add(value.ttl_sweep_removals);
    aggregate.disk_reads = aggregate.disk_reads.saturating_add(value.disk_reads);
    aggregate.disk_writes = aggregate.disk_writes.saturating_add(value.disk_writes);
    aggregate.bytes_read = aggregate.bytes_read.saturating_add(value.bytes_read);
    aggregate.bytes_written = aggregate.bytes_written.saturating_add(value.bytes_written);
    aggregate.disk_queue_depth_max = aggregate
        .disk_queue_depth_max
        .max(value.disk_queue_depth_max);
    aggregate.wal_flush_count = aggregate
        .wal_flush_count
        .saturating_add(value.wal_flush_count);
    aggregate.wal_flush_time_total_us = aggregate
        .wal_flush_time_total_us
        .saturating_add(value.wal_flush_time_total_us);
    aggregate.wal_flush_time_max_us = aggregate
        .wal_flush_time_max_us
        .max(value.wal_flush_time_max_us);
    aggregate.wal_pending_writes = aggregate
        .wal_pending_writes
        .saturating_add(value.wal_pending_writes);
    aggregate.durable_write_count = aggregate
        .durable_write_count
        .saturating_add(value.durable_write_count);
    aggregate.wal_sync_failure_count = aggregate
        .wal_sync_failure_count
        .saturating_add(value.wal_sync_failure_count);
    aggregate.recovery_truncation_count = aggregate
        .recovery_truncation_count
        .saturating_add(value.recovery_truncation_count);
    aggregate.compaction_count = aggregate
        .compaction_count
        .saturating_add(value.compaction_count);
    aggregate.compaction_failure_count = aggregate
        .compaction_failure_count
        .saturating_add(value.compaction_failure_count);
    aggregate.segment_count = aggregate.segment_count.saturating_add(value.segment_count);
    aggregate.segment_total_bytes = aggregate
        .segment_total_bytes
        .saturating_add(value.segment_total_bytes);
    aggregate.promotion_latency_count = aggregate
        .promotion_latency_count
        .saturating_add(value.promotion_latency_count);
    aggregate.promotion_latency_total_us = aggregate
        .promotion_latency_total_us
        .saturating_add(value.promotion_latency_total_us);
    aggregate.promotion_latency_max_us = aggregate
        .promotion_latency_max_us
        .max(value.promotion_latency_max_us);
    aggregate.eviction_latency_count = aggregate
        .eviction_latency_count
        .saturating_add(value.eviction_latency_count);
    aggregate.eviction_latency_total_us = aggregate
        .eviction_latency_total_us
        .saturating_add(value.eviction_latency_total_us);
    aggregate.eviction_latency_max_us = aggregate
        .eviction_latency_max_us
        .max(value.eviction_latency_max_us);
    aggregate.cache_items = aggregate.cache_items.saturating_add(value.cache_items);
    aggregate.disk_items = aggregate.disk_items.saturating_add(value.disk_items);
    aggregate.items = aggregate.items.saturating_add(value.items);
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]

    use super::{accumulate_detailed_stats, require_hot};
    use crate::domain::entities::storage::StorageClass;
    use crate::interfaces::dto::messages::DetailedEngineStats;

    #[test]
    fn capabilities_reject_every_non_hot_storage_class() {
        assert!(require_hot(StorageClass::Hot).is_ok());
        for class in [
            StorageClass::Warm,
            StorageClass::Cold,
            StorageClass::Persistent,
        ] {
            assert!(require_hot(class).is_err());
        }
    }

    #[test]
    fn detailed_stats_sum_counters_and_keep_global_maxima() {
        let mut aggregate = DetailedEngineStats {
            hits: u64::MAX,
            disk_queue_depth_max: 7,
            wal_flush_time_max_us: 11,
            promotion_latency_max_us: 13,
            eviction_latency_max_us: 17,
            cache_items: usize::MAX,
            ..DetailedEngineStats::default()
        };
        accumulate_detailed_stats(
            &mut aggregate,
            DetailedEngineStats {
                hits: 1,
                misses: 2,
                disk_queue_depth_max: 5,
                wal_flush_time_max_us: 19,
                promotion_latency_max_us: 3,
                eviction_latency_max_us: 23,
                cache_items: 1,
                items: 4,
                ..DetailedEngineStats::default()
            },
        );
        assert_eq!(aggregate.hits, u64::MAX);
        assert_eq!(aggregate.misses, 2);
        assert_eq!(aggregate.disk_queue_depth_max, 7);
        assert_eq!(aggregate.wal_flush_time_max_us, 19);
        assert_eq!(aggregate.promotion_latency_max_us, 13);
        assert_eq!(aggregate.eviction_latency_max_us, 23);
        assert_eq!(aggregate.cache_items, usize::MAX);
        assert_eq!(aggregate.items, 4);
    }
}
