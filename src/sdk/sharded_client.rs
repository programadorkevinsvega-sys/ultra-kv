use std::collections::HashSet;

use bytes::Bytes;

use crate::interfaces::dto::messages::DetailedEngineStats;
use crate::sdk::client::{EngineStatsResponse, KvClient};
use crate::shared::engine_target::EngineTarget;
use crate::shared::error::{KvError, KvResult};
use crate::shared::sharding::stable_shard_index;

/// Native-v2 client for an owner-thread engine exposed through one endpoint
/// per shard.
pub struct ShardedKvClient {
    clients: Vec<KvClient>,
    target: EngineTarget,
}

impl ShardedKvClient {
    pub async fn connect<I, S>(endpoints: I, target: EngineTarget) -> KvResult<Self>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let endpoints = validate_endpoints(endpoints)?;
        let mut clients = Vec::with_capacity(endpoints.len());
        for endpoint in endpoints {
            clients.push(KvClient::connect(&endpoint, target).await?);
        }
        Ok(Self { clients, target })
    }

    pub fn target(&self) -> EngineTarget {
        self.target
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

    pub async fn set(&mut self, key: Bytes, value: Bytes, ttl_ms: Option<u64>) -> KvResult<()> {
        self.client_for_key(&key)?.set(key, value, ttl_ms).await
    }

    pub(crate) async fn set_ref(
        &mut self,
        key: &[u8],
        value: &[u8],
        ttl_ms: Option<u64>,
    ) -> KvResult<()> {
        self.client_for_key(key)?.set_ref(key, value, ttl_ms).await
    }

    pub async fn get(&mut self, key: Bytes) -> KvResult<Option<Bytes>> {
        self.client_for_key(&key)?.get(key).await
    }

    pub(crate) async fn get_ref(&mut self, key: &[u8]) -> KvResult<Option<Bytes>> {
        self.client_for_key(key)?.get_ref(key).await
    }

    pub async fn del(&mut self, key: Bytes) -> KvResult<bool> {
        self.client_for_key(&key)?.del(key).await
    }

    pub(crate) async fn del_ref(&mut self, key: &[u8]) -> KvResult<bool> {
        self.client_for_key(key)?.del_ref(key).await
    }

    pub async fn exists(&mut self, key: Bytes) -> KvResult<bool> {
        self.client_for_key(&key)?.exists(key).await
    }

    pub(crate) async fn exists_ref(&mut self, key: &[u8]) -> KvResult<bool> {
        self.client_for_key(key)?.exists_ref(key).await
    }

    pub async fn stats(&mut self) -> KvResult<EngineStatsResponse> {
        let mut aggregate = EngineStatsResponse::default();
        for client in &mut self.clients {
            let stats = client.stats().await?;
            aggregate.hits = aggregate.hits.saturating_add(stats.hits);
            aggregate.misses = aggregate.misses.saturating_add(stats.misses);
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
            "targeted sharded client has no endpoints",
        ))?;
        Ok(&mut self.clients[index])
    }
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

fn validate_endpoints<I, S>(endpoints: I) -> KvResult<Vec<String>>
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
            "targeted sharded client requires at least one endpoint",
        ));
    }
    if endpoints.iter().any(|endpoint| endpoint.trim().is_empty()) {
        return Err(KvError::InvalidConfig(
            "targeted sharded client endpoints must not be empty",
        ));
    }
    let unique = endpoints.iter().collect::<HashSet<_>>();
    if unique.len() != endpoints.len() {
        return Err(KvError::InvalidConfig(
            "targeted sharded client endpoints must be unique",
        ));
    }
    Ok(endpoints)
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]

    use super::{accumulate_detailed_stats, validate_endpoints};
    use crate::interfaces::dto::messages::DetailedEngineStats;

    #[test]
    fn endpoint_validation_rejects_empty_blank_and_duplicate_sets() {
        assert!(validate_endpoints(Vec::<String>::new()).is_err());
        assert!(validate_endpoints([""]).is_err());
        assert!(validate_endpoints(["127.0.0.1:1", "127.0.0.1:1"]).is_err());
        assert_eq!(
            validate_endpoints(["127.0.0.1:1", "127.0.0.1:2"]).expect("valid endpoints"),
            ["127.0.0.1:1", "127.0.0.1:2"]
        );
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
