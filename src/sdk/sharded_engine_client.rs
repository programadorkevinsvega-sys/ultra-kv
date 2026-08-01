use std::collections::HashSet;

use bytes::Bytes;

use crate::interfaces::dto::messages::DetailedEngineStats;
use crate::sdk::client::EngineStatsResponse;
use crate::sdk::engine_client::EngineKvClient;
use crate::sdk::sharded_client::accumulate_detailed_stats;
use crate::shared::engine_target::EngineTarget;
use crate::shared::error::{KvError, KvResult};
use crate::shared::sharding::stable_shard_index;

/// Protocol-v2 client for an owner-thread engine exposed through one endpoint
/// per shard.
pub struct ShardedEngineKvClient {
    clients: Vec<EngineKvClient>,
    target: EngineTarget,
}

impl ShardedEngineKvClient {
    pub async fn connect<I, S>(endpoints: I, target: EngineTarget) -> KvResult<Self>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let endpoints = validate_endpoints(endpoints)?;
        let mut clients = Vec::with_capacity(endpoints.len());
        for endpoint in endpoints {
            clients.push(EngineKvClient::connect(&endpoint, target).await?);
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

    pub async fn get(&mut self, key: Bytes) -> KvResult<Option<Bytes>> {
        self.client_for_key(&key)?.get(key).await
    }

    pub async fn del(&mut self, key: Bytes) -> KvResult<bool> {
        self.client_for_key(&key)?.del(key).await
    }

    pub async fn exists(&mut self, key: Bytes) -> KvResult<bool> {
        self.client_for_key(&key)?.exists(key).await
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

    fn client_for_key(&mut self, key: &[u8]) -> KvResult<&mut EngineKvClient> {
        let index = stable_shard_index(key, self.clients.len()).ok_or(KvError::InvalidConfig(
            "targeted sharded client has no endpoints",
        ))?;
        Ok(&mut self.clients[index])
    }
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

    use super::validate_endpoints;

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
}
