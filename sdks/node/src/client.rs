use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use napi::bindgen_prelude::Buffer;
use napi::{Error, Result, Status};
use napi_derive::napi;
use tokio::sync::Mutex as AsyncMutex;
use ultra_kv::{EngineClientPool, EngineTarget, KvError, SdkRoutingMode, UltraKvClientConfig};

use crate::error::into_napi_error;

/// Connection options for the Redis-compatible UltraKV client.
#[napi(object)]
pub struct ConnectionConfig {
    /// Host to connect to (default: "127.0.0.1").
    pub host: String,
    /// Port to connect to (default: 7777).
    pub port: u16,
    /// Routing mode: "direct" or "unified" (default: "direct").
    pub routing_mode: Option<String>,
    /// Connection pool size (default: 16).
    pub pool_size: Option<u32>,
    /// Connection acquire timeout in milliseconds (default: 5000).
    pub connect_timeout_ms: Option<u32>,
}

impl ConnectionConfig {
    fn into_rust(self) -> Result<UltraKvClientConfig> {
        let routing_mode =
            match self.routing_mode.as_deref().map(str::to_ascii_lowercase).as_deref() {
                Some("direct") | None => SdkRoutingMode::Direct,
                Some("unified") => SdkRoutingMode::Unified,
                Some(_) => {
                    return Err(into_napi_error(KvError::InvalidConfig(
                        "routing_mode must be 'direct' or 'unified'",
                    )));
                }
            };
        let endpoint = format!("{}:{}", self.host, self.port);
        let config = UltraKvClientConfig {
            routing_mode,
            hot_endpoint: endpoint.clone(),
            shared_nothing_endpoints: vec![endpoint.clone()],
            warm_endpoint: endpoint.clone(),
            cold_endpoint: endpoint.clone(),
            persistent_endpoint: endpoint.clone(),
            unified_endpoint: endpoint,
            pool_size_per_target: self.pool_size.unwrap_or(16) as usize,
            pool_acquire_timeout: Duration::from_millis(
                u64::from(self.connect_timeout_ms.unwrap_or(5000)),
            ),
        };
        config.validate().map_err(into_napi_error)?;
        Ok(config)
    }
}

/// Engine counters exposed by the native v2 STATS opcode.
#[napi(object)]
pub struct Stats {
    pub hits: f64,
    pub misses: f64,
    pub items: f64,
}

/// Full engine counters, mirroring `DetailedEngineStats` in the Rust SDK.
#[napi(object)]
pub struct DetailedStats {
    pub hits: f64,
    pub misses: f64,
    pub evictions: f64,
    pub promotions: f64,
    pub eviction_failures: f64,
    pub promotion_failures: f64,
    pub ttl_sweep_removals: f64,
    pub disk_reads: f64,
    pub disk_writes: f64,
    pub bytes_read: f64,
    pub bytes_written: f64,
    pub disk_queue_depth_max: f64,
    pub wal_flush_count: f64,
    pub wal_flush_time_total_us: f64,
    pub wal_flush_time_max_us: f64,
    pub wal_pending_writes: f64,
    pub durable_write_count: f64,
    pub wal_sync_failure_count: f64,
    pub recovery_truncation_count: f64,
    pub compaction_count: f64,
    pub compaction_failure_count: f64,
    pub segment_count: f64,
    pub segment_total_bytes: f64,
    pub promotion_latency_count: f64,
    pub promotion_latency_total_us: f64,
    pub promotion_latency_max_us: f64,
    pub eviction_latency_count: f64,
    pub eviction_latency_total_us: f64,
    pub eviction_latency_max_us: f64,
    pub cache_items: f64,
    pub disk_items: f64,
    pub items: f64,
}

/// Redis-compatible UltraKV client backed by the native Rust SDK.
///
/// Keeps a bounded pool of native v2 protocol connections per target and
/// reuses the exact same semantics as `UltraKvClient` in the Rust SDK.
#[napi]
pub struct UltraKvClient {
    inner: Arc<AsyncMutex<Option<EngineClientPool>>>,
}

#[napi]
impl UltraKvClient {
    #[napi(constructor)]
    pub fn new(_config: ConnectionConfig) -> Self {
        Self {
            inner: Arc::new(AsyncMutex::new(None)),
        }
    }

    /// Open the connection pool and verify reachability with a ping.
    #[napi]
    pub async fn connect(&self, config: ConnectionConfig) -> Result<()> {
        let rust_config = config.into_rust()?;
        let pool = match rust_config.routing_mode {
            SdkRoutingMode::Direct => {
                EngineClientPool::connect_single(
                    &rust_config.hot_endpoint,
                    EngineTarget::Hot,
                    rust_config.pool_size_per_target,
                    rust_config.pool_acquire_timeout,
                )
                .await
                .map_err(into_napi_error)?
            }
            SdkRoutingMode::Unified => {
                EngineClientPool::connect_gateway(
                    &rust_config.unified_endpoint,
                    EngineTarget::Hot,
                    rust_config.pool_size_per_target,
                    rust_config.pool_acquire_timeout,
                )
                .await
                .map_err(into_napi_error)?
            }
        };
        pool.ping().await.map_err(into_napi_error)?;
        let mut inner = self.inner.lock().await;
        *inner = Some(pool);
        Ok(())
    }

    /// Ping the server; resolves when a PONG is received.
    #[napi]
    pub async fn ping(&self) -> Result<()> {
        let pool = self.pool().await?;
        pool.ping().await.map_err(into_napi_error)
    }

    /// Set a key to a binary-safe value with an optional TTL in milliseconds.
    #[napi]
    pub async fn set(&self, key: String, value: Buffer, ttl_ms: Option<u32>) -> Result<()> {
        let pool = self.pool().await?;
        pool.set(
            Bytes::from(key.into_bytes()),
            Bytes::from(value.to_vec()),
            ttl_ms.map(u64::from),
        )
        .await
        .map_err(into_napi_error)
    }

    /// Get a key; resolves to `null` when the key does not exist.
    #[napi]
    pub async fn get(&self, key: String) -> Result<Option<Buffer>> {
        let pool = self.pool().await?;
        let value = pool
            .get(Bytes::from(key.into_bytes()))
            .await
            .map_err(into_napi_error)?;
        Ok(value.map(|bytes| Buffer::from(bytes.to_vec())))
    }

    /// Delete a key; resolves to `true` when the key existed.
    #[napi]
    pub async fn del(&self, key: String) -> Result<bool> {
        let pool = self.pool().await?;
        pool.del(Bytes::from(key.into_bytes()))
            .await
            .map_err(into_napi_error)
    }

    /// Check whether a key exists.
    #[napi]
    pub async fn exists(&self, key: String) -> Result<bool> {
        let pool = self.pool().await?;
        pool.exists(Bytes::from(key.into_bytes()))
            .await
            .map_err(into_napi_error)
    }

    /// Fetch the engine counters (hits, misses, items).
    #[napi]
    pub async fn stats(&self) -> Result<Stats> {
        let pool = self.pool().await?;
        let stats = pool.stats().await.map_err(into_napi_error)?;
        Ok(Stats {
            hits: stats.hits as f64,
            misses: stats.misses as f64,
            items: stats.items as f64,
        })
    }

    /// Fetch the full engine counters (32 fields).
    #[napi]
    pub async fn detailed_stats(&self) -> Result<DetailedStats> {
        let pool = self.pool().await?;
        let stats = pool.detailed_stats().await.map_err(into_napi_error)?;
        Ok(DetailedStats {
            hits: stats.hits as f64,
            misses: stats.misses as f64,
            evictions: stats.evictions as f64,
            promotions: stats.promotions as f64,
            eviction_failures: stats.eviction_failures as f64,
            promotion_failures: stats.promotion_failures as f64,
            ttl_sweep_removals: stats.ttl_sweep_removals as f64,
            disk_reads: stats.disk_reads as f64,
            disk_writes: stats.disk_writes as f64,
            bytes_read: stats.bytes_read as f64,
            bytes_written: stats.bytes_written as f64,
            disk_queue_depth_max: stats.disk_queue_depth_max as f64,
            wal_flush_count: stats.wal_flush_count as f64,
            wal_flush_time_total_us: stats.wal_flush_time_total_us as f64,
            wal_flush_time_max_us: stats.wal_flush_time_max_us as f64,
            wal_pending_writes: stats.wal_pending_writes as f64,
            durable_write_count: stats.durable_write_count as f64,
            wal_sync_failure_count: stats.wal_sync_failure_count as f64,
            recovery_truncation_count: stats.recovery_truncation_count as f64,
            compaction_count: stats.compaction_count as f64,
            compaction_failure_count: stats.compaction_failure_count as f64,
            segment_count: stats.segment_count as f64,
            segment_total_bytes: stats.segment_total_bytes as f64,
            promotion_latency_count: stats.promotion_latency_count as f64,
            promotion_latency_total_us: stats.promotion_latency_total_us as f64,
            promotion_latency_max_us: stats.promotion_latency_max_us as f64,
            eviction_latency_count: stats.eviction_latency_count as f64,
            eviction_latency_total_us: stats.eviction_latency_total_us as f64,
            eviction_latency_max_us: stats.eviction_latency_max_us as f64,
            cache_items: stats.cache_items as f64,
            disk_items: stats.disk_items as f64,
            items: stats.items as f64,
        })
    }

    /// Close all pooled connections.
    #[napi]
    pub async fn close(&self) -> Result<()> {
        let mut inner = self.inner.lock().await;
        *inner = None;
        Ok(())
    }

    async fn pool(&self) -> Result<EngineClientPool> {
        let inner = self.inner.lock().await;
        inner.clone().ok_or_else(|| {
            Error::new(
                Status::GenericFailure,
                "not connected; call connect() first",
            )
        })
    }
}
