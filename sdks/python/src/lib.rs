use std::sync::{Arc, OnceLock};
use std::time::Duration;

use bytes::Bytes;
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyString;
use tokio::sync::Mutex as AsyncMutex;
use ultra_kv::{EngineClientPool, EngineTarget, KvError, SdkRoutingMode, UltraKvClientConfig};

fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .worker_threads(2)
            .build()
            .expect("failed to create the UltraKV Python SDK tokio runtime")
    })
}

fn into_pyerr(error: KvError) -> PyErr {
    match error {
        KvError::InvalidConfig(message) | KvError::InvalidRequest(message) => {
            PyValueError::new_err(message)
        }
        other => PyRuntimeError::new_err(other.to_string()),
    }
}

fn endpoint(host: &str, port: u16) -> String {
    format!("{host}:{port}")
}

/// Redis-compatible UltraKV client backed by the native Rust SDK.
///
/// Keeps a bounded pool of native v2 protocol connections and reuses the
/// exact same semantics as `UltraKvClient` in the Rust SDK (hot engine).
#[pyclass(module = "ultrakv")]
pub struct UltraKvClient {
    host: String,
    port: u16,
    pool_size: usize,
    connect_timeout_ms: u64,
    inner: Arc<AsyncMutex<Option<EngineClientPool>>>,
}

#[pymethods]
impl UltraKvClient {
    #[new]
    #[pyo3(signature = (host = "127.0.0.1", port = 7777, pool_size = 16, connect_timeout_ms = 5000))]
    fn new(
        host: &str,
        port: u16,
        pool_size: usize,
        connect_timeout_ms: u64,
    ) -> PyResult<Self> {
        if pool_size == 0 {
            return Err(PyValueError::new_err("pool_size must be greater than zero"));
        }
        if connect_timeout_ms == 0 {
            return Err(PyValueError::new_err(
                "connect_timeout_ms must be greater than zero",
            ));
        }
        Ok(Self {
            host: host.to_string(),
            port,
            pool_size,
            connect_timeout_ms,
            inner: Arc::new(AsyncMutex::new(None)),
        })
    }

    /// Open the connection pool and verify reachability with a ping.
    fn connect(&self) -> PyResult<()> {
        let address = endpoint(&self.host, self.port);
        let config = UltraKvClientConfig {
            routing_mode: SdkRoutingMode::Direct,
            hot_endpoint: address.clone(),
            shared_nothing_endpoints: vec![address.clone()],
            warm_endpoint: address.clone(),
            cold_endpoint: address.clone(),
            persistent_endpoint: address.clone(),
            unified_endpoint: address,
            pool_size_per_target: self.pool_size,
            pool_acquire_timeout: Duration::from_millis(self.connect_timeout_ms),
        };
        config.validate().map_err(into_pyerr)?;

        let pool = runtime().block_on(async {
            let pool = EngineClientPool::connect_single(
                &config.hot_endpoint,
                EngineTarget::Hot,
                config.pool_size_per_target,
                config.pool_acquire_timeout,
            )
            .await
            .map_err(into_pyerr)?;
            pool.ping().await.map_err(into_pyerr)?;
            Ok::<_, PyErr>(pool)
        })?;

        let mut inner = self.inner.blocking_lock();
        *inner = Some(pool);
        Ok(())
    }

/// Ping the server; raises when no PONG is received.
fn ping(&self) -> PyResult<()> {
    let pool = self.pool()?;
    runtime().block_on(pool.ping()).map_err(into_pyerr)
}

    /// Set a key to a value with an optional TTL in milliseconds.
    ///
    /// Accepts `str` (encoded as UTF-8) or any bytes-like object.
    #[pyo3(signature = (key, value, ttl_ms = None))]
    fn set(&self, key: String, value: &Bound<'_, PyAny>, ttl_ms: Option<u32>) -> PyResult<()> {
        let pool = self.pool()?;
        let bytes: Vec<u8> = match value.downcast::<PyString>() {
            Ok(text) => text.to_str()?.as_bytes().to_vec(),
            Err(_) => value.extract()?,
        };
        runtime()
            .block_on(pool.set(
                Bytes::from(key.into_bytes()),
                Bytes::from(bytes),
                ttl_ms.map(u64::from),
            ))
            .map_err(into_pyerr)
    }

    /// Get a key; returns `None` when the key does not exist.
    fn get(&self, key: String) -> PyResult<Option<Vec<u8>>> {
        let pool = self.pool()?;
        let value = runtime()
            .block_on(pool.get(Bytes::from(key.into_bytes())))
            .map_err(into_pyerr)?;
        Ok(value.map(|bytes| bytes.to_vec()))
    }

    /// Delete a key; returns `True` when the key existed.
    ///
    /// Named `delete` because `del` is a reserved keyword in Python
    /// (the Rust SDK op is `del`).
    fn delete(&self, key: String) -> PyResult<bool> {
        let pool = self.pool()?;
        runtime()
            .block_on(pool.del(Bytes::from(key.into_bytes())))
            .map_err(into_pyerr)
    }

    /// Check whether a key exists.
    fn exists(&self, key: String) -> PyResult<bool> {
        let pool = self.pool()?;
        runtime()
            .block_on(pool.exists(Bytes::from(key.into_bytes())))
            .map_err(into_pyerr)
    }

    /// Fetch the engine counters (hits, misses, items).
    fn stats(&self) -> PyResult<Stats> {
        let pool = self.pool()?;
        let stats = runtime()
            .block_on(pool.stats())
            .map_err(into_pyerr)?;
        Ok(Stats {
            hits: stats.hits,
            misses: stats.misses,
            items: stats.items as u64,
        })
    }

    /// Fetch the full engine counters (32 fields).
    fn detailed_stats(&self) -> PyResult<DetailedStats> {
        let pool = self.pool()?;
        let stats = runtime()
            .block_on(pool.detailed_stats())
            .map_err(into_pyerr)?;
        Ok(DetailedStats {
            hits: stats.hits,
            misses: stats.misses,
            evictions: stats.evictions,
            promotions: stats.promotions,
            eviction_failures: stats.eviction_failures,
            promotion_failures: stats.promotion_failures,
            ttl_sweep_removals: stats.ttl_sweep_removals,
            disk_reads: stats.disk_reads,
            disk_writes: stats.disk_writes,
            bytes_read: stats.bytes_read,
            bytes_written: stats.bytes_written,
            disk_queue_depth_max: stats.disk_queue_depth_max,
            wal_flush_count: stats.wal_flush_count,
            wal_flush_time_total_us: stats.wal_flush_time_total_us,
            wal_flush_time_max_us: stats.wal_flush_time_max_us,
            wal_pending_writes: stats.wal_pending_writes,
            durable_write_count: stats.durable_write_count,
            wal_sync_failure_count: stats.wal_sync_failure_count,
            recovery_truncation_count: stats.recovery_truncation_count,
            compaction_count: stats.compaction_count,
            compaction_failure_count: stats.compaction_failure_count,
            segment_count: stats.segment_count,
            segment_total_bytes: stats.segment_total_bytes,
            promotion_latency_count: stats.promotion_latency_count,
            promotion_latency_total_us: stats.promotion_latency_total_us,
            promotion_latency_max_us: stats.promotion_latency_max_us,
            eviction_latency_count: stats.eviction_latency_count,
            eviction_latency_total_us: stats.eviction_latency_total_us,
            eviction_latency_max_us: stats.eviction_latency_max_us,
            cache_items: stats.cache_items as u64,
            disk_items: stats.disk_items as u64,
            items: stats.items as u64,
        })
    }

    /// Close all pooled connections.
    fn close(&self) -> PyResult<()> {
        let mut inner = self.inner.blocking_lock();
        *inner = None;
        Ok(())
    }
}

impl UltraKvClient {
    fn pool(&self) -> PyResult<EngineClientPool> {
        self.inner
            .blocking_lock()
            .clone()
            .ok_or_else(|| PyRuntimeError::new_err("not connected; call connect() first"))
    }
}

/// Engine counters exposed by the native v2 STATS opcode.
#[pyclass(module = "ultrakv")]
#[derive(Clone)]
pub struct Stats {
    #[pyo3(get)]
    hits: u64,
    #[pyo3(get)]
    misses: u64,
    #[pyo3(get)]
    items: u64,
}

/// Full engine counters, mirroring `DetailedEngineStats` in the Rust SDK.
#[pyclass(module = "ultrakv")]
#[derive(Clone)]
pub struct DetailedStats {
    #[pyo3(get)]
    hits: u64,
    #[pyo3(get)]
    misses: u64,
    #[pyo3(get)]
    evictions: u64,
    #[pyo3(get)]
    promotions: u64,
    #[pyo3(get)]
    eviction_failures: u64,
    #[pyo3(get)]
    promotion_failures: u64,
    #[pyo3(get)]
    ttl_sweep_removals: u64,
    #[pyo3(get)]
    disk_reads: u64,
    #[pyo3(get)]
    disk_writes: u64,
    #[pyo3(get)]
    bytes_read: u64,
    #[pyo3(get)]
    bytes_written: u64,
    #[pyo3(get)]
    disk_queue_depth_max: u64,
    #[pyo3(get)]
    wal_flush_count: u64,
    #[pyo3(get)]
    wal_flush_time_total_us: u64,
    #[pyo3(get)]
    wal_flush_time_max_us: u64,
    #[pyo3(get)]
    wal_pending_writes: u64,
    #[pyo3(get)]
    durable_write_count: u64,
    #[pyo3(get)]
    wal_sync_failure_count: u64,
    #[pyo3(get)]
    recovery_truncation_count: u64,
    #[pyo3(get)]
    compaction_count: u64,
    #[pyo3(get)]
    compaction_failure_count: u64,
    #[pyo3(get)]
    segment_count: u64,
    #[pyo3(get)]
    segment_total_bytes: u64,
    #[pyo3(get)]
    promotion_latency_count: u64,
    #[pyo3(get)]
    promotion_latency_total_us: u64,
    #[pyo3(get)]
    promotion_latency_max_us: u64,
    #[pyo3(get)]
    eviction_latency_count: u64,
    #[pyo3(get)]
    eviction_latency_total_us: u64,
    #[pyo3(get)]
    eviction_latency_max_us: u64,
    #[pyo3(get)]
    cache_items: u64,
    #[pyo3(get)]
    disk_items: u64,
    #[pyo3(get)]
    items: u64,
}

#[pymodule]
fn ultrakv(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<UltraKvClient>()?;
    module.add_class::<Stats>()?;
    module.add_class::<DetailedStats>()?;
    module.add("__version__", env!("CARGO_PKG_VERSION"))?;
    Ok(())
}
