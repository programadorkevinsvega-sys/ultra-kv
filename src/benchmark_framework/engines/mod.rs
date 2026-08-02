use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::Stdio;
#[cfg(test)]
use std::sync::Mutex;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use bytes::Bytes;
use redis::AsyncCommands;
use tokio::process::{Child, Command};
use tokio::time::sleep;

use crate::benchmark_framework::environment::apply_repository_environment;
use crate::benchmark_framework::model::{EngineCounters, EngineKind, ScenarioKind};
use crate::benchmark_framework::scenarios::ScenarioProfile;
use crate::domain::entities::storage::StorageClass;
use crate::interfaces::dto::engine_messages::{EngineRequest, EngineResponse};
use crate::interfaces::dto::messages::DetailedEngineStats;
use crate::sdk::{EngineKvClient, KvClient, ShardedEngineKvClient, ShardedKvClient};
use crate::shared::engine_target::EngineTarget;

#[derive(Debug, Clone, Copy)]
pub enum EngineBatchOperation<'operation> {
    Set {
        key: &'operation [u8],
        value: &'operation [u8],
        ttl_ms: Option<u64>,
    },
    Get {
        key: &'operation [u8],
    },
    Del {
        key: &'operation [u8],
    },
}

#[derive(Debug, PartialEq, Eq)]
pub enum EngineBatchResponse {
    Ack,
    Value(Option<Vec<u8>>),
    Deleted(bool),
}

#[async_trait]
pub trait EngineConnection: Send {
    async fn set(&mut self, key: &[u8], value: &[u8], ttl_ms: Option<u64>) -> Result<()>;
    async fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>>;
    async fn del(&mut self, key: &[u8]) -> Result<bool>;

    fn supports_pipeline(&self) -> bool {
        false
    }

    async fn execute_pipeline(
        &mut self,
        operations: &[EngineBatchOperation<'_>],
        responses: &mut Vec<EngineBatchResponse>,
    ) -> Result<()> {
        responses.clear();
        bail!(
            "selected engine connection does not support a pipeline of {} operations",
            operations.len()
        )
    }
}

#[derive(Debug)]
pub struct StartedEngine {
    pub kind: EngineKind,
    pub name: String,
    pub version: String,
    pub protocol: String,
    pub endpoint: String,
    pub data_dir: PathBuf,
    pub disk_device: String,
    child: Option<Child>,
    monitored_pid: Option<u32>,
    backend: BackendKind,
}

#[derive(Debug)]
enum BackendKind {
    UltraKv {
        class: StorageClass,
    },
    UltraKvTargeted {
        target: EngineTarget,
    },
    UltraKvSharedNothing {
        endpoints: Vec<String>,
    },
    UltraKvSharedNothingTargeted {
        endpoints: Vec<String>,
        target: EngineTarget,
    },
    RedisLike,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EngineStage {
    CounterConnect,
    ReserveBind,
    ReserveAddress,
    DataDirectory,
    ResolveCurrentExe,
    ApplyEnvironment,
    Spawn,
    Ready,
    ExternalVersion,
    SplitAddress,
    BuildCommand,
    LocalVersion,
    DiskCommand,
    DiskUtf8,
    DiskDataLine,
    DiskSource,
}

trait EngineFaults {
    fn check(&self, _stage: EngineStage) -> Result<()> {
        Ok(())
    }

    fn resolve<T>(&self, stage: EngineStage, result: Result<T>) -> Result<T> {
        let value = result?;
        self.check(stage)?;
        Ok(value)
    }
}

struct NoEngineFaults;

impl EngineFaults for NoEngineFaults {}

impl StartedEngine {
    pub fn pid(&self) -> Option<u32> {
        self.child
            .as_ref()
            .and_then(|child| child.id())
            .or(self.monitored_pid)
    }

    pub fn owns_process(&self) -> bool {
        self.child.is_some()
    }

    pub async fn connect(&self) -> Result<Box<dyn EngineConnection>> {
        match &self.backend {
            BackendKind::UltraKv { class } => {
                let mut client = KvClient::connect(&self.endpoint)
                    .await
                    .with_context(|| format!("connect ultrakv client {}", self.endpoint))?;
                client.ping().await.context("ultrakv ping failed")?;
                Ok(Box::new(UltraKvConnection {
                    client,
                    class: *class,
                }))
            }
            BackendKind::UltraKvTargeted { target } => {
                let mut client = EngineKvClient::connect(&self.endpoint, *target)
                    .await
                    .with_context(|| {
                        format!("connect targeted ultrakv client {}", self.endpoint)
                    })?;
                client
                    .ping()
                    .await
                    .context("targeted ultrakv ping failed")?;
                Ok(Box::new(TargetedUltraKvConnection {
                    client,
                    requests: Vec::new(),
                    protocol_responses: Vec::new(),
                }))
            }
            BackendKind::UltraKvSharedNothing { endpoints } => {
                let mut client = ShardedKvClient::connect(endpoints)
                    .await
                    .context("connect shared-nothing shards")?;
                client.ping().await.context("shared-nothing ping failed")?;
                Ok(Box::new(SharedNothingConnection { client }))
            }
            BackendKind::UltraKvSharedNothingTargeted { endpoints, target } => {
                let mut client = ShardedEngineKvClient::connect(endpoints, *target)
                    .await
                    .context("connect targeted shared-nothing shards")?;
                client
                    .ping()
                    .await
                    .context("targeted shared-nothing ping failed")?;
                Ok(Box::new(TargetedSharedNothingConnection { client }))
            }
            BackendKind::RedisLike => {
                let redis_url = format!("redis://{}/", self.endpoint);
                let client = redis::Client::open(redis_url.as_str())
                    .with_context(|| format!("open redis client {}", self.endpoint))?;
                let conn = client
                    .get_multiplexed_async_connection()
                    .await
                    .context("redis multiplexed connection failed")?;
                Ok(Box::new(RedisLikeConnection {
                    conn,
                    pipeline: redis::pipe(),
                }))
            }
        }
    }

    pub async fn fetch_engine_counters(&self) -> Result<EngineCounters> {
        self.fetch_engine_counters_with_faults(&NoEngineFaults)
            .await
    }

    async fn fetch_engine_counters_with_faults(
        &self,
        faults: &impl EngineFaults,
    ) -> Result<EngineCounters> {
        match &self.backend {
            BackendKind::UltraKv { .. } => {
                let connect_result = KvClient::connect(&self.endpoint).await.map_err(Into::into);
                let mut client = faults.resolve(EngineStage::CounterConnect, connect_result)?;
                let stats = client.detailed_stats().await?;
                Ok(EngineCounters {
                    cache_hits: stats.hits,
                    cache_misses: stats.misses,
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
                    cache_items: stats.cache_items,
                    disk_items: stats.disk_items,
                    items: stats.items,
                })
            }
            BackendKind::UltraKvTargeted { target } => {
                let connect_result = EngineKvClient::connect(&self.endpoint, *target)
                    .await
                    .map_err(Into::into);
                let mut client = faults.resolve(EngineStage::CounterConnect, connect_result)?;
                let mut aggregate = EngineCounters::default();
                accumulate_detailed_stats(&mut aggregate, client.detailed_stats().await?);
                Ok(aggregate)
            }
            BackendKind::UltraKvSharedNothing { endpoints } => {
                let connect_result = ShardedKvClient::connect(endpoints)
                    .await
                    .map_err(Into::into);
                let mut client = faults.resolve(EngineStage::CounterConnect, connect_result)?;
                let mut aggregate = EngineCounters::default();
                accumulate_detailed_stats(&mut aggregate, client.detailed_stats().await?);
                Ok(aggregate)
            }
            BackendKind::UltraKvSharedNothingTargeted { endpoints, target } => {
                let connect_result = ShardedEngineKvClient::connect(endpoints, *target)
                    .await
                    .map_err(Into::into);
                let mut client = faults.resolve(EngineStage::CounterConnect, connect_result)?;
                let mut aggregate = EngineCounters::default();
                accumulate_detailed_stats(&mut aggregate, client.detailed_stats().await?);
                Ok(aggregate)
            }
            BackendKind::RedisLike => {
                let redis_url = format!("redis://{}/", self.endpoint);
                let client = redis::Client::open(redis_url.as_str())?;
                let mut conn = client.get_multiplexed_async_connection().await?;

                let stats_info: String = redis::cmd("INFO")
                    .arg("stats")
                    .query_async(&mut conn)
                    .await
                    .context("redis INFO stats failed")?;
                let counters = parse_redis_info(stats_info.as_str());

                Ok(EngineCounters {
                    cache_hits: counters.keyspace_hits,
                    cache_misses: counters.keyspace_misses,
                    evictions: counters.evicted_keys,
                    promotions: 0,
                    disk_reads: 0,
                    disk_writes: 0,
                    ..EngineCounters::default()
                })
            }
        }
    }

    pub async fn reset_state(&self) -> Result<()> {
        match &self.backend {
            BackendKind::UltraKv { .. }
            | BackendKind::UltraKvTargeted { .. }
            | BackendKind::UltraKvSharedNothing { .. }
            | BackendKind::UltraKvSharedNothingTargeted { .. } => Ok(()),
            BackendKind::RedisLike => {
                let redis_url = format!("redis://{}/", self.endpoint);
                let client = redis::Client::open(redis_url.as_str())
                    .with_context(|| format!("open redis client {}", self.endpoint))?;
                let mut conn = client
                    .get_multiplexed_async_connection()
                    .await
                    .context("redis multiplexed connection failed")?;
                let _: String = redis::cmd("FLUSHALL")
                    .arg("SYNC")
                    .query_async(&mut conn)
                    .await
                    .context("redis FLUSHALL failed")?;
                Ok(())
            }
        }
    }

    pub async fn stop(mut self) -> Result<()> {
        if let Some(child) = self.child.as_mut() {
            let _ = child.start_kill();
            let _ = child.wait().await;
        }
        Ok(())
    }
}

fn accumulate_detailed_stats(target: &mut EngineCounters, stats: DetailedEngineStats) {
    target.cache_hits = target.cache_hits.saturating_add(stats.hits);
    target.cache_misses = target.cache_misses.saturating_add(stats.misses);
    target.evictions = target.evictions.saturating_add(stats.evictions);
    target.promotions = target.promotions.saturating_add(stats.promotions);
    target.eviction_failures = target
        .eviction_failures
        .saturating_add(stats.eviction_failures);
    target.promotion_failures = target
        .promotion_failures
        .saturating_add(stats.promotion_failures);
    target.ttl_sweep_removals = target
        .ttl_sweep_removals
        .saturating_add(stats.ttl_sweep_removals);
    target.disk_reads = target.disk_reads.saturating_add(stats.disk_reads);
    target.disk_writes = target.disk_writes.saturating_add(stats.disk_writes);
    target.bytes_read = target.bytes_read.saturating_add(stats.bytes_read);
    target.bytes_written = target.bytes_written.saturating_add(stats.bytes_written);
    target.disk_queue_depth_max = target.disk_queue_depth_max.max(stats.disk_queue_depth_max);
    target.wal_flush_count = target.wal_flush_count.saturating_add(stats.wal_flush_count);
    target.wal_flush_time_total_us = target
        .wal_flush_time_total_us
        .saturating_add(stats.wal_flush_time_total_us);
    target.wal_flush_time_max_us = target
        .wal_flush_time_max_us
        .max(stats.wal_flush_time_max_us);
    target.wal_pending_writes = target
        .wal_pending_writes
        .saturating_add(stats.wal_pending_writes);
    target.durable_write_count = target
        .durable_write_count
        .saturating_add(stats.durable_write_count);
    target.wal_sync_failure_count = target
        .wal_sync_failure_count
        .saturating_add(stats.wal_sync_failure_count);
    target.recovery_truncation_count = target
        .recovery_truncation_count
        .saturating_add(stats.recovery_truncation_count);
    target.compaction_count = target
        .compaction_count
        .saturating_add(stats.compaction_count);
    target.compaction_failure_count = target
        .compaction_failure_count
        .saturating_add(stats.compaction_failure_count);
    target.segment_count = target.segment_count.saturating_add(stats.segment_count);
    target.segment_total_bytes = target
        .segment_total_bytes
        .saturating_add(stats.segment_total_bytes);
    target.promotion_latency_count = target
        .promotion_latency_count
        .saturating_add(stats.promotion_latency_count);
    target.promotion_latency_total_us = target
        .promotion_latency_total_us
        .saturating_add(stats.promotion_latency_total_us);
    target.promotion_latency_max_us = target
        .promotion_latency_max_us
        .max(stats.promotion_latency_max_us);
    target.eviction_latency_count = target
        .eviction_latency_count
        .saturating_add(stats.eviction_latency_count);
    target.eviction_latency_total_us = target
        .eviction_latency_total_us
        .saturating_add(stats.eviction_latency_total_us);
    target.eviction_latency_max_us = target
        .eviction_latency_max_us
        .max(stats.eviction_latency_max_us);
    target.cache_items = target.cache_items.saturating_add(stats.cache_items);
    target.disk_items = target.disk_items.saturating_add(stats.disk_items);
    target.items = target.items.saturating_add(stats.items);
}

#[derive(Debug, Default)]
struct RedisInfoCounters {
    keyspace_hits: u64,
    keyspace_misses: u64,
    evicted_keys: u64,
}

fn parse_redis_info(raw: &str) -> RedisInfoCounters {
    let mut counters = RedisInfoCounters::default();
    for line in raw.lines() {
        if let Some((k, v)) = line.split_once(':')
            && let Ok(parsed) = v.trim().parse::<u64>()
        {
            match k.trim() {
                "keyspace_hits" => counters.keyspace_hits = parsed,
                "keyspace_misses" => counters.keyspace_misses = parsed,
                "evicted_keys" => counters.evicted_keys = parsed,
                _ => {}
            }
        }
    }
    counters
}

pub async fn start_engine(
    kind: EngineKind,
    root_run_dir: &Path,
    external_endpoint: Option<&str>,
    external_pid: Option<u32>,
    scenario: ScenarioKind,
    dataset_size: usize,
) -> Result<StartedEngine> {
    start_engine_with_external_data_dir(
        kind,
        root_run_dir,
        external_endpoint,
        external_pid,
        None,
        scenario,
        dataset_size,
    )
    .await
}

pub async fn start_engine_with_external_data_dir(
    kind: EngineKind,
    root_run_dir: &Path,
    external_endpoint: Option<&str>,
    external_pid: Option<u32>,
    external_data_dir: Option<&Path>,
    scenario: ScenarioKind,
    dataset_size: usize,
) -> Result<StartedEngine> {
    let engine_dir = root_run_dir.join(kind.id());
    tokio::fs::create_dir_all(&engine_dir)
        .await
        .with_context(|| format!("create engine dir {}", engine_dir.display()))?;

    let hybrid_cache_entries = if scenario == ScenarioKind::Eviction {
        dataset_size.saturating_div(2).max(1)
    } else {
        250_000
    };

    match kind {
        EngineKind::UltraKvRam => {
            let cache_max_entries = benchmark_ram_capacity(scenario, dataset_size)?;
            if targeted_hot_benchmark_enabled()? {
                start_targeted_hot(kind, &engine_dir, cache_max_entries).await
            } else {
                start_ultrakv(kind, &engine_dir, StorageClass::Hot, cache_max_entries).await
            }
        }
        EngineKind::UltraKvRamSharedNothing => {
            let cache_max_entries = benchmark_ram_capacity(scenario, dataset_size)?;
            start_shared_nothing(kind, &engine_dir, cache_max_entries).await
        }
        EngineKind::UltraKvBitcask => {
            start_bitcask(kind, &engine_dir, StorageClass::Cold, "eventual").await
        }
        EngineKind::UltraKvBitcaskPersistent => {
            start_bitcask(kind, &engine_dir, StorageClass::Persistent, "durable").await
        }
        EngineKind::UltraKvDisk => start_ultrakv(kind, &engine_dir, StorageClass::Cold, 1).await,
        EngineKind::UltraKvHybrid => {
            start_ultrakv(kind, &engine_dir, StorageClass::Warm, hybrid_cache_entries).await
        }
        EngineKind::UltraKvPersistent => {
            start_ultrakv(kind, &engine_dir, StorageClass::Persistent, 1).await
        }
        EngineKind::RedisMemory => {
            if let Some(endpoint) = external_endpoint {
                start_external_redis_like(kind, &engine_dir, endpoint, external_pid).await
            } else {
                start_redis_like(kind, &engine_dir, RedisFlavor::RedisMemory).await
            }
        }
        EngineKind::RedisAof => {
            if let Some(endpoint) = external_endpoint {
                start_external_redis_like_with_data_dir(
                    kind,
                    &engine_dir,
                    endpoint,
                    external_pid,
                    external_data_dir,
                )
                .await
            } else {
                start_redis_like(kind, &engine_dir, RedisFlavor::RedisAof).await
            }
        }
        EngineKind::Dragonfly => {
            if let Some(endpoint) = external_endpoint {
                start_external_redis_like(kind, &engine_dir, endpoint, external_pid).await
            } else {
                start_redis_like(kind, &engine_dir, RedisFlavor::Dragonfly).await
            }
        }
        EngineKind::Keydb => start_redis_like(kind, &engine_dir, RedisFlavor::Keydb).await,
        EngineKind::Valkey => {
            if let Some(endpoint) = external_endpoint {
                start_external_redis_like(kind, &engine_dir, endpoint, external_pid).await
            } else {
                start_redis_like(kind, &engine_dir, RedisFlavor::Valkey).await
            }
        }
    }
}

async fn start_ultrakv(
    kind: EngineKind,
    engine_dir: &Path,
    class: StorageClass,
    cache_max_entries: usize,
) -> Result<StartedEngine> {
    start_ultrakv_with_faults(kind, engine_dir, class, cache_max_entries, &NoEngineFaults).await
}

async fn start_ultrakv_with_faults(
    kind: EngineKind,
    engine_dir: &Path,
    class: StorageClass,
    cache_max_entries: usize,
    faults: &impl EngineFaults,
) -> Result<StartedEngine> {
    start_ultrakv_with_runtime_and_faults(kind, engine_dir, class, cache_max_entries, None, faults)
        .await
}

async fn start_bitcask(
    kind: EngineKind,
    engine_dir: &Path,
    class: StorageClass,
    durability: &'static str,
) -> Result<StartedEngine> {
    start_ultrakv_with_runtime_and_faults(
        kind,
        engine_dir,
        class,
        1,
        Some(("bitcask", durability)),
        &NoEngineFaults,
    )
    .await
}

async fn start_targeted_hot(
    kind: EngineKind,
    engine_dir: &Path,
    cache_max_entries: usize,
) -> Result<StartedEngine> {
    let endpoint = reserve_local_addr_with_faults(&NoEngineFaults)?;
    let current_bin = resolve_ultrakv_binary_with_faults(&NoEngineFaults)?;
    let mut cmd = Command::new(current_bin);
    apply_repository_environment(&mut cmd)?;
    cmd.current_dir(engine_dir)
        .kill_on_drop(true)
        .env("ULTRA_KV_ENGINE", "hot")
        .env("ULTRA_KV_HOT_ENDPOINT", endpoint.as_str())
        .env("ULTRA_KV_CACHE_MAX_ENTRIES", cache_max_entries.to_string())
        .stdout(Stdio::null())
        .stderr(Stdio::null());

    let child = cmd.spawn().context("spawn targeted HOT process failed")?;
    wait_targeted_ultrakv_ready(endpoint.as_str(), EngineTarget::Hot).await?;

    Ok(StartedEngine {
        kind,
        name: String::from("UltraKV (HOT DashMap, targeted v2)"),
        version: env!("CARGO_PKG_VERSION").to_string(),
        protocol: String::from("UltraKV Native v2/Wincode"),
        endpoint,
        data_dir: engine_dir.to_path_buf(),
        disk_device: String::new(),
        child: Some(child),
        monitored_pid: None,
        backend: BackendKind::UltraKvTargeted {
            target: EngineTarget::Hot,
        },
    })
}

async fn start_ultrakv_with_runtime_and_faults(
    kind: EngineKind,
    engine_dir: &Path,
    class: StorageClass,
    cache_max_entries: usize,
    runtime: Option<(&str, &str)>,
    faults: &impl EngineFaults,
) -> Result<StartedEngine> {
    let bind_addr = reserve_local_addr_with_faults(faults)?;
    let data_dir = engine_dir.join("data");
    let data_result = tokio::fs::create_dir_all(&data_dir)
        .await
        .map_err(Into::into);
    faults.resolve(EngineStage::DataDirectory, data_result)?;
    let current_bin = resolve_ultrakv_binary_with_faults(faults)?;

    let mut cmd = Command::new(current_bin);
    let environment_result = apply_repository_environment(&mut cmd);
    faults.resolve(EngineStage::ApplyEnvironment, environment_result)?;
    cmd.current_dir(engine_dir)
        .kill_on_drop(true)
        .arg(if runtime.is_some() {
            "benchmark-bitcask-server"
        } else {
            "benchmark-legacy-server"
        })
        .env("ULTRA_KV_BIND_ADDR", bind_addr.as_str())
        .env("ULTRA_KV_DATA_DIR", data_dir.to_string_lossy().to_string())
        .env("ULTRA_KV_DATA_FILE", "bench.data")
        .env("ULTRA_KV_CACHE_MAX_ENTRIES", cache_max_entries.to_string())
        .env(
            "ULTRA_KV_CACHE_PROMOTION_READ_THRESHOLD",
            match class {
                StorageClass::Cold => "4294967295",
                _ => "3",
            },
        )
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    if let Some((engine, durability)) = runtime {
        debug_assert_eq!(engine, "bitcask");
        cmd.env("ULTRA_KV_BITCASK_ENGINE_DURABILITY", durability);
    }

    let spawn_result = cmd.spawn().context("spawn ultrakv process failed");
    let child = faults.resolve(EngineStage::Spawn, spawn_result)?;
    let ready_result = wait_ultrakv_ready(bind_addr.as_str()).await;
    faults.resolve(EngineStage::Ready, ready_result)?;
    let disk_result = detect_disk_device_with_faults(engine_dir, faults);
    let disk_device = disk_result?;

    Ok(StartedEngine {
        kind,
        name: kind.display().to_string(),
        version: env!("CARGO_PKG_VERSION").to_string(),
        protocol: String::from("UltraKV Native/Wincode"),
        endpoint: bind_addr.clone(),
        data_dir,
        disk_device,
        child: Some(child),
        monitored_pid: None,
        backend: BackendKind::UltraKv { class },
    })
}

fn benchmark_ram_capacity(scenario: ScenarioKind, dataset_size: usize) -> Result<usize> {
    if dataset_size == 0 {
        bail!("RAM benchmark capacity requires a non-zero dataset");
    }
    let profile = ScenarioProfile::for_kind(scenario);
    let put_ratio = 100usize
        .saturating_sub(usize::from(profile.read_ratio_percent))
        .saturating_sub(usize::from(profile.delete_ratio_percent));
    let write_keyspace = if put_ratio == 0 {
        0
    } else {
        dataset_size
            .checked_mul(profile.keyspace_multiplier)
            .context("RAM benchmark write keyspace capacity overflow")?
    };
    let required = dataset_size
        .checked_add(write_keyspace)
        .context("RAM benchmark total capacity overflow")?;
    required
        .checked_add(required.div_ceil(10))
        .context("RAM benchmark shard headroom overflow")
}

async fn start_shared_nothing(
    kind: EngineKind,
    engine_dir: &Path,
    cache_max_entries: usize,
) -> Result<StartedEngine> {
    let targeted = targeted_hot_benchmark_enabled()?;
    let shard_count = shared_nothing_shard_count()?;
    let cache_max_entries = cache_max_entries.max(shard_count);
    let endpoints = reserve_local_addrs(shard_count)?;
    let data_dir = engine_dir.join("data");
    tokio::fs::create_dir_all(&data_dir)
        .await
        .with_context(|| format!("create shared-nothing data dir {}", data_dir.display()))?;
    let current_bin = resolve_ultrakv_binary_with_faults(&NoEngineFaults)?;

    let mut cmd = Command::new(current_bin);
    apply_repository_environment(&mut cmd)?;
    cmd.arg("shared-nothing-server")
        .current_dir(engine_dir)
        .kill_on_drop(true)
        .env("ULTRA_KV_SHARED_NOTHING_ENDPOINTS", endpoints.join(","))
        .env("ULTRA_KV_CACHE_MAX_ENTRIES", cache_max_entries.to_string())
        .env(
            "ULTRA_KV_SHARED_NOTHING_PROTOCOL",
            if targeted { "v2" } else { "v1" },
        )
        .stdout(Stdio::null())
        .stderr(Stdio::null());

    let child = cmd
        .spawn()
        .context("spawn shared-nothing ultrakv process failed")?;
    for endpoint in &endpoints {
        if targeted {
            wait_targeted_ultrakv_ready(endpoint, EngineTarget::SharedNothing).await?;
        } else {
            wait_ultrakv_ready(endpoint).await?;
        }
    }
    let disk_device = if targeted {
        String::new()
    } else {
        detect_disk_device_with_faults(engine_dir, &NoEngineFaults)?
    };

    Ok(StartedEngine {
        kind,
        name: if targeted {
            String::from("UltraKV (HOT Shared-Nothing, targeted v2)")
        } else {
            kind.display().to_string()
        },
        version: env!("CARGO_PKG_VERSION").to_string(),
        protocol: if targeted {
            String::from("UltraKV Native v2/Wincode")
        } else {
            String::from("UltraKV Native/Wincode")
        },
        endpoint: endpoints[0].clone(),
        data_dir,
        disk_device,
        child: Some(child),
        monitored_pid: None,
        backend: if targeted {
            BackendKind::UltraKvSharedNothingTargeted {
                endpoints,
                target: EngineTarget::SharedNothing,
            }
        } else {
            BackendKind::UltraKvSharedNothing { endpoints }
        },
    })
}

fn targeted_hot_benchmark_enabled() -> Result<bool> {
    match std::env::var("ULTRA_KV_BENCH_TARGETED_HOT") {
        Ok(value) => value
            .parse::<bool>()
            .context("ULTRA_KV_BENCH_TARGETED_HOT must be true or false"),
        Err(std::env::VarError::NotPresent) => Ok(false),
        Err(std::env::VarError::NotUnicode(_)) => {
            bail!("ULTRA_KV_BENCH_TARGETED_HOT must be valid UTF-8")
        }
    }
}

fn shared_nothing_shard_count() -> Result<usize> {
    if std::env::var_os("ULTRA_KV_SHARED_NOTHING_SHARDS").is_none() {
        dotenvy::dotenv().context("load .env for shared-nothing shard count")?;
    }
    let raw = std::env::var("ULTRA_KV_SHARED_NOTHING_SHARDS")
        .context("ULTRA_KV_SHARED_NOTHING_SHARDS is required")?;
    let count = raw
        .parse::<usize>()
        .context("ULTRA_KV_SHARED_NOTHING_SHARDS must be usize")?;
    if !(1..=64).contains(&count) {
        bail!("ULTRA_KV_SHARED_NOTHING_SHARDS must be within 1..=64");
    }
    Ok(count)
}

fn reserve_local_addrs(count: usize) -> Result<Vec<String>> {
    let mut reservations = Vec::with_capacity(count);
    for _ in 0..count {
        reservations
            .push(TcpListener::bind("127.0.0.1:0").context("reserve shared-nothing port failed")?);
    }
    reservations
        .iter()
        .map(|listener| {
            listener
                .local_addr()
                .map(|address| format!("127.0.0.1:{}", address.port()))
                .context("resolve shared-nothing reserved address failed")
        })
        .collect()
}

fn resolve_ultrakv_binary_with_faults(faults: &impl EngineFaults) -> Result<PathBuf> {
    let configured = std::env::var_os("CARGO_BIN_EXE_ultra-kv").map(PathBuf::from);
    let current_result = std::env::current_exe().context("resolve current exe failed");
    let current = faults.resolve(EngineStage::ResolveCurrentExe, current_result)?;
    Ok(resolve_ultrakv_binary_from(configured, current))
}

fn resolve_ultrakv_binary_from(configured: Option<PathBuf>, current: PathBuf) -> PathBuf {
    if let Some(path) = configured
        && path.is_file()
    {
        return path;
    }

    if current.file_name().and_then(|name| name.to_str()) == Some("ultra-kv") {
        return current;
    }

    if let Some(debug_dir) = current.parent().and_then(Path::parent) {
        let sibling = debug_dir.join("ultra-kv");
        if sibling.is_file() {
            return sibling;
        }
    }

    current
}

async fn start_external_redis_like(
    kind: EngineKind,
    engine_dir: &Path,
    endpoint: &str,
    monitored_pid: Option<u32>,
) -> Result<StartedEngine> {
    start_external_redis_like_with_data_dir_and_faults(
        kind,
        engine_dir,
        endpoint,
        monitored_pid,
        None,
        &NoEngineFaults,
    )
    .await
}

async fn start_external_redis_like_with_data_dir(
    kind: EngineKind,
    engine_dir: &Path,
    endpoint: &str,
    monitored_pid: Option<u32>,
    external_data_dir: Option<&Path>,
) -> Result<StartedEngine> {
    start_external_redis_like_with_data_dir_and_faults(
        kind,
        engine_dir,
        endpoint,
        monitored_pid,
        external_data_dir,
        &NoEngineFaults,
    )
    .await
}

#[cfg(test)]
async fn start_external_redis_like_with_faults(
    kind: EngineKind,
    engine_dir: &Path,
    endpoint: &str,
    monitored_pid: Option<u32>,
    faults: &impl EngineFaults,
) -> Result<StartedEngine> {
    start_external_redis_like_with_data_dir_and_faults(
        kind,
        engine_dir,
        endpoint,
        monitored_pid,
        None,
        faults,
    )
    .await
}

async fn start_external_redis_like_with_data_dir_and_faults(
    kind: EngineKind,
    engine_dir: &Path,
    endpoint: &str,
    monitored_pid: Option<u32>,
    external_data_dir: Option<&Path>,
    faults: &impl EngineFaults,
) -> Result<StartedEngine> {
    let monitored_pid = monitored_pid.context("external engine host PID is required")?;
    if !Path::new(format!("/proc/{monitored_pid}/stat").as_str()).is_file() {
        bail!("external engine host PID {monitored_pid} is not running");
    }
    wait_redis_ready(endpoint).await?;
    let version_result = fetch_redis_server_version(endpoint, kind).await;
    let version = faults.resolve(EngineStage::ExternalVersion, version_result)?;
    if kind == EngineKind::RedisAof {
        validate_external_redis_aof(endpoint).await?;
    }
    let artifact_data_dir = engine_dir.join("data");
    tokio::fs::create_dir_all(&artifact_data_dir).await?;
    let data_dir = external_data_dir
        .map(Path::to_path_buf)
        .unwrap_or(artifact_data_dir);
    let disk_device = match external_data_dir {
        Some(path) => detect_disk_device_with_faults(path, faults)?,
        None => String::new(),
    };

    Ok(StartedEngine {
        kind,
        name: kind.display().to_string(),
        version,
        protocol: String::from("RESP"),
        endpoint: endpoint.to_string(),
        data_dir,
        disk_device,
        child: None,
        monitored_pid: Some(monitored_pid),
        backend: BackendKind::RedisLike,
    })
}

#[derive(Debug, Clone, Copy)]
enum RedisFlavor {
    RedisMemory,
    RedisAof,
    Dragonfly,
    Keydb,
    Valkey,
}

#[cfg(test)]
static TEST_REDIS_BINARY: Mutex<Option<String>> = Mutex::new(None);
#[cfg(test)]
static TEST_REDIS_OVERRIDE_SERIAL: Mutex<()> = Mutex::new(());

async fn start_redis_like(
    kind: EngineKind,
    engine_dir: &Path,
    flavor: RedisFlavor,
) -> Result<StartedEngine> {
    start_redis_like_with_faults(kind, engine_dir, flavor, &NoEngineFaults).await
}

async fn start_redis_like_with_faults(
    kind: EngineKind,
    engine_dir: &Path,
    flavor: RedisFlavor,
    faults: &impl EngineFaults,
) -> Result<StartedEngine> {
    let bind_addr = reserve_local_addr_with_faults(faults)?;
    let split_result = split_host_port(bind_addr.as_str());
    let (host, port) = faults.resolve(EngineStage::SplitAddress, split_result)?;
    let data_dir = engine_dir.join("data");
    let data_result = tokio::fs::create_dir_all(&data_dir)
        .await
        .map_err(Into::into);
    faults.resolve(EngineStage::DataDirectory, data_result)?;

    let command_result = build_redis_command(flavor, host, port, &data_dir);
    let (bin, args) = faults.resolve(EngineStage::BuildCommand, command_result)?;
    let mut cmd = Command::new(bin);
    cmd.current_dir(engine_dir)
        .kill_on_drop(true)
        .args(args)
        .stdout(Stdio::null())
        .stderr(Stdio::null());

    let spawn_result = spawn_redis_process(&mut cmd, kind);
    let child = faults.resolve(EngineStage::Spawn, spawn_result)?;
    let ready_result = wait_redis_ready(bind_addr.as_str()).await;
    faults.resolve(EngineStage::Ready, ready_result)?;
    let version_result = fetch_redis_server_version(bind_addr.as_str(), kind).await;
    let version = faults.resolve(EngineStage::LocalVersion, version_result)?;
    let disk_result = detect_disk_device_with_faults(engine_dir, faults);
    let disk_device = disk_result?;

    Ok(StartedEngine {
        kind,
        name: kind.display().to_string(),
        version,
        protocol: String::from("RESP"),
        endpoint: bind_addr,
        data_dir,
        disk_device,
        child: Some(child),
        monitored_pid: None,
        backend: BackendKind::RedisLike,
    })
}

fn spawn_redis_process(command: &mut Command, kind: EngineKind) -> Result<Child> {
    command
        .spawn()
        .with_context(|| format!("spawn redis-like engine failed for {}", kind.display()))
}

async fn fetch_redis_server_version(endpoint: &str, kind: EngineKind) -> Result<String> {
    let redis_url = format!("redis://{endpoint}/");
    let client = redis::Client::open(redis_url.as_str())
        .with_context(|| format!("open redis-like client {endpoint}"))?;
    let mut conn = client
        .get_multiplexed_async_connection()
        .await
        .context("redis-like version connection failed")?;
    let server_info: String = redis::cmd("INFO")
        .arg("server")
        .query_async(&mut conn)
        .await
        .context("redis-like INFO server failed")?;
    redis_version_from_info(server_info.as_str(), kind)
}

async fn validate_external_redis_aof(endpoint: &str) -> Result<()> {
    let redis_url = format!("redis://{endpoint}/");
    let client = redis::Client::open(redis_url.as_str())
        .with_context(|| format!("open Redis AOF client {endpoint}"))?;
    let mut conn = client
        .get_multiplexed_async_connection()
        .await
        .context("Redis AOF configuration connection failed")?;
    let appendonly: Vec<String> = redis::cmd("CONFIG")
        .arg("GET")
        .arg("appendonly")
        .query_async(&mut conn)
        .await
        .context("Redis AOF CONFIG GET appendonly failed")?;
    let appendfsync: Vec<String> = redis::cmd("CONFIG")
        .arg("GET")
        .arg("appendfsync")
        .query_async(&mut conn)
        .await
        .context("Redis AOF CONFIG GET appendfsync failed")?;
    validate_redis_aof_values(
        redis_config_value(&appendonly, "appendonly")?,
        redis_config_value(&appendfsync, "appendfsync")?,
    )
}

fn redis_config_value<'a>(response: &'a [String], key: &str) -> Result<&'a str> {
    response
        .chunks_exact(2)
        .find_map(|pair| (pair[0] == key).then_some(pair[1].as_str()))
        .with_context(|| format!("Redis CONFIG GET {key} returned no value"))
}

fn validate_redis_aof_values(appendonly: &str, appendfsync: &str) -> Result<()> {
    if appendonly != "yes" {
        bail!("Redis AOF contract requires appendonly=yes, got {appendonly}");
    }
    if appendfsync != "always" {
        bail!("Redis durable ACK contract requires appendfsync=always, got {appendfsync}");
    }
    Ok(())
}

fn redis_version_from_info(server_info: &str, kind: EngineKind) -> Result<String> {
    let preferred_keys: &[&str] = match kind {
        EngineKind::Valkey => &["valkey_version", "redis_version"],
        EngineKind::Dragonfly => &["dragonfly_version", "redis_version"],
        _ => &["redis_version"],
    };
    for key in preferred_keys {
        if let Some(value) = parse_info_value(server_info, key) {
            return Ok(value.to_string());
        }
    }
    bail!(
        "{} INFO server did not expose a recognized version",
        kind.display()
    )
}

fn parse_info_value<'a>(raw: &'a str, key: &str) -> Option<&'a str> {
    raw.lines().find_map(|line| {
        let (candidate, value) = line.trim().split_once(':')?;
        if candidate == key {
            Some(value.trim())
        } else {
            None
        }
    })
}

fn build_redis_command(
    flavor: RedisFlavor,
    host: &str,
    port: u16,
    data_dir: &Path,
) -> Result<(String, Vec<String>)> {
    match flavor {
        RedisFlavor::RedisMemory => {
            let bin = configured_binary("REDIS_BIN", "redis-server");
            Ok((
                bin,
                vec![
                    String::from("--bind"),
                    host.to_string(),
                    String::from("--port"),
                    port.to_string(),
                    String::from("--save"),
                    String::from(""),
                    String::from("--appendonly"),
                    String::from("no"),
                    String::from("--protected-mode"),
                    String::from("no"),
                    String::from("--dir"),
                    data_dir.to_string_lossy().to_string(),
                ],
            ))
        }
        RedisFlavor::RedisAof => {
            let bin = configured_binary("REDIS_BIN", "redis-server");
            Ok((
                bin,
                vec![
                    String::from("--bind"),
                    host.to_string(),
                    String::from("--port"),
                    port.to_string(),
                    String::from("--save"),
                    String::from(""),
                    String::from("--appendonly"),
                    String::from("yes"),
                    String::from("--appendfsync"),
                    String::from("always"),
                    String::from("--protected-mode"),
                    String::from("no"),
                    String::from("--dir"),
                    data_dir.to_string_lossy().to_string(),
                ],
            ))
        }
        RedisFlavor::Dragonfly => {
            let bin = configured_binary("DRAGONFLY_BIN", "dragonfly");
            Ok((
                bin,
                vec![
                    String::from("--bind"),
                    host.to_string(),
                    String::from("--port"),
                    port.to_string(),
                    String::from("--dbfilename"),
                    data_dir.join("dragonfly.rdb").to_string_lossy().to_string(),
                ],
            ))
        }
        RedisFlavor::Keydb => {
            let bin = configured_binary("KEYDB_BIN", "keydb-server");
            Ok((
                bin,
                vec![
                    String::from("--bind"),
                    host.to_string(),
                    String::from("--port"),
                    port.to_string(),
                    String::from("--save"),
                    String::from(""),
                    String::from("--appendonly"),
                    String::from("no"),
                    String::from("--protected-mode"),
                    String::from("no"),
                    String::from("--dir"),
                    data_dir.to_string_lossy().to_string(),
                ],
            ))
        }
        RedisFlavor::Valkey => {
            let bin = configured_binary("VALKEY_BIN", "valkey-server");
            Ok((
                bin,
                vec![
                    String::from("--bind"),
                    host.to_string(),
                    String::from("--port"),
                    port.to_string(),
                    String::from("--save"),
                    String::from(""),
                    String::from("--appendonly"),
                    String::from("no"),
                    String::from("--protected-mode"),
                    String::from("no"),
                    String::from("--dir"),
                    data_dir.to_string_lossy().to_string(),
                ],
            ))
        }
    }
}

fn configured_binary(env_name: &str, fallback: &str) -> String {
    #[cfg(test)]
    if let Some(binary) = TEST_REDIS_BINARY
        .lock()
        .expect("test Redis binary lock poisoned")
        .clone()
    {
        return binary;
    }
    configured_binary_value(std::env::var_os(env_name), fallback)
}

fn configured_binary_value(value: Option<std::ffi::OsString>, fallback: &str) -> String {
    match value {
        Some(value) => value.to_string_lossy().into_owned(),
        None => fallback.to_string(),
    }
}

fn split_host_port(bind_addr: &str) -> Result<(&str, u16)> {
    let (host, port_raw) = bind_addr
        .split_once(':')
        .with_context(|| format!("invalid host:port: {bind_addr}"))?;
    let port = port_raw.parse::<u16>()?;
    Ok((host, port))
}

async fn wait_ultrakv_ready(endpoint: &str) -> Result<()> {
    wait_ultrakv_ready_with(endpoint, 100, Duration::from_millis(50)).await
}

async fn wait_targeted_ultrakv_ready(endpoint: &str, target: EngineTarget) -> Result<()> {
    let mut last_error = String::new();
    for _ in 0..100 {
        match EngineKvClient::connect(endpoint, target).await {
            Ok(mut client) => {
                if client.ping().await.is_ok() {
                    return Ok(());
                }
            }
            Err(error) => last_error = error.to_string(),
        }
        sleep(Duration::from_millis(50)).await;
    }
    bail!("targeted ultrakv did not become ready: {endpoint}; last_error={last_error}");
}

async fn wait_ultrakv_ready_with(
    endpoint: &str,
    attempts: usize,
    retry_delay: Duration,
) -> Result<()> {
    let mut last_error = String::new();
    for _ in 0..attempts {
        match KvClient::connect(endpoint).await {
            Ok(mut client) => {
                if client.ping().await.is_ok() {
                    return Ok(());
                }
            }
            Err(err) => {
                last_error = err.to_string();
            }
        }
        sleep(retry_delay).await;
    }
    bail!("ultrakv did not become ready: {endpoint}; last_error={last_error}");
}

async fn wait_redis_ready(endpoint: &str) -> Result<()> {
    wait_redis_ready_with(endpoint, 100, Duration::from_millis(50)).await
}

async fn wait_redis_ready_with(
    endpoint: &str,
    attempts: usize,
    retry_delay: Duration,
) -> Result<()> {
    let redis_url = format!("redis://{endpoint}/");
    let mut last_error = String::new();
    for _ in 0..attempts {
        match redis::Client::open(redis_url.as_str()) {
            Ok(client) => match client.get_multiplexed_async_connection().await {
                Ok(mut conn) => {
                    let pong: Result<String, _> = redis::cmd("PING").query_async(&mut conn).await;
                    if let Ok(value) = pong
                        && value.eq_ignore_ascii_case("pong")
                    {
                        return Ok(());
                    }
                }
                Err(err) => {
                    last_error = err.to_string();
                }
            },
            Err(err) => {
                last_error = err.to_string();
            }
        }
        sleep(retry_delay).await;
    }
    bail!("redis-like engine did not become ready: {endpoint}; last_error={last_error}");
}

fn reserve_local_addr_with_faults(faults: &impl EngineFaults) -> Result<String> {
    let bind_result = TcpListener::bind("127.0.0.1:0").context("reserve port failed");
    let listener = faults.resolve(EngineStage::ReserveBind, bind_result)?;
    let address_result = listener.local_addr().map_err(Into::into);
    let addr = faults.resolve(EngineStage::ReserveAddress, address_result)?;
    Ok(format!("127.0.0.1:{}", addr.port()))
}

fn detect_disk_device_with_faults(path: &Path, faults: &impl EngineFaults) -> Result<String> {
    let command_result = run_disk_command("df", path);
    let output = faults.resolve(EngineStage::DiskCommand, command_result)?;
    if !output.status.success() {
        bail!("df command failed for {}", path.display());
    }
    let utf8_result = String::from_utf8(output.stdout).map_err(Into::into);
    let stdout = faults.resolve(EngineStage::DiskUtf8, utf8_result)?;
    let mut lines = stdout.lines();
    let _ = lines.next();
    let data_line_result = lines.next().context("df output missing data line");
    let data_line = faults.resolve(EngineStage::DiskDataLine, data_line_result)?;
    let source_result = data_line
        .split_whitespace()
        .next()
        .context("df output missing source column");
    let source = faults.resolve(EngineStage::DiskSource, source_result)?;

    let device_name = source.trim_start_matches("/dev/");
    Ok(device_name.to_string())
}

fn run_disk_command(program: &str, path: &Path) -> Result<std::process::Output> {
    std::process::Command::new(program)
        .arg("-P")
        .arg(path)
        .output()
        .with_context(|| format!("df failed for {}", path.display()))
}

struct UltraKvConnection {
    client: KvClient,
    class: StorageClass,
}

#[async_trait]
impl EngineConnection for UltraKvConnection {
    async fn set(&mut self, key: &[u8], value: &[u8], ttl_ms: Option<u64>) -> Result<()> {
        self.client
            .set(
                Bytes::copy_from_slice(key),
                Bytes::copy_from_slice(value),
                ttl_ms,
                self.class,
            )
            .await
            .context("ultrakv set failed")
    }

    async fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let value = self
            .client
            .get(Bytes::copy_from_slice(key))
            .await
            .context("ultrakv get failed")?;
        Ok(value.map(|bytes| bytes.to_vec()))
    }

    async fn del(&mut self, key: &[u8]) -> Result<bool> {
        self.client
            .del(Bytes::copy_from_slice(key))
            .await
            .context("ultrakv del failed")
    }
}

struct SharedNothingConnection {
    client: ShardedKvClient,
}

struct TargetedUltraKvConnection {
    client: EngineKvClient,
    requests: Vec<EngineRequest>,
    protocol_responses: Vec<EngineResponse>,
}

#[async_trait]
impl EngineConnection for TargetedUltraKvConnection {
    async fn set(&mut self, key: &[u8], value: &[u8], ttl_ms: Option<u64>) -> Result<()> {
        self.client
            .set(
                Bytes::copy_from_slice(key),
                Bytes::copy_from_slice(value),
                ttl_ms,
            )
            .await
            .context("targeted HOT set failed")
    }

    async fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let value = self
            .client
            .get(Bytes::copy_from_slice(key))
            .await
            .context("targeted HOT get failed")?;
        Ok(value.map(|bytes| bytes.to_vec()))
    }

    async fn del(&mut self, key: &[u8]) -> Result<bool> {
        self.client
            .del(Bytes::copy_from_slice(key))
            .await
            .context("targeted HOT del failed")
    }

    fn supports_pipeline(&self) -> bool {
        true
    }

    async fn execute_pipeline(
        &mut self,
        operations: &[EngineBatchOperation<'_>],
        responses: &mut Vec<EngineBatchResponse>,
    ) -> Result<()> {
        self.requests.clear();
        self.requests.reserve(operations.len());
        for operation in operations {
            self.requests.push(match operation {
                EngineBatchOperation::Set { key, value, ttl_ms } => EngineRequest::Set {
                    key: Bytes::copy_from_slice(key),
                    value: Bytes::copy_from_slice(value),
                    ttl_ms: *ttl_ms,
                },
                EngineBatchOperation::Get { key } => EngineRequest::Get {
                    key: Bytes::copy_from_slice(key),
                },
                EngineBatchOperation::Del { key } => EngineRequest::Del {
                    key: Bytes::copy_from_slice(key),
                },
            });
        }
        self.client
            .execute_pipeline(&self.requests, &mut self.protocol_responses)
            .await
            .context("targeted HOT v2 pipeline failed")?;
        if self.protocol_responses.len() != operations.len() {
            bail!(
                "targeted HOT v2 pipeline returned {} responses for {} operations",
                self.protocol_responses.len(),
                operations.len()
            );
        }

        responses.clear();
        responses.reserve(operations.len());
        for (operation, response) in operations.iter().zip(self.protocol_responses.drain(..)) {
            responses.push(map_targeted_pipeline_response(operation, response)?);
        }
        Ok(())
    }
}

fn map_targeted_pipeline_response(
    operation: &EngineBatchOperation<'_>,
    response: EngineResponse,
) -> Result<EngineBatchResponse> {
    match (operation, response) {
        (EngineBatchOperation::Set { .. }, EngineResponse::Ack) => Ok(EngineBatchResponse::Ack),
        (EngineBatchOperation::Get { .. }, EngineResponse::Value { value }) => Ok(
            EngineBatchResponse::Value(value.map(|value| value.to_vec())),
        ),
        (EngineBatchOperation::Del { .. }, EngineResponse::Deleted { existed }) => {
            Ok(EngineBatchResponse::Deleted(existed))
        }
        (_, EngineResponse::Error { code, message }) => {
            bail!("targeted HOT remote error {}: {message}", code.as_u16())
        }
        (operation, response) => bail!(
            "targeted HOT returned response {response:?} for pipeline operation {operation:?}"
        ),
    }
}

#[async_trait]
impl EngineConnection for SharedNothingConnection {
    async fn set(&mut self, key: &[u8], value: &[u8], ttl_ms: Option<u64>) -> Result<()> {
        self.client
            .set(
                Bytes::copy_from_slice(key),
                Bytes::copy_from_slice(value),
                ttl_ms,
                StorageClass::Hot,
            )
            .await
            .context("shared-nothing ultrakv set failed")
    }

    async fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let value = self
            .client
            .get(Bytes::copy_from_slice(key))
            .await
            .context("shared-nothing ultrakv get failed")?;
        Ok(value.map(|bytes| bytes.to_vec()))
    }

    async fn del(&mut self, key: &[u8]) -> Result<bool> {
        self.client
            .del(Bytes::copy_from_slice(key))
            .await
            .context("shared-nothing ultrakv del failed")
    }
}

struct TargetedSharedNothingConnection {
    client: ShardedEngineKvClient,
}

#[async_trait]
impl EngineConnection for TargetedSharedNothingConnection {
    async fn set(&mut self, key: &[u8], value: &[u8], ttl_ms: Option<u64>) -> Result<()> {
        self.client
            .set(
                Bytes::copy_from_slice(key),
                Bytes::copy_from_slice(value),
                ttl_ms,
            )
            .await
            .context("targeted shared-nothing set failed")
    }

    async fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let value = self
            .client
            .get(Bytes::copy_from_slice(key))
            .await
            .context("targeted shared-nothing get failed")?;
        Ok(value.map(|bytes| bytes.to_vec()))
    }

    async fn del(&mut self, key: &[u8]) -> Result<bool> {
        self.client
            .del(Bytes::copy_from_slice(key))
            .await
            .context("targeted shared-nothing del failed")
    }
}

struct RedisLikeConnection {
    conn: redis::aio::MultiplexedConnection,
    pipeline: redis::Pipeline,
}

#[async_trait]
impl EngineConnection for RedisLikeConnection {
    async fn set(&mut self, key: &[u8], value: &[u8], ttl_ms: Option<u64>) -> Result<()> {
        match ttl_ms {
            Some(ttl) => {
                let _: String = redis::cmd("PSETEX")
                    .arg(key)
                    .arg(ttl)
                    .arg(value)
                    .query_async(&mut self.conn)
                    .await
                    .context("redis psetex failed")?;
            }
            None => {
                let _: String = redis::cmd("SET")
                    .arg(key)
                    .arg(value)
                    .query_async(&mut self.conn)
                    .await
                    .context("redis set failed")?;
            }
        }
        Ok(())
    }

    async fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let value: Option<Vec<u8>> = self.conn.get(key).await.context("redis get failed")?;
        Ok(value)
    }

    async fn del(&mut self, key: &[u8]) -> Result<bool> {
        let deleted: u64 = self.conn.del(key).await.context("redis del failed")?;
        Ok(deleted > 0)
    }

    fn supports_pipeline(&self) -> bool {
        true
    }

    async fn execute_pipeline(
        &mut self,
        operations: &[EngineBatchOperation<'_>],
        responses: &mut Vec<EngineBatchResponse>,
    ) -> Result<()> {
        self.pipeline.clear();
        for operation in operations {
            match operation {
                EngineBatchOperation::Set { key, value, ttl_ms } => match ttl_ms {
                    Some(ttl_ms) => {
                        self.pipeline.cmd("PSETEX").arg(key).arg(ttl_ms).arg(value);
                    }
                    None => {
                        self.pipeline.cmd("SET").arg(key).arg(value);
                    }
                },
                EngineBatchOperation::Get { key } => {
                    self.pipeline.cmd("GET").arg(key);
                }
                EngineBatchOperation::Del { key } => {
                    self.pipeline.cmd("DEL").arg(key);
                }
            }
        }
        let raw_responses: Vec<redis::Value> = self
            .pipeline
            .query_async(&mut self.conn)
            .await
            .context("RESP pipeline failed")?;
        if raw_responses.len() != operations.len() {
            bail!(
                "RESP pipeline returned {} responses for {} operations",
                raw_responses.len(),
                operations.len()
            );
        }

        responses.clear();
        responses.reserve(operations.len());
        for (operation, raw_response) in operations.iter().zip(raw_responses.iter()) {
            let response = match operation {
                EngineBatchOperation::Set { .. } => {
                    let acknowledgement = redis::from_redis_value::<String>(raw_response)
                        .context("decode RESP SET pipeline response")?;
                    if acknowledgement != "OK" {
                        bail!("RESP SET pipeline returned `{acknowledgement}` instead of OK");
                    }
                    EngineBatchResponse::Ack
                }
                EngineBatchOperation::Get { .. } => EngineBatchResponse::Value(
                    redis::from_redis_value::<Option<Vec<u8>>>(raw_response)
                        .context("decode RESP GET pipeline response")?,
                ),
                EngineBatchOperation::Del { .. } => {
                    let deleted = redis::from_redis_value::<u64>(raw_response)
                        .context("decode RESP DEL pipeline response")?;
                    EngineBatchResponse::Deleted(deleted > 0)
                }
            };
            responses.push(response);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]
    use std::collections::HashMap;
    use std::fs;
    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt;
    use std::path::Path;
    use std::process::Stdio;
    use std::sync::Arc;

    use anyhow::Context;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::process::Command;
    use tokio::sync::Mutex;
    use tokio::task::JoinHandle;

    use super::{
        BackendKind, EngineBatchOperation, EngineBatchResponse, EngineFaults, EngineStage,
        NoEngineFaults, RedisFlavor, StartedEngine, TEST_REDIS_BINARY, TEST_REDIS_OVERRIDE_SERIAL,
        accumulate_detailed_stats, benchmark_ram_capacity, build_redis_command,
        configured_binary_value, detect_disk_device_with_faults, fetch_redis_server_version,
        parse_info_value, parse_redis_info, redis_config_value, redis_version_from_info,
        reserve_local_addr_with_faults, reserve_local_addrs, resolve_ultrakv_binary_from,
        resolve_ultrakv_binary_with_faults, run_disk_command, spawn_redis_process, split_host_port,
        start_engine, start_external_redis_like_with_faults, start_redis_like_with_faults,
        start_ultrakv_with_faults, validate_redis_aof_values, wait_redis_ready_with,
        wait_ultrakv_ready_with,
    };
    use crate::benchmark_framework::model::{EngineKind, ScenarioKind};
    use crate::bootstrap::config::ServerConfig;
    use crate::bootstrap::wiring::{AppWiring, build_app};
    use crate::domain::entities::storage::StorageClass;
    use crate::interfaces::dto::messages::DetailedEngineStats;
    use crate::interfaces::tcp::TcpKvServer;

    struct FakeRespServer {
        addr: String,
        task: JoinHandle<()>,
    }

    struct InjectedEngineFault(EngineStage);

    #[test]
    fn ram_benchmark_capacity_covers_keyspace_and_shard_skew() {
        assert_eq!(
            benchmark_ram_capacity(ScenarioKind::Get, 100).expect("GET capacity"),
            110
        );
        assert_eq!(
            benchmark_ram_capacity(ScenarioKind::Put, 100).expect("PUT capacity"),
            220
        );
        assert_eq!(
            benchmark_ram_capacity(ScenarioKind::Mixed70_30, 100).expect("mixed capacity"),
            330
        );
        assert!(benchmark_ram_capacity(ScenarioKind::Get, 0).is_err());
        assert!(benchmark_ram_capacity(ScenarioKind::Put, usize::MAX).is_err());
        assert!(benchmark_ram_capacity(ScenarioKind::Get, usize::MAX).is_err());
    }

    #[test]
    fn shared_nothing_addresses_are_unique_and_counters_aggregate_by_semantics() {
        let addresses = reserve_local_addrs(4).expect("reserve shard addresses");
        let unique = addresses.iter().collect::<std::collections::HashSet<_>>();
        assert_eq!(unique.len(), 4);

        let mut counters = crate::benchmark_framework::model::EngineCounters::default();
        let stats = DetailedEngineStats {
            hits: 2,
            disk_queue_depth_max: 7,
            wal_flush_time_max_us: 11,
            cache_items: 3,
            items: 3,
            ..DetailedEngineStats::default()
        };
        accumulate_detailed_stats(&mut counters, stats);
        accumulate_detailed_stats(&mut counters, stats);
        assert_eq!(counters.cache_hits, 4);
        assert_eq!(counters.disk_queue_depth_max, 7);
        assert_eq!(counters.wal_flush_time_max_us, 11);
        assert_eq!(counters.cache_items, 6);
        assert_eq!(counters.items, 6);
    }

    impl EngineFaults for InjectedEngineFault {
        fn check(&self, stage: EngineStage) -> anyhow::Result<()> {
            if self.0 == stage {
                anyhow::bail!("injected {stage:?} failure");
            }
            Ok(())
        }
    }

    impl FakeRespServer {
        async fn start() -> Result<Self, Box<dyn std::error::Error>> {
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let addr = listener.local_addr()?.to_string();
            let values = Arc::new(Mutex::new(HashMap::<Vec<u8>, Vec<u8>>::new()));
            let task = tokio::spawn(async move {
                loop {
                    let Ok((stream, _)) = listener.accept().await else {
                        return;
                    };
                    let values = values.clone();
                    tokio::spawn(async move {
                        let (mut reader, mut writer) = stream.into_split();
                        let mut pending = Vec::<u8>::new();
                        let mut chunk = [0u8; 4096];
                        loop {
                            let Ok(read) = reader.read(&mut chunk).await else {
                                return;
                            };
                            if read == 0 {
                                return;
                            }
                            pending.extend_from_slice(&chunk[..read]);
                            while let Some((parts, consumed)) = decode_resp_command(&pending) {
                                pending.drain(..consumed);
                                let response = handle_resp_command(&parts, &values).await;
                                if writer.write_all(&response).await.is_err() {
                                    return;
                                }
                            }
                        }
                    });
                }
            });
            Ok(Self { addr, task })
        }
    }

    impl Drop for FakeRespServer {
        fn drop(&mut self) {
            self.task.abort();
        }
    }

    async fn rejecting_resp_server() -> Result<FakeRespServer, Box<dyn std::error::Error>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?.to_string();
        let task = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    return;
                };
                tokio::spawn(async move {
                    let mut pending = Vec::<u8>::new();
                    let mut chunk = [0u8; 4_096];
                    loop {
                        let Ok(read) = stream.read(&mut chunk).await else {
                            return;
                        };
                        if read == 0 {
                            return;
                        }
                        pending.extend_from_slice(&chunk[..read]);
                        while let Some((parts, consumed)) = decode_resp_command(&pending) {
                            pending.drain(..consumed);
                            let command = parts
                                .first()
                                .map(|part| part.to_ascii_uppercase())
                                .unwrap_or_default();
                            let response = if command == b"PING" {
                                b"+PONG\r\n".as_slice()
                            } else if command == b"CLIENT" {
                                b"+OK\r\n".as_slice()
                            } else {
                                b"-ERR injected command failure\r\n".as_slice()
                            };
                            if stream.write_all(response).await.is_err() {
                                return;
                            }
                        }
                    }
                });
            }
        });
        Ok(FakeRespServer { addr, task })
    }

    struct RedisBinaryOverride {
        _serial: std::sync::MutexGuard<'static, ()>,
    }

    impl RedisBinaryOverride {
        fn install(path: &Path) -> Self {
            let serial = TEST_REDIS_OVERRIDE_SERIAL
                .lock()
                .expect("test Redis override serialization lock poisoned");
            *TEST_REDIS_BINARY
                .lock()
                .expect("test Redis binary lock poisoned") = Some(path.to_string_lossy().into());
            Self { _serial: serial }
        }
    }

    impl Drop for RedisBinaryOverride {
        fn drop(&mut self) {
            *TEST_REDIS_BINARY
                .lock()
                .expect("test Redis binary lock poisoned") = None;
        }
    }

    #[cfg(unix)]
    fn write_fake_redis_binary(directory: &Path) -> std::io::Result<std::path::PathBuf> {
        let path = directory.join("redis-compatible-fixture.py");
        fs::write(
            &path,
            r##"#!/usr/bin/env python3
import socket
import sys
import threading

args = sys.argv[1:]
port = int(args[args.index("--port") + 1])

def bulk(payload):
    return b"$" + str(len(payload)).encode() + b"\r\n" + payload + b"\r\n"

def serve(connection):
    stream = connection.makefile("rwb", buffering=0)
    while True:
        first = stream.readline()
        if not first:
            return
        count = int(first[1:-2])
        parts = []
        for _ in range(count):
            length = int(stream.readline()[1:-2])
            parts.append(stream.read(length))
            stream.read(2)
        command = parts[0].upper()
        if command == b"PING":
            response = b"+PONG\r\n"
        elif command == b"CLIENT":
            response = b"+OK\r\n"
        elif command == b"INFO":
            response = bulk(
                b"# Server\r\nredis_version:8.8.0\r\n"
                b"valkey_version:9.1.1\r\ndragonfly_version:1.38.0\r\n"
                b"keyspace_hits:0\r\nkeyspace_misses:0\r\nevicted_keys:0\r\n"
            )
        elif command in (b"FLUSHALL", b"SET", b"PSETEX"):
            response = b"+OK\r\n"
        elif command == b"GET":
            response = b"$-1\r\n"
        elif command == b"DEL":
            response = b":0\r\n"
        else:
            response = b"-ERR unsupported fixture command\r\n"
        stream.write(response)

listener = socket.socket()
listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
listener.bind(("127.0.0.1", port))
listener.listen()
while True:
    connection, _ = listener.accept()
    threading.Thread(target=serve, args=(connection,), daemon=True).start()
"##,
        )?;
        let mut permissions = fs::metadata(&path)?.permissions();
        permissions.set_mode(0o700);
        fs::set_permissions(&path, permissions)?;
        Ok(path)
    }

    fn decode_resp_command(input: &[u8]) -> Option<(Vec<Vec<u8>>, usize)> {
        if input.first().copied()? != b'*' {
            return None;
        }
        let (count_line, mut cursor) = resp_line(input, 1)?;
        let count = std::str::from_utf8(count_line)
            .ok()?
            .parse::<usize>()
            .ok()?;
        let mut parts = Vec::with_capacity(count);
        for _ in 0..count {
            if input.get(cursor).copied()? != b'$' {
                return None;
            }
            let (length_line, data_start) = resp_line(input, cursor + 1)?;
            let length = std::str::from_utf8(length_line)
                .ok()?
                .parse::<usize>()
                .ok()?;
            let data_end = data_start.checked_add(length)?;
            if input.get(data_end..data_end + 2)? != b"\r\n" {
                return None;
            }
            parts.push(input.get(data_start..data_end)?.to_vec());
            cursor = data_end + 2;
        }
        Some((parts, cursor))
    }

    fn resp_line(input: &[u8], start: usize) -> Option<(&[u8], usize)> {
        let end = input
            .get(start..)?
            .windows(2)
            .position(|window| window == b"\r\n")?
            .checked_add(start)?;
        Some((input.get(start..end)?, end + 2))
    }

    async fn handle_resp_command(
        parts: &[Vec<u8>],
        values: &Mutex<HashMap<Vec<u8>, Vec<u8>>>,
    ) -> Vec<u8> {
        let command = parts
            .first()
            .map(|part| String::from_utf8_lossy(part).to_ascii_uppercase())
            .unwrap_or_default();
        match command.as_str() {
            "PING" => b"+PONG\r\n".to_vec(),
            "CLIENT" => b"+OK\r\n".to_vec(),
            "CONFIG"
                if parts.get(1).is_some_and(|part| part.eq_ignore_ascii_case(b"get"))
                    && parts
                        .get(2)
                        .is_some_and(|part| part.eq_ignore_ascii_case(b"appendonly")) =>
            {
                resp_array(&[b"appendonly", b"yes"])
            }
            "CONFIG"
                if parts.get(1).is_some_and(|part| part.eq_ignore_ascii_case(b"get"))
                    && parts
                        .get(2)
                        .is_some_and(|part| part.eq_ignore_ascii_case(b"appendfsync")) =>
            {
                resp_array(&[b"appendfsync", b"always"])
            }
            "INFO" if parts.get(1).is_some_and(|part| part.eq_ignore_ascii_case(b"server")) => {
                resp_bulk(
                    b"# Server\r\nredis_version:8.8.0\r\nvalkey_version:9.1.1\r\ndisabled:0\r\ndragonfly_version:1.38.0\r\n",
                )
            }
            "INFO" => resp_bulk(
                b"# Stats\r\nkeyspace_hits:12\r\nkeyspace_misses:3\r\nevicted_keys:2\r\n",
            ),
            "FLUSHALL" => {
                values.lock().await.clear();
                b"+OK\r\n".to_vec()
            }
            "SET" if parts.len() >= 3 => {
                values
                    .lock()
                    .await
                    .insert(parts[1].clone(), parts[2].clone());
                b"+OK\r\n".to_vec()
            }
            "PSETEX" if parts.len() >= 4 => {
                values
                    .lock()
                    .await
                    .insert(parts[1].clone(), parts[3].clone());
                b"+OK\r\n".to_vec()
            }
            "GET" if parts.len() >= 2 => match values.lock().await.get(&parts[1]).cloned() {
                Some(value) => resp_bulk(&value),
                None => b"$-1\r\n".to_vec(),
            },
            "DEL" if parts.len() >= 2 => {
                let removed = values.lock().await.remove(&parts[1]).is_some();
                format!(":{}\r\n", u8::from(removed)).into_bytes()
            }
            _ => b"-ERR unsupported test command\r\n".to_vec(),
        }
    }

    fn resp_bulk(value: &[u8]) -> Vec<u8> {
        let mut response = format!("${}\r\n", value.len()).into_bytes();
        response.extend_from_slice(value);
        response.extend_from_slice(b"\r\n");
        response
    }

    fn resp_array(values: &[&[u8]]) -> Vec<u8> {
        let mut response = format!("*{}\r\n", values.len()).into_bytes();
        for value in values {
            response.extend_from_slice(&resp_bulk(value));
        }
        response
    }

    struct RunningServer {
        _dir: tempfile::TempDir,
        app: AppWiring,
        task: tokio::task::JoinHandle<std::io::Result<()>>,
        addr: String,
    }

    impl RunningServer {
        async fn start() -> Result<Self, Box<dyn std::error::Error>> {
            let dir = tempfile::tempdir()?;
            let config = ServerConfig {
                bind_addr: "127.0.0.1:0".to_string(),
                data_path: dir.path().join("engine-test.log"),
                ttl_sweep_interval_ms: 250,
                ttl_sweep_chunk_size: 64,
                max_key_bytes: 64 * 1024,
                max_value_bytes: 4 * 1024 * 1024,
                max_ttl_ms: 365 * 24 * 60 * 60 * 1_000,
                tcp_max_connections: 32,
                tcp_max_frame_bytes: 8 * 1024 * 1024,
                tcp_idle_timeout_ms: 5_000,
                tcp_io_timeout_ms: 5_000,
                shutdown_grace_ms: 5_000,
                tcp_v2_pipeline_max_ops: 64,
                tcp_v2_pipeline_max_bytes: 16 * 1024 * 1024,
                tcp_v2_pipeline_max_micros: 1_000,
                tcp_busy_poll_micros: 0,
                cache_max_entries: 32,
                cache_memory_limit_bytes: u64::MAX,
                cache_eviction_batch_size: 8,
                cache_eviction_sample_size: 16,
                cache_promotion_read_threshold: 2,
                warm_pipeline: crate::WarmPipelineConfig::default(),
                bitcask_write_backend: Default::default(),
                bitcask_max_segment_bytes: 4 * 1024 * 1024,
                bitcask_compaction_min_stale_ratio: 0.35,
                bitcask_compaction_min_stale_bytes: 64 * 1024,
                bitcask_compaction_check_interval_ms: 1_000,
                bitcask_wal_sync_every_n_writes: 1,
                bitcask_wal_sync_max_interval_ms: 1,
                bitcask_read_buffer_count: 8,
                bitcask_read_buffer_bytes: 4_268_032,
                bitcask_read_buffer_alignment: 4_096,
                bitcask_read_buffer_acquire_timeout_ms: 50,
                metrics_enabled: true,
                rust_log: "error".to_string(),
            };
            let app = build_app(&config)?;
            let server = TcpKvServer::bind(&config.bind_addr, app.use_case.clone()).await?;
            let addr = server.local_addr()?.to_string();
            let task = tokio::spawn(async move { server.run().await });
            Ok(Self {
                _dir: dir,
                app,
                task,
                addr,
            })
        }
    }

    impl Drop for RunningServer {
        fn drop(&mut self) {
            self.task.abort();
            self.app.ttl_sweeper.abort();
            self.app.wal_flusher.abort();
        }
    }

    #[test]
    fn redis_info_parsers_ignore_unknown_and_malformed_fields() {
        let raw = "\
# Stats
keyspace_hits:12
keyspace_misses: 3
evicted_keys:2
unknown:99
malformed
keyspace_hits:not-a-number
";
        let counters = parse_redis_info(raw);
        assert_eq!(counters.keyspace_hits, 12);
        assert_eq!(counters.keyspace_misses, 3);
        assert_eq!(counters.evicted_keys, 2);

        let server = "redis_version:8.8.0\r\nvalkey_version: 9.1.1\r\nbroken";
        assert_eq!(parse_info_value(server, "redis_version"), Some("8.8.0"));
        assert_eq!(parse_info_value(server, "valkey_version"), Some("9.1.1"));
        assert_eq!(parse_info_value(server, "unknown"), None);
    }

    #[test]
    fn every_redis_flavor_builds_an_explicit_local_command() {
        let temp = tempfile::tempdir().expect("temporary engine directory");
        let cases = [
            (RedisFlavor::RedisMemory, "no", false),
            (RedisFlavor::RedisAof, "yes", true),
            (RedisFlavor::Keydb, "no", false),
            (RedisFlavor::Valkey, "no", false),
        ];

        for (flavor, append_only, every_second) in cases {
            let (binary, args) =
                build_redis_command(flavor, "127.0.0.1", 6380, temp.path()).expect("command");
            assert!(!binary.is_empty());
            assert_eq!(arg_value(&args, "--bind"), Some("127.0.0.1"));
            assert_eq!(arg_value(&args, "--port"), Some("6380"));
            assert_eq!(arg_value(&args, "--appendonly"), Some(append_only));
            assert_eq!(
                arg_value(&args, "--appendfsync") == Some("always"),
                every_second
            );
            assert_eq!(
                arg_value(&args, "--dir"),
                Some(temp.path().to_string_lossy().as_ref())
            );
        }

        let (binary, args) =
            build_redis_command(RedisFlavor::Dragonfly, "127.0.0.1", 6381, temp.path())
                .expect("Dragonfly command");
        assert!(!binary.is_empty());
        assert_eq!(arg_value(&args, "--bind"), Some("127.0.0.1"));
        assert_eq!(arg_value(&args, "--port"), Some("6381"));
        assert_eq!(
            arg_value(&args, "--dbfilename"),
            Some(temp.path().join("dragonfly.rdb").to_string_lossy().as_ref())
        );

        assert_eq!(
            configured_binary_value(Some(std::ffi::OsString::from("custom")), "fallback"),
            "custom"
        );
        assert_eq!(configured_binary_value(None, "fallback"), "fallback");
    }

    #[test]
    fn redis_aof_contract_requires_appendonly_and_synchronous_fsync() {
        assert!(validate_redis_aof_values("yes", "always").is_ok());
        assert!(
            validate_redis_aof_values("no", "always")
                .expect_err("disabled AOF must fail")
                .to_string()
                .contains("appendonly=yes")
        );
        assert!(
            validate_redis_aof_values("yes", "everysec")
                .expect_err("asynchronous fsync must fail")
                .to_string()
                .contains("appendfsync=always")
        );

        let response = vec![
            "appendonly".to_string(),
            "yes".to_string(),
            "appendfsync".to_string(),
            "always".to_string(),
        ];
        assert_eq!(
            redis_config_value(&response, "appendfsync").expect("configured fsync"),
            "always"
        );
        assert!(redis_config_value(&response, "missing").is_err());
    }

    #[test]
    fn address_and_device_helpers_validate_inputs() {
        assert_eq!(
            split_host_port("127.0.0.1:6380").expect("valid endpoint"),
            ("127.0.0.1", 6380)
        );
        assert!(split_host_port("missing-port").is_err());
        assert!(split_host_port("127.0.0.1:not-a-port").is_err());

        let reserved =
            reserve_local_addr_with_faults(&NoEngineFaults).expect("reserve local address");
        let (host, port) = split_host_port(reserved.as_str()).expect("reserved endpoint");
        assert_eq!(host, "127.0.0.1");
        assert!(port > 0);

        let temp = tempfile::tempdir().expect("temporary device path");
        assert!(
            !detect_disk_device_with_faults(temp.path(), &NoEngineFaults)
                .expect("mounted device")
                .is_empty()
        );
        assert!(
            detect_disk_device_with_faults(
                Path::new("/definitely/missing/ultrakv"),
                &NoEngineFaults,
            )
            .is_err()
        );
        assert!(run_disk_command("ultrakv-command-that-does-not-exist", temp.path()).is_err());

        let binary = resolve_ultrakv_binary_with_faults(&NoEngineFaults).expect("UltraKV binary");
        assert!(binary.is_file());

        let configured = temp.path().join("configured-ultra-kv");
        fs::write(&configured, b"binary").expect("configured binary");
        assert_eq!(
            resolve_ultrakv_binary_from(
                Some(configured.clone()),
                temp.path().join("ignored-current")
            ),
            configured
        );
        let named_current = temp.path().join("ultra-kv");
        assert_eq!(
            resolve_ultrakv_binary_from(
                Some(temp.path().join("missing-configured")),
                named_current.clone()
            ),
            named_current
        );

        let debug_dir = temp.path().join("target").join("debug");
        let deps_dir = debug_dir.join("deps");
        fs::create_dir_all(&deps_dir).expect("deps directory");
        let sibling = debug_dir.join("ultra-kv");
        fs::write(&sibling, b"binary").expect("sibling binary");
        assert_eq!(
            resolve_ultrakv_binary_from(None, deps_dir.join("unit-test")),
            sibling
        );
        fs::remove_file(&sibling).expect("remove sibling fixture");
        let fallback = deps_dir.join("unit-test");
        assert_eq!(
            resolve_ultrakv_binary_from(None, fallback.clone()),
            fallback
        );
        let relative_fallback = std::path::PathBuf::from("unit-test-binary");
        assert_eq!(
            resolve_ultrakv_binary_from(None, relative_fallback.clone()),
            relative_fallback
        );

        assert_eq!(
            redis_version_from_info("valkey_version:9.1.1", EngineKind::Valkey)
                .expect("Valkey version"),
            "9.1.1"
        );
        assert_eq!(
            redis_version_from_info("redis_version:8.8.0", EngineKind::Dragonfly)
                .expect("Redis-compatible fallback"),
            "8.8.0"
        );
        assert!(
            redis_version_from_info("role:master", EngineKind::RedisMemory)
                .expect_err("missing version")
                .to_string()
                .contains("recognized version")
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn engine_startup_boundaries_propagate_every_injected_failure()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp = tempfile::tempdir()?;

        for stage in [EngineStage::ReserveBind, EngineStage::ReserveAddress] {
            assert!(reserve_local_addr_with_faults(&InjectedEngineFault(stage)).is_err());
        }
        assert!(
            resolve_ultrakv_binary_with_faults(&InjectedEngineFault(
                EngineStage::ResolveCurrentExe
            ))
            .is_err()
        );
        for stage in [
            EngineStage::DiskCommand,
            EngineStage::DiskUtf8,
            EngineStage::DiskDataLine,
            EngineStage::DiskSource,
        ] {
            assert!(
                detect_disk_device_with_faults(temp.path(), &InjectedEngineFault(stage)).is_err()
            );
        }

        for stage in [
            EngineStage::ReserveBind,
            EngineStage::ReserveAddress,
            EngineStage::DataDirectory,
            EngineStage::ResolveCurrentExe,
            EngineStage::ApplyEnvironment,
            EngineStage::Spawn,
            EngineStage::Ready,
            EngineStage::DiskCommand,
            EngineStage::DiskUtf8,
            EngineStage::DiskDataLine,
            EngineStage::DiskSource,
        ] {
            let root = temp.path().join(format!("ultrakv-{stage:?}"));
            fs::create_dir_all(&root)?;
            assert!(
                start_ultrakv_with_faults(
                    EngineKind::UltraKvRam,
                    &root,
                    StorageClass::Hot,
                    32,
                    &InjectedEngineFault(stage),
                )
                .await
                .is_err(),
                "UltraKV stage {stage:?} must fail"
            );
        }

        let resp = FakeRespServer::start().await?;
        let external_root = temp.path().join("external");
        fs::create_dir_all(&external_root)?;
        assert!(
            start_external_redis_like_with_faults(
                EngineKind::RedisMemory,
                &external_root,
                resp.addr.as_str(),
                Some(std::process::id()),
                &InjectedEngineFault(EngineStage::ExternalVersion),
            )
            .await
            .is_err()
        );

        let fixture = write_fake_redis_binary(temp.path())?;
        let _override = RedisBinaryOverride::install(&fixture);
        for stage in [
            EngineStage::ReserveBind,
            EngineStage::ReserveAddress,
            EngineStage::SplitAddress,
            EngineStage::DataDirectory,
            EngineStage::BuildCommand,
            EngineStage::Spawn,
            EngineStage::Ready,
            EngineStage::LocalVersion,
            EngineStage::DiskCommand,
            EngineStage::DiskUtf8,
            EngineStage::DiskDataLine,
            EngineStage::DiskSource,
        ] {
            let root = temp.path().join(format!("redis-{stage:?}"));
            fs::create_dir_all(&root)?;
            assert!(
                start_redis_like_with_faults(
                    EngineKind::RedisMemory,
                    &root,
                    RedisFlavor::RedisMemory,
                    &InjectedEngineFault(stage),
                )
                .await
                .is_err(),
                "Redis stage {stage:?} must fail"
            );
        }

        let server = RunningServer::start().await?;
        let engine = StartedEngine {
            kind: EngineKind::UltraKvRam,
            name: "fault fixture".into(),
            version: "test".into(),
            protocol: "UltraKV Native/Wincode".into(),
            endpoint: server.addr.clone(),
            data_dir: temp.path().to_path_buf(),
            disk_device: String::new(),
            child: None,
            monitored_pid: None,
            backend: BackendKind::UltraKv {
                class: StorageClass::Hot,
            },
        };
        assert!(
            engine
                .fetch_engine_counters_with_faults(&InjectedEngineFault(
                    EngineStage::CounterConnect
                ))
                .await
                .is_err()
        );
        Ok(())
    }

    #[tokio::test]
    async fn engine_setup_and_connection_errors_keep_actionable_context()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp = tempfile::tempdir().expect("temporary engine root");
        let blocked = temp.path().join("blocked");
        fs::write(&blocked, b"not a directory").expect("blocked root fixture");
        assert!(
            start_engine(
                EngineKind::UltraKvRam,
                &blocked,
                None,
                None,
                ScenarioKind::Get,
                1,
            )
            .await
            .expect_err("blocked engine directory")
            .to_string()
            .contains("create engine dir")
        );

        let mut command = Command::new("ultrakv-command-that-does-not-exist");
        assert!(
            spawn_redis_process(&mut command, EngineKind::RedisMemory)
                .expect_err("missing Redis binary")
                .to_string()
                .contains("spawn redis-like engine failed")
        );

        let invalid_ultrakv = StartedEngine {
            kind: EngineKind::UltraKvRam,
            name: "invalid-ultrakv".to_string(),
            version: "test".to_string(),
            protocol: "test".to_string(),
            endpoint: "127.0.0.1:notaport".to_string(),
            data_dir: temp.path().to_path_buf(),
            disk_device: String::new(),
            child: None,
            monitored_pid: None,
            backend: BackendKind::UltraKv {
                class: StorageClass::Hot,
            },
        };
        assert!(
            invalid_ultrakv
                .connect()
                .await
                .err()
                .expect("invalid UltraKV endpoint")
                .to_string()
                .contains("connect ultrakv client")
        );

        let invalid_redis = StartedEngine {
            kind: EngineKind::RedisMemory,
            name: "invalid-redis".to_string(),
            version: "test".to_string(),
            protocol: "RESP".to_string(),
            endpoint: "127.0.0.1:notaport".to_string(),
            data_dir: temp.path().to_path_buf(),
            disk_device: String::new(),
            child: None,
            monitored_pid: None,
            backend: BackendKind::RedisLike,
        };
        assert!(
            invalid_redis
                .connect()
                .await
                .err()
                .expect("invalid Redis endpoint")
                .to_string()
                .contains("open redis client")
        );
        assert!(
            invalid_redis
                .reset_state()
                .await
                .expect_err("invalid Redis reset endpoint")
                .to_string()
                .contains("open redis client")
        );
        assert!(invalid_redis.fetch_engine_counters().await.is_err());
        assert!(
            fetch_redis_server_version("127.0.0.1:notaport", EngineKind::RedisMemory)
                .await
                .expect_err("invalid Redis version endpoint")
                .to_string()
                .contains("open redis-like client")
        );

        let unavailable_redis = StartedEngine {
            endpoint: "127.0.0.1:1".to_string(),
            ..invalid_redis
        };
        assert!(
            unavailable_redis
                .connect()
                .await
                .err()
                .expect("unavailable Redis connection")
                .to_string()
                .contains("multiplexed connection failed")
        );
        assert!(unavailable_redis.fetch_engine_counters().await.is_err());
        assert!(
            unavailable_redis
                .reset_state()
                .await
                .expect_err("unavailable Redis reset")
                .to_string()
                .contains("multiplexed connection failed")
        );
        assert!(
            fetch_redis_server_version("127.0.0.1:1", EngineKind::RedisMemory)
                .await
                .expect_err("unavailable version endpoint")
                .to_string()
                .contains("version connection failed")
        );

        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = listener.local_addr()?.to_string();
        let close_after_accept = tokio::spawn(async move {
            let _ = listener.accept().await;
        });
        let ping_failure = StartedEngine {
            endpoint,
            backend: BackendKind::UltraKv {
                class: StorageClass::Hot,
            },
            ..unavailable_redis
        };
        assert!(
            ping_failure
                .connect()
                .await
                .err()
                .expect("closed UltraKV PING")
                .to_string()
                .contains("ultrakv ping failed")
        );
        close_after_accept.await?;

        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = listener.local_addr()?.to_string();
        let close_after_accept = tokio::spawn(async move {
            let _ = listener.accept().await;
        });
        let counter_failure = StartedEngine {
            endpoint,
            backend: BackendKind::UltraKv {
                class: StorageClass::Hot,
            },
            ..ping_failure
        };
        assert!(counter_failure.fetch_engine_counters().await.is_err());
        close_after_accept.await?;

        let rejecting = rejecting_resp_server().await?;
        let rejected_commands = StartedEngine {
            endpoint: rejecting.addr.clone(),
            backend: BackendKind::RedisLike,
            ..counter_failure
        };
        assert!(
            rejected_commands
                .fetch_engine_counters()
                .await
                .expect_err("INFO stats rejection")
                .to_string()
                .contains("redis INFO stats failed")
        );
        assert!(
            rejected_commands
                .reset_state()
                .await
                .expect_err("FLUSHALL rejection")
                .to_string()
                .contains("redis FLUSHALL failed")
        );
        assert!(
            fetch_redis_server_version(&rejecting.addr, EngineKind::RedisMemory)
                .await
                .expect_err("INFO server rejection")
                .to_string()
                .contains("redis-like INFO server failed")
        );

        assert!(
            wait_ultrakv_ready_with("127.0.0.1:1", 1, std::time::Duration::ZERO)
                .await
                .expect_err("unavailable UltraKV")
                .to_string()
                .contains("did not become ready")
        );
        assert!(
            wait_redis_ready_with("127.0.0.1:1", 1, std::time::Duration::ZERO)
                .await
                .expect_err("unavailable Redis")
                .to_string()
                .contains("did not become ready")
        );
        assert!(
            wait_redis_ready_with("127.0.0.1:notaport", 1, std::time::Duration::ZERO)
                .await
                .expect_err("malformed Redis endpoint")
                .to_string()
                .contains("did not become ready")
        );

        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = listener.local_addr()?.to_string();
        let close_after_accept = tokio::spawn(async move {
            let _ = listener.accept().await;
        });
        assert!(
            wait_ultrakv_ready_with(&endpoint, 1, std::time::Duration::ZERO)
                .await
                .expect_err("accepted connection with failed PING")
                .to_string()
                .contains("did not become ready")
        );
        close_after_accept.await?;

        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = listener.local_addr()?.to_string();
        let non_pong = tokio::spawn(async move {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            let mut request = [0_u8; 4_096];
            let mut pending = Vec::new();
            loop {
                let Ok(read) = stream.read(&mut request).await else {
                    return;
                };
                if read == 0 {
                    return;
                }
                pending.extend_from_slice(&request[..read]);
                while let Some((_parts, consumed)) = decode_resp_command(&pending) {
                    pending.drain(..consumed);
                    if stream.write_all(b"+NOT_PONG\r\n").await.is_err() {
                        return;
                    }
                }
            }
        });
        assert!(
            wait_redis_ready_with(&endpoint, 1, std::time::Duration::ZERO)
                .await
                .expect_err("non-PONG Redis response")
                .to_string()
                .contains("did not become ready")
        );
        non_pong.abort();

        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = listener.local_addr()?.to_string();
        let ping_error = tokio::spawn(async move {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            let mut request = [0_u8; 4_096];
            let mut pending = Vec::new();
            loop {
                let Ok(read) = stream.read(&mut request).await else {
                    return;
                };
                if read == 0 {
                    return;
                }
                pending.extend_from_slice(&request[..read]);
                while let Some((_parts, consumed)) = decode_resp_command(&pending) {
                    pending.drain(..consumed);
                    if stream
                        .write_all(b"-ERR injected ping failure\r\n")
                        .await
                        .is_err()
                    {
                        return;
                    }
                }
            }
        });
        assert!(
            wait_redis_ready_with(&endpoint, 1, std::time::Duration::ZERO)
                .await
                .expect_err("Redis PING error")
                .to_string()
                .contains("did not become ready")
        );
        ping_error.abort();
        Ok(())
    }

    #[tokio::test]
    async fn ultrakv_engine_connection_exposes_operations_and_detailed_counters()
    -> Result<(), Box<dyn std::error::Error>> {
        let server = RunningServer::start().await?;
        let engine = StartedEngine {
            kind: EngineKind::UltraKvRam,
            name: EngineKind::UltraKvRam.display().to_string(),
            version: env!("CARGO_PKG_VERSION").to_string(),
            protocol: "UltraKV Native/Wincode".to_string(),
            endpoint: server.addr.clone(),
            data_dir: server._dir.path().to_path_buf(),
            disk_device: String::new(),
            child: None,
            monitored_pid: Some(std::process::id()),
            backend: BackendKind::UltraKv {
                class: StorageClass::Hot,
            },
        };

        assert_eq!(engine.pid(), Some(std::process::id()));
        engine.reset_state().await?;
        let mut connection = engine.connect().await?;
        connection.set(b"key", b"value", None).await?;
        assert_eq!(connection.get(b"key").await?, Some(b"value".to_vec()));

        let counters = engine.fetch_engine_counters().await?;
        assert!(counters.cache_hits >= 1);
        assert_eq!(counters.items, 1);
        assert!(connection.del(b"key").await?);
        assert!(!connection.del(b"key").await?);
        engine.stop().await?;
        Ok(())
    }

    #[tokio::test]
    async fn stop_terminates_an_owned_child_and_pid_prefers_it() {
        let child = Command::new("sleep")
            .arg("30")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn child fixture");
        let child_pid = child.id().expect("child PID");
        let engine = StartedEngine {
            kind: EngineKind::UltraKvRam,
            name: "fixture".to_string(),
            version: "test".to_string(),
            protocol: "test".to_string(),
            endpoint: "127.0.0.1:1".to_string(),
            data_dir: Path::new("/tmp").to_path_buf(),
            disk_device: String::new(),
            child: Some(child),
            monitored_pid: Some(std::process::id()),
            backend: BackendKind::UltraKv {
                class: StorageClass::Hot,
            },
        };

        assert_eq!(engine.pid(), Some(child_pid));
        engine.stop().await.expect("stop child");
        assert!(!Path::new(format!("/proc/{child_pid}").as_str()).exists());
    }

    #[tokio::test]
    async fn external_engine_start_requires_a_live_host_pid() {
        let temp = tempfile::tempdir().expect("temporary engine root");
        for kind in [
            EngineKind::RedisMemory,
            EngineKind::RedisAof,
            EngineKind::Dragonfly,
            EngineKind::Valkey,
        ] {
            let error = start_engine(
                kind,
                temp.path(),
                Some("127.0.0.1:1"),
                None,
                ScenarioKind::Get,
                16,
            )
            .await
            .expect_err("missing external PID");
            assert!(error.to_string().contains("host PID is required"));
        }

        let error = start_engine(
            EngineKind::RedisMemory,
            temp.path(),
            Some("127.0.0.1:1"),
            Some(u32::MAX),
            ScenarioKind::Eviction,
            1,
        )
        .await
        .expect_err("dead external PID");
        assert!(error.to_string().contains("is not running"));

        let error = start_engine(
            EngineKind::RedisMemory,
            temp.path(),
            Some("127.0.0.1:1"),
            Some(std::process::id()),
            ScenarioKind::Get,
            1,
        )
        .await
        .expect_err("live PID with unavailable endpoint");
        assert!(error.to_string().contains("did not become ready"));

        let ultrakv_data = temp.path().join("ultrakv_ram").join("data");
        fs::create_dir_all(ultrakv_data.parent().expect("UltraKV engine directory"))
            .expect("create UltraKV engine directory");
        fs::write(&ultrakv_data, b"occupied").expect("occupied UltraKV data path");
        assert!(
            start_engine(
                EngineKind::UltraKvRam,
                temp.path(),
                None,
                None,
                ScenarioKind::Get,
                1,
            )
            .await
            .is_err()
        );

        let redis_data = temp.path().join("redis_memory").join("data");
        fs::create_dir_all(redis_data.parent().expect("Redis engine directory"))
            .expect("create Redis engine directory");
        fs::write(&redis_data, b"occupied").expect("occupied Redis data path");
        assert!(
            start_engine(
                EngineKind::RedisMemory,
                temp.path(),
                None,
                None,
                ScenarioKind::Get,
                1,
            )
            .await
            .is_err()
        );

        let server = FakeRespServer::start().await.expect("healthy RESP fixture");
        let valkey_data = temp.path().join("valkey").join("data");
        fs::create_dir_all(valkey_data.parent().expect("Valkey engine directory"))
            .expect("create Valkey engine directory");
        fs::write(&valkey_data, b"occupied").expect("occupied Valkey data path");
        assert!(
            start_engine(
                EngineKind::Valkey,
                temp.path(),
                Some(&server.addr),
                Some(std::process::id()),
                ScenarioKind::Get,
                1,
            )
            .await
            .is_err()
        );
    }

    #[tokio::test]
    async fn external_redis_engines_expose_resp_operations_versions_and_counters()
    -> Result<(), Box<dyn std::error::Error>> {
        let server = FakeRespServer::start().await?;
        let temp = tempfile::tempdir()?;
        let cases = [
            (EngineKind::RedisMemory, "8.8.0"),
            (EngineKind::RedisAof, "8.8.0"),
            (EngineKind::Valkey, "9.1.1"),
            (EngineKind::Dragonfly, "1.38.0"),
        ];

        for (kind, expected_version) in cases {
            let engine = start_engine(
                kind,
                temp.path(),
                Some(server.addr.as_str()),
                Some(std::process::id()),
                ScenarioKind::Mixed70_30,
                2,
            )
            .await?;
            assert_eq!(engine.version, expected_version);
            assert_eq!(engine.protocol, "RESP");
            assert_eq!(engine.pid(), Some(std::process::id()));

            engine.reset_state().await?;
            let mut connection = engine.connect().await?;
            assert_eq!(connection.get(b"missing").await?, None);
            connection.set(b"plain", b"value", None).await?;
            connection.set(b"ttl", b"expiring", Some(1_000)).await?;
            assert_eq!(connection.get(b"plain").await?, Some(b"value".to_vec()));
            assert_eq!(connection.get(b"ttl").await?, Some(b"expiring".to_vec()));
            assert!(connection.del(b"plain").await?);
            assert!(!connection.del(b"plain").await?);
            assert!(connection.supports_pipeline());
            let operations = [
                EngineBatchOperation::Set {
                    key: b"pipeline",
                    value: b"value",
                    ttl_ms: None,
                },
                EngineBatchOperation::Get { key: b"pipeline" },
                EngineBatchOperation::Del { key: b"pipeline" },
            ];
            let mut responses = Vec::new();
            connection
                .execute_pipeline(&operations, &mut responses)
                .await?;
            assert_eq!(
                responses,
                vec![
                    EngineBatchResponse::Ack,
                    EngineBatchResponse::Value(Some(b"value".to_vec())),
                    EngineBatchResponse::Deleted(true),
                ]
            );

            let counters = engine.fetch_engine_counters().await?;
            assert_eq!(counters.cache_hits, 12);
            assert_eq!(counters.cache_misses, 3);
            assert_eq!(counters.evictions, 2);
            engine.stop().await?;
        }
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn every_local_engine_variant_starts_connects_and_stops()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp = tempfile::tempdir()?;

        for kind in [
            EngineKind::UltraKvRam,
            EngineKind::UltraKvRamSharedNothing,
            EngineKind::UltraKvBitcask,
            EngineKind::UltraKvBitcaskPersistent,
            EngineKind::UltraKvDisk,
            EngineKind::UltraKvHybrid,
            EngineKind::UltraKvPersistent,
        ] {
            let scenario = if kind == EngineKind::UltraKvHybrid {
                ScenarioKind::Eviction
            } else {
                ScenarioKind::Get
            };
            let dataset_size = if kind == EngineKind::UltraKvRamSharedNothing {
                64
            } else {
                2
            };
            let engine = start_engine(kind, temp.path(), None, None, scenario, dataset_size)
                .await
                .with_context(|| format!("start local engine {}", kind.id()))?;
            assert_eq!(engine.kind, kind);
            assert!(engine.pid().is_some());
            assert_eq!(engine.protocol, "UltraKV Native/Wincode");
            let mut connection = engine.connect().await?;
            connection.set(b"owned", b"value", None).await?;
            assert_eq!(connection.get(b"owned").await?, Some(b"value".to_vec()));
            if kind == EngineKind::UltraKvRamSharedNothing {
                for index in 0..32 {
                    let key = format!("shared-key-{index}");
                    connection.set(key.as_bytes(), b"value", None).await?;
                    assert_eq!(
                        connection.get(key.as_bytes()).await?,
                        Some(b"value".to_vec())
                    );
                }
                assert_eq!(engine.fetch_engine_counters().await?.items, 33);
            }
            engine.stop().await?;
        }

        let fixture = write_fake_redis_binary(temp.path())?;
        let _override = RedisBinaryOverride::install(&fixture);
        for (kind, version) in [
            (EngineKind::RedisMemory, "8.8.0"),
            (EngineKind::RedisAof, "8.8.0"),
            (EngineKind::Dragonfly, "1.38.0"),
            (EngineKind::Keydb, "8.8.0"),
            (EngineKind::Valkey, "9.1.1"),
        ] {
            let engine = start_engine(kind, temp.path(), None, None, ScenarioKind::Get, 2).await?;
            assert_eq!(engine.version, version);
            assert!(engine.pid().is_some());
            assert_eq!(engine.protocol, "RESP");
            engine.stop().await?;
        }
        Ok(())
    }

    fn arg_value<'a>(args: &'a [String], name: &str) -> Option<&'a str> {
        args.windows(2)
            .find(|pair| pair[0] == name)
            .map(|pair| pair[1].as_str())
    }
}
