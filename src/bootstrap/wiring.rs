use std::sync::Arc;
use std::time::Duration;

use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::debug;

use crate::application::bitcask_engine::{
    BitcaskEngine, BitcaskEngineConfig, BitcaskEngineDurability,
};
use crate::application::cold_engine::{ColdEngine, ColdEngineConfig};
use crate::application::persistent_engine::{PersistentEngine, PersistentEngineConfig};
use crate::application::use_cases::{HybridCacheConfig, KvLimits, KvUseCase};
use crate::application::warm_engine::{WarmEngine, WarmEngineConfig};
use crate::application::warm_pipeline::WarmPipeline;
use crate::bootstrap::config::ServerConfig;
use crate::domain::ports::disk_repository::{DiskRepository, WriteDurability};
use crate::domain::services::{DefaultStoragePolicy, StoragePolicy};
use crate::infrastructure::disk::{BitcaskDiskRepository, BitcaskOptions, DiskWarmBatchSink};
use crate::infrastructure::memory::DashMapCacheRepository;
use crate::shared::error::{KvError, KvResult};

pub struct AppWiring {
    pub use_case: Arc<KvUseCase>,
    pub ttl_sweeper: JoinHandle<()>,
    pub wal_flusher: JoinHandle<KvResult<()>>,
    compactor: JoinHandle<()>,
    background_shutdown: CancellationToken,
    storage_shutdown_timeout: Duration,
}

pub struct BitcaskAppWiring {
    pub engine: BitcaskEngine,
    ttl_sweeper: JoinHandle<()>,
    wal_flusher: JoinHandle<KvResult<()>>,
    compactor: JoinHandle<()>,
    background_shutdown: CancellationToken,
    storage_shutdown_timeout: Duration,
}

struct IndependentDiskBackground {
    ttl_sweeper: JoinHandle<()>,
    wal_flusher: JoinHandle<KvResult<()>>,
    compactor: JoinHandle<()>,
    shutdown: CancellationToken,
}

pub struct WarmAppWiring {
    pub engine: WarmEngine,
    background: IndependentDiskBackground,
    storage_shutdown_timeout: Duration,
}

pub struct ColdAppWiring {
    pub engine: ColdEngine,
    background: IndependentDiskBackground,
    storage_shutdown_timeout: Duration,
}

pub struct PersistentAppWiring {
    pub engine: PersistentEngine,
    background: IndependentDiskBackground,
    storage_shutdown_timeout: Duration,
}

impl IndependentDiskBackground {
    async fn shutdown(self) -> KvResult<()> {
        self.shutdown.cancel();
        let ttl_result = map_background_join(self.ttl_sweeper.await, "engine TTL sweeper");
        let wal_result = map_background_join(self.wal_flusher.await, "engine WAL flusher");
        let compaction_result = map_background_join(self.compactor.await, "engine compactor");
        ttl_result?;
        wal_result??;
        compaction_result
    }
}

impl WarmAppWiring {
    pub async fn shutdown(self) -> KvResult<()> {
        let background_result = self.background.shutdown().await;
        let engine_result = self.engine.shutdown(self.storage_shutdown_timeout).await;
        background_result?;
        engine_result
    }
}

impl ColdAppWiring {
    pub async fn shutdown(self) -> KvResult<()> {
        let background_result = self.background.shutdown().await;
        let engine_result = self.engine.shutdown(self.storage_shutdown_timeout).await;
        background_result?;
        engine_result
    }
}

impl PersistentAppWiring {
    pub async fn shutdown(self) -> KvResult<()> {
        let background_result = self.background.shutdown().await;
        let engine_result = self.engine.shutdown(self.storage_shutdown_timeout).await;
        background_result?;
        engine_result
    }
}

impl BitcaskAppWiring {
    pub async fn shutdown(self) -> KvResult<()> {
        self.background_shutdown.cancel();
        let ttl_result = map_background_join(self.ttl_sweeper.await, "BitcaskEngine TTL sweeper");
        let wal_result = map_background_join(self.wal_flusher.await, "BitcaskEngine WAL flusher");
        let compaction_result =
            map_background_join(self.compactor.await, "BitcaskEngine compactor");
        let final_sync_result = self.engine.shutdown(self.storage_shutdown_timeout).await;
        finish_shutdown(ttl_result, wal_result, compaction_result, final_sync_result)
    }
}

impl AppWiring {
    pub async fn shutdown(self) -> KvResult<()> {
        self.background_shutdown.cancel();
        let ttl_result = map_background_join(self.ttl_sweeper.await, "ttl sweeper");
        let wal_result = map_background_join(self.wal_flusher.await, "wal flusher");
        let compaction_result = map_background_join(self.compactor.await, "Bitcask compactor");
        let final_sync_result = self
            .use_case
            .shutdown_storage(self.storage_shutdown_timeout)
            .await;

        finish_shutdown(ttl_result, wal_result, compaction_result, final_sync_result)
    }
}

fn finish_shutdown(
    ttl_result: KvResult<()>,
    wal_result: KvResult<KvResult<()>>,
    compaction_result: KvResult<()>,
    final_sync_result: KvResult<()>,
) -> KvResult<()> {
    ttl_result?;
    wal_result??;
    compaction_result?;
    final_sync_result
}

fn map_background_join<T>(
    result: Result<T, tokio::task::JoinError>,
    task_name: &'static str,
) -> KvResult<T> {
    match result {
        Ok(value) => Ok(value),
        Err(error) => Err(KvError::Message(format!(
            "{task_name} failed during shutdown: {error}"
        ))),
    }
}

pub fn build_app(config: &ServerConfig) -> KvResult<AppWiring> {
    config.validate()?;
    let cache = Arc::new(DashMapCacheRepository::new());
    let disk_port = open_disk(config)?;
    let compaction_disk = Arc::clone(&disk_port);
    let policy: Arc<dyn StoragePolicy> = Arc::new(DefaultStoragePolicy);
    let hybrid_config = HybridCacheConfig {
        cache_max_entries: config.cache_max_entries,
        cache_memory_limit_bytes: config.cache_memory_limit_bytes,
        eviction_batch_size: config.cache_eviction_batch_size,
        eviction_sample_size: config.cache_eviction_sample_size,
        promotion_read_threshold: config.cache_promotion_read_threshold,
    };

    let limits = KvLimits {
        max_key_bytes: config.max_key_bytes,
        max_value_bytes: config.max_value_bytes,
        max_ttl_ms: config.max_ttl_ms,
    };
    let warm_sink = Arc::new(DiskWarmBatchSink::new(Arc::clone(&disk_port)));
    let warm_pipeline = Arc::new(WarmPipeline::start_validated_with_metrics(
        config.warm_pipeline,
        warm_sink,
        config.metrics_enabled,
    ));
    // ServerConfig already validated these exact use-case values.
    let use_case = Arc::new(KvUseCase::from_validated_config_with_metrics(
        cache,
        disk_port,
        policy,
        hybrid_config,
        limits,
        Some(warm_pipeline),
        config.metrics_enabled,
    ));

    let background_shutdown = CancellationToken::new();
    let ttl_sweeper = use_case.clone().start_ttl_sweeper_until(
        Duration::from_millis(config.ttl_sweep_interval_ms),
        config.ttl_sweep_chunk_size,
        background_shutdown.clone(),
    );
    let wal_flusher = tokio::spawn(run_wal_flusher(
        Arc::clone(&use_case),
        Duration::from_millis(config.bitcask_wal_sync_max_interval_ms),
        background_shutdown.clone(),
    ));
    let compactor = tokio::spawn(run_bitcask_compactor(
        compaction_disk,
        Duration::from_millis(config.bitcask_compaction_check_interval_ms),
        background_shutdown.clone(),
    ));

    Ok(AppWiring {
        use_case,
        ttl_sweeper,
        wal_flusher,
        compactor,
        background_shutdown,
        storage_shutdown_timeout: Duration::from_millis(config.shutdown_grace_ms),
    })
}

pub fn build_bitcask_app(
    config: &ServerConfig,
    durability: BitcaskEngineDurability,
) -> KvResult<BitcaskAppWiring> {
    config.validate()?;
    let disk = open_disk(config)?;
    let warm_sink = Arc::new(DiskWarmBatchSink::with_durability(
        Arc::clone(&disk),
        durability.write_durability(),
    ));
    let write_pipeline = Arc::new(WarmPipeline::start_validated_with_metrics(
        config.warm_pipeline,
        warm_sink,
        config.metrics_enabled,
    ));
    let engine = BitcaskEngine::new_with_pipeline(
        Arc::clone(&disk),
        BitcaskEngineConfig {
            durability,
            max_key_bytes: config.max_key_bytes,
            max_value_bytes: config.max_value_bytes,
            max_ttl_ms: config.max_ttl_ms,
            metrics_enabled: config.metrics_enabled,
        },
        write_pipeline,
    )?;
    let background_shutdown = CancellationToken::new();
    let ttl_sweeper = tokio::spawn(run_bitcask_ttl_sweeper(
        engine.clone(),
        Duration::from_millis(config.ttl_sweep_interval_ms),
        config.ttl_sweep_chunk_size,
        background_shutdown.clone(),
    ));
    let wal_flusher = tokio::spawn(run_bitcask_wal_flusher(
        engine.clone(),
        Duration::from_millis(config.bitcask_wal_sync_max_interval_ms),
        background_shutdown.clone(),
    ));
    let compactor = tokio::spawn(run_bitcask_compactor(
        disk,
        Duration::from_millis(config.bitcask_compaction_check_interval_ms),
        background_shutdown.clone(),
    ));
    Ok(BitcaskAppWiring {
        engine,
        ttl_sweeper,
        wal_flusher,
        compactor,
        background_shutdown,
        storage_shutdown_timeout: Duration::from_millis(config.shutdown_grace_ms),
    })
}

pub fn build_warm_app(config: &ServerConfig) -> KvResult<WarmAppWiring> {
    config.validate()?;
    let disk = open_disk(config)?;
    let sink = Arc::new(DiskWarmBatchSink::with_durability(
        Arc::clone(&disk),
        WriteDurability::Eventual,
    ));
    let pipeline = Arc::new(WarmPipeline::start_validated_with_metrics(
        config.warm_pipeline,
        sink,
        config.metrics_enabled,
    ));
    let engine = WarmEngine::new(
        Arc::new(DashMapCacheRepository::new()),
        Arc::clone(&disk),
        pipeline,
        WarmEngineConfig {
            max_key_bytes: config.max_key_bytes,
            max_value_bytes: config.max_value_bytes,
            max_ttl_ms: config.max_ttl_ms,
            max_entries: config.cache_max_entries,
            max_memory_bytes: config.cache_memory_limit_bytes,
            eviction_batch_size: config.cache_eviction_batch_size,
            eviction_sample_size: config.cache_eviction_sample_size,
            metrics_enabled: config.metrics_enabled,
        },
    )?;
    let background = start_warm_background(config, engine.clone(), disk);
    Ok(WarmAppWiring {
        engine,
        background,
        storage_shutdown_timeout: Duration::from_millis(config.shutdown_grace_ms),
    })
}

pub fn build_cold_app(config: &ServerConfig) -> KvResult<ColdAppWiring> {
    config.validate()?;
    let disk = open_disk(config)?;
    let sink = Arc::new(DiskWarmBatchSink::with_durability(
        Arc::clone(&disk),
        WriteDurability::Eventual,
    ));
    let pipeline = Arc::new(WarmPipeline::start_validated_with_metrics(
        config.warm_pipeline,
        sink,
        config.metrics_enabled,
    ));
    let engine = ColdEngine::new(
        Arc::clone(&disk),
        pipeline,
        ColdEngineConfig {
            max_key_bytes: config.max_key_bytes,
            max_value_bytes: config.max_value_bytes,
            max_ttl_ms: config.max_ttl_ms,
            metrics_enabled: config.metrics_enabled,
        },
    )?;
    let background = start_cold_background(config, engine.clone(), disk);
    Ok(ColdAppWiring {
        engine,
        background,
        storage_shutdown_timeout: Duration::from_millis(config.shutdown_grace_ms),
    })
}

pub fn build_persistent_app(config: &ServerConfig) -> KvResult<PersistentAppWiring> {
    config.validate()?;
    let disk = open_disk(config)?;
    let sink = Arc::new(DiskWarmBatchSink::with_durability(
        Arc::clone(&disk),
        WriteDurability::Durable,
    ));
    let pipeline = Arc::new(WarmPipeline::start_validated_with_metrics(
        config.warm_pipeline,
        sink,
        config.metrics_enabled,
    ));
    let engine = PersistentEngine::new(
        Arc::clone(&disk),
        pipeline,
        PersistentEngineConfig {
            max_key_bytes: config.max_key_bytes,
            max_value_bytes: config.max_value_bytes,
            max_ttl_ms: config.max_ttl_ms,
            metrics_enabled: config.metrics_enabled,
        },
    )?;
    let background = start_persistent_background(config, engine.clone(), disk);
    Ok(PersistentAppWiring {
        engine,
        background,
        storage_shutdown_timeout: Duration::from_millis(config.shutdown_grace_ms),
    })
}

fn start_warm_background(
    config: &ServerConfig,
    engine: WarmEngine,
    disk: Arc<dyn DiskRepository>,
) -> IndependentDiskBackground {
    let shutdown = CancellationToken::new();
    IndependentDiskBackground {
        ttl_sweeper: tokio::spawn(run_warm_ttl_sweeper(
            engine,
            Duration::from_millis(config.ttl_sweep_interval_ms),
            config.ttl_sweep_chunk_size,
            shutdown.clone(),
        )),
        wal_flusher: tokio::spawn(run_disk_wal_flusher(
            Arc::clone(&disk),
            Duration::from_millis(config.bitcask_wal_sync_max_interval_ms),
            shutdown.clone(),
        )),
        compactor: tokio::spawn(run_bitcask_compactor(
            disk,
            Duration::from_millis(config.bitcask_compaction_check_interval_ms),
            shutdown.clone(),
        )),
        shutdown,
    }
}

fn start_cold_background(
    config: &ServerConfig,
    engine: ColdEngine,
    disk: Arc<dyn DiskRepository>,
) -> IndependentDiskBackground {
    let shutdown = CancellationToken::new();
    IndependentDiskBackground {
        ttl_sweeper: tokio::spawn(run_cold_ttl_sweeper(
            engine,
            Duration::from_millis(config.ttl_sweep_interval_ms),
            config.ttl_sweep_chunk_size,
            shutdown.clone(),
        )),
        wal_flusher: tokio::spawn(run_disk_wal_flusher(
            Arc::clone(&disk),
            Duration::from_millis(config.bitcask_wal_sync_max_interval_ms),
            shutdown.clone(),
        )),
        compactor: tokio::spawn(run_bitcask_compactor(
            disk,
            Duration::from_millis(config.bitcask_compaction_check_interval_ms),
            shutdown.clone(),
        )),
        shutdown,
    }
}

fn start_persistent_background(
    config: &ServerConfig,
    engine: PersistentEngine,
    disk: Arc<dyn DiskRepository>,
) -> IndependentDiskBackground {
    let shutdown = CancellationToken::new();
    IndependentDiskBackground {
        ttl_sweeper: tokio::spawn(run_persistent_ttl_sweeper(
            engine,
            Duration::from_millis(config.ttl_sweep_interval_ms),
            config.ttl_sweep_chunk_size,
            shutdown.clone(),
        )),
        wal_flusher: tokio::spawn(run_disk_wal_flusher(
            Arc::clone(&disk),
            Duration::from_millis(config.bitcask_wal_sync_max_interval_ms),
            shutdown.clone(),
        )),
        compactor: tokio::spawn(run_bitcask_compactor(
            disk,
            Duration::from_millis(config.bitcask_compaction_check_interval_ms),
            shutdown.clone(),
        )),
        shutdown,
    }
}

fn open_disk(config: &ServerConfig) -> KvResult<Arc<dyn DiskRepository>> {
    let disk_options = BitcaskOptions {
        max_segment_bytes: config.bitcask_max_segment_bytes,
        compaction_min_stale_ratio: config.bitcask_compaction_min_stale_ratio,
        compaction_min_stale_bytes: config.bitcask_compaction_min_stale_bytes,
        wal_sync_every_n_writes: config.bitcask_wal_sync_every_n_writes,
        wal_sync_max_interval_ms: config.bitcask_wal_sync_max_interval_ms,
        max_key_bytes: config.max_key_bytes,
        max_value_bytes: config.max_value_bytes,
        read_buffer_count: config.bitcask_read_buffer_count,
        read_buffer_bytes: config.bitcask_read_buffer_bytes,
        read_buffer_alignment: config.bitcask_read_buffer_alignment,
        read_buffer_acquire_timeout_ms: config.bitcask_read_buffer_acquire_timeout_ms,
    };
    let disk: Arc<dyn DiskRepository> = Arc::new(
        BitcaskDiskRepository::open_with_options_backend_and_metrics(
            &config.data_path,
            disk_options,
            config.bitcask_write_backend,
            config.metrics_enabled,
        )?,
    );
    Ok(disk)
}

async fn run_disk_wal_flusher(
    disk: Arc<dyn DiskRepository>,
    interval: Duration,
    shutdown: CancellationToken,
) -> KvResult<()> {
    let mut ticker = tokio::time::interval(interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    ticker.tick().await;
    loop {
        tokio::select! {
            () = shutdown.cancelled() => return Ok(()),
            _ = ticker.tick() => disk.sync().await?,
        }
    }
}

async fn run_warm_ttl_sweeper(
    engine: WarmEngine,
    interval: Duration,
    chunk_size: usize,
    shutdown: CancellationToken,
) {
    let mut ticker = tokio::time::interval(interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    ticker.tick().await;
    loop {
        tokio::select! {
            () = shutdown.cancelled() => return,
            _ = ticker.tick() => {
                let removed = engine.sweep_expired_once(chunk_size).await;
                if removed > 0 {
                    debug!(removed, "WARM TTL sweep removed expired records");
                }
            }
        }
    }
}

async fn run_cold_ttl_sweeper(
    engine: ColdEngine,
    interval: Duration,
    chunk_size: usize,
    shutdown: CancellationToken,
) {
    let mut ticker = tokio::time::interval(interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    ticker.tick().await;
    loop {
        tokio::select! {
            () = shutdown.cancelled() => return,
            _ = ticker.tick() => {
                let removed = engine.sweep_expired_once(chunk_size);
                if removed > 0 {
                    debug!(removed, "COLD TTL sweep removed expired records");
                }
            }
        }
    }
}

async fn run_persistent_ttl_sweeper(
    engine: PersistentEngine,
    interval: Duration,
    chunk_size: usize,
    shutdown: CancellationToken,
) {
    let mut ticker = tokio::time::interval(interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    ticker.tick().await;
    loop {
        tokio::select! {
            () = shutdown.cancelled() => return,
            _ = ticker.tick() => {
                let removed = engine.sweep_expired_once(chunk_size);
                if removed > 0 {
                    debug!(removed, "PERSISTENT TTL sweep removed expired records");
                }
            }
        }
    }
}

async fn run_wal_flusher(
    use_case: Arc<KvUseCase>,
    interval: Duration,
    shutdown: CancellationToken,
) -> KvResult<()> {
    let mut ticker = tokio::time::interval(interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    ticker.tick().await;
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => return Ok(()),
            _ = ticker.tick() => use_case.sync_disk().await?,
        }
    }
}

async fn run_bitcask_wal_flusher(
    engine: BitcaskEngine,
    interval: Duration,
    shutdown: CancellationToken,
) -> KvResult<()> {
    let mut ticker = tokio::time::interval(interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    ticker.tick().await;
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => return Ok(()),
            _ = ticker.tick() => engine.sync().await?,
        }
    }
}

async fn run_bitcask_compactor(
    disk: Arc<dyn DiskRepository>,
    interval: Duration,
    shutdown: CancellationToken,
) {
    let mut ticker = tokio::time::interval(interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    ticker.tick().await;
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => return,
            _ = ticker.tick() => {
                if let Err(error) = disk.compact_if_needed().await {
                    tracing::warn!(error = %error, "background Bitcask compaction failed");
                }
            },
        }
    }
}

async fn run_bitcask_ttl_sweeper(
    engine: BitcaskEngine,
    interval: Duration,
    chunk_size: usize,
    shutdown: CancellationToken,
) {
    let mut ticker = tokio::time::interval(interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    ticker.tick().await;
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => return,
            _ = ticker.tick() => {
                let removed = engine.sweep_expired_once(current_time_ms(), chunk_size);
                if removed > 0 {
                    debug!(removed, "BitcaskEngine TTL sweep removed expired records");
                }
            }
        }
    }
}

fn current_time_ms() -> u64 {
    match std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH) {
        Ok(duration) => duration.as_millis().min(u128::from(u64::MAX)) as u64,
        Err(_) => 0,
    }
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]

    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use async_trait::async_trait;
    use bytes::Bytes;
    use tokio_util::sync::CancellationToken;

    use super::{finish_shutdown, map_background_join, run_bitcask_compactor, run_wal_flusher};
    use crate::application::use_cases::KvUseCase;
    use crate::domain::entities::record::ValueRecord;
    use crate::domain::ports::disk_repository::{DiskRepository, WriteDurability};
    use crate::domain::services::DefaultStoragePolicy;
    use crate::infrastructure::memory::DashMapCacheRepository;
    use crate::shared::error::{KvError, KvResult};

    struct FailingSyncDisk {
        compactions: AtomicUsize,
    }

    #[async_trait]
    impl DiskRepository for FailingSyncDisk {
        async fn get(&self, _key: &[u8], _now_ms: u64) -> KvResult<Option<ValueRecord>> {
            Ok(None)
        }

        async fn set_with_durability(
            &self,
            _key: Bytes,
            _record: ValueRecord,
            _durability: WriteDurability,
        ) -> KvResult<()> {
            Ok(())
        }

        async fn delete_with_durability(
            &self,
            _key: &[u8],
            _durability: WriteDurability,
        ) -> KvResult<()> {
            Ok(())
        }

        async fn sync(&self) -> KvResult<()> {
            Err(KvError::Io(std::io::Error::other(
                "injected WAL sync failure",
            )))
        }

        async fn compact_if_needed(&self) -> KvResult<bool> {
            self.compactions.fetch_add(1, Ordering::Relaxed);
            Ok(false)
        }

        fn len(&self) -> usize {
            0
        }

        fn is_empty(&self) -> bool {
            true
        }
    }

    #[tokio::test]
    async fn background_join_mapping_preserves_success_and_task_identity() {
        let successful = tokio::spawn(async { 7_u8 });
        assert_eq!(
            map_background_join(successful.await, "successful task").expect("join success"),
            7
        );

        let aborted = tokio::spawn(std::future::pending::<()>());
        aborted.abort();
        let error =
            map_background_join(aborted.await, "ttl sweeper").expect_err("aborted task must fail");
        assert!(
            error
                .to_string()
                .contains("ttl sweeper failed during shutdown")
        );

        let panicked = tokio::spawn(async { panic!("wal panic fixture") });
        let error =
            map_background_join(panicked.await, "wal flusher").expect_err("panic must fail");
        assert!(
            error
                .to_string()
                .contains("wal flusher failed during shutdown")
        );

        assert!(
            finish_shutdown(
                Err(KvError::Message("TTL fixture".into())),
                Ok(Ok(())),
                Ok(()),
                Ok(()),
            )
            .is_err()
        );
        assert!(
            finish_shutdown(
                Ok(()),
                Err(KvError::Message("WAL join fixture".into())),
                Ok(()),
                Ok(()),
            )
            .is_err()
        );
        assert!(
            finish_shutdown(
                Ok(()),
                Ok(Err(KvError::Message("WAL result fixture".into()))),
                Ok(()),
                Ok(()),
            )
            .is_err()
        );
        assert!(
            finish_shutdown(
                Ok(()),
                Ok(Ok(())),
                Err(KvError::Message("compactor fixture".into())),
                Ok(()),
            )
            .is_err()
        );
        assert!(finish_shutdown(Ok(()), Ok(Ok(())), Ok(()), Ok(())).is_ok());

        let use_case = Arc::new(
            KvUseCase::new(
                Arc::new(DashMapCacheRepository::new()),
                Arc::new(FailingSyncDisk {
                    compactions: AtomicUsize::new(0),
                }),
                Arc::new(DefaultStoragePolicy),
            )
            .expect("failing sync use case"),
        );
        let error = run_wal_flusher(use_case, Duration::from_millis(1), CancellationToken::new())
            .await
            .expect_err("WAL sync must fail");
        assert!(error.to_string().contains("injected WAL sync failure"));
    }

    #[tokio::test(start_paused = true)]
    async fn background_compactor_runs_on_its_interval_and_stops_on_cancellation() {
        let repository = Arc::new(FailingSyncDisk {
            compactions: AtomicUsize::new(0),
        });
        let disk: Arc<dyn DiskRepository> = repository.clone();
        let shutdown = CancellationToken::new();
        let task = tokio::spawn(run_bitcask_compactor(
            disk,
            Duration::from_millis(10),
            shutdown.clone(),
        ));
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_millis(25)).await;
        tokio::task::yield_now().await;
        shutdown.cancel();
        task.await.expect("compactor join");
        assert!(repository.compactions.load(Ordering::Relaxed) >= 1);
    }
}
