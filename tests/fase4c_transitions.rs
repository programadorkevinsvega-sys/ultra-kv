use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use tempfile::tempdir;
use ultra_kv::application::use_cases::HybridCacheConfig;
use ultra_kv::domain::entities::storage::StorageClass;
use ultra_kv::domain::ports::cache_repository::CacheRepository;
use ultra_kv::domain::ports::disk_repository::DiskRepository;
use ultra_kv::domain::services::{DefaultStoragePolicy, StoragePolicy};
use ultra_kv::infrastructure::disk::{BitcaskDiskRepository, DiskWarmBatchSink};
use ultra_kv::infrastructure::memory::DashMapCacheRepository;
use ultra_kv::{KvResult, KvUseCase, WarmPipeline, WarmPipelineConfig};

const CLASSES: [StorageClass; 4] = [
    StorageClass::Hot,
    StorageClass::Warm,
    StorageClass::Cold,
    StorageClass::Persistent,
];

struct Components {
    use_case: Arc<KvUseCase>,
    cache: Arc<DashMapCacheRepository>,
    disk: Arc<BitcaskDiskRepository>,
    pipeline: Arc<WarmPipeline>,
}

fn pipeline_config() -> WarmPipelineConfig {
    WarmPipelineConfig {
        worker_threads: 2,
        queue_capacity: 64,
        enqueue_timeout_ms: 100,
        persistence_timeout_ms: 2_000,
        batch_max_ops: 1,
        batch_max_bytes: 4 * 1024,
        batch_min_ms: 1,
        batch_max_ms: 1,
        max_retries: 1,
        retry_base_ms: 1,
        retry_max_ms: 2,
    }
}

fn build(path: &std::path::Path) -> KvResult<Components> {
    let cache = Arc::new(DashMapCacheRepository::new());
    let disk = Arc::new(BitcaskDiskRepository::open(path)?);
    let disk_port: Arc<dyn DiskRepository> = disk.clone();
    let pipeline = Arc::new(WarmPipeline::start(
        pipeline_config(),
        Arc::new(DiskWarmBatchSink::new(Arc::clone(&disk_port))),
    )?);
    let policy: Arc<dyn StoragePolicy> = Arc::new(DefaultStoragePolicy);
    let use_case = Arc::new(KvUseCase::new_with_config_and_pipeline(
        cache.clone(),
        disk_port,
        policy,
        HybridCacheConfig {
            cache_max_entries: 128,
            cache_memory_limit_bytes: u64::MAX,
            eviction_batch_size: 16,
            eviction_sample_size: 32,
            promotion_read_threshold: 2,
        },
        Arc::clone(&pipeline),
    )?);
    Ok(Components {
        use_case,
        cache,
        disk,
        pipeline,
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn all_sixteen_class_transitions_end_in_the_declared_placement() -> KvResult<()> {
    for source in CLASSES {
        for target in CLASSES {
            let directory = tempdir()?;
            let components = build(&directory.path().join("matrix.data"))?;
            let key = Bytes::from(format!("{source:?}-to-{target:?}"));
            let value = Bytes::from_static(b"transition-value");

            components
                .use_case
                .set(key.clone(), value.clone(), None, source)
                .await?;
            assert!(
                components.use_case.set_policy(&key, target).await?,
                "transition {source:?} -> {target:?} did not find its source"
            );
            assert_eq!(components.use_case.get(&key).await?, Some(value.clone()));

            components
                .use_case
                .shutdown_storage(Duration::from_secs(2))
                .await?;

            let cached = components.cache.peek(&key);
            let persisted = components.disk.get_record(&key).await?;
            match target {
                StorageClass::Hot => {
                    assert_eq!(cached.as_ref().map(|record| record.class), Some(target));
                    assert!(persisted.is_none());
                }
                StorageClass::Warm => {
                    assert_eq!(cached.as_ref().map(|record| record.class), Some(target));
                    assert_eq!(persisted.as_ref().map(|record| record.class), Some(target));
                }
                StorageClass::Cold | StorageClass::Persistent => {
                    assert!(cached.is_none());
                    assert_eq!(persisted.as_ref().map(|record| record.class), Some(target));
                }
            }

            let metrics = components.pipeline.metrics();
            assert_eq!(metrics.active_admissions, 0);
            assert_eq!(metrics.worker_starts, metrics.worker_stops);
            assert_eq!(metrics.drains_completed, 1);
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_obeys_each_class_contract_and_never_resurrects_warm() -> KvResult<()> {
    for class in CLASSES {
        let directory = tempdir()?;
        let components = build(&directory.path().join("delete.data"))?;
        let key = Bytes::from(format!("delete-{class:?}"));
        components
            .use_case
            .set(key.clone(), Bytes::from_static(b"value"), None, class)
            .await?;
        let before = components.disk.telemetry();

        assert!(components.use_case.delete(&key).await?);
        assert_eq!(components.use_case.get(&key).await?, None);
        if class == StorageClass::Hot {
            let after = components.disk.telemetry();
            assert_eq!(after.bytes_written, before.bytes_written);
            assert_eq!(after.durable_write_count, before.durable_write_count);
        }

        components
            .use_case
            .shutdown_storage(Duration::from_secs(2))
            .await?;
        assert!(components.cache.peek(&key).is_none());
        assert!(components.disk.get_record(&key).await?.is_none());
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ttl_uses_class_durability_and_cannot_delete_a_replacement() -> KvResult<()> {
    let directory = tempdir()?;
    let components = build(&directory.path().join("ttl.data"))?;

    for class in CLASSES {
        let expired_key = Bytes::from(format!("expired-{class:?}"));
        components
            .use_case
            .set(
                expired_key.clone(),
                Bytes::from_static(b"expired"),
                Some(1),
                class,
            )
            .await?;
        assert_eq!(
            components.use_case.sweep_expired_once(u64::MAX, 64).await,
            1
        );
        assert_eq!(components.use_case.get(&expired_key).await?, None);

        let replaced_key = Bytes::from(format!("replaced-{class:?}"));
        components
            .use_case
            .set(
                replaced_key.clone(),
                Bytes::from_static(b"old"),
                Some(1),
                class,
            )
            .await?;
        components
            .use_case
            .set(
                replaced_key.clone(),
                Bytes::from_static(b"new"),
                None,
                class,
            )
            .await?;
        assert_eq!(
            components.use_case.sweep_expired_once(u64::MAX, 64).await,
            0
        );
        assert_eq!(
            components.use_case.get(&replaced_key).await?,
            Some(Bytes::from_static(b"new"))
        );
    }

    components
        .use_case
        .shutdown_storage(Duration::from_secs(2))
        .await?;
    Ok(())
}
