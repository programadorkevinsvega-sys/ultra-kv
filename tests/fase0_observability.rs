use std::{sync::Arc, time::Duration};

use bytes::Bytes;
use tempfile::tempdir;
use ultra_kv::application::use_cases::{HybridCacheConfig, KvUseCase};
use ultra_kv::application::warm_pipeline::{WarmPipeline, WarmPipelineConfig};
use ultra_kv::domain::entities::storage::StorageClass;
use ultra_kv::domain::ports::disk_repository::DiskRepository;
use ultra_kv::domain::services::{DefaultStoragePolicy, StoragePolicy};
use ultra_kv::infrastructure::disk::{BitcaskDiskRepository, BitcaskOptions, DiskWarmBatchSink};
use ultra_kv::infrastructure::memory::DashMapCacheRepository;

#[tokio::test]
async fn engine_metrics_account_for_success_miss_and_disk_io()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let cache = Arc::new(DashMapCacheRepository::new());
    let disk = Arc::new(BitcaskDiskRepository::open_with_options(
        &dir.path().join("metrics.log"),
        BitcaskOptions {
            max_segment_bytes: 4 * 1024 * 1024,
            compaction_min_stale_ratio: 1.0,
            compaction_min_stale_bytes: u64::MAX / 2,
            wal_sync_every_n_writes: 1,
            wal_sync_max_interval_ms: 1,
            ..BitcaskOptions::default()
        },
    )?);
    let policy: Arc<dyn StoragePolicy> = Arc::new(DefaultStoragePolicy);
    let disk_port = disk as Arc<dyn DiskRepository>;
    let pipeline = Arc::new(WarmPipeline::start(
        WarmPipelineConfig {
            batch_max_ops: 1,
            ..WarmPipelineConfig::default()
        },
        Arc::new(DiskWarmBatchSink::new(Arc::clone(&disk_port))),
    )?);
    let use_case = KvUseCase::new_with_config_and_pipeline(
        cache,
        disk_port,
        policy,
        HybridCacheConfig {
            cache_max_entries: 16,
            cache_memory_limit_bytes: u64::MAX,
            eviction_batch_size: 4,
            eviction_sample_size: 8,
            promotion_read_threshold: 2,
        },
        pipeline,
    )?;

    use_case
        .set(
            Bytes::from_static(b"warm"),
            Bytes::from_static(b"value"),
            None,
            StorageClass::Warm,
        )
        .await?;
    for _ in 0..1_000 {
        if use_case
            .warm_pipeline_metrics()
            .is_some_and(|metrics| metrics.persisted_ops == 1)
        {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(use_case.get(b"warm").await?.is_some());
    assert!(use_case.get(b"missing").await?.is_none());

    use_case
        .set(
            Bytes::from_static(b"cold"),
            Bytes::from_static(b"disk-value"),
            None,
            StorageClass::Cold,
        )
        .await?;
    assert!(use_case.get(b"cold").await?.is_some());
    use_case.shutdown_storage(Duration::from_secs(1)).await?;

    let stats = use_case.stats();
    assert_eq!(stats.hits, 2);
    assert_eq!(stats.misses, 1);
    assert_eq!(stats.disk_reads, 1);
    assert_eq!(stats.disk_writes, 2);
    assert!(stats.bytes_read > 0);
    assert!(stats.bytes_written > 0);
    assert!(stats.wal_flush_count >= 1);
    assert_eq!(stats.wal_pending_writes, 0);
    assert_eq!(stats.wal_sync_failure_count, 0);
    assert!(stats.segment_count >= 1);
    Ok(())
}

#[tokio::test]
async fn telemetry_counters_are_monotonic_under_concurrency()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let cache = Arc::new(DashMapCacheRepository::new());
    let disk = Arc::new(BitcaskDiskRepository::open(
        &dir.path().join("concurrent-metrics.log"),
    )?);
    let policy: Arc<dyn StoragePolicy> = Arc::new(DefaultStoragePolicy);
    let use_case = Arc::new(KvUseCase::new(cache, disk, policy)?);
    let before = use_case.stats();
    let mut workers = Vec::new();

    for worker in 0u8..8 {
        let use_case = Arc::clone(&use_case);
        workers.push(tokio::spawn(async move {
            for operation in 0u8..32 {
                let key = Bytes::from(vec![worker, operation]);
                use_case
                    .set(
                        key.clone(),
                        Bytes::from(vec![operation; 8]),
                        None,
                        StorageClass::Hot,
                    )
                    .await?;
                let _ = use_case.get(&key).await?;
            }
            Ok::<(), ultra_kv::KvError>(())
        }));
    }

    for worker in workers {
        worker.await??;
    }

    let after = use_case.stats();
    assert!(after.hits >= before.hits + 256);
    assert!(after.cache_items >= before.cache_items);
    assert!(after.items >= before.items);
    Ok(())
}
