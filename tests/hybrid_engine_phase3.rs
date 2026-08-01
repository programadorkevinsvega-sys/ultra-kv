use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use tempfile::tempdir;
use ultra_kv::application::use_cases::{HybridCacheConfig, KvUseCase};
use ultra_kv::application::warm_pipeline::{WarmPipeline, WarmPipelineConfig};
use ultra_kv::domain::entities::record::ValueRecord;
use ultra_kv::domain::entities::storage::StorageClass;
use ultra_kv::domain::ports::cache_repository::CacheRepository;
use ultra_kv::domain::ports::disk_repository::DiskRepository;
use ultra_kv::domain::services::{DefaultStoragePolicy, StoragePolicy};
use ultra_kv::infrastructure::disk::{BitcaskDiskRepository, BitcaskOptions, DiskWarmBatchSink};
use ultra_kv::infrastructure::memory::DashMapCacheRepository;
use ultra_kv::shared::error::{KvError, KvResult};

fn build_use_case(
    path: &std::path::Path,
    cache_max_entries: usize,
    promotion_read_threshold: u32,
) -> Result<Arc<KvUseCase>, Box<dyn std::error::Error>> {
    let (use_case, _, _) = build_components(
        path,
        cache_max_entries,
        promotion_read_threshold,
        BitcaskOptions {
            max_segment_bytes: 8 * 1024 * 1024,
            compaction_min_stale_ratio: 1.0,
            compaction_min_stale_bytes: u64::MAX / 2,
            wal_sync_every_n_writes: 128,
            wal_sync_max_interval_ms: 25,
            ..BitcaskOptions::default()
        },
    )?;
    Ok(use_case)
}

type HybridComponents = (
    Arc<KvUseCase>,
    Arc<DashMapCacheRepository>,
    Arc<BitcaskDiskRepository>,
);

fn build_components(
    path: &std::path::Path,
    cache_max_entries: usize,
    promotion_read_threshold: u32,
    disk_options: BitcaskOptions,
) -> Result<HybridComponents, Box<dyn std::error::Error>> {
    let cache = Arc::new(DashMapCacheRepository::new());
    let disk = Arc::new(BitcaskDiskRepository::open_with_options(
        path,
        disk_options,
    )?);
    let policy: Arc<dyn StoragePolicy> = Arc::new(DefaultStoragePolicy);
    let hybrid = HybridCacheConfig {
        cache_max_entries,
        cache_memory_limit_bytes: u64::MAX,
        eviction_batch_size: 16,
        eviction_sample_size: 64,
        promotion_read_threshold,
    };

    let disk_port: Arc<dyn DiskRepository> = disk.clone();
    let pipeline = Arc::new(WarmPipeline::start(
        WarmPipelineConfig {
            queue_capacity: 16_384,
            batch_max_ops: 1,
            ..WarmPipelineConfig::default()
        },
        Arc::new(DiskWarmBatchSink::new(Arc::clone(&disk_port))),
    )?);
    let use_case = Arc::new(KvUseCase::new_with_config_and_pipeline(
        cache.clone(),
        disk_port,
        policy,
        hybrid,
        pipeline,
    )?);
    Ok((use_case, cache, disk))
}

fn percentile_micros(sorted_values: &[u128], percentile: f64) -> u128 {
    if sorted_values.is_empty() {
        return 0;
    }
    let rank = (percentile * (sorted_values.len().saturating_sub(1) as f64)).round() as usize;
    sorted_values[rank.min(sorted_values.len().saturating_sub(1))]
}

async fn set_warm_with_backpressure(
    use_case: &KvUseCase,
    key: Bytes,
    value: Bytes,
) -> KvResult<()> {
    for _ in 0..10_000 {
        match use_case
            .set(key.clone(), value.clone(), None, StorageClass::Warm)
            .await
        {
            Ok(()) => return Ok(()),
            Err(
                KvError::CacheCapacityExhausted { .. }
                | KvError::WarmQueueFull { .. }
                | KvError::WarmEnqueueTimeout { .. },
            ) => tokio::task::yield_now().await,
            Err(err) => return Err(err),
        }
    }
    Err(KvError::Message(
        "WARM admission did not recover from bounded backpressure".to_string(),
    ))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hot_capacity_rejects_without_eviction_or_disk_writes()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let path = dir.path().join("phase3-eviction.log");
    let use_case = build_use_case(&path, 8, 3)?;

    for idx in 0..8u32 {
        let key = Bytes::from(format!("hot:{idx}"));
        let value = Bytes::from(format!("value:{idx}"));
        use_case.set(key, value, None, StorageClass::Hot).await?;
    }
    for idx in 8..200u32 {
        let key = Bytes::from(format!("hot:{idx}"));
        let value = Bytes::from(format!("value:{idx}"));
        assert!(
            use_case
                .set(key, value, None, StorageClass::Hot)
                .await
                .is_err()
        );
    }

    let stats_after_set = use_case.stats();
    assert_eq!(stats_after_set.evictions, 0);
    assert_eq!(stats_after_set.disk_writes, 0);
    assert_eq!(stats_after_set.cache_items, 8);
    assert_eq!(stats_after_set.disk_items, 0);

    for idx in 0..8u32 {
        let key = Bytes::from(format!("hot:{idx}"));
        let maybe_value = use_case.get(&key).await?;
        let value = match maybe_value {
            Some(value) => value,
            None => return Err(format!("missing key after eviction: {idx}").into()),
        };
        assert_eq!(value, Bytes::from(format!("value:{idx}")));
    }

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disk_to_ram_promotion_on_access_threshold() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let path = dir.path().join("phase3-promotion.log");
    let use_case = build_use_case(&path, 16, 3)?;

    use_case
        .set(
            Bytes::from_static(b"cold-key"),
            Bytes::from_static(b"cold-value"),
            None,
            StorageClass::Cold,
        )
        .await?;

    for read_number in 1u64..=3 {
        let maybe_value = use_case.get(b"cold-key").await?;
        let value = match maybe_value {
            Some(value) => value,
            None => return Err("cold-key missing before promotion".into()),
        };
        assert_eq!(value, Bytes::from_static(b"cold-value"));

        let stats = use_case.stats();
        if read_number < 3 {
            assert_eq!(stats.promotions, 0);
            assert_eq!(stats.cache_items, 0);
            assert_eq!(stats.disk_reads, read_number);
        } else {
            assert_eq!(stats.promotions, 1);
            assert_eq!(stats.cache_items, 1);
        }
    }

    let stats_after_threshold = use_case.stats();
    assert_eq!(stats_after_threshold.promotions, 1);
    let disk_reads_before_cached_reads = stats_after_threshold.disk_reads;

    for _ in 0..5 {
        let maybe_value = use_case.get(b"cold-key").await?;
        let value = match maybe_value {
            Some(value) => value,
            None => return Err("cold-key missing after promotion".into()),
        };
        assert_eq!(value, Bytes::from_static(b"cold-value"));
    }

    let stats_after_cached_reads = use_case.stats();
    assert_eq!(
        stats_after_cached_reads.disk_reads,
        disk_reads_before_cached_reads
    );

    Ok(())
}

#[tokio::test]
async fn stats_count_unique_logical_items_across_ram_and_disk()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let use_case = build_use_case(&dir.path().join("phase3-items.log"), 16, 3)?;

    use_case
        .set(
            Bytes::from_static(b"warm"),
            Bytes::from_static(b"one"),
            None,
            StorageClass::Warm,
        )
        .await?;
    use_case
        .set(
            Bytes::from_static(b"cold"),
            Bytes::from_static(b"two"),
            None,
            StorageClass::Cold,
        )
        .await?;
    use_case
        .set(
            Bytes::from_static(b"hot"),
            Bytes::from_static(b"three"),
            None,
            StorageClass::Hot,
        )
        .await?;

    for _ in 0..16_384 {
        if use_case
            .warm_pipeline_metrics()
            .is_some_and(|metrics| metrics.persisted_ops >= 1)
        {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(
        use_case
            .warm_pipeline_metrics()
            .is_some_and(|metrics| metrics.persisted_ops >= 1),
        "WARM persistence did not complete after bounded scheduler yields"
    );
    let stats = use_case.stats();
    assert_eq!(stats.cache_items, 2);
    assert_eq!(stats.disk_items, 2);
    assert_eq!(stats.items, 3);
    Ok(())
}

#[tokio::test]
async fn ttl_sweep_counts_one_logical_expiration_across_ram_and_disk_copies()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let (use_case, cache, disk) = build_components(
        &dir.path().join("phase3-ttl.log"),
        16,
        3,
        BitcaskOptions::default(),
    )?;
    let expired = ValueRecord {
        value: Bytes::from_static(b"value"),
        class: StorageClass::Warm,
        expires_at_ms: Some(10),
    };
    cache.set(Bytes::from_static(b"expired"), expired.clone());
    disk.set_durable(Bytes::from_static(b"expired"), expired)
        .await?;

    assert_eq!(use_case.sweep_expired_once(10, 16).await, 1);
    let stats = use_case.stats();
    assert_eq!(stats.cache_items, 0);
    assert_eq!(stats.disk_items, 0);
    assert_eq!(stats.items, 0);
    assert_eq!(stats.evictions, 0);
    assert_eq!(stats.ttl_sweep_removals, 1);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_reads_publish_a_single_promotion() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let use_case = build_use_case(&dir.path().join("phase3-promotion-race.log"), 64, 1)?;
    use_case
        .set(
            Bytes::from_static(b"cold"),
            Bytes::from_static(b"value"),
            None,
            StorageClass::Cold,
        )
        .await?;

    let barrier = Arc::new(tokio::sync::Barrier::new(33));
    let mut tasks = Vec::new();
    for _ in 0..32 {
        let use_case = Arc::clone(&use_case);
        let barrier = Arc::clone(&barrier);
        tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            use_case.get(b"cold").await
        }));
    }
    barrier.wait().await;
    for task in tasks {
        assert_eq!(task.await??, Some(Bytes::from_static(b"value")));
    }

    let stats = use_case.stats();
    assert_eq!(stats.promotions, 1);
    assert_eq!(stats.promotion_failures, 0);
    assert_eq!(stats.cache_items, 1);
    assert_eq!(stats.items, 1);
    Ok(())
}

#[tokio::test]
async fn eviction_disk_failure_preserves_cache_and_reports_failure()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let restrictive_disk = BitcaskOptions {
        max_value_bytes: 4,
        ..BitcaskOptions::default()
    };
    let (use_case, _, _) = build_components(
        &dir.path().join("phase3-eviction-failure.log"),
        1,
        3,
        restrictive_disk,
    )?;
    use_case
        .set(
            Bytes::from_static(b"first"),
            Bytes::from_static(b"12345678"),
            None,
            StorageClass::Hot,
        )
        .await?;
    for idx in 0..8 {
        assert!(
            use_case
                .set(
                    Bytes::from(format!("rejected:{idx}")),
                    Bytes::from_static(b"abcdefgh"),
                    None,
                    StorageClass::Hot,
                )
                .await
                .is_err()
        );
    }

    assert!(use_case.get(b"first").await?.is_some());
    for idx in 0..8 {
        assert!(
            use_case
                .get(format!("rejected:{idx}").as_bytes())
                .await?
                .is_none()
        );
    }
    let stats = use_case.stats();
    assert_eq!(stats.evictions, 0);
    assert_eq!(stats.eviction_failures, 8);
    assert_eq!(stats.cache_items, 1);
    assert_eq!(stats.items, 1);
    Ok(())
}

#[tokio::test]
async fn disk_write_failure_does_not_publish_or_discard_cache_state()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let restrictive_disk = BitcaskOptions {
        max_value_bytes: 4,
        ..BitcaskOptions::default()
    };
    let (use_case, _cache, _) = build_components(
        &dir.path().join("phase3-placement-failure.log"),
        4,
        3,
        restrictive_disk,
    )?;
    use_case
        .set(
            Bytes::from_static(b"existing"),
            Bytes::from_static(b"original"),
            None,
            StorageClass::Hot,
        )
        .await?;

    assert!(
        use_case
            .set(
                Bytes::from_static(b"existing"),
                Bytes::from_static(b"rejected"),
                None,
                StorageClass::Cold,
            )
            .await
            .is_err()
    );
    assert_eq!(
        use_case.get(b"existing").await?,
        Some(Bytes::from_static(b"original"))
    );
    assert_eq!(use_case.stats().items, 1);
    Ok(())
}

#[tokio::test]
async fn failed_promotion_maintenance_rolls_back_cache_but_returns_disk_value()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let restrictive_disk = BitcaskOptions {
        max_value_bytes: 4,
        ..BitcaskOptions::default()
    };
    let (use_case, cache, disk) = build_components(
        &dir.path().join("phase3-promotion-failure.log"),
        1,
        1,
        restrictive_disk,
    )?;
    cache.insert_if_absent(
        Bytes::from_static(b"hot"),
        ValueRecord {
            value: Bytes::from_static(b"oversized"),
            class: StorageClass::Hot,
            expires_at_ms: None,
        },
        1,
    );
    disk.set_durable(
        Bytes::from_static(b"cold"),
        ValueRecord {
            value: Bytes::from_static(b"four"),
            class: StorageClass::Cold,
            expires_at_ms: None,
        },
    )
    .await?;

    assert_eq!(
        use_case.get(b"cold").await?,
        Some(Bytes::from_static(b"four"))
    );
    let stats = use_case.stats();
    assert_eq!(stats.promotions, 0);
    assert_eq!(stats.promotion_failures, 1);
    assert_eq!(stats.cache_items, 1);
    assert!(cache.get(b"hot", u64::MAX).is_some());
    assert!(cache.get(b"cold", u64::MAX).is_none());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn latency_percentiles_under_eviction_contention() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let path = dir.path().join("phase3-contention.log");
    let use_case = build_use_case(&path, 64, 2)?;

    for idx in 0..512u32 {
        let key = Bytes::from(format!("k:{idx}"));
        let value = Bytes::from(format!("seed:{idx}"));
        set_warm_with_backpressure(&use_case, key, value).await?;
    }

    let mut workers = Vec::new();
    for worker in 0..12u64 {
        let use_case = use_case.clone();
        workers.push(tokio::spawn(async move {
            let mut latencies = Vec::<u128>::new();
            for iter in 0..400u64 {
                let key_idx = ((worker * 1_048_583) + (iter * 97)) % 512;
                let key = Bytes::from(format!("k:{key_idx}"));

                if iter % 5 == 0 {
                    let value = Bytes::from(format!("w{worker}:{iter}"));
                    set_warm_with_backpressure(&use_case, key, value).await?;
                } else {
                    let start = Instant::now();
                    let maybe_value = use_case.get(&key).await?;
                    let elapsed = start.elapsed().as_micros();
                    latencies.push(elapsed);
                    if maybe_value.is_none() {
                        return Err(ultra_kv::shared::error::KvError::Message(
                            "read path lost value during contention".to_string(),
                        ));
                    }
                }
            }

            Ok::<Vec<u128>, ultra_kv::shared::error::KvError>(latencies)
        }));
    }

    let mut all_latencies = Vec::<u128>::new();
    for worker in workers {
        let worker_result: KvResult<Vec<u128>> = worker.await?;
        let worker_latencies = worker_result?;
        all_latencies.extend(worker_latencies);
    }

    if all_latencies.is_empty() {
        return Err("latency sample set is empty".into());
    }

    all_latencies.sort_unstable();
    let p50 = percentile_micros(&all_latencies, 0.50);
    let p90 = percentile_micros(&all_latencies, 0.90);
    let p99 = percentile_micros(&all_latencies, 0.99);

    assert!(p50 <= p90);
    assert!(p90 <= p99);
    assert!(p99 < 500_000);

    let stats = use_case.stats();
    assert!(stats.cache_items <= 64);
    assert_eq!(stats.items, 512);
    for idx in 0..512u32 {
        let key = Bytes::from(format!("k:{idx}"));
        assert!(
            use_case.get(&key).await?.is_some(),
            "key {idx} was lost after eviction contention"
        );
    }

    Ok(())
}
