use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use proptest::prelude::*;
use proptest::test_runner::{Config, TestCaseError, TestRunner};
use tokio::sync::Semaphore;
use ultra_kv::application::use_cases::{HybridCacheConfig, KvUseCase};
use ultra_kv::domain::entities::record::ValueRecord;
use ultra_kv::domain::entities::storage::StorageClass;
use ultra_kv::domain::entities::warm_write::WarmWriteCommand;
use ultra_kv::domain::ports::cache_repository::CacheRepository;
use ultra_kv::domain::ports::disk_repository::{DiskRepository, WriteDurability};
use ultra_kv::domain::ports::warm_batch_sink::WarmBatchSink;
use ultra_kv::domain::services::{DefaultStoragePolicy, StoragePolicy};
use ultra_kv::infrastructure::memory::DashMapCacheRepository;
use ultra_kv::{KvError, KvResult, WarmPipeline, WarmPipelineConfig, WarmPipelineHealth};

#[repr(align(64))]
struct CountingDisk {
    sets: AtomicUsize,
    deletes: AtomicUsize,
    syncs: AtomicUsize,
}

impl CountingDisk {
    fn new() -> Self {
        Self {
            sets: AtomicUsize::new(0),
            deletes: AtomicUsize::new(0),
            syncs: AtomicUsize::new(0),
        }
    }

    fn total_writes(&self) -> usize {
        self.sets.load(Ordering::Relaxed)
            + self.deletes.load(Ordering::Relaxed)
            + self.syncs.load(Ordering::Relaxed)
    }
}

#[async_trait]
impl DiskRepository for CountingDisk {
    async fn get(&self, _key: &[u8], _now_ms: u64) -> KvResult<Option<ValueRecord>> {
        Ok(None)
    }

    async fn set_with_durability(
        &self,
        _key: Bytes,
        _record: ValueRecord,
        _durability: WriteDurability,
    ) -> KvResult<()> {
        self.sets.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    async fn delete_with_durability(
        &self,
        _key: &[u8],
        _durability: WriteDurability,
    ) -> KvResult<()> {
        self.deletes.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    async fn sync(&self) -> KvResult<()> {
        self.syncs.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn len(&self) -> usize {
        0
    }

    fn is_empty(&self) -> bool {
        true
    }
}

#[repr(align(64))]
struct ControlledSink {
    attempts: AtomicUsize,
    failures_remaining: AtomicUsize,
    gate: Option<Arc<Semaphore>>,
    persisted: Mutex<Vec<WarmWriteCommand>>,
}

impl ControlledSink {
    fn new(failures: usize, gate: Option<Arc<Semaphore>>) -> Arc<Self> {
        Arc::new(Self {
            attempts: AtomicUsize::new(0),
            failures_remaining: AtomicUsize::new(failures),
            gate,
            persisted: Mutex::new(Vec::new()),
        })
    }

    fn persisted_len(&self) -> usize {
        self.persisted.lock().map_or(0, |commands| commands.len())
    }
}

#[async_trait]
impl WarmBatchSink for ControlledSink {
    async fn persist_batch(
        &self,
        _partition: usize,
        commands: &[WarmWriteCommand],
    ) -> KvResult<()> {
        self.attempts.fetch_add(1, Ordering::Relaxed);
        if let Some(gate) = &self.gate {
            gate.acquire().await.map_err(|_| KvError::Closed)?.forget();
        }
        if self
            .failures_remaining
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |remaining| {
                remaining.checked_sub(1)
            })
            .is_ok()
        {
            return Err(KvError::Io(std::io::Error::other(
                "injected WARM sink failure",
            )));
        }
        self.persisted
            .lock()
            .map_err(|_| KvError::InvalidData("test sink mutex poisoned"))?
            .extend_from_slice(commands);
        Ok(())
    }

    async fn sync(&self) -> KvResult<()> {
        Ok(())
    }

    fn backend_name(&self) -> &'static str {
        "fase4b-controlled"
    }
}

fn pipeline_config() -> WarmPipelineConfig {
    WarmPipelineConfig {
        worker_threads: 1,
        queue_capacity: 64,
        enqueue_timeout_ms: 10,
        persistence_timeout_ms: 1_000,
        batch_max_ops: 1,
        batch_max_bytes: 4 * 1024,
        batch_min_ms: 1,
        batch_max_ms: 1,
        max_retries: 0,
        retry_base_ms: 1,
        retry_max_ms: 1,
    }
}

fn hybrid_config(max_entries: usize) -> HybridCacheConfig {
    HybridCacheConfig {
        cache_max_entries: max_entries,
        cache_memory_limit_bytes: u64::MAX,
        eviction_batch_size: 16,
        eviction_sample_size: 1_024,
        promotion_read_threshold: 1,
    }
}

type TestComponents = (
    Arc<KvUseCase>,
    Arc<DashMapCacheRepository>,
    Arc<CountingDisk>,
    Arc<WarmPipeline>,
);

fn build_use_case(
    max_entries: usize,
    pipeline_config: WarmPipelineConfig,
    sink: Arc<dyn WarmBatchSink>,
) -> KvResult<TestComponents> {
    let cache = Arc::new(DashMapCacheRepository::new());
    let disk = Arc::new(CountingDisk::new());
    let policy: Arc<dyn StoragePolicy> = Arc::new(DefaultStoragePolicy);
    let pipeline = Arc::new(WarmPipeline::start(pipeline_config, sink)?);
    let use_case = Arc::new(KvUseCase::new_with_config_and_pipeline(
        cache.clone(),
        disk.clone(),
        policy,
        hybrid_config(max_entries),
        Arc::clone(&pipeline),
    )?);
    Ok((use_case, cache, disk, pipeline))
}

async fn yield_until(mut predicate: impl FnMut() -> bool) {
    for _ in 0..2_048 {
        if predicate() {
            return;
        }
        tokio::task::yield_now().await;
    }
    assert!(
        predicate(),
        "condition did not become true after bounded yields"
    );
}

#[tokio::test]
async fn hot_writes_and_capacity_rejection_never_touch_disk() -> KvResult<()> {
    let sink = ControlledSink::new(0, None);
    let (use_case, cache, disk, _) = build_use_case(1, pipeline_config(), sink)?;

    use_case
        .set(
            Bytes::from_static(b"hot"),
            Bytes::from_static(b"one"),
            None,
            StorageClass::Hot,
        )
        .await?;
    use_case
        .set(
            Bytes::from_static(b"hot"),
            Bytes::from_static(b"two"),
            None,
            StorageClass::Hot,
        )
        .await?;
    assert!(matches!(
        use_case
            .set(
                Bytes::from_static(b"other"),
                Bytes::from_static(b"value"),
                None,
                StorageClass::Hot,
            )
            .await,
        Err(KvError::CacheCapacityExhausted { max_entries: 1 })
    ));

    assert_eq!(cache.len(), 1);
    assert_eq!(
        cache.get(b"hot", u64::MAX).map(|record| record.value),
        Some(Bytes::from_static(b"two"))
    );
    assert_eq!(disk.total_writes(), 0);
    Ok(())
}

#[tokio::test]
async fn warm_without_pipeline_fails_closed_before_ram_or_disk_publication() -> KvResult<()> {
    let cache = Arc::new(DashMapCacheRepository::new());
    let disk = Arc::new(CountingDisk::new());
    let policy: Arc<dyn StoragePolicy> = Arc::new(DefaultStoragePolicy);
    let use_case = KvUseCase::new(cache.clone(), disk.clone(), policy)?;

    assert!(matches!(
        use_case
            .set(
                Bytes::from_static(b"warm"),
                Bytes::from_static(b"value"),
                None,
                StorageClass::Warm,
            )
            .await,
        Err(KvError::WarmPipelineRequired)
    ));
    assert!(cache.is_empty());
    assert_eq!(disk.total_writes(), 0);
    Ok(())
}

#[tokio::test]
async fn warm_ack_follows_enqueue_and_does_not_wait_for_persistence() -> KvResult<()> {
    let gate = Arc::new(Semaphore::new(0));
    let sink = ControlledSink::new(0, Some(Arc::clone(&gate)));
    let (use_case, cache, disk, pipeline) = build_use_case(8, pipeline_config(), sink.clone())?;

    use_case
        .set(
            Bytes::from_static(b"warm"),
            Bytes::from_static(b"value"),
            None,
            StorageClass::Warm,
        )
        .await?;
    yield_until(|| sink.attempts.load(Ordering::Relaxed) == 1).await;

    assert_eq!(pipeline.metrics().enqueued, 1);
    assert_eq!(pipeline.metrics().persisted_ops, 0);
    assert_eq!(sink.persisted_len(), 0);
    assert!(cache.get(b"warm", u64::MAX).is_some());
    assert_eq!(disk.total_writes(), 0);

    gate.add_permits(1);
    yield_until(|| pipeline.metrics().persisted_ops == 1).await;
    assert_eq!(sink.persisted_len(), 1);
    Ok(())
}

#[tokio::test]
async fn enqueue_failure_restores_the_previous_record() -> KvResult<()> {
    let sink = ControlledSink::new(0, None);
    let config = WarmPipelineConfig {
        batch_max_bytes: 40,
        ..pipeline_config()
    };
    let (use_case, cache, disk, pipeline) = build_use_case(8, config, sink)?;
    use_case
        .set(
            Bytes::from_static(b"key"),
            Bytes::from_static(b"original"),
            None,
            StorageClass::Hot,
        )
        .await?;

    assert!(matches!(
        use_case
            .set(
                Bytes::from_static(b"key"),
                Bytes::from_static(b"value-too-large"),
                None,
                StorageClass::Warm,
            )
            .await,
        Err(KvError::WarmCommandTooLarge { .. })
    ));
    let restored = cache
        .get(b"key", u64::MAX)
        .ok_or(KvError::InvalidData("rollback removed previous record"))?;
    assert_eq!(restored.value, Bytes::from_static(b"original"));
    assert_eq!(restored.class, StorageClass::Hot);
    assert_eq!(pipeline.metrics().enqueued, 0);
    assert_eq!(disk.total_writes(), 0);
    Ok(())
}

#[tokio::test]
async fn failed_warm_update_restores_previous_warm_eviction_metadata() -> KvResult<()> {
    let gate = Arc::new(Semaphore::new(0));
    let sink = ControlledSink::new(0, Some(Arc::clone(&gate)));
    let config = WarmPipelineConfig {
        batch_max_bytes: 40,
        ..pipeline_config()
    };
    let (use_case, cache, _, pipeline) = build_use_case(1, config, sink.clone())?;
    use_case
        .set(
            Bytes::from_static(b"key"),
            Bytes::from_static(b"v2"),
            None,
            StorageClass::Warm,
        )
        .await?;
    yield_until(|| sink.attempts.load(Ordering::Relaxed) == 1).await;

    assert!(matches!(
        use_case
            .set(
                Bytes::from_static(b"key"),
                Bytes::from_static(b"value-too-large"),
                None,
                StorageClass::Warm,
            )
            .await,
        Err(KvError::WarmCommandTooLarge { .. })
    ));
    assert_eq!(
        cache.get(b"key", u64::MAX).map(|record| record.value),
        Some(Bytes::from_static(b"v2"))
    );

    gate.add_permits(1);
    yield_until(|| pipeline.metrics().persisted_ops == 1).await;
    use_case
        .set(
            Bytes::from_static(b"hot"),
            Bytes::from_static(b"value"),
            None,
            StorageClass::Hot,
        )
        .await?;
    assert!(cache.get(b"key", u64::MAX).is_none());
    assert!(cache.get(b"hot", u64::MAX).is_some());
    assert_eq!(use_case.stats().evictions, 1);
    Ok(())
}

#[tokio::test]
async fn enqueue_failure_removes_a_newly_published_record() -> KvResult<()> {
    let sink = ControlledSink::new(0, None);
    let config = WarmPipelineConfig {
        batch_max_bytes: 40,
        ..pipeline_config()
    };
    let (use_case, cache, _, _) = build_use_case(8, config, sink)?;

    assert!(matches!(
        use_case
            .set(
                Bytes::from_static(b"key"),
                Bytes::from_static(b"value-too-large"),
                None,
                StorageClass::Warm,
            )
            .await,
        Err(KvError::WarmCommandTooLarge { .. })
    ));
    assert!(cache.get(b"key", u64::MAX).is_none());
    Ok(())
}

#[tokio::test]
async fn warm_remains_in_ram_until_its_version_is_persisted() -> KvResult<()> {
    let gate = Arc::new(Semaphore::new(0));
    let sink = ControlledSink::new(0, Some(Arc::clone(&gate)));
    let (use_case, cache, _, pipeline) = build_use_case(1, pipeline_config(), sink.clone())?;
    use_case
        .set(
            Bytes::from_static(b"warm"),
            Bytes::from_static(b"value-v2"),
            None,
            StorageClass::Warm,
        )
        .await?;
    yield_until(|| sink.attempts.load(Ordering::Relaxed) == 1).await;
    use_case
        .set(
            Bytes::from_static(b"warm"),
            Bytes::from_static(b"value-v2"),
            None,
            StorageClass::Warm,
        )
        .await?;

    assert!(matches!(
        use_case
            .set(
                Bytes::from_static(b"hot"),
                Bytes::from_static(b"value"),
                None,
                StorageClass::Hot,
            )
            .await,
        Err(KvError::CacheCapacityExhausted { .. })
    ));
    assert!(cache.get(b"warm", u64::MAX).is_some());

    gate.add_permits(1);
    yield_until(|| pipeline.metrics().persisted_ops == 1).await;
    yield_until(|| sink.attempts.load(Ordering::Relaxed) == 2).await;
    assert_eq!(
        pipeline
            .persisted_sequence(b"warm")
            .ok_or(KvError::InvalidData("missing persisted sequence"))?
            .get(),
        1
    );
    assert!(matches!(
        use_case
            .set(
                Bytes::from_static(b"hot"),
                Bytes::from_static(b"value"),
                None,
                StorageClass::Hot,
            )
            .await,
        Err(KvError::CacheCapacityExhausted { .. })
    ));
    assert_eq!(
        cache.get(b"warm", u64::MAX).map(|record| record.value),
        Some(Bytes::from_static(b"value-v2"))
    );

    gate.add_permits(1);
    yield_until(|| pipeline.metrics().persisted_ops == 2).await;
    use_case
        .set(
            Bytes::from_static(b"hot"),
            Bytes::from_static(b"value"),
            None,
            StorageClass::Hot,
        )
        .await?;
    assert!(cache.get(b"warm", u64::MAX).is_none());
    assert!(cache.get(b"hot", u64::MAX).is_some());
    Ok(())
}

#[tokio::test]
async fn hot_is_excluded_when_a_persisted_warm_candidate_exists() -> KvResult<()> {
    let sink = ControlledSink::new(0, None);
    let (use_case, cache, disk, pipeline) = build_use_case(2, pipeline_config(), sink)?;
    use_case
        .set(
            Bytes::from_static(b"hot-1"),
            Bytes::from_static(b"value"),
            None,
            StorageClass::Hot,
        )
        .await?;
    use_case
        .set(
            Bytes::from_static(b"warm"),
            Bytes::from_static(b"value"),
            None,
            StorageClass::Warm,
        )
        .await?;
    yield_until(|| pipeline.metrics().persisted_ops == 1).await;

    use_case
        .set(
            Bytes::from_static(b"hot-2"),
            Bytes::from_static(b"value"),
            None,
            StorageClass::Hot,
        )
        .await?;
    assert!(cache.get(b"hot-1", u64::MAX).is_some());
    assert!(cache.get(b"hot-2", u64::MAX).is_some());
    assert!(cache.get(b"warm", u64::MAX).is_none());
    assert_eq!(use_case.stats().evictions, 1);
    assert_eq!(disk.total_writes(), 0);
    Ok(())
}

#[tokio::test]
async fn degraded_pipeline_rejects_new_warm_before_ram_publication() -> KvResult<()> {
    let sink = ControlledSink::new(1, None);
    let (use_case, cache, _, pipeline) = build_use_case(8, pipeline_config(), sink)?;
    use_case
        .set(
            Bytes::from_static(b"first"),
            Bytes::from_static(b"value"),
            None,
            StorageClass::Warm,
        )
        .await?;
    yield_until(|| pipeline.health() == WarmPipelineHealth::Degraded).await;

    assert!(matches!(
        use_case
            .set(
                Bytes::from_static(b"second"),
                Bytes::from_static(b"value"),
                None,
                StorageClass::Warm,
            )
            .await,
        Err(KvError::WarmPipelineDegraded)
    ));
    assert!(cache.get(b"first", u64::MAX).is_some());
    assert!(cache.get(b"second", u64::MAX).is_none());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_hot_admission_never_exceeds_configured_capacity() -> KvResult<()> {
    let sink = ControlledSink::new(0, None);
    let (use_case, cache, disk, _) = build_use_case(64, pipeline_config(), sink)?;
    let mut tasks = Vec::new();
    for index in 0..256_u16 {
        let use_case = Arc::clone(&use_case);
        tasks.push(tokio::spawn(async move {
            use_case
                .set(
                    Bytes::from(format!("hot:{index}")),
                    Bytes::from_static(b"value"),
                    None,
                    StorageClass::Hot,
                )
                .await
        }));
    }

    let mut accepted = 0_usize;
    for task in tasks {
        match task
            .await
            .map_err(|err| KvError::Message(err.to_string()))?
        {
            Ok(()) => accepted += 1,
            Err(KvError::CacheCapacityExhausted { max_entries: 64 }) => {}
            Err(err) => return Err(err),
        }
    }
    assert_eq!(accepted, 64);
    assert_eq!(cache.len(), 64);
    assert_eq!(disk.total_writes(), 0);
    Ok(())
}

#[test]
fn hot_capacity_is_a_strict_bound_for_generated_workloads() -> Result<(), Box<dyn std::error::Error>>
{
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let mut runner = TestRunner::new(Config {
        cases: 24,
        ..Config::default()
    });
    runner.run(
        &(1_usize..32, 1_usize..96),
        |(max_entries, attempted_writes)| {
            runtime.block_on(async {
                let cache = Arc::new(DashMapCacheRepository::new());
                let disk = Arc::new(CountingDisk::new());
                let policy: Arc<dyn StoragePolicy> = Arc::new(DefaultStoragePolicy);
                let use_case = KvUseCase::new_with_config(
                    cache.clone(),
                    disk.clone(),
                    policy,
                    hybrid_config(max_entries),
                )
                .map_err(|err| TestCaseError::fail(err.to_string()))?;

                let mut accepted = 0_usize;
                for index in 0..attempted_writes {
                    match use_case
                        .set(
                            Bytes::from(format!("generated:{index}")),
                            Bytes::from_static(b"value"),
                            None,
                            StorageClass::Hot,
                        )
                        .await
                    {
                        Ok(()) => accepted += 1,
                        Err(KvError::CacheCapacityExhausted { .. }) => {}
                        Err(err) => return Err(TestCaseError::fail(err.to_string())),
                    }
                }
                prop_assert_eq!(accepted, attempted_writes.min(max_entries));
                prop_assert_eq!(cache.len(), attempted_writes.min(max_entries));
                prop_assert_eq!(disk.total_writes(), 0);
                Ok(())
            })
        },
    )?;
    Ok(())
}
