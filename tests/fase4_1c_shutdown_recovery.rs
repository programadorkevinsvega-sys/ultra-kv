use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use tempfile::tempdir;
use tokio::sync::{Notify, mpsc};
use ultra_kv::domain::entities::storage::StorageClass;
use ultra_kv::domain::entities::warm_write::{
    WarmWriteCommand, WarmWriteOperation, WarmWriteSequence,
};
use ultra_kv::domain::ports::disk_repository::DiskRepository;
use ultra_kv::domain::ports::warm_batch_sink::WarmBatchSink;
use ultra_kv::domain::services::{DefaultStoragePolicy, StoragePolicy};
use ultra_kv::infrastructure::disk::{BitcaskDiskRepository, DiskWarmBatchSink};
use ultra_kv::infrastructure::memory::DashMapCacheRepository;
use ultra_kv::{
    KvError, KvResult, KvUseCase, WarmPipeline, WarmPipelineConfig, WarmPipelineHealth,
};

struct NoopSink;

#[async_trait]
impl WarmBatchSink for NoopSink {
    async fn persist_batch(
        &self,
        _partition: usize,
        _commands: &[WarmWriteCommand],
    ) -> KvResult<()> {
        Ok(())
    }

    async fn sync(&self) -> KvResult<()> {
        Ok(())
    }

    fn backend_name(&self) -> &'static str {
        "noop-test"
    }
}

struct HeldSink {
    never: Notify,
}

#[async_trait]
impl WarmBatchSink for HeldSink {
    async fn persist_batch(
        &self,
        _partition: usize,
        _commands: &[WarmWriteCommand],
    ) -> KvResult<()> {
        self.never.notified().await;
        Ok(())
    }

    async fn sync(&self) -> KvResult<()> {
        Ok(())
    }

    fn backend_name(&self) -> &'static str {
        "held-test"
    }
}

struct FailingSyncSink;

#[async_trait]
impl WarmBatchSink for FailingSyncSink {
    async fn persist_batch(
        &self,
        _partition: usize,
        _commands: &[WarmWriteCommand],
    ) -> KvResult<()> {
        Ok(())
    }

    async fn sync(&self) -> KvResult<()> {
        Err(KvError::Io(std::io::Error::other(
            "injected shutdown sync failure",
        )))
    }

    fn backend_name(&self) -> &'static str {
        "failing-sync-test"
    }
}

struct FailingPersistSink;

#[async_trait]
impl WarmBatchSink for FailingPersistSink {
    async fn persist_batch(
        &self,
        _partition: usize,
        _commands: &[WarmWriteCommand],
    ) -> KvResult<()> {
        Err(KvError::Io(std::io::Error::other(
            "injected batch persistence failure",
        )))
    }

    async fn sync(&self) -> KvResult<()> {
        Ok(())
    }

    fn backend_name(&self) -> &'static str {
        "failing-persist-test"
    }
}

struct SignalingFailSink {
    attempted: mpsc::UnboundedSender<()>,
}

#[async_trait]
impl WarmBatchSink for SignalingFailSink {
    async fn persist_batch(
        &self,
        _partition: usize,
        _commands: &[WarmWriteCommand],
    ) -> KvResult<()> {
        self.attempted.send(()).map_err(|_| KvError::Closed)?;
        Err(KvError::Io(std::io::Error::other(
            "injected signaled persistence failure",
        )))
    }

    async fn sync(&self) -> KvResult<()> {
        Ok(())
    }

    fn backend_name(&self) -> &'static str {
        "signaling-failure-test"
    }
}

fn config() -> WarmPipelineConfig {
    WarmPipelineConfig {
        worker_threads: 2,
        queue_capacity: 128,
        enqueue_timeout_ms: 100,
        persistence_timeout_ms: 2_000,
        batch_max_ops: 1,
        batch_max_bytes: 4 * 1024,
        batch_min_ms: 1,
        batch_max_ms: 1,
        max_retries: 0,
        retry_base_ms: 1,
        retry_max_ms: 1,
    }
}

fn build_with_sink(
    disk: Arc<BitcaskDiskRepository>,
    sink: Arc<dyn WarmBatchSink>,
) -> KvResult<(Arc<KvUseCase>, Arc<WarmPipeline>)> {
    let cache = Arc::new(DashMapCacheRepository::new());
    let disk_port: Arc<dyn DiskRepository> = disk;
    let pipeline = Arc::new(WarmPipeline::start(config(), sink)?);
    let policy: Arc<dyn StoragePolicy> = Arc::new(DefaultStoragePolicy);
    let use_case = Arc::new(KvUseCase::new_with_warm_pipeline(
        cache,
        disk_port,
        policy,
        Arc::clone(&pipeline),
    )?);
    Ok((use_case, pipeline))
}

fn build_posix(disk: Arc<BitcaskDiskRepository>) -> KvResult<(Arc<KvUseCase>, Arc<WarmPipeline>)> {
    let disk_port: Arc<dyn DiskRepository> = disk.clone();
    build_with_sink(
        disk,
        Arc::new(DiskWarmBatchSink::new(Arc::clone(&disk_port))),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn drain_waits_for_a_reserved_permit_and_rejects_post_close_admission() -> KvResult<()> {
    let pipeline = Arc::new(WarmPipeline::start(config(), Arc::new(NoopSink))?);
    let permit = pipeline.reserve(b"reserved").await?;
    pipeline.close_admission();
    assert!(matches!(
        pipeline.reserve(b"late").await,
        Err(KvError::WarmPipelineClosed)
    ));

    let drain = {
        let pipeline = Arc::clone(&pipeline);
        tokio::spawn(async move { pipeline.wait_until_idle(Duration::from_secs(1)).await })
    };
    for _ in 0..128 {
        tokio::task::yield_now().await;
    }
    assert!(!drain.is_finished());
    assert_eq!(pipeline.metrics().active_admissions, 1);
    assert_eq!(pipeline.metrics().active_admissions_max, 1);

    drop(permit);
    drain
        .await
        .map_err(|err| KvError::Message(format!("drain task failed to join: {err}")))??;
    pipeline.stop_workers(Duration::from_secs(1)).await?;
    let metrics = pipeline.metrics();
    assert_eq!(metrics.active_admissions, 0);
    assert_eq!(metrics.drains_completed, 1);
    assert_eq!(metrics.worker_starts, metrics.worker_stops);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn sequence_wait_reports_a_failed_batch_even_after_admission_closes() -> KvResult<()> {
    let (attempted_tx, mut attempted_rx) = mpsc::unbounded_channel();
    let mut pipeline_config = config();
    pipeline_config.persistence_timeout_ms = 10;
    let pipeline = WarmPipeline::start(
        pipeline_config,
        Arc::new(SignalingFailSink {
            attempted: attempted_tx,
        }),
    )?;
    let key = Bytes::from_static(b"failed-sequence");
    let sequence = WarmWriteSequence::new(1)?;
    pipeline
        .enqueue(WarmWriteCommand::new(
            sequence,
            key.clone(),
            WarmWriteOperation::Delete,
        )?)
        .await?;
    attempted_rx.recv().await.ok_or(KvError::Closed)?;

    for _ in 0..128 {
        if pipeline.metrics().failed_batches == 1 {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(pipeline.metrics().failed_batches, 1);
    pipeline.close_admission();
    assert!(matches!(
        pipeline.wait_for_sequence(&key, sequence).await,
        Err(KvError::WarmPipelineDegraded)
    ));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn held_admission_produces_a_typed_drain_timeout_without_false_success() -> KvResult<()> {
    let pipeline = WarmPipeline::start(config(), Arc::new(NoopSink))?;
    let permit = pipeline.reserve(b"held").await?;
    pipeline.close_admission();

    assert!(matches!(
        pipeline.wait_until_idle(Duration::from_millis(10)).await,
        Err(KvError::WarmDrainTimeout { timeout_ms: 10 })
    ));
    assert_eq!(pipeline.metrics().drains_completed, 0);

    drop(permit);
    pipeline.wait_until_idle(Duration::from_secs(1)).await?;
    pipeline.stop_workers(Duration::from_secs(1)).await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn graceful_shutdown_recovers_only_the_latest_ordered_warm_value() -> KvResult<()> {
    let directory = tempdir()?;
    let path = directory.path().join("recovery.data");
    let disk = Arc::new(BitcaskDiskRepository::open(&path)?);
    let (use_case, pipeline) = build_posix(disk.clone())?;
    let key = Bytes::from_static(b"warm-recovery");

    use_case
        .set(
            key.clone(),
            Bytes::from_static(b"v2"),
            None,
            StorageClass::Warm,
        )
        .await?;
    use_case
        .set(
            key.clone(),
            Bytes::from_static(b"v2"),
            None,
            StorageClass::Warm,
        )
        .await?;
    assert!(use_case.delete(&key).await?);
    use_case
        .set(
            key.clone(),
            Bytes::from_static(b"v3"),
            None,
            StorageClass::Warm,
        )
        .await?;
    use_case.shutdown_storage(Duration::from_secs(2)).await?;

    drop(use_case);
    drop(pipeline);
    drop(disk);
    let recovered = BitcaskDiskRepository::open(&path)?;
    let record = recovered
        .get_record(&key)
        .await?
        .ok_or(KvError::InvalidData("latest WARM value was not recovered"))?;
    assert_eq!(record.value, Bytes::from_static(b"v3"));
    assert_eq!(record.class, StorageClass::Warm);
    assert_eq!(recovered.live_len(u64::MAX - 1), 1);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn warm_ack_before_persistence_exposes_the_documented_crash_window() -> KvResult<()> {
    let directory = tempdir()?;
    let path = directory.path().join("crash-window.data");
    let disk = Arc::new(BitcaskDiskRepository::open(&path)?);
    let sink: Arc<dyn WarmBatchSink> = Arc::new(HeldSink {
        never: Notify::new(),
    });
    let (use_case, pipeline) = build_with_sink(disk.clone(), sink)?;
    let key = Bytes::from_static(b"not-yet-persisted");

    use_case
        .set(
            key.clone(),
            Bytes::from_static(b"acknowledged-in-ram"),
            None,
            StorageClass::Warm,
        )
        .await?;
    assert_eq!(
        use_case.get(&key).await?,
        Some(Bytes::from_static(b"acknowledged-in-ram"))
    );
    assert!(disk.get_record(&key).await?.is_none());

    drop(use_case);
    drop(pipeline);
    drop(disk);
    let recovered = BitcaskDiskRepository::open(&path)?;
    assert!(recovered.get_record(&key).await?.is_none());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_with_active_producers_persists_every_acknowledged_key_exactly_once()
-> Result<(), Box<dyn std::error::Error>> {
    let directory = tempdir()?;
    let path = directory.path().join("active-producers.data");
    let disk = Arc::new(BitcaskDiskRepository::open(&path)?);
    let (use_case, pipeline) = build_posix(disk.clone())?;
    let seed = Bytes::from_static(b"accepted-seed");
    use_case
        .set(
            seed.clone(),
            Bytes::from_static(b"seed"),
            None,
            StorageClass::Warm,
        )
        .await?;

    let mut producers = Vec::new();
    for index in 0..64 {
        let use_case = Arc::clone(&use_case);
        producers.push(tokio::spawn(async move {
            let key = Bytes::from(format!("producer-{index:03}"));
            let result = use_case
                .set(
                    key.clone(),
                    Bytes::from_static(b"value"),
                    None,
                    StorageClass::Warm,
                )
                .await;
            (key, result)
        }));
    }
    tokio::task::yield_now().await;
    use_case.shutdown_storage(Duration::from_secs(2)).await?;

    let mut accepted = vec![seed];
    let mut rejected = Vec::new();
    for producer in producers {
        let (key, result) = producer.await?;
        match result {
            Ok(()) => accepted.push(key),
            Err(KvError::WarmPipelineClosed) => rejected.push(key),
            Err(err) => return Err(Box::new(err) as Box<dyn std::error::Error>),
        }
    }

    drop(use_case);
    drop(pipeline);
    drop(disk);
    let recovered = BitcaskDiskRepository::open(&path)?;
    for key in &accepted {
        assert!(recovered.get_record(key).await?.is_some());
    }
    for key in &rejected {
        assert!(recovered.get_record(key).await?.is_none());
    }
    assert_eq!(recovered.len(), accepted.len());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_sync_failure_is_returned_and_never_reported_as_success() -> KvResult<()> {
    let directory = tempdir()?;
    let disk = Arc::new(BitcaskDiskRepository::open(
        &directory.path().join("sync-failure.data"),
    )?);
    let sink: Arc<dyn WarmBatchSink> = Arc::new(FailingSyncSink);
    let (use_case, pipeline) = build_with_sink(disk, sink)?;
    use_case
        .set(
            Bytes::from_static(b"sync-failure"),
            Bytes::from_static(b"value"),
            None,
            StorageClass::Warm,
        )
        .await?;

    assert!(matches!(
        use_case.shutdown_storage(Duration::from_secs(1)).await,
        Err(KvError::Io(_))
    ));
    assert_eq!(pipeline.health(), WarmPipelineHealth::Closed);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_in_flight_batch_cannot_be_misreported_as_a_successful_drain() -> KvResult<()> {
    let directory = tempdir()?;
    let disk = Arc::new(BitcaskDiskRepository::open(
        &directory.path().join("persist-failure.data"),
    )?);
    let sink: Arc<dyn WarmBatchSink> = Arc::new(FailingPersistSink);
    let (use_case, pipeline) = build_with_sink(disk, sink)?;
    use_case
        .set(
            Bytes::from_static(b"persist-failure"),
            Bytes::from_static(b"value"),
            None,
            StorageClass::Warm,
        )
        .await?;

    assert!(matches!(
        use_case.shutdown_storage(Duration::from_secs(1)).await,
        Err(KvError::WarmPipelineDegraded)
    ));
    assert_eq!(pipeline.metrics().drains_completed, 0);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn warm_to_disk_transition_timeout_preserves_the_previous_warm_value() -> KvResult<()> {
    let directory = tempdir()?;
    let disk = Arc::new(BitcaskDiskRepository::open(
        &directory.path().join("transition-timeout.data"),
    )?);
    let cache = Arc::new(DashMapCacheRepository::new());
    let disk_port: Arc<dyn DiskRepository> = disk;
    let mut short_config = config();
    short_config.persistence_timeout_ms = 10;
    let sink: Arc<dyn WarmBatchSink> = Arc::new(HeldSink {
        never: Notify::new(),
    });
    let pipeline = Arc::new(WarmPipeline::start(short_config, sink)?);
    let policy: Arc<dyn StoragePolicy> = Arc::new(DefaultStoragePolicy);
    let use_case =
        KvUseCase::new_with_warm_pipeline(cache, disk_port, policy, Arc::clone(&pipeline))?;
    let key = Bytes::from_static(b"timed-transition");
    use_case
        .set(
            key.clone(),
            Bytes::from_static(b"warm"),
            None,
            StorageClass::Warm,
        )
        .await?;

    assert!(matches!(
        use_case.set_policy(&key, StorageClass::Cold).await,
        Err(KvError::WarmPersistenceTimeout {
            sequence: _,
            timeout_ms: 10
        })
    ));
    assert_eq!(use_case.get(&key).await?, Some(Bytes::from_static(b"warm")));
    drop(use_case);
    drop(pipeline);
    Ok(())
}
