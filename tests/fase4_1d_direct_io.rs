use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use tempfile::tempdir;
use ultra_kv::domain::entities::record::ValueRecord;
use ultra_kv::domain::entities::storage::StorageClass;
use ultra_kv::domain::ports::disk_repository::{DiskRepository, WriteDurability};
use ultra_kv::infrastructure::disk::{
    BitcaskDiskRepository, BitcaskOptions, BitcaskWriteBackend, DirectIoConfig,
    DirectIoFallbackPolicy, DirectIoWriter, DiskWarmBatchSink,
};
use ultra_kv::{
    WarmPipeline, WarmPipelineConfig, WarmWriteCommand, WarmWriteOperation, WarmWriteSequence,
};

fn options() -> BitcaskOptions {
    BitcaskOptions {
        max_segment_bytes: 1024 * 1024,
        compaction_min_stale_ratio: 1.0,
        compaction_min_stale_bytes: u64::MAX / 2,
        wal_sync_every_n_writes: 1_000,
        wal_sync_max_interval_ms: 60_000,
        max_key_bytes: 4 * 1024,
        max_value_bytes: 64 * 1024,
        ..BitcaskOptions::default()
    }
}

fn direct_config() -> DirectIoConfig {
    DirectIoConfig {
        queue_depth: 32,
        alignment: 4_096,
        buffer_count: 2,
        buffer_bytes: 128 * 1024,
        max_eagain_retries: 4,
        fallback: DirectIoFallbackPolicy::Deny,
    }
}

fn upsert(sequence: u64, key: &'static [u8], value_len: usize) -> WarmWriteCommand {
    WarmWriteCommand::new(
        WarmWriteSequence::new(sequence).expect("sequence"),
        Bytes::from_static(key),
        WarmWriteOperation::Upsert(ValueRecord {
            value: Bytes::from(vec![(sequence & 0xff) as u8; value_len]),
            class: StorageClass::Warm,
            expires_at_ms: None,
        }),
    )
    .expect("command")
}

fn delete(sequence: u64, key: &'static [u8]) -> WarmWriteCommand {
    WarmWriteCommand::new(
        WarmWriteSequence::new(sequence).expect("sequence"),
        Bytes::from_static(key),
        WarmWriteOperation::Delete,
    )
    .expect("command")
}

fn upsert_with_record_bytes(
    sequence: u64,
    key: &'static [u8],
    record_bytes: usize,
) -> WarmWriteCommand {
    const HEADER_V2_BYTES: usize = 30;
    let value_len = record_bytes
        .checked_sub(HEADER_V2_BYTES + key.len())
        .expect("record size must fit header and key");
    upsert(sequence, key, value_len)
}

#[test]
fn direct_writer_rejects_missing_reopen_target_without_losing_its_position()
-> Result<(), Box<dyn std::error::Error>> {
    let directory = tempdir()?;
    let path = directory.path().join("writer.data");
    let mut writer = DirectIoWriter::open(&path, direct_config(), 0)?;
    writer.write_with(0, 1, &mut |destination| {
        destination[0] = 7;
        Ok(())
    })?;
    assert!(
        writer
            .reopen(&directory.path().join("missing").join("writer.data"), 0)
            .is_err()
    );
    assert_eq!(writer.logical_end(), 1);
    writer.finalize()?;
    Ok(())
}

#[tokio::test]
async fn io_uring_odirect_persists_unaligned_batches_and_recovers()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let path = dir.path().join("direct.log");
    let repository = BitcaskDiskRepository::open_with_options_and_backend(
        &path,
        options(),
        BitcaskWriteBackend::IoUring(direct_config()),
    )?;
    assert_eq!(repository.backend_name(), "io-uring-odirect-bitcask");

    let first = upsert(1, b"first", 3_001);
    repository.persist_warm_batch(0, &[first]).await?;
    let second = upsert(2, b"second", 5_003);
    repository.persist_warm_batch(0, &[second]).await?;
    repository.sync().await?;

    assert_eq!(
        repository
            .get(b"first", 0)
            .await?
            .expect("first")
            .value
            .len(),
        3_001
    );
    assert_eq!(
        repository
            .get(b"second", 0)
            .await?
            .expect("second")
            .value
            .len(),
        5_003
    );
    let telemetry = repository.telemetry();
    assert!(telemetry.direct_io_submissions >= 3);
    assert_eq!(
        telemetry.direct_io_submissions,
        telemetry.direct_io_completions
    );
    assert!(telemetry.direct_io_submitted_bytes > telemetry.direct_io_logical_bytes);
    assert_eq!(telemetry.direct_io_cqe_errors, 0);
    assert_eq!(telemetry.direct_io_cancellations, 0);
    assert_eq!(telemetry.direct_io_buffers_total, 2);
    assert_eq!(telemetry.direct_io_buffers_free, 2);
    assert_eq!(telemetry.direct_io_in_flight, 0);
    assert!(telemetry.direct_io_in_flight_max >= 1);
    assert!(telemetry.direct_io_submit_latency_ns.samples > 0);
    assert!(telemetry.direct_io_completion_latency_ns.samples > 0);
    assert_eq!(telemetry.direct_io_fallback_activations, 0);

    repository
        .persist_warm_batch(0, &[delete(3, b"first"), upsert(4, b"second", 7_007)])
        .await?;
    repository.sync().await?;
    drop(repository);

    let reopened = BitcaskDiskRepository::open_with_options(&path, options())?;
    assert!(reopened.get(b"first", 0).await?.is_none());
    assert_eq!(
        reopened
            .get(b"second", 0)
            .await?
            .expect("recovered second")
            .value
            .len(),
        7_007
    );
    Ok(())
}

#[tokio::test]
async fn direct_rotation_preserves_empty_and_exact_segment_boundaries()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let exact_options = BitcaskOptions {
        max_segment_bytes: 4_096,
        ..options()
    };

    let exact = BitcaskDiskRepository::open_with_options_and_backend(
        &dir.path().join("exact-initial.log"),
        exact_options,
        BitcaskWriteBackend::IoUring(direct_config()),
    )?;
    exact
        .persist_warm_batch(0, &[upsert_with_record_bytes(1, b"exact-initial", 4_096)])
        .await?;
    assert_eq!(exact.telemetry().segment_count, 1);
    assert_eq!(exact.telemetry().segment_total_bytes, 4_096);

    let exact_after_prefix = BitcaskDiskRepository::open_with_options_and_backend(
        &dir.path().join("exact-after-prefix.log"),
        exact_options,
        BitcaskWriteBackend::IoUring(direct_config()),
    )?;
    exact_after_prefix
        .persist_warm_batch(0, &[upsert_with_record_bytes(2, b"prefix", 1_024)])
        .await?;
    exact_after_prefix
        .persist_warm_batch(0, &[upsert_with_record_bytes(3, b"remainder", 3_072)])
        .await?;
    assert_eq!(exact_after_prefix.telemetry().segment_count, 1);
    assert_eq!(exact_after_prefix.telemetry().segment_total_bytes, 4_096);
    Ok(())
}

#[tokio::test]
async fn direct_batch_coalesces_within_limit_and_splits_only_on_overflow()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let bounded_options = BitcaskOptions {
        max_segment_bytes: 4_096,
        ..options()
    };

    let coalesced = BitcaskDiskRepository::open_with_options_and_backend(
        &dir.path().join("coalesced.log"),
        bounded_options,
        BitcaskWriteBackend::IoUring(direct_config()),
    )?;
    let before = coalesced.telemetry().direct_io_submissions;
    coalesced
        .persist_warm_batch(
            0,
            &[
                upsert_with_record_bytes(1, b"first-half", 2_048),
                upsert_with_record_bytes(2, b"second-half", 2_048),
            ],
        )
        .await?;
    let after = coalesced.telemetry();
    assert_eq!(after.direct_io_submissions - before, 1);
    assert_eq!(after.segment_count, 1);
    assert_eq!(after.segment_total_bytes, 4_096);

    let split = BitcaskDiskRepository::open_with_options_and_backend(
        &dir.path().join("split.log"),
        bounded_options,
        BitcaskWriteBackend::IoUring(direct_config()),
    )?;
    split
        .persist_warm_batch(
            0,
            &[
                upsert_with_record_bytes(3, b"split-a", 1_000),
                upsert_with_record_bytes(4, b"split-b", 1_000),
                upsert_with_record_bytes(5, b"split-c", 2_500),
            ],
        )
        .await?;
    let split_metrics = split.telemetry();
    assert_eq!(split_metrics.direct_io_submitted_bytes, 8_192);
    assert_eq!(split_metrics.direct_io_logical_bytes, 4_500);
    assert_eq!(
        split_metrics.direct_io_submissions,
        split_metrics.direct_io_completions
    );
    assert_eq!(split_metrics.segment_count, 2);
    assert_eq!(split_metrics.segment_total_bytes, 4_500);
    Ok(())
}

#[tokio::test]
async fn direct_batch_validation_fails_before_publishing_partial_state()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let path = dir.path().join("validation.log");
    let repository = BitcaskDiskRepository::open_with_options_and_backend(
        &path,
        options(),
        BitcaskWriteBackend::IoUring(direct_config()),
    )?;
    let valid = upsert(1, b"valid", 32);
    let oversized = upsert(2, b"oversized", 64 * 1024 + 1);

    assert!(
        repository
            .persist_warm_batch(0, &[valid, oversized])
            .await
            .is_err()
    );
    assert!(repository.get(b"valid", 0).await?.is_none());
    assert!(repository.get(b"oversized", 0).await?.is_none());
    assert_eq!(repository.telemetry().direct_io_logical_bytes, 0);
    Ok(())
}

#[tokio::test]
async fn direct_writer_reopens_after_rotation_and_compaction()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let rotating_path = dir.path().join("rotating.log");
    let rotating_options = BitcaskOptions {
        max_segment_bytes: 4_096,
        ..options()
    };
    let rotating = BitcaskDiskRepository::open_with_options_and_backend(
        &rotating_path,
        rotating_options,
        BitcaskWriteBackend::IoUring(direct_config()),
    )?;
    rotating
        .persist_warm_batch(0, &[upsert(1, b"rotate-a", 3_001)])
        .await?;
    rotating
        .persist_warm_batch(0, &[upsert(2, b"rotate-b", 3_003)])
        .await?;
    rotating.sync().await?;
    assert_eq!(rotating.telemetry().segment_count, 2);
    drop(rotating);

    let reopened = BitcaskDiskRepository::open_with_options(&rotating_path, rotating_options)?;
    assert!(reopened.get(b"rotate-a", 0).await?.is_some());
    assert!(reopened.get(b"rotate-b", 0).await?.is_some());
    drop(reopened);

    let compacting_path = dir.path().join("compacting.log");
    let compacting_options = BitcaskOptions {
        compaction_min_stale_ratio: 0.01,
        compaction_min_stale_bytes: 1,
        ..options()
    };
    let compacting = BitcaskDiskRepository::open_with_options_and_backend(
        &compacting_path,
        compacting_options,
        BitcaskWriteBackend::IoUring(direct_config()),
    )?;
    compacting
        .persist_warm_batch(0, &[upsert(3, b"compact", 1_001)])
        .await?;
    compacting
        .persist_warm_batch(0, &[upsert(4, b"compact", 1_003)])
        .await?;
    assert_eq!(compacting.telemetry().compaction_count, 0);
    assert!(compacting.compact_if_needed().await?);
    assert_eq!(compacting.telemetry().compaction_count, 1);
    compacting
        .persist_warm_batch(0, &[upsert(5, b"after-compaction", 777)])
        .await?;
    compacting.sync().await?;
    drop(compacting);

    let reopened = BitcaskDiskRepository::open_with_options(&compacting_path, compacting_options)?;
    assert_eq!(
        reopened
            .get(b"compact", 0)
            .await?
            .expect("compacted")
            .value
            .len(),
        1_003
    );
    assert_eq!(
        reopened
            .get(b"after-compaction", 0)
            .await?
            .expect("post-compaction")
            .value
            .len(),
        777
    );
    Ok(())
}

#[tokio::test]
async fn warm_pipeline_exposes_direct_io_backend_and_pool_metrics()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let disk = Arc::new(BitcaskDiskRepository::open_with_options_and_backend(
        &dir.path().join("pipeline.log"),
        options(),
        BitcaskWriteBackend::IoUring(direct_config()),
    )?);
    let disk_port: Arc<dyn DiskRepository> = disk;
    let sink = Arc::new(DiskWarmBatchSink::new(disk_port));
    let pipeline = WarmPipeline::start(
        WarmPipelineConfig {
            worker_threads: 1,
            queue_capacity: 16,
            enqueue_timeout_ms: 100,
            persistence_timeout_ms: 1_000,
            batch_max_ops: 4,
            batch_max_bytes: 128 * 1024,
            batch_min_ms: 1,
            batch_max_ms: 10,
            max_retries: 2,
            retry_base_ms: 1,
            retry_max_ms: 4,
        },
        sink,
    )?;
    let command = upsert(1, b"pipeline", 513);
    pipeline.enqueue(command.clone()).await?;
    pipeline
        .wait_for_sequence(&command.key, command.sequence)
        .await?;

    let metrics = pipeline.metrics();
    assert_eq!(metrics.backend, "io-uring-odirect-bitcask");
    assert_eq!(metrics.persisted_ops, 1);
    assert!(metrics.sink.submissions >= 1);
    assert_eq!(metrics.sink.submissions, metrics.sink.completions);
    assert_eq!(metrics.sink.buffers_total, 2);
    assert_eq!(metrics.sink.buffers_free, 2);
    assert_eq!(metrics.sink.cancellations, 0);
    assert_eq!(metrics.sink.fallback_activations, 0);

    pipeline.close_admission();
    pipeline.wait_until_idle(Duration::from_secs(1)).await?;
    pipeline.sync_backend().await?;
    pipeline.stop_workers(Duration::from_secs(1)).await?;
    Ok(())
}

#[tokio::test]
async fn persistent_set_and_delete_use_direct_cqe_before_durable_ack()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let path = dir.path().join("persistent.log");
    let repository = BitcaskDiskRepository::open_with_options_and_backend(
        &path,
        options(),
        BitcaskWriteBackend::IoUring(direct_config()),
    )?;
    repository
        .set_durable(
            Bytes::from_static(b"persistent"),
            ValueRecord {
                value: Bytes::from_static(b"durable-value"),
                class: StorageClass::Persistent,
                expires_at_ms: None,
            },
        )
        .await?;
    let after_set = repository.telemetry();
    assert_eq!(after_set.durable_write_count, 1);
    assert_eq!(after_set.direct_io_syncs, 1);
    assert_eq!(
        after_set.direct_io_submissions,
        after_set.direct_io_completions
    );

    repository.delete_durable(b"persistent").await?;
    let after_delete = repository.telemetry();
    assert_eq!(after_delete.durable_write_count, 2);
    assert_eq!(after_delete.direct_io_syncs, 2);
    drop(repository);

    let reopened = BitcaskDiskRepository::open_with_options(&path, options())?;
    assert!(reopened.get(b"persistent", 0).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn durable_direct_batch_uses_one_sync_for_all_acknowledged_commands()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let repository = BitcaskDiskRepository::open_with_options_and_backend(
        &dir.path().join("durable-batch.log"),
        options(),
        BitcaskWriteBackend::IoUring(direct_config()),
    )?;
    let commands = [
        upsert(1, b"batch-a", 256),
        upsert(2, b"batch-b", 256),
        upsert(3, b"batch-c", 256),
    ];
    let before = repository.telemetry();
    repository
        .persist_batch_with_durability(0, &commands, WriteDurability::Durable)
        .await?;
    let after = repository.telemetry();

    assert_eq!(after.direct_io_syncs - before.direct_io_syncs, 1);
    assert_eq!(after.durable_write_count - before.durable_write_count, 3);
    for command in &commands {
        assert!(repository.get(&command.key, 0).await?.is_some());
    }
    Ok(())
}
