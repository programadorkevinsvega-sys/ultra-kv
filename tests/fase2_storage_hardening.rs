use std::fs::{create_dir, remove_dir, write};
use std::io::{BufRead, BufReader, Write};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use tempfile::tempdir;
use ultra_kv::application::use_cases::{HybridCacheConfig, KvUseCase};
use ultra_kv::bootstrap::config::ServerConfig;
use ultra_kv::bootstrap::wiring::build_app;
use ultra_kv::domain::entities::record::ValueRecord;
use ultra_kv::domain::entities::storage::StorageClass;
use ultra_kv::domain::entities::warm_write::{
    WarmWriteCommand, WarmWriteOperation, WarmWriteSequence,
};
use ultra_kv::domain::ports::disk_repository::DiskRepository;
use ultra_kv::domain::services::{DefaultStoragePolicy, StoragePolicy};
use ultra_kv::infrastructure::disk::{BitcaskDiskRepository, BitcaskOptions};
use ultra_kv::infrastructure::memory::DashMapCacheRepository;

fn options() -> BitcaskOptions {
    BitcaskOptions {
        max_segment_bytes: 4 * 1024 * 1024,
        compaction_min_stale_ratio: 1.0,
        compaction_min_stale_bytes: u64::MAX / 2,
        wal_sync_every_n_writes: 1_000,
        wal_sync_max_interval_ms: 60_000,
        max_key_bytes: 64,
        max_value_bytes: 1_024,
        ..BitcaskOptions::default()
    }
}

fn record(value: impl Into<Bytes>, class: StorageClass) -> ValueRecord {
    ValueRecord {
        value: value.into(),
        class,
        expires_at_ms: None,
    }
}

#[tokio::test]
async fn durable_ack_flushes_while_eventual_write_remains_pending()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let repo = BitcaskDiskRepository::open_with_options(&dir.path().join("data.log"), options())?;

    repo.set(
        Bytes::from_static(b"eventual"),
        record(Bytes::from_static(b"one"), StorageClass::Warm),
    )
    .await?;
    let eventual = repo.telemetry();
    assert_eq!(eventual.wal_flush_count, 0);
    assert_eq!(eventual.wal_pending_writes, 1);
    assert_eq!(eventual.durable_write_count, 0);

    repo.set_durable(
        Bytes::from_static(b"durable"),
        record(Bytes::from_static(b"two"), StorageClass::Persistent),
    )
    .await?;
    let durable = repo.telemetry();
    assert_eq!(durable.wal_pending_writes, 0);
    assert_eq!(durable.wal_flush_count, 1);
    assert_eq!(durable.durable_write_count, 1);
    Ok(())
}

#[tokio::test]
async fn persistent_use_case_set_requires_sync_before_ack() -> Result<(), Box<dyn std::error::Error>>
{
    let dir = tempdir()?;
    let cache = Arc::new(DashMapCacheRepository::new());
    let disk = Arc::new(BitcaskDiskRepository::open_with_options(
        &dir.path().join("policy.log"),
        options(),
    )?);
    let policy: Arc<dyn StoragePolicy> = Arc::new(DefaultStoragePolicy);
    let use_case = KvUseCase::new_with_config(cache, disk, policy, HybridCacheConfig::default())?;

    use_case
        .set(
            Bytes::from_static(b"persistent"),
            Bytes::from_static(b"value"),
            None,
            StorageClass::Persistent,
        )
        .await?;

    let stats = use_case.stats();
    assert_eq!(stats.wal_pending_writes, 0);
    assert_eq!(stats.durable_write_count, 1);
    assert_eq!(stats.wal_flush_count, 1);
    Ok(())
}

#[tokio::test]
async fn bitcask_limits_accept_boundary_and_reject_boundary_plus_one()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let repo = BitcaskDiskRepository::open_with_options(&dir.path().join("limits.log"), options())?;

    repo.set_durable(
        Bytes::from(vec![b'k'; 64]),
        record(Bytes::from(vec![b'v'; 1_024]), StorageClass::Persistent),
    )
    .await?;
    assert!(
        repo.set(
            Bytes::from(vec![b'k'; 65]),
            record(Bytes::from_static(b"value"), StorageClass::Cold),
        )
        .await
        .is_err()
    );
    assert!(
        repo.set(
            Bytes::from_static(b"key"),
            record(Bytes::from(vec![b'v'; 1_025]), StorageClass::Cold),
        )
        .await
        .is_err()
    );
    assert_eq!(repo.len(), 1);
    Ok(())
}

#[test]
fn replay_rejects_oversized_lengths_before_allocating_payload()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let logical_path = dir.path().join("malformed.log");
    let segment_path = dir
        .path()
        .join("malformed.log.segment.00000000000000000001");
    let mut header = vec![0u8; 30];
    header[0] = 11;
    header[1..5].copy_from_slice(&u32::MAX.to_le_bytes());
    header[5..9].copy_from_slice(&u32::MAX.to_le_bytes());
    write(segment_path, header)?;

    let result = BitcaskDiskRepository::open_with_options(&logical_path, options());
    assert!(result.is_err());
    Ok(())
}

#[test]
fn startup_removes_only_owned_stale_compaction_files() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let logical_path = dir.path().join("cleanup.log");
    let stale_temp = dir
        .path()
        .join("cleanup.log.segment.00000000000000000002.tmp");
    let unrelated = dir.path().join("unrelated.tmp");
    write(&stale_temp, b"partial compaction")?;
    write(&unrelated, b"keep")?;

    let _repo = BitcaskDiskRepository::open_with_options(&logical_path, options())?;
    assert!(!stale_temp.exists());
    assert!(unrelated.exists());
    Ok(())
}

#[tokio::test]
async fn failed_compaction_rename_preserves_latest_committed_value()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let logical_path = dir.path().join("rename.log");
    let blocked_final = dir.path().join("rename.log.segment.00000000000000000002");
    let compacting = BitcaskOptions {
        compaction_min_stale_ratio: 0.10,
        compaction_min_stale_bytes: 1,
        ..options()
    };
    let repo = BitcaskDiskRepository::open_with_options(&logical_path, compacting)?;
    repo.set_durable(
        Bytes::from_static(b"key"),
        record(Bytes::from_static(b"old"), StorageClass::Persistent),
    )
    .await?;
    create_dir(&blocked_final)?;

    repo.set_durable(
        Bytes::from_static(b"key"),
        record(Bytes::from_static(b"new"), StorageClass::Persistent),
    )
    .await?;
    assert!(repo.compact_if_needed().await.is_err());
    assert_eq!(repo.telemetry().compaction_failure_count, 1);
    assert_eq!(
        repo.get(b"key", 0)
            .await?
            .ok_or("missing latest value")?
            .value,
        Bytes::from_static(b"new")
    );
    repo.sync().await?;
    drop(repo);
    remove_dir(blocked_final)?;

    let reopened = BitcaskDiskRepository::open_with_options(&logical_path, compacting)?;
    assert_eq!(
        reopened
            .get(b"key", 0)
            .await?
            .ok_or("missing recovered value")?
            .value,
        Bytes::from_static(b"new")
    );
    Ok(())
}

#[tokio::test]
async fn failed_rotation_does_not_ack_or_lose_previous_segment()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let logical_path = dir.path().join("rotation.log");
    let blocked_segment = dir.path().join("rotation.log.segment.00000000000000000002");
    let rotating = BitcaskOptions {
        max_segment_bytes: 64,
        ..options()
    };
    let repo = BitcaskDiskRepository::open_with_options(&logical_path, rotating)?;
    repo.set_durable(
        Bytes::from_static(b"first"),
        record(Bytes::from(vec![1; 40]), StorageClass::Persistent),
    )
    .await?;
    create_dir(&blocked_segment)?;

    let second = repo
        .set_durable(
            Bytes::from_static(b"second"),
            record(Bytes::from(vec![2; 40]), StorageClass::Persistent),
        )
        .await;
    assert!(second.is_err());
    drop(repo);
    remove_dir(blocked_segment)?;

    let reopened = BitcaskDiskRepository::open_with_options(&logical_path, rotating)?;
    assert!(reopened.get(b"first", 0).await?.is_some());
    assert!(reopened.get(b"second", 0).await?.is_none());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_durable_writes_replay_without_loss() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let logical_path = dir.path().join("concurrent.log");
    let repo = Arc::new(BitcaskDiskRepository::open_with_options(
        &logical_path,
        options(),
    )?);
    let mut tasks = Vec::new();
    for index in 0u8..32 {
        let repo = Arc::clone(&repo);
        tasks.push(tokio::spawn(async move {
            repo.set_durable(
                Bytes::from(vec![index]),
                record(Bytes::from(vec![index; 16]), StorageClass::Persistent),
            )
            .await
        }));
    }
    for task in tasks {
        task.await??;
    }
    assert_eq!(repo.telemetry().durable_write_count, 32);
    drop(repo);

    let reopened = BitcaskDiskRepository::open_with_options(&logical_path, options())?;
    for index in 0u8..32 {
        assert_eq!(
            reopened
                .get(&[index], 0)
                .await?
                .ok_or("missing durable key")?
                .value,
            Bytes::from(vec![index; 16])
        );
    }
    Ok(())
}

#[tokio::test]
async fn expired_disk_record_is_removed_from_live_index() -> Result<(), Box<dyn std::error::Error>>
{
    let dir = tempdir()?;
    let repo = BitcaskDiskRepository::open_with_options(&dir.path().join("ttl.log"), options())?;
    repo.set_durable(
        Bytes::from_static(b"ttl"),
        ValueRecord {
            value: Bytes::from_static(b"value"),
            class: StorageClass::Persistent,
            expires_at_ms: Some(10),
        },
    )
    .await?;
    assert_eq!(repo.len(), 1);
    assert!(repo.get(b"ttl", 10).await?.is_none());
    assert_eq!(repo.len(), 0);
    Ok(())
}

#[tokio::test]
async fn bitcask_public_contract_covers_warm_batches_reads_and_ttl_sweeps()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let repo =
        BitcaskDiskRepository::open_with_options(&dir.path().join("contract.log"), options())?;

    assert!(repo.is_empty());
    assert!(!repo.contains_key(b"missing"));
    assert!(!repo.contains_key_at(b"missing", 10));
    assert!(repo.get(b"missing", 10).await?.is_none());
    repo.persist_warm_batch(0, &[]).await?;

    let upsert = |sequence, key: &'static [u8], expires_at_ms| {
        WarmWriteCommand::new(
            WarmWriteSequence::new(sequence)?,
            Bytes::from_static(key),
            WarmWriteOperation::Upsert(ValueRecord {
                value: Bytes::from_static(b"value"),
                class: StorageClass::Warm,
                expires_at_ms,
            }),
        )
    };
    let commands = [
        upsert(1, b"live", None)?,
        upsert(2, b"expired-read", Some(10))?,
        upsert(3, b"expired-sweep-a", Some(10))?,
        upsert(4, b"expired-sweep-b", Some(10))?,
        upsert(5, b"transient", None)?,
        WarmWriteCommand::new(
            WarmWriteSequence::new(6)?,
            Bytes::from_static(b"transient"),
            WarmWriteOperation::Delete,
        )?,
    ];
    repo.persist_warm_batch(0, &commands).await?;

    assert!(!repo.is_empty());
    assert_eq!(repo.len(), 4);
    assert!(repo.contains_key(b"live"));
    assert!(!repo.contains_key(b"transient"));
    assert!(repo.contains_key_at(b"live", 10));
    assert!(!repo.contains_key_at(b"expired-read", 10));
    assert_eq!(
        repo.get(b"live", 10)
            .await?
            .ok_or("missing live record")?
            .value,
        Bytes::from_static(b"value")
    );
    assert!(repo.get(b"expired-read", 10).await?.is_none());

    assert_eq!(repo.sweep_expired(10, 0), 0);
    assert_eq!(repo.sweep_expired(10, 1), 1);
    assert_eq!(repo.sweep_expired(10, usize::MAX), 1);
    assert_eq!(repo.live_len(10), 1);

    let delete_live = WarmWriteCommand::new(
        WarmWriteSequence::new(7)?,
        Bytes::from_static(b"live"),
        WarmWriteOperation::Delete,
    )?;
    repo.persist_warm_batch(1, &[delete_live]).await?;
    assert!(repo.is_empty());
    Ok(())
}

#[tokio::test]
async fn coordinated_app_shutdown_flushes_eventual_batch() -> Result<(), Box<dyn std::error::Error>>
{
    let dir = tempdir()?;
    let logical_path = dir.path().join("shutdown.log");
    let config = ServerConfig {
        bind_addr: "127.0.0.1:0".to_string(),
        data_path: logical_path.clone(),
        ttl_sweep_interval_ms: 60_000,
        ttl_sweep_chunk_size: 16,
        max_key_bytes: 64,
        max_value_bytes: 1_024,
        max_ttl_ms: 60_000,
        tcp_max_connections: 16,
        tcp_max_frame_bytes: 8 * 1024,
        tcp_idle_timeout_ms: 1_000,
        tcp_io_timeout_ms: 1_000,
        shutdown_grace_ms: 1_000,
        tcp_v1_pipeline_max_ops: 64,
        tcp_v1_pipeline_max_bytes: 16 * 1024 * 1024,
        tcp_v1_pipeline_max_micros: 1_000,
        tcp_busy_poll_micros: 0,
        cache_max_entries: 128,
        cache_memory_limit_bytes: u64::MAX,
        cache_eviction_batch_size: 8,
        cache_eviction_sample_size: 16,
        cache_promotion_read_threshold: 3,
        warm_pipeline: ultra_kv::WarmPipelineConfig::default(),
        bitcask_write_backend: Default::default(),
        bitcask_max_segment_bytes: 4 * 1024 * 1024,
        bitcask_compaction_min_stale_ratio: 1.0,
        bitcask_compaction_min_stale_bytes: u64::MAX / 2,
        bitcask_compaction_check_interval_ms: 1_000,
        bitcask_wal_sync_every_n_writes: 1_000,
        bitcask_wal_sync_max_interval_ms: 60_000,
        bitcask_read_buffer_count: 8,
        bitcask_read_buffer_bytes: 4_268_032,
        bitcask_read_buffer_alignment: 4_096,
        bitcask_read_buffer_acquire_timeout_ms: 50,
        metrics_enabled: true,
        rust_log: "info".to_string(),
    };
    let app = build_app(&config)?;
    app.use_case
        .set(
            Bytes::from_static(b"warm"),
            Bytes::from_static(b"value"),
            None,
            StorageClass::Warm,
        )
        .await?;
    assert_eq!(
        app.use_case
            .warm_pipeline_metrics()
            .ok_or("missing WARM pipeline metrics")?
            .enqueued,
        1
    );
    app.shutdown().await?;

    let reopened = BitcaskDiskRepository::open_with_options(&logical_path, options())?;
    assert_eq!(
        reopened
            .get(b"warm", 0)
            .await?
            .ok_or("missing warm key")?
            .value,
        Bytes::from_static(b"value")
    );
    Ok(())
}

#[tokio::test]
async fn durable_ack_survives_sigkill_and_replay() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let logical_path = dir.path().join("crash.log");
    let current_exe = std::env::current_exe()?;
    let mut child = Command::new(current_exe)
        .args([
            "--ignored",
            "--exact",
            "durable_crash_writer_child",
            "--nocapture",
        ])
        .env("ULTRA_KV_FASE2_CRASH_PATH", &logical_path)
        .stdout(Stdio::piped())
        .spawn()?;
    let stdout = child.stdout.take().ok_or("child stdout unavailable")?;
    let mut reader = BufReader::new(stdout);
    let mut line = String::new();
    loop {
        line.clear();
        if reader.read_line(&mut line)? == 0 {
            return Err("crash child exited before durable acknowledgement".into());
        }
        if line.contains("DURABLE_ACK") {
            break;
        }
    }
    child.kill()?;
    let status = child.wait()?;
    assert!(!status.success());

    let reopened = BitcaskDiskRepository::open_with_options(&logical_path, options())?;
    assert_eq!(
        reopened
            .get(b"crash-key", 0)
            .await?
            .ok_or("durable value lost after SIGKILL")?
            .value,
        Bytes::from_static(b"crash-value")
    );
    Ok(())
}

#[tokio::test]
#[ignore = "subprocess fixture used by durable_ack_survives_sigkill_and_replay"]
async fn durable_crash_writer_child() -> Result<(), Box<dyn std::error::Error>> {
    let Ok(path) = std::env::var("ULTRA_KV_FASE2_CRASH_PATH") else {
        return Ok(());
    };
    let repo = BitcaskDiskRepository::open_with_options(std::path::Path::new(&path), options())?;
    repo.set_durable(
        Bytes::from_static(b"crash-key"),
        record(Bytes::from_static(b"crash-value"), StorageClass::Persistent),
    )
    .await?;
    println!("DURABLE_ACK");
    std::io::stdout().flush()?;
    loop {
        std::thread::sleep(Duration::from_secs(60));
    }
}
