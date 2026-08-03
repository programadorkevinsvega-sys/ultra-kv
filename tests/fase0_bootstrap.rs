use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use bytes::Bytes;
use ultra_kv::bootstrap::config::ServerConfig;
use ultra_kv::bootstrap::wiring::build_app;
use ultra_kv::infrastructure::disk::{BitcaskWriteBackend, DirectIoConfig};
use ultra_kv::{KvError, StorageClass};

fn cleanup_bitcask_artifacts(path: &Path) -> Result<(), Box<dyn std::error::Error>> {
    let parent = path
        .parent()
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("."));
    let base_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or("invalid path filename")?
        .to_string();
    let segment_prefix = format!("{base_name}.segment.");

    for entry in std::fs::read_dir(parent)? {
        let entry = entry?;
        let file_name = match entry.file_name().into_string() {
            Ok(name) => name,
            Err(_) => continue,
        };
        if (file_name == base_name || file_name.starts_with(&segment_prefix))
            && let Err(err) = std::fs::remove_file(entry.path())
            && err.kind() != ErrorKind::NotFound
        {
            return Err(err.into());
        }
    }
    Ok(())
}

fn valid_config() -> ServerConfig {
    ServerConfig {
        bind_addr: "127.0.0.1:0".to_string(),
        data_path: std::env::temp_dir().join("ultra_kv_fase0_bootstrap.log"),
        ttl_sweep_interval_ms: 250,
        ttl_sweep_chunk_size: 128,
        max_key_bytes: 64 * 1024,
        max_value_bytes: 4 * 1024 * 1024,
        max_ttl_ms: 365 * 24 * 60 * 60 * 1_000,
        tcp_max_connections: 128,
        tcp_max_frame_bytes: 8 * 1024 * 1024,
        tcp_idle_timeout_ms: 5_000,
        tcp_io_timeout_ms: 5_000,
        shutdown_grace_ms: 5_000,
        tcp_v2_pipeline_max_ops: 64,
        tcp_v2_pipeline_max_bytes: 16 * 1024 * 1024,
        tcp_v2_pipeline_max_micros: 1_000,
        tcp_busy_poll_micros: 0,
        cache_max_entries: 4096,
        cache_memory_limit_bytes: u64::MAX,
        cache_eviction_batch_size: 32,
        cache_eviction_sample_size: 64,
        cache_promotion_read_threshold: 3,
        warm_pipeline: ultra_kv::WarmPipelineConfig::default(),
        bitcask_write_backend: Default::default(),
        bitcask_max_segment_bytes: 4 * 1024 * 1024,
        bitcask_compaction_min_stale_ratio: 0.35,
        bitcask_compaction_min_stale_bytes: 256 * 1024,
        bitcask_compaction_check_interval_ms: 1_000,
        bitcask_wal_sync_every_n_writes: 64,
        bitcask_wal_sync_max_interval_ms: 25,
        bitcask_read_buffer_count: 8,
        bitcask_read_buffer_bytes: 4_268_032,
        bitcask_read_buffer_alignment: 4_096,
        bitcask_read_buffer_acquire_timeout_ms: 50,
        metrics_enabled: true,
        rust_log: "info".to_string(),
    }
}

#[tokio::test]
async fn fase0_bootstrap_builds_with_explicit_config() -> Result<(), Box<dyn std::error::Error>> {
    let cfg = valid_config();

    cleanup_bitcask_artifacts(&cfg.data_path)?;
    let app = build_app(&cfg)?;
    let stats = app.use_case.stats();
    assert_eq!(stats.items, 0);
    app.ttl_sweeper.abort();
    app.wal_flusher.abort();
    Ok(())
}

#[tokio::test]
async fn disabled_metrics_preserve_behavior_without_collecting_engine_telemetry()
-> Result<(), Box<dyn std::error::Error>> {
    let directory = tempfile::tempdir()?;
    let mut config = valid_config();
    config.data_path = directory.path().join("metrics-disabled.log");
    config.metrics_enabled = false;

    let app = build_app(&config)?;
    assert!(!app.use_case.metrics_enabled());
    app.use_case
        .set(
            Bytes::from_static(b"key"),
            Bytes::from_static(b"value"),
            None,
            StorageClass::Hot,
        )
        .await?;
    assert_eq!(
        app.use_case.get(b"key").await?,
        Some(Bytes::from_static(b"value"))
    );

    let stats = app.use_case.stats();
    assert_eq!(stats.items, 1);
    assert_eq!(stats.hits, 0);
    assert_eq!(stats.disk_writes, 0);
    assert!(app.use_case.warm_pipeline_metrics().is_none());
    assert_eq!(
        app.use_case.observability_snapshot().disk,
        Default::default()
    );
    app.shutdown().await?;
    Ok(())
}

#[test]
fn fase0_bootstrap_propagates_storage_open_failures() -> Result<(), Box<dyn std::error::Error>> {
    let mut invalid_config = valid_config();
    invalid_config.max_key_bytes = 0;
    assert!(matches!(
        build_app(&invalid_config),
        Err(KvError::InvalidConfig(_))
    ));

    let directory = tempfile::tempdir()?;
    let occupied_parent = directory.path().join("occupied");
    std::fs::write(&occupied_parent, b"not a directory")?;
    let mut config = valid_config();
    config.data_path = occupied_parent.join("data.log");

    let error = match build_app(&config) {
        Ok(app) => {
            app.ttl_sweeper.abort();
            app.wal_flusher.abort();
            panic!("storage path must be rejected");
        }
        Err(error) => error,
    };
    assert!(
        matches!(
            error,
            KvError::Io(ref source)
                if matches!(
                    source.kind(),
                    ErrorKind::AlreadyExists
                        | ErrorKind::NotADirectory
                        | ErrorKind::IsADirectory
                )
        ),
        "unexpected storage error: {error}",
    );
    Ok(())
}

#[test]
fn server_config_rejects_every_cross_field_invariant() {
    let mut invalid = Vec::<ServerConfig>::new();

    let mut candidate = valid_config();
    candidate.bind_addr = "invalid".into();
    invalid.push(candidate);
    let mut candidate = valid_config();
    candidate.data_path = PathBuf::new();
    invalid.push(candidate);
    let mut candidate = valid_config();
    candidate.ttl_sweep_interval_ms = 0;
    invalid.push(candidate);
    let mut candidate = valid_config();
    candidate.ttl_sweep_chunk_size = 0;
    invalid.push(candidate);
    let mut candidate = valid_config();
    candidate.max_key_bytes = 0;
    invalid.push(candidate);
    let mut candidate = valid_config();
    candidate.max_value_bytes = 0;
    invalid.push(candidate);
    let mut candidate = valid_config();
    candidate.max_ttl_ms = 0;
    invalid.push(candidate);
    let mut candidate = valid_config();
    candidate.tcp_max_connections = 0;
    invalid.push(candidate);
    let mut candidate = valid_config();
    candidate.tcp_max_frame_bytes = 0;
    invalid.push(candidate);
    let mut candidate = valid_config();
    candidate.tcp_max_frame_bytes = usize::MAX;
    invalid.push(candidate);
    let mut candidate = valid_config();
    candidate.max_key_bytes = candidate.tcp_max_frame_bytes;
    invalid.push(candidate);
    let mut candidate = valid_config();
    candidate.max_value_bytes = candidate.tcp_max_frame_bytes;
    invalid.push(candidate);
    let mut candidate = valid_config();
    candidate.tcp_idle_timeout_ms = 0;
    invalid.push(candidate);
    let mut candidate = valid_config();
    candidate.tcp_io_timeout_ms = 0;
    invalid.push(candidate);
    let mut candidate = valid_config();
    candidate.shutdown_grace_ms = 0;
    invalid.push(candidate);
    let mut candidate = valid_config();
    candidate.cache_max_entries = 0;
    invalid.push(candidate);
    let mut candidate = valid_config();
    candidate.cache_eviction_batch_size = 0;
    invalid.push(candidate);
    let mut candidate = valid_config();
    candidate.cache_eviction_sample_size = 0;
    invalid.push(candidate);
    let mut candidate = valid_config();
    candidate.cache_promotion_read_threshold = 0;
    invalid.push(candidate);
    let mut candidate = valid_config();
    candidate.warm_pipeline.worker_threads = 0;
    invalid.push(candidate);
    let mut candidate = valid_config();
    let direct = DirectIoConfig {
        queue_depth: 0,
        ..DirectIoConfig::default()
    };
    candidate.bitcask_write_backend = BitcaskWriteBackend::IoUring(direct);
    invalid.push(candidate);
    let mut candidate = valid_config();
    candidate.bitcask_max_segment_bytes = 0;
    invalid.push(candidate);
    let mut candidate = valid_config();
    candidate.bitcask_wal_sync_every_n_writes = 0;
    invalid.push(candidate);
    let mut candidate = valid_config();
    candidate.bitcask_wal_sync_max_interval_ms = 0;
    invalid.push(candidate);
    let mut candidate = valid_config();
    candidate.bitcask_compaction_min_stale_ratio = 1.1;
    invalid.push(candidate);
    let mut candidate = valid_config();
    candidate.rust_log = " ".into();
    invalid.push(candidate);

    for candidate in invalid {
        assert!(candidate.validate().is_err());
    }
    assert!(valid_config().validate().is_ok());
}
