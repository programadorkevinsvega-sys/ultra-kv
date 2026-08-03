use bytes::Bytes;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use ultra_kv::EngineTarget;
use ultra_kv::application::dashmap_engine::DashMapEngine;
use ultra_kv::bootstrap::config::ServerConfig;
use ultra_kv::bootstrap::wiring::build_app;
use ultra_kv::interfaces::tcp::TcpKvServer;
use ultra_kv::sdk::client::KvClient;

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

#[tokio::test]
async fn set_get_roundtrip_over_tcp() -> Result<(), Box<dyn std::error::Error>> {
    let cfg = ServerConfig {
        bind_addr: "127.0.0.1:0".to_string(),
        data_path: std::env::temp_dir().join("ultra_kv_tcp_test.log"),
        ttl_sweep_interval_ms: 500,
        ttl_sweep_chunk_size: 64,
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
    };

    cleanup_bitcask_artifacts(&cfg.data_path)?;
    let app = build_app(&cfg)?;
    let server = TcpKvServer::bind(
        &cfg.bind_addr,
        DashMapEngine::new(app.use_case.clone()),
        EngineTarget::Hot,
    )
    .await?;
    let bind_addr = server.local_addr()?.to_string();

    let server_task = tokio::spawn(async move { server.run().await });

    let mut client = KvClient::connect(&bind_addr, EngineTarget::Hot).await?;
    client
        .set(
            Bytes::from_static(b"it:key"),
            Bytes::from_static(b"it:value"),
            None,
        )
        .await?;

    let value = client.get(Bytes::from_static(b"it:key")).await?;
    let value = match value {
        Some(value) => value,
        None => return Err("missing value in integration test".into()),
    };

    assert_eq!(value, Bytes::from_static(b"it:value"));

    server_task.abort();
    app.ttl_sweeper.abort();
    app.wal_flusher.abort();
    Ok(())
}
