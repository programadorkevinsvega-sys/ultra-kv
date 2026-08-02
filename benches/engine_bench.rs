use bytes::Bytes;
use criterion::{Criterion, criterion_group, criterion_main};
use ultra_kv::bootstrap::config::ServerConfig;
use ultra_kv::bootstrap::wiring::build_app;
use ultra_kv::domain::entities::storage::StorageClass;

fn bench_set_get(c: &mut Criterion) {
    let cfg = ServerConfig {
        bind_addr: "127.0.0.1:0".to_string(),
        data_path: std::env::temp_dir().join("ultra_kv_bench.log"),
        ttl_sweep_interval_ms: 10_000,
        ttl_sweep_chunk_size: 128,
        max_key_bytes: 64 * 1024,
        max_value_bytes: 4 * 1024 * 1024,
        max_ttl_ms: 365 * 24 * 60 * 60 * 1_000,
        tcp_max_connections: 128,
        tcp_max_frame_bytes: 8 * 1024 * 1024,
        tcp_idle_timeout_ms: 5_000,
        tcp_io_timeout_ms: 5_000,
        shutdown_grace_ms: 5_000,
        tcp_v1_pipeline_max_ops: 64,
        tcp_v1_pipeline_max_bytes: 16 * 1024 * 1024,
        tcp_v1_pipeline_max_micros: 1_000,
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
        metrics_enabled: false,
        rust_log: "info".to_string(),
    };

    let app = match build_app(&cfg) {
        Ok(app) => app,
        Err(err) => {
            panic!("build_app failed in benchmark setup: {err}");
        }
    };
    let rt = match tokio::runtime::Runtime::new() {
        Ok(rt) => rt,
        Err(err) => {
            panic!("runtime creation failed in benchmark setup: {err}");
        }
    };

    c.bench_function("set_get_warm", |b| {
        b.iter(|| {
            rt.block_on(async {
                let key = Bytes::from_static(b"bench-key");
                let value = Bytes::from_static(b"bench-value");
                match app
                    .use_case
                    .set(key.clone(), value, None, StorageClass::Warm)
                    .await
                {
                    Ok(()) => {}
                    Err(err) => panic!("benchmark set failed: {err}"),
                }
                match app.use_case.get(&key).await {
                    Ok(_) => {}
                    Err(err) => panic!("benchmark get failed: {err}"),
                }
            });
        });
    });
}

criterion_group!(benches, bench_set_get);
criterion_main!(benches);
