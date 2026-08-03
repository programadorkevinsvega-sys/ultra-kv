use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;
use ultra_kv::application::dashmap_engine::DashMapEngine;
use ultra_kv::bootstrap::config::ServerConfig;
use ultra_kv::bootstrap::wiring::{AppWiring, build_app};
use ultra_kv::domain::entities::record::ValueRecord;
use ultra_kv::domain::entities::storage::StorageClass;
use ultra_kv::domain::ports::cache_repository::CacheRepository;
use ultra_kv::domain::services::{DefaultStoragePolicy, StoragePolicy};
use ultra_kv::infrastructure::disk::BitcaskDiskRepository;
use ultra_kv::infrastructure::memory::DashMapCacheRepository;
use ultra_kv::infrastructure::protocol::{
    V2_RESPONSE_HEADER_BYTES, V2Opcode, V2RequestMode, V2Status, append_v2_request_header,
    try_decode_v2_response_header,
};
use ultra_kv::interfaces::dto::v2_wire::decode_v2_error_payload;
use ultra_kv::interfaces::tcp::{TcpKvServer, TcpServerConfig, TcpServerStats, TcpServerTelemetry};
use ultra_kv::sdk::client::KvClient;
use ultra_kv::{EngineTarget, HybridCacheConfig, KvLimits, KvUseCase};

struct RunningServer {
    _dir: TempDir,
    app: Option<AppWiring>,
    server_task: Option<JoinHandle<std::io::Result<()>>>,
    shutdown: CancellationToken,
    addr: String,
    telemetry: TcpServerTelemetry,
}

impl RunningServer {
    async fn start(
        max_key_bytes: usize,
        max_value_bytes: usize,
        max_ttl_ms: u64,
        tcp: TcpServerConfig,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let config = ServerConfig {
            bind_addr: "127.0.0.1:0".to_string(),
            data_path: dir.path().join("fase1.log"),
            ttl_sweep_interval_ms: 100,
            ttl_sweep_chunk_size: 32,
            max_key_bytes,
            max_value_bytes,
            max_ttl_ms,
            tcp_max_connections: tcp.max_connections,
            tcp_max_frame_bytes: tcp.max_frame_bytes,
            tcp_idle_timeout_ms: tcp.idle_timeout.as_millis() as u64,
            tcp_io_timeout_ms: tcp.io_timeout.as_millis() as u64,
            shutdown_grace_ms: tcp.shutdown_grace.as_millis() as u64,
            tcp_v2_pipeline_max_ops: tcp.v2_pipeline_max_ops,
            tcp_v2_pipeline_max_bytes: tcp.v2_pipeline_max_bytes,
            tcp_v2_pipeline_max_micros: tcp.v2_pipeline_max_duration.as_micros() as u64,
            tcp_busy_poll_micros: tcp.busy_poll_duration.as_micros() as u64,
            cache_max_entries: 4_096,
            cache_memory_limit_bytes: u64::MAX,
            cache_eviction_batch_size: 32,
            cache_eviction_sample_size: 64,
            cache_promotion_read_threshold: 3,
            warm_pipeline: ultra_kv::WarmPipelineConfig::default(),
            bitcask_write_backend: Default::default(),
            bitcask_max_segment_bytes: 4 * 1024 * 1024,
            bitcask_compaction_min_stale_ratio: 1.0,
            bitcask_compaction_min_stale_bytes: u64::MAX / 2,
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
        let app = build_app(&config)?;
        let server = TcpKvServer::bind_with_config(
            &config.bind_addr,
            DashMapEngine::new(app.use_case.clone()),
            EngineTarget::Hot,
            tcp,
        )
        .await?;
        let addr = server.local_addr()?.to_string();
        let telemetry = server.telemetry();
        let shutdown = CancellationToken::new();
        let server_shutdown = shutdown.clone();
        let server_task =
            tokio::spawn(async move { server.run_until(server_shutdown.cancelled()).await });

        Ok(Self {
            _dir: dir,
            app: Some(app),
            server_task: Some(server_task),
            shutdown,
            addr,
            telemetry,
        })
    }

    fn stats(&self) -> TcpServerStats {
        self.telemetry.snapshot()
    }

    async fn wait_for(
        &self,
        predicate: impl Fn(TcpServerStats) -> bool,
    ) -> Result<TcpServerStats, Box<dyn std::error::Error>> {
        timeout(Duration::from_secs(2), async {
            loop {
                let stats = self.stats();
                if predicate(stats) {
                    return stats;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .map_err(|_| "timed out waiting for server telemetry".into())
    }

    async fn stop(mut self) -> Result<TcpServerStats, Box<dyn std::error::Error>> {
        self.shutdown.cancel();
        let server_task = self
            .server_task
            .take()
            .ok_or("server task missing during shutdown")?;
        timeout(Duration::from_secs(2), server_task)
            .await
            .map_err(|_| "server did not stop within test deadline")???;

        let app = self
            .app
            .take()
            .ok_or("application wiring missing during shutdown")?;
        app.shutdown().await?;
        Ok(self.stats())
    }
}

impl Drop for RunningServer {
    fn drop(&mut self) {
        if let Some(server_task) = &self.server_task {
            server_task.abort();
        }
        if let Some(app) = &self.app {
            app.ttl_sweeper.abort();
            app.wal_flusher.abort();
        }
    }
}

fn tcp_config() -> TcpServerConfig {
    TcpServerConfig {
        max_connections: 64,
        max_frame_bytes: 8 * 1024 * 1024,
        idle_timeout: Duration::from_secs(5),
        io_timeout: Duration::from_secs(2),
        shutdown_grace: Duration::from_secs(1),
        v2_pipeline_max_ops: 64,
        v2_pipeline_max_bytes: 16 * 1024 * 1024,
        v2_pipeline_max_duration: Duration::from_millis(1),
        busy_poll_duration: Duration::ZERO,
        metrics_enabled: true,
        external_telemetry_enabled: false,
    }
}

#[tokio::test]
async fn request_limits_reject_invalid_input_and_preserve_connection()
-> Result<(), Box<dyn std::error::Error>> {
    let server = RunningServer::start(8, 16, 100, tcp_config()).await?;
    let mut client = KvClient::connect(&server.addr, EngineTarget::Hot).await?;

    assert!(client.get(Bytes::new()).await.is_err());
    assert!(
        client
            .set(
                Bytes::from_static(b"123456789"),
                Bytes::from_static(b"value"),
                None,
            )
            .await
            .is_err()
    );
    assert!(
        client
            .set(Bytes::from_static(b"valid"), Bytes::from(vec![7; 17]), None,)
            .await
            .is_err()
    );
    assert!(
        client
            .set(
                Bytes::from_static(b"valid"),
                Bytes::from_static(b"value"),
                Some(101),
            )
            .await
            .is_err()
    );

    client
        .set(
            Bytes::from_static(b"valid"),
            Bytes::from_static(b"value"),
            None,
        )
        .await?;
    assert_eq!(
        client.get(Bytes::from_static(b"valid")).await?,
        Some(Bytes::from_static(b"value"))
    );

    let stats = server.stop().await?;
    assert_eq!(stats.requests, 6);
    assert_eq!(stats.request_errors, 4);
    assert!(stats.bytes_received > 0);
    assert!(stats.bytes_sent > 0);
    let set = stats
        .operations
        .iter()
        .find(|operation| operation.operation == "set")
        .ok_or("missing SET telemetry")?;
    assert_eq!(set.requests, 4);
    assert_eq!(set.errors, 3);
    assert_eq!(set.latency_ns.samples, 4);
    let get = stats
        .operations
        .iter()
        .find(|operation| operation.operation == "get")
        .ok_or("missing GET telemetry")?;
    assert_eq!(get.requests, 2);
    assert_eq!(get.errors, 1);
    assert_eq!(get.latency_ns.samples, 2);
    Ok(())
}

#[tokio::test]
async fn malformed_v2_payload_returns_typed_error_and_preserves_connection()
-> Result<(), Box<dyn std::error::Error>> {
    let server = RunningServer::start(8, 16, 100, tcp_config()).await?;
    let mut stream = TcpStream::connect(&server.addr).await?;

    let mut request = BytesMut::new();
    append_v2_request_header(&mut request, V2RequestMode::Direct, V2Opcode::Ping, 1, 1)?;
    request.extend_from_slice(&[0xff]);
    stream.write_all(&request).await?;

    let mut response_header = [0_u8; V2_RESPONSE_HEADER_BYTES];
    stream.read_exact(&mut response_header).await?;
    let response = try_decode_v2_response_header(&response_header)?.ok_or("missing V2 header")?;
    assert_eq!(response.request_id, 1);
    assert_eq!(response.status, V2Status::Error);
    let mut error_payload = vec![0_u8; response.payload_len];
    stream.read_exact(&mut error_payload).await?;
    assert!(matches!(
        decode_v2_error_payload(&error_payload),
        Ok(ultra_kv::KvError::RemoteEngine { code: 7, .. })
    ));

    request.clear();
    append_v2_request_header(&mut request, V2RequestMode::Direct, V2Opcode::Ping, 2, 0)?;
    stream.write_all(&request).await?;
    stream.read_exact(&mut response_header).await?;
    let response = try_decode_v2_response_header(&response_header)?.ok_or("missing V2 header")?;
    assert_eq!(response.request_id, 2);
    assert_eq!(response.status, V2Status::Ok);
    assert_eq!(response.payload_len, 0);

    let stats = server.stop().await?;
    assert_eq!(stats.requests, 2);
    assert_eq!(stats.request_errors, 1);
    Ok(())
}

#[tokio::test]
async fn oversized_legacy_record_is_not_returned_after_limit_reduction()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let cache = Arc::new(DashMapCacheRepository::new());
    cache.set(
        Bytes::from_static(b"legacy"),
        ValueRecord {
            value: Bytes::from(vec![9; 17]),
            class: StorageClass::Hot,
            expires_at_ms: None,
        },
    );
    let cache_port: Arc<dyn CacheRepository> = cache;
    let disk = Arc::new(BitcaskDiskRepository::open(&dir.path().join("legacy.log"))?);
    let policy: Arc<dyn StoragePolicy> = Arc::new(DefaultStoragePolicy);
    let use_case = KvUseCase::new_with_config_and_limits(
        cache_port,
        disk,
        policy,
        HybridCacheConfig::default(),
        KvLimits {
            max_key_bytes: 8,
            max_value_bytes: 16,
            max_ttl_ms: 1_000,
        },
    )?;

    assert!(use_case.get(b"legacy").await.is_err());
    assert!(
        use_case
            .set_policy(b"legacy", StorageClass::Warm)
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn connection_capacity_rejects_excess_without_spawning_unbounded_tasks()
-> Result<(), Box<dyn std::error::Error>> {
    let mut config = tcp_config();
    config.max_connections = 1;
    let server = RunningServer::start(64, 256, 1_000, config).await?;
    let first = TcpStream::connect(&server.addr).await?;
    server
        .wait_for(|stats| stats.active_connections == 1)
        .await?;

    let second = TcpStream::connect(&server.addr).await?;
    let at_capacity = server
        .wait_for(|stats| stats.rejected_connections == 1)
        .await?;
    assert_eq!(at_capacity.peak_connections, 1);
    assert_eq!(at_capacity.active_connections, 1);

    drop(second);
    drop(first);
    let stats = server.stop().await?;
    assert_eq!(stats.active_connections, 0);
    assert_eq!(stats.rejected_connections, 1);
    Ok(())
}

#[tokio::test]
async fn oversized_frame_closes_only_the_offending_connection()
-> Result<(), Box<dyn std::error::Error>> {
    let mut config = tcp_config();
    config.max_frame_bytes = 256;
    let server = RunningServer::start(64, 64, 1_000, config).await?;
    let mut stream = TcpStream::connect(&server.addr).await?;
    let mut header = BytesMut::new();
    append_v2_request_header(&mut header, V2RequestMode::Direct, V2Opcode::Get, 1, 257)?;
    stream.write_all(&header).await?;

    server.wait_for(|stats| stats.protocol_errors == 1).await?;

    let mut healthy_client = KvClient::connect(&server.addr, EngineTarget::Hot).await?;
    healthy_client.ping().await?;
    let stats = server.stop().await?;
    assert_eq!(stats.protocol_errors, 1);
    assert_eq!(stats.requests, 1);
    Ok(())
}

#[tokio::test]
async fn idle_timeout_releases_connection_capacity() -> Result<(), Box<dyn std::error::Error>> {
    let mut config = tcp_config();
    config.max_connections = 1;
    config.idle_timeout = Duration::from_millis(25);
    let server = RunningServer::start(64, 256, 1_000, config).await?;
    let mut stream = TcpStream::connect(&server.addr).await?;
    server
        .wait_for(|stats| stats.active_connections == 1)
        .await?;

    let mut byte = [0u8; 1];
    let bytes_read = timeout(Duration::from_secs(1), stream.read(&mut byte)).await??;
    assert_eq!(bytes_read, 0);
    let released = server
        .wait_for(|stats| stats.active_connections == 0)
        .await?;
    assert_eq!(released.timeouts, 1);

    let mut next_client = KvClient::connect(&server.addr, EngineTarget::Hot).await?;
    next_client.ping().await?;
    server.stop().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bounded_concurrent_clients_keep_data_and_metrics_consistent()
-> Result<(), Box<dyn std::error::Error>> {
    let server = RunningServer::start(64, 256, 1_000, tcp_config()).await?;
    let mut workers = Vec::new();

    for worker in 0u8..16 {
        let addr = server.addr.clone();
        workers.push(tokio::spawn(async move {
            let mut client = KvClient::connect(&addr, EngineTarget::Hot).await?;
            for operation in 0u8..32 {
                let key = Bytes::from(vec![worker, operation]);
                let value = Bytes::from(vec![operation; 32]);
                client.set(key.clone(), value.clone(), None).await?;
                let observed = client.get(key).await?;
                if observed.as_ref() != Some(&value) {
                    return Err(ultra_kv::KvError::Protocol(
                        "concurrent roundtrip returned wrong value",
                    ));
                }
            }
            Ok::<(), ultra_kv::KvError>(())
        }));
    }

    for worker in workers {
        worker.await??;
    }

    let stats = server.stop().await?;
    assert_eq!(stats.requests, 1_024);
    assert_eq!(stats.request_errors, 0);
    assert_eq!(stats.protocol_errors, 0);
    assert!(stats.peak_connections <= 16);
    assert_eq!(stats.active_connections, 0);
    assert!(stats.request_latency_max_us <= stats.request_latency_total_us);
    Ok(())
}

#[tokio::test]
async fn graceful_shutdown_drains_idle_connections_and_background_tasks()
-> Result<(), Box<dyn std::error::Error>> {
    let server = RunningServer::start(64, 256, 1_000, tcp_config()).await?;
    let mut stream = TcpStream::connect(&server.addr).await?;
    server
        .wait_for(|stats| stats.active_connections == 1)
        .await?;

    let stats = server.stop().await?;
    assert_eq!(stats.active_connections, 0);
    assert_eq!(stats.completed_connections, 1);

    let mut byte = [0u8; 1];
    let bytes_read = timeout(Duration::from_secs(1), stream.read(&mut byte)).await??;
    assert_eq!(bytes_read, 0);
    Ok(())
}

#[test]
fn tcp_configuration_rejects_zero_and_frames_above_protocol_cap() {
    assert!(tcp_config().validate().is_ok());

    let mut config = tcp_config();
    config.max_connections = 0;
    assert!(config.validate().is_err());

    config = tcp_config();
    config.max_frame_bytes = 0;
    assert!(config.validate().is_err());

    config = tcp_config();
    config.max_frame_bytes = 8 * 1024 * 1024 + 1;
    assert!(config.validate().is_err());

    config = tcp_config();
    config.idle_timeout = Duration::ZERO;
    assert!(config.validate().is_err());

    config = tcp_config();
    config.io_timeout = Duration::ZERO;
    assert!(config.validate().is_err());

    config = tcp_config();
    config.shutdown_grace = Duration::ZERO;
    assert!(config.validate().is_err());
}
