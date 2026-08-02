use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use tempfile::TempDir;
use tokio::net::TcpStream;
use tokio::task::JoinHandle;
use tokio_util::codec::{Framed, LengthDelimitedCodec};
use ultra_kv::bootstrap::config::ServerConfig;
use ultra_kv::bootstrap::wiring::{AppWiring, build_app};
use ultra_kv::domain::entities::storage::StorageClass;
use ultra_kv::infrastructure::protocol::{decode, encode};
use ultra_kv::interfaces::dto::messages::Response;
use ultra_kv::interfaces::tcp::TcpKvServer;
use ultra_kv::sdk::client::KvClient;

struct RunningServer {
    _dir: TempDir,
    app: AppWiring,
    server_task: JoinHandle<std::io::Result<()>>,
    addr: String,
}

impl RunningServer {
    async fn start() -> Result<Self, Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let cfg = ServerConfig {
            bind_addr: "127.0.0.1:0".to_string(),
            data_path: dir.path().join("e2e.log"),
            ttl_sweep_interval_ms: 250,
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
            cache_max_entries: 32,
            cache_memory_limit_bytes: u64::MAX,
            cache_eviction_batch_size: 8,
            cache_eviction_sample_size: 16,
            cache_promotion_read_threshold: 2,
            warm_pipeline: ultra_kv::WarmPipelineConfig::default(),
            bitcask_write_backend: Default::default(),
            bitcask_max_segment_bytes: 4 * 1024 * 1024,
            bitcask_compaction_min_stale_ratio: 0.35,
            bitcask_compaction_min_stale_bytes: 64 * 1024,
            bitcask_compaction_check_interval_ms: 1_000,
            bitcask_wal_sync_every_n_writes: 1,
            bitcask_wal_sync_max_interval_ms: 1,
            bitcask_read_buffer_count: 8,
            bitcask_read_buffer_bytes: 4_268_032,
            bitcask_read_buffer_alignment: 4_096,
            bitcask_read_buffer_acquire_timeout_ms: 50,
            metrics_enabled: true,
            rust_log: "info".to_string(),
        };
        let app = build_app(&cfg)?;
        let server = TcpKvServer::bind(&cfg.bind_addr, app.use_case.clone()).await?;
        let addr = server.local_addr()?.to_string();
        let server_task = tokio::spawn(async move { server.run().await });

        Ok(Self {
            _dir: dir,
            app,
            server_task,
            addr,
        })
    }
}

impl Drop for RunningServer {
    fn drop(&mut self) {
        self.server_task.abort();
        self.app.ttl_sweeper.abort();
        self.app.wal_flusher.abort();
    }
}

#[tokio::test]
async fn smoke_ping_and_complete_kv_workflow_over_real_transport()
-> Result<(), Box<dyn std::error::Error>> {
    let server = RunningServer::start().await?;
    let mut client = KvClient::connect(&server.addr).await?;

    client.ping().await?;
    client
        .set(
            Bytes::from_static(b"workflow"),
            Bytes::from_static(b"value-v1"),
            None,
            StorageClass::Cold,
        )
        .await?;
    assert_eq!(
        client.get(Bytes::from_static(b"workflow")).await?,
        Some(Bytes::from_static(b"value-v1"))
    );

    client
        .set_policy(Bytes::from_static(b"workflow"), StorageClass::Persistent)
        .await?;
    client
        .set(
            Bytes::from_static(b"workflow"),
            Bytes::from_static(b"value-v2"),
            None,
            StorageClass::Persistent,
        )
        .await?;
    assert_eq!(
        client.get(Bytes::from_static(b"workflow")).await?,
        Some(Bytes::from_static(b"value-v2"))
    );

    let stats = client.stats().await?;
    assert!(stats.hits >= 2);
    assert!(stats.disk_writes >= 2);
    let detailed = client.detailed_stats().await?;
    assert_eq!(detailed.hits, stats.hits);
    assert_eq!(detailed.disk_writes, stats.disk_writes);
    assert!(detailed.bytes_written > 0);
    assert!(detailed.segment_count > 0);
    assert_eq!(detailed.items, stats.items);
    assert!(client.del(Bytes::from_static(b"workflow")).await?);
    assert!(!client.del(Bytes::from_static(b"workflow")).await?);
    assert_eq!(client.get(Bytes::from_static(b"workflow")).await?, None);
    Ok(())
}

#[tokio::test]
async fn malformed_request_returns_error_and_connection_remains_usable()
-> Result<(), Box<dyn std::error::Error>> {
    let server = RunningServer::start().await?;
    let stream = TcpStream::connect(&server.addr).await?;
    let mut framed = Framed::new(stream, LengthDelimitedCodec::new());

    framed.send(Bytes::from_static(b"not-bincode")).await?;
    let malformed_response = framed.next().await.ok_or("server closed")??;
    assert!(matches!(
        decode::<Response>(&malformed_response)?,
        Response::Error { .. }
    ));

    framed.send(encode(&ultra_kv::Request::Ping)?).await?;
    let ping_response = framed.next().await.ok_or("server closed")??;
    assert_eq!(decode::<Response>(&ping_response)?, Response::Pong);
    Ok(())
}

#[tokio::test]
async fn abrupt_disconnect_does_not_prevent_new_clients() -> Result<(), Box<dyn std::error::Error>>
{
    let server = RunningServer::start().await?;
    let stream = TcpStream::connect(&server.addr).await?;
    drop(stream);

    let mut next_client = KvClient::connect(&server.addr).await?;
    next_client.ping().await?;
    Ok(())
}

#[tokio::test]
async fn expired_value_is_not_observable_through_tcp() -> Result<(), Box<dyn std::error::Error>> {
    let server = RunningServer::start().await?;
    let mut client = KvClient::connect(&server.addr).await?;
    client
        .set(
            Bytes::from_static(b"expired"),
            Bytes::from_static(b"value"),
            Some(0),
            StorageClass::Warm,
        )
        .await?;

    assert_eq!(client.get(Bytes::from_static(b"expired")).await?, None);
    Ok(())
}
