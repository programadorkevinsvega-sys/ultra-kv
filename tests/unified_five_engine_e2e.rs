use std::net::TcpListener as StdTcpListener;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use tempfile::TempDir;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use ultra_kv::application::cold_engine::{ColdEngine, ColdEngineConfig};
use ultra_kv::application::persistent_engine::{PersistentEngine, PersistentEngineConfig};
use ultra_kv::application::warm_engine::{WarmEngine, WarmEngineConfig};
use ultra_kv::application::warm_pipeline::{WarmPipeline, WarmPipelineConfig};
use ultra_kv::domain::ports::disk_repository::{DiskRepository, WriteDurability};
use ultra_kv::domain::ports::local_ram_engine::LocalRamEngineConfig;
use ultra_kv::infrastructure::disk::{BitcaskDiskRepository, DiskWarmBatchSink};
use ultra_kv::infrastructure::memory::{DashMapCacheRepository, HotEngine, SharedNothingEngine};
use ultra_kv::interfaces::tcp::{
    SharedNothingServer, SharedNothingServerConfig, TcpKvServer, TcpServerConfig,
};
use ultra_kv::{
    EngineTarget, GatewayTlsMode, KvEngine, KvResult, SdkRoutingMode, UltraKvClient,
    UltraKvClientConfig, UnifiedGateway, UnifiedGatewayConfig,
};

fn ram_config() -> LocalRamEngineConfig {
    LocalRamEngineConfig {
        max_key_bytes: 1_024,
        max_value_bytes: 4_096,
        max_ttl_ms: 60_000,
        max_entries: 1_024,
        max_memory_bytes: 8 * 1_024 * 1_024,
        metrics_enabled: false,
    }
}

fn warm_config() -> WarmEngineConfig {
    WarmEngineConfig {
        max_key_bytes: 1_024,
        max_value_bytes: 4_096,
        max_ttl_ms: 60_000,
        max_entries: 1_024,
        max_memory_bytes: 8 * 1_024 * 1_024,
        eviction_batch_size: 16,
        eviction_sample_size: 16,
        metrics_enabled: false,
    }
}

fn cold_config() -> ColdEngineConfig {
    ColdEngineConfig {
        max_key_bytes: 1_024,
        max_value_bytes: 4_096,
        max_ttl_ms: 60_000,
        metrics_enabled: false,
    }
}

fn persistent_config() -> PersistentEngineConfig {
    PersistentEngineConfig {
        max_key_bytes: 1_024,
        max_value_bytes: 4_096,
        max_ttl_ms: 60_000,
        metrics_enabled: false,
    }
}

fn disk(directory: &TempDir, name: &str) -> KvResult<Arc<dyn DiskRepository>> {
    Ok(Arc::new(BitcaskDiskRepository::open(
        &directory.path().join(name),
    )?))
}

fn pipeline(
    disk: Arc<dyn DiskRepository>,
    durability: WriteDurability,
) -> KvResult<Arc<WarmPipeline>> {
    Ok(Arc::new(WarmPipeline::start(
        WarmPipelineConfig::default(),
        Arc::new(DiskWarmBatchSink::with_durability(disk, durability)),
    )?))
}

fn tcp_config() -> TcpServerConfig {
    TcpServerConfig {
        listener_count: 1,
        max_connections: 64,
        max_frame_bytes: 1024 * 1024,
        idle_timeout: Duration::from_secs(5),
        io_timeout: Duration::from_secs(2),
        shutdown_grace: Duration::from_secs(2),
        v2_pipeline_max_ops: 64,
        v2_pipeline_max_bytes: 16 * 1024 * 1024,
        v2_pipeline_max_duration: Duration::from_millis(1),
        busy_poll_duration: Duration::ZERO,
        metrics_enabled: false,
        external_telemetry_enabled: false,
    }
}

async fn bind_engine<E>(
    engine: E,
    target: EngineTarget,
) -> Result<TcpKvServer<E>, Box<dyn std::error::Error>>
where
    E: KvEngine + Clone + Send + 'static,
{
    Ok(TcpKvServer::bind_with_config("127.0.0.1:0", engine, target, tcp_config()).await?)
}

fn spawn_engine<E>(
    server: TcpKvServer<E>,
    shutdown: CancellationToken,
) -> JoinHandle<std::io::Result<()>>
where
    E: KvEngine + Clone + Send + 'static,
{
    tokio::spawn(async move { server.run_until(shutdown.cancelled()).await })
}

async fn assert_value(
    client: &ultra_kv::EngineClientPool,
    expected: &'static [u8],
) -> KvResult<()> {
    assert_eq!(
        client.get(Bytes::from_static(b"same-key")).await?,
        Some(Bytes::from_static(expected))
    );
    Ok(())
}

#[tokio::test]
async fn direct_and_unified_sdk_use_all_five_engines_without_shared_state()
-> Result<(), Box<dyn std::error::Error>> {
    let directory = TempDir::new()?;
    let warm_disk = disk(&directory, "warm.data")?;
    let cold_disk = disk(&directory, "cold.data")?;
    let persistent_disk = disk(&directory, "persistent.data")?;
    let hot = HotEngine::new(ram_config())?;
    let warm = WarmEngine::new(
        Arc::new(DashMapCacheRepository::new()),
        Arc::clone(&warm_disk),
        pipeline(warm_disk, WriteDurability::Eventual)?,
        warm_config(),
    )?;
    let cold = ColdEngine::new(
        Arc::clone(&cold_disk),
        pipeline(cold_disk, WriteDurability::Eventual)?,
        cold_config(),
    )?;
    let persistent = PersistentEngine::new(
        Arc::clone(&persistent_disk),
        pipeline(persistent_disk, WriteDurability::Durable)?,
        persistent_config(),
    )?;

    let shared_reservation = StdTcpListener::bind("127.0.0.1:0")?;
    let shared_address = shared_reservation.local_addr()?;
    drop(shared_reservation);
    let shared_server = SharedNothingServer::start(
        SharedNothingServerConfig {
            endpoints: vec![shared_address],
            max_key_bytes: 1_024,
            max_value_bytes: 4_096,
            max_ttl_ms: 60_000,
            max_connections_per_shard: 64,
            max_frame_bytes: 1024 * 1024,
            max_entries: 1_024,
            max_memory_bytes: 8 * 1_024 * 1_024,
            idle_timeout: Duration::from_secs(5),
            io_timeout: Duration::from_secs(2),
            shutdown_grace: Duration::from_secs(2),
            metrics_enabled: false,
            external_telemetry_enabled: false,
        },
        SharedNothingEngine::new,
    )?;

    let hot_server = bind_engine(hot, EngineTarget::Hot).await?;
    let warm_server = bind_engine(warm.clone(), EngineTarget::Warm).await?;
    let cold_server = bind_engine(cold.clone(), EngineTarget::Cold).await?;
    let persistent_server = bind_engine(persistent.clone(), EngineTarget::Persistent).await?;
    let hot_endpoint = hot_server.local_addr()?.to_string();
    let shared_endpoint = shared_address.to_string();
    let warm_endpoint = warm_server.local_addr()?.to_string();
    let cold_endpoint = cold_server.local_addr()?.to_string();
    let persistent_endpoint = persistent_server.local_addr()?.to_string();

    let engine_shutdown = CancellationToken::new();
    let engine_tasks = vec![
        spawn_engine(hot_server, engine_shutdown.clone()),
        spawn_engine(warm_server, engine_shutdown.clone()),
        spawn_engine(cold_server, engine_shutdown.clone()),
        spawn_engine(persistent_server, engine_shutdown.clone()),
    ];

    let direct_config = UltraKvClientConfig {
        routing_mode: SdkRoutingMode::Direct,
        hot_endpoint,
        shared_nothing_endpoints: vec![shared_endpoint],
        warm_endpoint,
        cold_endpoint,
        persistent_endpoint,
        unified_endpoint: String::from("127.0.0.1:0"),
        gateway_auth_token: None,
        pool_size_per_target: 2,
        pool_acquire_timeout: Duration::from_millis(100),
    };
    let gateway_token = String::from("01234567890123456789012345678901");
    let gateway = UnifiedGateway::bind(UnifiedGatewayConfig {
        bind_addr: String::from("127.0.0.1:0"),
        pool_size_per_target: 2,
        pool_acquire_timeout: Duration::from_millis(100),
        max_connections: 64,
        max_frame_bytes: 1024 * 1024,
        idle_timeout: Duration::from_secs(5),
        io_timeout: Duration::from_secs(2),
        shutdown_grace: Duration::from_secs(2),
        public_mode: false,
        tls_mode: GatewayTlsMode::Off,
        tls_cert_file: None,
        tls_key_file: None,
        auth_required: true,
        auth_token: Some(gateway_token.clone()),
        auth_identities: Vec::new(),
        rate_limit_requests_per_window: 256,
        rate_limit_window: Duration::from_secs(1),
        metrics_enabled: false,
        routes: direct_config.clone(),
    })
    .await?;
    let gateway_endpoint = gateway.local_addr()?.to_string();
    let gateway_shutdown = CancellationToken::new();
    let gateway_task = tokio::spawn({
        let shutdown = gateway_shutdown.clone();
        async move { gateway.run_until(shutdown.cancelled()).await }
    });

    let direct = UltraKvClient::connect(direct_config.clone()).await?;
    direct
        .hot
        .set(
            Bytes::from_static(b"same-key"),
            Bytes::from_static(b"hot"),
            None,
        )
        .await?;
    direct
        .shared_nothing
        .set(
            Bytes::from_static(b"same-key"),
            Bytes::from_static(b"shared"),
            None,
        )
        .await?;
    direct
        .warm
        .set(
            Bytes::from_static(b"same-key"),
            Bytes::from_static(b"warm"),
            None,
        )
        .await?;
    direct
        .cold
        .set(
            Bytes::from_static(b"same-key"),
            Bytes::from_static(b"cold"),
            None,
        )
        .await?;
    direct
        .persistent
        .set(
            Bytes::from_static(b"same-key"),
            Bytes::from_static(b"persistent"),
            None,
        )
        .await?;

    let mut unified_config = direct_config;
    unified_config.routing_mode = SdkRoutingMode::Unified;
    unified_config.unified_endpoint = gateway_endpoint;
    unified_config.gateway_auth_token = Some(gateway_token);
    let unified = UltraKvClient::connect(unified_config).await?;
    unified.hot.health().await?;
    unified.hot.ready().await?;
    assert_value(&unified.hot, b"hot").await?;
    assert_value(&unified.shared_nothing, b"shared").await?;
    assert_value(&unified.warm, b"warm").await?;
    assert_value(&unified.cold, b"cold").await?;
    assert_value(&unified.persistent, b"persistent").await?;

    assert!(unified.warm.del(Bytes::from_static(b"same-key")).await?);
    assert_eq!(
        unified.warm.get(Bytes::from_static(b"same-key")).await?,
        None
    );
    assert_value(&unified.hot, b"hot").await?;
    assert_value(&unified.cold, b"cold").await?;

    drop(direct);
    drop(unified);
    gateway_shutdown.cancel();
    gateway_task.await??;
    engine_shutdown.cancel();
    for task in engine_tasks {
        task.await??;
    }
    tokio::task::spawn_blocking(move || shared_server.shutdown()).await??;
    warm.shutdown(Duration::from_secs(2)).await?;
    cold.shutdown(Duration::from_secs(2)).await?;
    persistent.shutdown(Duration::from_secs(2)).await?;
    Ok(())
}
