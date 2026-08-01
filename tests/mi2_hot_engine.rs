use std::net::TcpListener as StdTcpListener;
use std::time::Duration;

use bytes::Bytes;
use tokio_util::sync::CancellationToken;
use ultra_kv::domain::ports::local_ram_engine::LocalRamEngineConfig;
use ultra_kv::infrastructure::memory::{HotEngine, SharedNothingEngine};
use ultra_kv::infrastructure::protocol::V2_MAX_PIPELINE_OPS;
use ultra_kv::interfaces::tcp::{
    SharedNothingProtocolMode, SharedNothingServer, SharedNothingServerConfig, TcpKvServer,
    TcpServerConfig,
};
use ultra_kv::shared::capacity::estimated_cache_entry_bytes;
use ultra_kv::{
    EngineKvClient, EngineRequest, EngineResponse, EngineTarget, KvEngine, KvError,
    ShardedEngineKvClient, StorageClass,
};

fn config(max_entries: usize, max_memory_bytes: u64) -> LocalRamEngineConfig {
    LocalRamEngineConfig {
        max_key_bytes: 64,
        max_value_bytes: 1_024,
        max_ttl_ms: 60_000,
        max_entries,
        max_memory_bytes,
        metrics_enabled: true,
    }
}

async fn assert_common_hot_contract(engine: &mut impl KvEngine) -> Result<(), KvError> {
    assert_eq!(engine.get(b"key").await?, None);
    engine
        .set(b"key", b"value", None, StorageClass::Hot)
        .await?;
    assert!(engine.exists(b"key").await?);
    assert_eq!(
        engine.get(b"key").await?,
        Some(Bytes::from_static(b"value").into())
    );
    assert!(engine.set_policy(b"key", StorageClass::Hot).await?);
    assert!(engine.delete(b"key").await?);
    assert!(!engine.delete(b"key").await?);

    engine
        .set(b"expired", b"value", Some(0), StorageClass::Hot)
        .await?;
    assert_eq!(engine.get(b"expired").await?, None);
    assert!(engine.get(b"").await.is_err());
    assert!(
        engine
            .set(b"warm", b"value", None, StorageClass::Warm,)
            .await
            .is_err()
    );
    assert!(
        engine
            .set_policy(b"missing", StorageClass::Persistent)
            .await
            .is_err()
    );

    let stats = engine.stats();
    assert!(stats.hits >= 1);
    assert!(stats.misses >= 2);
    assert!(stats.ttl_sweep_removals >= 1);
    assert_eq!(stats.disk_reads, 0);
    assert_eq!(stats.disk_writes, 0);
    assert_eq!(stats.disk_items, 0);
    assert_eq!(stats.items, 0);
    Ok(())
}

#[tokio::test]
async fn identical_hot_contract_passes_without_disk_for_both_ram_engines()
-> Result<(), Box<dyn std::error::Error>> {
    let mut dashmap = HotEngine::new(config(64, 1024 * 1024))?;
    assert_common_hot_contract(&mut dashmap).await?;

    let mut shared_nothing = SharedNothingEngine::new(config(64, 1024 * 1024))?;
    assert_common_hot_contract(&mut shared_nothing).await?;
    Ok(())
}

#[tokio::test]
async fn dashmap_hot_admission_is_strict_under_concurrent_unique_writes()
-> Result<(), Box<dyn std::error::Error>> {
    let engine = HotEngine::new(config(8, 1024 * 1024))?;
    let mut tasks = Vec::new();
    for index in 0_u8..32 {
        let mut handle = engine.clone();
        tasks.push(tokio::spawn(async move {
            let key = [index];
            handle.set(&key, b"value", None, StorageClass::Hot).await
        }));
    }

    let mut accepted = 0;
    let mut rejected = 0;
    for task in tasks {
        match task.await? {
            Ok(()) => accepted += 1,
            Err(KvError::CacheCapacityExhausted { max_entries: 8 }) => rejected += 1,
            Err(error) => return Err(error.into()),
        }
    }
    assert_eq!(accepted, 8);
    assert_eq!(rejected, 24);
    let mut stats_handle = engine;
    assert_eq!(stats_handle.stats().items, 8);
    Ok(())
}

#[tokio::test]
async fn dashmap_hot_memory_admission_is_strict_under_concurrent_unique_writes()
-> Result<(), Box<dyn std::error::Error>> {
    let max_memory_bytes = estimated_cache_entry_bytes(1, 1) * 4;
    let engine = HotEngine::new(config(64, max_memory_bytes))?;
    let mut tasks = Vec::new();
    for index in 0_u8..32 {
        let mut handle = engine.clone();
        tasks.push(tokio::spawn(async move {
            let key = [index];
            handle.set(&key, b"v", None, StorageClass::Hot).await
        }));
    }

    let mut accepted = 0;
    let mut rejected = 0;
    for task in tasks {
        match task.await? {
            Ok(()) => accepted += 1,
            Err(KvError::CacheMemoryCapacityExhausted { max_bytes })
                if max_bytes == max_memory_bytes =>
            {
                rejected += 1;
            }
            Err(error) => return Err(error.into()),
        }
    }
    assert_eq!(accepted, 4);
    assert_eq!(rejected, 28);
    let mut stats_handle = engine;
    let stats = stats_handle.stats();
    assert_eq!(stats.items, 4);
    assert_eq!(stats.cache_memory_bytes, max_memory_bytes);
    Ok(())
}

#[tokio::test]
async fn concurrent_same_key_replacements_leave_exact_memory_accounting()
-> Result<(), Box<dyn std::error::Error>> {
    let engine = HotEngine::new(config(64, 1024 * 1024))?;
    let mut tasks = Vec::new();
    for value_bytes in 1_usize..=32 {
        let mut handle = engine.clone();
        tasks.push(tokio::spawn(async move {
            let value = vec![7; value_bytes];
            handle.set(b"k", &value, None, StorageClass::Hot).await
        }));
    }
    for task in tasks {
        task.await??;
    }

    let mut read_handle = engine.clone();
    let value = read_handle
        .get(b"k")
        .await?
        .ok_or("concurrent replacement key is missing")?;
    let mut stats_handle = engine;
    let stats = stats_handle.stats();
    assert_eq!(stats.items, 1);
    assert_eq!(
        stats.cache_memory_bytes,
        estimated_cache_entry_bytes(1, value.len())
    );
    Ok(())
}

#[tokio::test]
async fn dashmap_hot_reclaims_expired_entries_only_when_admission_needs_space()
-> Result<(), Box<dyn std::error::Error>> {
    let mut engine = HotEngine::new(config(1, 1024 * 1024))?;
    engine
        .set(b"old", b"value", Some(0), StorageClass::Hot)
        .await?;
    engine
        .set(b"new", b"value", None, StorageClass::Hot)
        .await?;
    assert_eq!(
        engine.get(b"new").await?,
        Some(Bytes::from_static(b"value").into())
    );
    assert_eq!(engine.stats().items, 1);
    assert!(engine.stats().ttl_sweep_removals >= 1);
    Ok(())
}

#[tokio::test]
async fn dashmap_hot_memory_budget_accepts_exact_boundary_and_rejects_growth()
-> Result<(), Box<dyn std::error::Error>> {
    let mut engine = HotEngine::new(config(2, 130))?;
    engine.set(b"k", b"v", None, StorageClass::Hot).await?;
    assert!(matches!(
        engine.set(b"k", b"vv", None, StorageClass::Hot).await,
        Err(KvError::CacheMemoryCapacityExhausted { max_bytes: 130 })
    ));
    assert_eq!(
        engine.get(b"k").await?,
        Some(Bytes::from_static(b"v").into())
    );
    assert_eq!(engine.stats().cache_memory_bytes, 130);
    Ok(())
}

#[tokio::test]
async fn targeted_hot_server_uses_the_autonomous_dashmap_engine()
-> Result<(), Box<dyn std::error::Error>> {
    let engine = HotEngine::new(config(64, 1024 * 1024))?;
    let server =
        TcpKvServer::bind_targeted_engine("127.0.0.1:0", engine, EngineTarget::Hot).await?;
    let address = server.local_addr()?.to_string();
    let shutdown = CancellationToken::new();
    let server_shutdown = shutdown.clone();
    let task = tokio::spawn(async move { server.run_until(server_shutdown.cancelled()).await });

    let mut client = EngineKvClient::connect(&address, EngineTarget::Hot).await?;
    client
        .set(
            Bytes::from_static(b"key"),
            Bytes::from_static(b"value"),
            None,
        )
        .await?;
    assert_eq!(
        client.get(Bytes::from_static(b"key")).await?,
        Some(Bytes::from_static(b"value"))
    );
    assert!(client.exists(Bytes::from_static(b"key")).await?);
    assert_eq!(client.stats().await?.disk_reads, 0);
    assert_eq!(client.stats().await?.disk_writes, 0);

    shutdown.cancel();
    task.await??;
    Ok(())
}

#[tokio::test]
async fn targeted_hot_v2_pipeline_preserves_request_order_and_exact_values()
-> Result<(), Box<dyn std::error::Error>> {
    let engine = HotEngine::new(config(64, 1024 * 1024))?;
    let server = TcpKvServer::bind_targeted_engine_with_config(
        "127.0.0.1:0",
        engine,
        EngineTarget::Hot,
        TcpServerConfig {
            metrics_enabled: true,
            v2_pipeline_max_ops: 3,
            ..TcpServerConfig::default()
        },
    )
    .await?;
    let address = server.local_addr()?.to_string();
    let telemetry = server.telemetry();
    let shutdown = CancellationToken::new();
    let server_shutdown = shutdown.clone();
    let task = tokio::spawn(async move { server.run_until(server_shutdown.cancelled()).await });

    let key = Bytes::from_static(b"pipeline-key");
    let value = Bytes::from_static(b"pipeline-value");
    let requests = vec![
        EngineRequest::Set {
            key: key.clone(),
            value: value.clone(),
            ttl_ms: None,
        },
        EngineRequest::Get { key: key.clone() },
        EngineRequest::Exists { key: key.clone() },
        EngineRequest::Del { key: key.clone() },
        EngineRequest::Get { key },
    ];
    let mut responses = Vec::new();
    let mut client = EngineKvClient::connect(&address, EngineTarget::Hot).await?;
    client
        .execute_pipeline(requests.as_slice(), &mut responses)
        .await?;
    assert_eq!(
        responses,
        vec![
            EngineResponse::Ack,
            EngineResponse::Value {
                value: Some(value.into()),
            },
            EngineResponse::Exists { exists: true },
            EngineResponse::Deleted { existed: true },
            EngineResponse::Value { value: None },
        ]
    );
    assert!(matches!(
        client.execute_pipeline(&[], &mut responses).await,
        Err(KvError::InvalidRequest("v2 pipeline must not be empty"))
    ));
    assert!(responses.is_empty());
    let oversized = vec![EngineRequest::Ping; V2_MAX_PIPELINE_OPS + 1];
    responses.push(EngineResponse::Pong);
    assert!(matches!(
        client
            .execute_pipeline(oversized.as_slice(), &mut responses)
            .await,
        Err(KvError::InvalidRequest(
            "v2 pipeline exceeds the operation limit"
        ))
    ));
    assert!(responses.is_empty());
    let stats = telemetry.snapshot();
    assert_eq!(stats.requests, requests.len() as u64);
    assert_eq!(stats.v2_batch_operations, requests.len() as u64);
    assert!(stats.v2_batches >= 2);
    assert_eq!(stats.v2_batch_errors, 0);
    assert!(stats.v2_batch_operations_max <= 3);
    assert!(stats.v2_batch_bytes > 0);
    assert!(stats.v2_batch_bytes_max > 0);
    client.ping().await?;

    shutdown.cancel();
    task.await??;
    Ok(())
}

#[tokio::test]
async fn targeted_v2_shared_nothing_routes_without_cross_thread_request_channels()
-> Result<(), Box<dyn std::error::Error>> {
    let endpoints = reserve_endpoints(2)?;
    let server = SharedNothingServer::start(
        SharedNothingServerConfig {
            endpoints: endpoints.clone(),
            max_key_bytes: 64,
            max_value_bytes: 1_024,
            max_ttl_ms: 60_000,
            max_connections_per_shard: 32,
            max_frame_bytes: 8 * 1_024,
            max_entries: 64,
            max_memory_bytes: 1024 * 1024,
            idle_timeout: Duration::from_secs(5),
            io_timeout: Duration::from_secs(5),
            shutdown_grace: Duration::from_secs(5),
            metrics_enabled: true,
            external_telemetry_enabled: false,
            protocol_mode: SharedNothingProtocolMode::TargetedV2,
        },
        SharedNothingEngine::new,
    )?;
    let endpoint_strings = endpoints
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>();
    let mut client =
        ShardedEngineKvClient::connect(&endpoint_strings, EngineTarget::SharedNothing).await?;
    assert_eq!(client.target(), EngineTarget::SharedNothing);
    assert_eq!(client.shard_count(), 2);
    client.ping().await?;

    let mut keys = [None, None];
    for sequence in 0_u64..10_000 {
        let key = Bytes::from(format!("v2-key-{sequence}"));
        let shard = client.shard_for_key(&key);
        keys[shard].get_or_insert(key);
        if keys.iter().all(Option::is_some) {
            break;
        }
    }
    for key in keys.into_iter().flatten() {
        client
            .set(key.clone(), Bytes::from_static(b"value"), None)
            .await?;
        assert!(client.exists(key.clone()).await?);
        assert_eq!(
            client.get(key.clone()).await?,
            Some(Bytes::from_static(b"value"))
        );
        assert!(client.del(key).await?);
    }
    assert_eq!(client.stats().await?.items, 0);
    assert_eq!(client.detailed_stats().await?.disk_reads, 0);

    let mut wrong_target =
        ShardedEngineKvClient::connect(&endpoint_strings, EngineTarget::Warm).await?;
    assert!(matches!(
        wrong_target.ping().await,
        Err(KvError::RemoteEngine { code: 1, .. })
    ));

    drop(wrong_target);
    drop(client);
    tokio::task::spawn_blocking(move || server.shutdown()).await??;
    Ok(())
}

fn reserve_endpoints(count: usize) -> std::io::Result<Vec<std::net::SocketAddr>> {
    let mut listeners = Vec::with_capacity(count);
    for _ in 0..count {
        listeners.push(StdTcpListener::bind("127.0.0.1:0")?);
    }
    let endpoints = listeners
        .iter()
        .map(StdTcpListener::local_addr)
        .collect::<std::io::Result<Vec<_>>>()?;
    drop(listeners);
    Ok(endpoints)
}
