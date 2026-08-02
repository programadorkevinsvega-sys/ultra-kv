use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use tempfile::TempDir;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;
use ultra_kv::domain::ports::disk_repository::DiskRepository;
use ultra_kv::domain::ports::disk_repository::WriteDurability;
use ultra_kv::infrastructure::disk::{BitcaskDiskRepository, DiskWarmBatchSink};
use ultra_kv::infrastructure::memory::SharedNothingEngine;
use ultra_kv::interfaces::tcp::TcpKvServer;
use ultra_kv::sdk::KvClient;
use ultra_kv::{
    BitcaskEngine, BitcaskEngineConfig, BitcaskEngineDurability, DashMapEngine,
    DefaultStoragePolicy, EngineTarget, KvEngine, KvError, KvResult, KvUseCase, StorageClass,
    WarmPipeline, WarmPipelineConfig,
};

use ultra_kv::infrastructure::memory::DashMapCacheRepository;

fn bitcask_engine(
    directory: &TempDir,
    name: &str,
    durability: BitcaskEngineDurability,
    metrics_enabled: bool,
) -> KvResult<BitcaskEngine> {
    let disk: Arc<dyn DiskRepository> =
        Arc::new(BitcaskDiskRepository::open(&directory.path().join(name))?);
    BitcaskEngine::new(
        disk,
        BitcaskEngineConfig {
            durability,
            max_key_bytes: 64,
            max_value_bytes: 256,
            max_ttl_ms: 10_000,
            metrics_enabled,
        },
    )
}

async fn assert_engine_contract(engine: &mut impl KvEngine, class: StorageClass) -> KvResult<()> {
    assert!(!engine.exists(b"contract").await?);
    assert_eq!(engine.get(b"contract").await?, None);
    engine.set(b"contract", b"value", None, class).await?;
    assert!(engine.exists(b"contract").await?);
    assert_eq!(
        engine.get(b"contract").await?,
        Some(Bytes::from_static(b"value").into())
    );
    assert!(engine.set_policy(b"contract", class).await?);
    assert!(engine.delete(b"contract").await?);
    assert!(!engine.delete(b"contract").await?);
    assert_eq!(engine.stats().items, 0);
    Ok(())
}

#[tokio::test]
async fn every_official_engine_implements_the_same_semantic_contract() -> KvResult<()> {
    let dashmap_directory = tempfile::tempdir()?;
    let dashmap_disk = Arc::new(BitcaskDiskRepository::open(
        &dashmap_directory.path().join("dashmap.log"),
    )?);
    let dashmap_use_case = Arc::new(KvUseCase::new(
        Arc::new(DashMapCacheRepository::new()),
        dashmap_disk,
        Arc::new(DefaultStoragePolicy),
    )?);
    let mut dashmap = DashMapEngine::new(dashmap_use_case);
    assert_engine_contract(&mut dashmap, StorageClass::Hot).await?;

    let mut shared = SharedNothingEngine::new(
        ultra_kv::domain::ports::local_ram_engine::LocalRamEngineConfig {
            max_key_bytes: 64,
            max_value_bytes: 256,
            max_ttl_ms: 10_000,
            max_entries: 16,
            max_memory_bytes: u64::MAX,
            metrics_enabled: true,
        },
    )?;
    assert_engine_contract(&mut shared, StorageClass::Hot).await?;

    let bitcask_directory = tempfile::tempdir()?;
    let mut bitcask = bitcask_engine(
        &bitcask_directory,
        "bitcask.log",
        BitcaskEngineDurability::Eventual,
        true,
    )?;
    assert_engine_contract(&mut bitcask, StorageClass::Cold).await
}

#[tokio::test]
async fn bitcask_engine_enforces_mode_limits_ttl_and_metrics() -> KvResult<()> {
    assert_eq!(
        BitcaskEngineDurability::parse(" eventual ")?,
        BitcaskEngineDurability::Eventual
    );
    assert_eq!(
        BitcaskEngineDurability::parse("DURABLE")?,
        BitcaskEngineDurability::Durable
    );
    assert!(BitcaskEngineDurability::parse("automatic").is_err());
    for config in [
        BitcaskEngineConfig {
            durability: BitcaskEngineDurability::Eventual,
            max_key_bytes: 0,
            max_value_bytes: 1,
            max_ttl_ms: 1,
            metrics_enabled: false,
        },
        BitcaskEngineConfig {
            durability: BitcaskEngineDurability::Eventual,
            max_key_bytes: 1,
            max_value_bytes: 0,
            max_ttl_ms: 1,
            metrics_enabled: false,
        },
        BitcaskEngineConfig {
            durability: BitcaskEngineDurability::Eventual,
            max_key_bytes: 1,
            max_value_bytes: 1,
            max_ttl_ms: 0,
            metrics_enabled: false,
        },
    ] {
        assert!(config.validate().is_err());
    }

    let directory = tempfile::tempdir()?;
    let mut engine = bitcask_engine(
        &directory,
        "limits.log",
        BitcaskEngineDurability::Eventual,
        true,
    )?;
    assert_eq!(engine.storage_class(), StorageClass::Cold);
    assert_eq!(engine.durability(), BitcaskEngineDurability::Eventual);
    assert!(
        engine
            .set(b"wrong", b"value", None, StorageClass::Persistent)
            .await
            .is_err()
    );
    assert!(
        engine
            .set(b"", b"value", None, StorageClass::Cold)
            .await
            .is_err()
    );
    assert!(
        engine
            .set(&[1; 65], b"value", None, StorageClass::Cold)
            .await
            .is_err()
    );
    assert!(
        engine
            .set(b"value", &[1; 257], None, StorageClass::Cold)
            .await
            .is_err()
    );
    assert!(
        engine
            .set(b"ttl", b"value", Some(10_001), StorageClass::Cold)
            .await
            .is_err()
    );
    assert!(
        engine
            .set_policy(b"missing", StorageClass::Persistent)
            .await
            .is_err()
    );
    assert!(!engine.set_policy(b"missing", StorageClass::Cold).await?);

    engine
        .set(b"expired", b"value", Some(0), StorageClass::Cold)
        .await?;
    assert_eq!(engine.get(b"expired").await?, None);
    assert_eq!(engine.sweep_expired_once(u64::MAX, 0), 0);
    engine
        .set(b"live", b"value", None, StorageClass::Cold)
        .await?;
    assert_eq!(
        engine.get(b"live").await?.as_deref(),
        Some(b"value".as_slice())
    );
    assert_eq!(engine.get(b"missing").await?, None);
    let stats = engine.stats();
    assert_eq!(stats.hits, 1);
    assert_eq!(stats.misses, 2);
    assert_eq!(stats.disk_reads, 3);
    assert_eq!(stats.disk_writes, 2);
    assert_eq!(stats.items, 1);
    engine.shutdown(Duration::from_secs(1)).await
}

#[tokio::test]
async fn durable_bitcask_engine_recovers_acknowledged_state() -> KvResult<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("durable.log");
    {
        let disk: Arc<dyn DiskRepository> = Arc::new(BitcaskDiskRepository::open(&path)?);
        let mut engine = BitcaskEngine::new(
            disk,
            BitcaskEngineConfig {
                durability: BitcaskEngineDurability::Durable,
                max_key_bytes: 64,
                max_value_bytes: 256,
                max_ttl_ms: 10_000,
                metrics_enabled: true,
            },
        )?;
        engine
            .set(b"durable", b"value", None, StorageClass::Persistent)
            .await?;
        let stats = engine.stats();
        assert_eq!(stats.durable_write_count, 1);
        engine.shutdown(Duration::from_secs(1)).await?;
    }

    let disk: Arc<dyn DiskRepository> = Arc::new(BitcaskDiskRepository::open(&path)?);
    let mut recovered = BitcaskEngine::new(
        disk,
        BitcaskEngineConfig {
            durability: BitcaskEngineDurability::Durable,
            max_key_bytes: 64,
            max_value_bytes: 256,
            max_ttl_ms: 10_000,
            metrics_enabled: true,
        },
    )?;
    assert_eq!(
        recovered.get(b"durable").await?,
        Some(Bytes::from_static(b"value").into())
    );
    assert!(recovered.delete(b"durable").await?);
    recovered.shutdown(Duration::from_secs(1)).await
}

#[tokio::test]
async fn bitcask_engine_microbatches_concurrent_durable_sets_before_ack() -> KvResult<()> {
    let directory = tempfile::tempdir()?;
    let repository = Arc::new(BitcaskDiskRepository::open(
        &directory.path().join("microbatch.log"),
    )?);
    let disk: Arc<dyn DiskRepository> = repository.clone();
    let sink = Arc::new(DiskWarmBatchSink::with_durability(
        Arc::clone(&disk),
        WriteDurability::Durable,
    ));
    let pipeline = Arc::new(WarmPipeline::start(
        WarmPipelineConfig {
            worker_threads: 1,
            batch_min_ms: 1,
            batch_max_ms: 20,
            ..WarmPipelineConfig::default()
        },
        sink,
    )?);
    let engine = BitcaskEngine::new_with_pipeline(
        disk,
        BitcaskEngineConfig {
            durability: BitcaskEngineDurability::Durable,
            max_key_bytes: 64,
            max_value_bytes: 256,
            max_ttl_ms: 10_000,
            metrics_enabled: true,
        },
        Arc::clone(&pipeline),
    )?;

    let mut tasks = Vec::new();
    for index in 0..8 {
        let mut clone = engine.clone();
        tasks.push(tokio::spawn(async move {
            let key = format!("batched-{index}");
            clone
                .set(key.as_bytes(), b"value", None, StorageClass::Persistent)
                .await
        }));
    }
    for task in tasks {
        task.await
            .map_err(|error| KvError::Message(error.to_string()))??;
    }

    let metrics = pipeline.metrics();
    assert_eq!(metrics.persisted_ops, 8);
    assert!(metrics.batch_ops_max > 1);
    assert_eq!(repository.telemetry().durable_write_count, 8);
    engine.shutdown(Duration::from_secs(1)).await
}

#[tokio::test]
async fn bitcask_engine_uses_the_common_tcp_sdk_path() -> Result<(), Box<dyn std::error::Error>> {
    let directory = tempfile::tempdir()?;
    let engine = bitcask_engine(
        &directory,
        "tcp.log",
        BitcaskEngineDurability::Eventual,
        true,
    )?;
    let server = TcpKvServer::bind("127.0.0.1:0", engine.clone(), EngineTarget::Cold).await?;
    let endpoint = server.local_addr()?.to_string();
    let shutdown = CancellationToken::new();
    let server_shutdown = shutdown.clone();
    let task = tokio::spawn(async move { server.run_until(server_shutdown.cancelled()).await });

    let mut client = KvClient::connect(&endpoint, EngineTarget::Cold).await?;
    client.ping().await?;
    client
        .set(
            Bytes::from_static(b"tcp"),
            Bytes::from_static(b"value"),
            None,
        )
        .await?;
    assert_eq!(
        client.get(Bytes::from_static(b"tcp")).await?,
        Some(Bytes::from_static(b"value"))
    );
    assert_eq!(client.stats().await?.items, 1);
    assert!(client.del(Bytes::from_static(b"tcp")).await?);

    shutdown.cancel();
    timeout(Duration::from_secs(1), task).await???;
    engine.shutdown(Duration::from_secs(1)).await?;
    Ok(())
}
