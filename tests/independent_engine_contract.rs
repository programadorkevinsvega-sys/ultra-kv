use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use tempfile::TempDir;
use ultra_kv::application::cold_engine::{ColdEngine, ColdEngineConfig};
use ultra_kv::application::persistent_engine::{PersistentEngine, PersistentEngineConfig};
use ultra_kv::application::warm_engine::{WarmEngine, WarmEngineConfig};
use ultra_kv::application::warm_pipeline::{WarmPipeline, WarmPipelineConfig};
use ultra_kv::domain::entities::record::ValueRecord;
use ultra_kv::domain::ports::disk_repository::{DiskRepository, WriteDurability};
use ultra_kv::domain::ports::local_ram_engine::LocalRamEngineConfig;
use ultra_kv::infrastructure::disk::{BitcaskDiskRepository, DiskWarmBatchSink};
use ultra_kv::infrastructure::memory::{DashMapCacheRepository, HotEngine, SharedNothingEngine};
use ultra_kv::{KvEngine, KvResult, StorageClass};

fn ram_config() -> LocalRamEngineConfig {
    LocalRamEngineConfig {
        max_key_bytes: 1024,
        max_value_bytes: 4096,
        max_ttl_ms: 60_000,
        max_entries: 1024,
        max_memory_bytes: 8 * 1024 * 1024,
        metrics_enabled: true,
    }
}

fn warm_config() -> WarmEngineConfig {
    WarmEngineConfig {
        max_key_bytes: 1024,
        max_value_bytes: 4096,
        max_ttl_ms: 60_000,
        max_entries: 1024,
        max_memory_bytes: 8 * 1024 * 1024,
        eviction_batch_size: 16,
        eviction_sample_size: 16,
        metrics_enabled: true,
    }
}

fn cold_config() -> ColdEngineConfig {
    ColdEngineConfig {
        max_key_bytes: 1024,
        max_value_bytes: 4096,
        max_ttl_ms: 60_000,
        metrics_enabled: true,
    }
}

fn persistent_config() -> PersistentEngineConfig {
    PersistentEngineConfig {
        max_key_bytes: 1024,
        max_value_bytes: 4096,
        max_ttl_ms: 60_000,
        metrics_enabled: true,
    }
}

fn real_disk(directory: &TempDir, name: &str) -> KvResult<Arc<dyn DiskRepository>> {
    Ok(Arc::new(BitcaskDiskRepository::open(
        &directory.path().join(name),
    )?))
}

fn pipeline(
    disk: Arc<dyn DiskRepository>,
    durability: WriteDurability,
) -> KvResult<Arc<WarmPipeline>> {
    let sink = Arc::new(DiskWarmBatchSink::with_durability(disk, durability));
    Ok(Arc::new(WarmPipeline::start(
        WarmPipelineConfig::default(),
        sink,
    )?))
}

#[tokio::test]
async fn five_engines_store_the_same_key_in_independent_namespaces() -> KvResult<()> {
    let directory = TempDir::new()?;
    let warm_disk = real_disk(&directory, "warm.data")?;
    let cold_disk = real_disk(&directory, "cold.data")?;
    let persistent_disk = real_disk(&directory, "persistent.data")?;
    let mut hot = HotEngine::new(ram_config())?;
    let mut shared_nothing = SharedNothingEngine::new(ram_config())?;
    let mut warm = WarmEngine::new(
        Arc::new(DashMapCacheRepository::new()),
        Arc::clone(&warm_disk),
        pipeline(warm_disk, WriteDurability::Eventual)?,
        warm_config(),
    )?;
    let mut cold = ColdEngine::new(
        Arc::clone(&cold_disk),
        pipeline(cold_disk, WriteDurability::Eventual)?,
        cold_config(),
    )?;
    let mut persistent = PersistentEngine::new(
        Arc::clone(&persistent_disk),
        pipeline(persistent_disk, WriteDurability::Durable)?,
        persistent_config(),
    )?;

    hot.set(b"same", b"hot", None, StorageClass::Hot).await?;
    shared_nothing
        .set(b"same", b"shared", None, StorageClass::Hot)
        .await?;
    warm.set(b"same", b"warm", None, StorageClass::Warm).await?;
    cold.set(b"same", b"cold", None, StorageClass::Cold).await?;
    persistent
        .set(b"same", b"persistent", None, StorageClass::Persistent)
        .await?;

    assert_eq!(hot.get(b"same").await?.as_deref(), Some(b"hot".as_slice()));
    assert_eq!(
        shared_nothing.get(b"same").await?.as_deref(),
        Some(b"shared".as_slice())
    );
    assert_eq!(
        warm.get(b"same").await?.as_deref(),
        Some(b"warm".as_slice())
    );
    assert_eq!(
        cold.get(b"same").await?.as_deref(),
        Some(b"cold".as_slice())
    );
    assert_eq!(
        persistent.get(b"same").await?.as_deref(),
        Some(b"persistent".as_slice())
    );

    assert!(warm.delete(b"same").await?);
    assert_eq!(warm.get(b"same").await?, None);
    assert_eq!(hot.get(b"same").await?.as_deref(), Some(b"hot".as_slice()));
    assert_eq!(
        cold.get(b"same").await?.as_deref(),
        Some(b"cold".as_slice())
    );

    warm.shutdown(Duration::from_secs(2)).await?;
    cold.shutdown(Duration::from_secs(2)).await?;
    persistent.shutdown(Duration::from_secs(2)).await?;
    Ok(())
}

#[derive(Default)]
struct RecordingDiskState {
    records: HashMap<Bytes, ValueRecord>,
    durabilities: Vec<WriteDurability>,
    syncs: usize,
}

#[derive(Default)]
struct RecordingDisk {
    state: Mutex<RecordingDiskState>,
}

impl RecordingDisk {
    fn durabilities(&self) -> Vec<WriteDurability> {
        self.state
            .lock()
            .expect("recording disk lock")
            .durabilities
            .clone()
    }

    fn syncs(&self) -> usize {
        self.state.lock().expect("recording disk lock").syncs
    }
}

#[async_trait]
impl DiskRepository for RecordingDisk {
    async fn get(&self, key: &[u8], now_ms: u64) -> KvResult<Option<ValueRecord>> {
        Ok(self
            .state
            .lock()
            .expect("recording disk lock")
            .records
            .get(key)
            .filter(|record| !record.is_expired(now_ms))
            .cloned())
    }

    async fn set_with_durability(
        &self,
        key: Bytes,
        record: ValueRecord,
        durability: WriteDurability,
    ) -> KvResult<()> {
        let mut state = self.state.lock().expect("recording disk lock");
        state.durabilities.push(durability);
        state.records.insert(key, record);
        state.syncs += usize::from(durability == WriteDurability::Durable);
        Ok(())
    }

    async fn delete_with_durability(
        &self,
        key: &[u8],
        durability: WriteDurability,
    ) -> KvResult<()> {
        let mut state = self.state.lock().expect("recording disk lock");
        state.durabilities.push(durability);
        state.records.remove(key);
        state.syncs += usize::from(durability == WriteDurability::Durable);
        Ok(())
    }

    async fn sync(&self) -> KvResult<()> {
        self.state.lock().expect("recording disk lock").syncs += 1;
        Ok(())
    }

    fn contains_key(&self, key: &[u8]) -> bool {
        self.state
            .lock()
            .expect("recording disk lock")
            .records
            .contains_key(key)
    }

    fn contains_key_at(&self, key: &[u8], now_ms: u64) -> bool {
        self.state
            .lock()
            .expect("recording disk lock")
            .records
            .get(key)
            .is_some_and(|record| !record.is_expired(now_ms))
    }

    fn len(&self) -> usize {
        self.state
            .lock()
            .expect("recording disk lock")
            .records
            .len()
    }

    fn is_empty(&self) -> bool {
        self.state
            .lock()
            .expect("recording disk lock")
            .records
            .is_empty()
    }
}

#[tokio::test]
async fn cold_and_persistent_use_only_their_declared_durability() -> KvResult<()> {
    let cold_disk = Arc::new(RecordingDisk::default());
    let cold_port: Arc<dyn DiskRepository> = cold_disk.clone();
    let mut cold = ColdEngine::new(
        Arc::clone(&cold_port),
        pipeline(cold_port, WriteDurability::Eventual)?,
        cold_config(),
    )?;
    cold.set(b"key", b"value", None, StorageClass::Cold).await?;
    assert!(cold.delete(b"key").await?);
    assert_eq!(
        cold_disk.durabilities(),
        [WriteDurability::Eventual, WriteDurability::Eventual]
    );
    cold.shutdown(Duration::from_secs(2)).await?;
    assert_eq!(cold_disk.syncs(), 1);

    let persistent_disk = Arc::new(RecordingDisk::default());
    let persistent_port: Arc<dyn DiskRepository> = persistent_disk.clone();
    let mut persistent = PersistentEngine::new(
        Arc::clone(&persistent_port),
        pipeline(persistent_port, WriteDurability::Durable)?,
        persistent_config(),
    )?;
    persistent
        .set(b"key", b"value", None, StorageClass::Persistent)
        .await?;
    assert!(persistent.delete(b"key").await?);
    assert_eq!(
        persistent_disk.durabilities(),
        [WriteDurability::Durable, WriteDurability::Durable]
    );
    persistent.shutdown(Duration::from_secs(2)).await?;
    assert_eq!(persistent_disk.syncs(), 3);
    Ok(())
}
