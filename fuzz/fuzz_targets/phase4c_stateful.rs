#![no_main]

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use libfuzzer_sys::fuzz_target;
use ultra_kv::domain::entities::record::ValueRecord;
use ultra_kv::domain::entities::storage::StorageClass;
use ultra_kv::domain::ports::disk_repository::{DiskRepository, WriteDurability};
use ultra_kv::domain::services::{DefaultStoragePolicy, StoragePolicy};
use ultra_kv::infrastructure::disk::DiskWarmBatchSink;
use ultra_kv::infrastructure::memory::DashMapCacheRepository;
use ultra_kv::{KvResult, KvUseCase, WarmPipeline, WarmPipelineConfig};

struct MemoryDisk {
    records: Mutex<HashMap<Bytes, ValueRecord>>,
}

impl MemoryDisk {
    fn records(&self) -> Option<std::sync::MutexGuard<'_, HashMap<Bytes, ValueRecord>>> {
        self.records.lock().ok()
    }
}

#[async_trait]
impl DiskRepository for MemoryDisk {
    async fn get(&self, key: &[u8], now_ms: u64) -> KvResult<Option<ValueRecord>> {
        Ok(self
            .records()
            .and_then(|records| records.get(key).cloned())
            .filter(|record| !record.is_expired(now_ms)))
    }

    async fn set_with_durability(
        &self,
        key: Bytes,
        record: ValueRecord,
        _durability: WriteDurability,
    ) -> KvResult<()> {
        if let Some(mut records) = self.records() {
            records.insert(key, record);
        }
        Ok(())
    }

    async fn delete_with_durability(
        &self,
        key: &[u8],
        _durability: WriteDurability,
    ) -> KvResult<()> {
        if let Some(mut records) = self.records() {
            records.remove(key);
        }
        Ok(())
    }

    async fn sync(&self) -> KvResult<()> {
        Ok(())
    }

    fn contains_key(&self, key: &[u8]) -> bool {
        self.records()
            .is_some_and(|records| records.contains_key(key))
    }

    fn len(&self) -> usize {
        self.records().map_or(0, |records| records.len())
    }

    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn expired_keys(&self, now_ms: u64, limit: usize) -> Vec<Bytes> {
        self.records().map_or_else(Vec::new, |records| {
            records
                .iter()
                .filter(|(_, record)| record.is_expired(now_ms))
                .take(limit)
                .map(|(key, _)| key.clone())
                .collect()
        })
    }
}

fn class(byte: u8) -> StorageClass {
    match byte % 4 {
        0 => StorageClass::Hot,
        1 => StorageClass::Warm,
        2 => StorageClass::Cold,
        _ => StorageClass::Persistent,
    }
}

async fn run(data: &[u8]) -> KvResult<()> {
    let cache = Arc::new(DashMapCacheRepository::new());
    let disk = Arc::new(MemoryDisk {
        records: Mutex::new(HashMap::new()),
    });
    let disk_port: Arc<dyn DiskRepository> = disk;
    let pipeline = Arc::new(WarmPipeline::start(
        WarmPipelineConfig {
            worker_threads: 2,
            queue_capacity: 64,
            enqueue_timeout_ms: 100,
            persistence_timeout_ms: 1_000,
            batch_max_ops: 1,
            batch_max_bytes: 4 * 1024,
            batch_min_ms: 1,
            batch_max_ms: 1,
            max_retries: 0,
            retry_base_ms: 1,
            retry_max_ms: 1,
        },
        Arc::new(DiskWarmBatchSink::new(Arc::clone(&disk_port))),
    )?);
    let policy: Arc<dyn StoragePolicy> = Arc::new(DefaultStoragePolicy);
    let use_case = KvUseCase::new_with_warm_pipeline(
        cache,
        disk_port,
        policy,
        pipeline,
    )?;
    let key = Bytes::from_static(b"fuzz-state");
    let mut expected: Option<Bytes> = None;
    let mut expiring = false;

    for operation in data.chunks_exact(4).take(32) {
        match operation[0] % 5 {
            0 => {
                let value = Bytes::from(vec![operation[2]]);
                expiring = operation[3] & 1 == 1;
                use_case
                    .set(
                        key.clone(),
                        value.clone(),
                        expiring.then_some(60_000),
                        class(operation[1]),
                    )
                    .await?;
                expected = Some(value);
            }
            1 => {
                let existed = expected.take().is_some();
                assert_eq!(use_case.delete(&key).await?, existed);
                expiring = false;
            }
            2 => {
                assert_eq!(
                    use_case.set_policy(&key, class(operation[1])).await?,
                    expected.is_some()
                );
            }
            3 => {
                assert_eq!(use_case.get(&key).await?, expected);
            }
            _ => {
                let removed = use_case.sweep_expired_once(u64::MAX, 8).await;
                assert_eq!(removed, usize::from(expected.is_some() && expiring));
                if expiring {
                    expected = None;
                    expiring = false;
                }
            }
        }
        assert_eq!(use_case.get(&key).await?, expected);
    }
    use_case
        .shutdown_storage(Duration::from_secs(1))
        .await
}

fuzz_target!(|data: &[u8]| {
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(_) => return,
    };
    if let Err(err) = runtime.block_on(run(data)) {
        panic!("stateful policy execution failed: {err}");
    }
});
