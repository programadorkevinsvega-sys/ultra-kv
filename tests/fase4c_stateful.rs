use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use proptest::prelude::*;
use ultra_kv::domain::entities::record::ValueRecord;
use ultra_kv::domain::entities::storage::StorageClass;
use ultra_kv::domain::ports::cache_repository::CacheRepository;
use ultra_kv::domain::ports::disk_repository::{DiskRepository, WriteDurability};
use ultra_kv::domain::services::{DefaultStoragePolicy, StoragePolicy};
use ultra_kv::infrastructure::disk::DiskWarmBatchSink;
use ultra_kv::infrastructure::memory::DashMapCacheRepository;
use ultra_kv::{KvError, KvResult, KvUseCase, WarmPipeline, WarmPipelineConfig};

#[derive(Debug, Clone)]
enum Operation {
    Set {
        value: u8,
        class: StorageClass,
        expiring: bool,
    },
    Get,
    Delete,
    SetPolicy(StorageClass),
    Sweep,
}

#[derive(Clone)]
struct ModelRecord {
    value: Bytes,
    class: StorageClass,
    expiring: bool,
}

struct MemoryDisk {
    records: Mutex<HashMap<Bytes, ValueRecord>>,
}

impl MemoryDisk {
    fn new() -> Self {
        Self {
            records: Mutex::new(HashMap::new()),
        }
    }

    fn records(&self) -> KvResult<std::sync::MutexGuard<'_, HashMap<Bytes, ValueRecord>>> {
        self.records
            .lock()
            .map_err(|_| KvError::InvalidData("stateful disk mutex poisoned"))
    }
}

#[async_trait]
impl DiskRepository for MemoryDisk {
    async fn get(&self, key: &[u8], now_ms: u64) -> KvResult<Option<ValueRecord>> {
        Ok(self
            .records()?
            .get(key)
            .filter(|record| !record.is_expired(now_ms))
            .cloned())
    }

    async fn set_with_durability(
        &self,
        key: Bytes,
        record: ValueRecord,
        _durability: WriteDurability,
    ) -> KvResult<()> {
        self.records()?.insert(key, record);
        Ok(())
    }

    async fn delete_with_durability(
        &self,
        key: &[u8],
        _durability: WriteDurability,
    ) -> KvResult<()> {
        self.records()?.remove(key);
        Ok(())
    }

    async fn sync(&self) -> KvResult<()> {
        Ok(())
    }

    fn contains_key(&self, key: &[u8]) -> bool {
        self.records()
            .map(|records| records.contains_key(key))
            .unwrap_or(false)
    }

    fn len(&self) -> usize {
        self.records().map_or(0, |records| records.len())
    }

    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn expired_keys(&self, now_ms: u64, limit: usize) -> Vec<Bytes> {
        self.records()
            .map(|records| {
                records
                    .iter()
                    .filter(|(_, record)| record.is_expired(now_ms))
                    .take(limit)
                    .map(|(key, _)| key.clone())
                    .collect()
            })
            .unwrap_or_default()
    }
}

fn class_strategy() -> impl Strategy<Value = StorageClass> {
    (0_u8..4).prop_map(|value| match value {
        0 => StorageClass::Hot,
        1 => StorageClass::Warm,
        2 => StorageClass::Cold,
        _ => StorageClass::Persistent,
    })
}

fn operation_strategy() -> impl Strategy<Value = Operation> {
    prop_oneof![
        6 => (any::<u8>(), class_strategy(), any::<bool>()).prop_map(
            |(value, class, expiring)| Operation::Set {
                value,
                class,
                expiring,
            }
        ),
        2 => Just(Operation::Get),
        2 => Just(Operation::Delete),
        3 => class_strategy().prop_map(Operation::SetPolicy),
        2 => Just(Operation::Sweep),
    ]
}

async fn execute_sequence(operations: Vec<Operation>) -> KvResult<()> {
    let cache = Arc::new(DashMapCacheRepository::new());
    let disk = Arc::new(MemoryDisk::new());
    let disk_port: Arc<dyn DiskRepository> = disk.clone();
    let pipeline = Arc::new(WarmPipeline::start(
        WarmPipelineConfig {
            worker_threads: 2,
            queue_capacity: 128,
            enqueue_timeout_ms: 100,
            persistence_timeout_ms: 2_000,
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
    let use_case = KvUseCase::new_with_warm_pipeline(cache.clone(), disk_port, policy, pipeline)?;
    let key = Bytes::from_static(b"stateful-key");
    let mut model: Option<ModelRecord> = None;

    for operation in operations {
        match operation {
            Operation::Set {
                value,
                class,
                expiring,
            } => {
                let value = Bytes::from(vec![value]);
                use_case
                    .set(
                        key.clone(),
                        value.clone(),
                        expiring.then_some(60_000),
                        class,
                    )
                    .await?;
                model = Some(ModelRecord {
                    value,
                    class,
                    expiring,
                });
            }
            Operation::Get => {
                let expected = model.as_ref().map(|record| record.value.clone());
                if use_case.get(&key).await? != expected {
                    return Err(KvError::InvalidData(
                        "stateful GET diverged from the reference model",
                    ));
                }
            }
            Operation::Delete => {
                let expected = model.take().is_some();
                if use_case.delete(&key).await? != expected {
                    return Err(KvError::InvalidData(
                        "stateful DELETE diverged from the reference model",
                    ));
                }
            }
            Operation::SetPolicy(class) => {
                let expected = model.is_some();
                if use_case.set_policy(&key, class).await? != expected {
                    return Err(KvError::InvalidData(
                        "stateful SET_POLICY diverged from the reference model",
                    ));
                }
                if let Some(record) = &mut model {
                    record.class = class;
                }
            }
            Operation::Sweep => {
                let expected = usize::from(model.as_ref().is_some_and(|record| record.expiring));
                let removed = use_case.sweep_expired_once(u64::MAX, 8).await;
                if removed != expected {
                    return Err(KvError::InvalidData(
                        "stateful TTL sweep diverged from the reference model",
                    ));
                }
                if expected == 1 {
                    model = None;
                }
            }
        }

        let expected = model.as_ref().map(|record| record.value.clone());
        if use_case.get(&key).await? != expected {
            return Err(KvError::InvalidData(
                "stateful postcondition diverged from the reference model",
            ));
        }
        if let Some(expected) = &model {
            let actual = cache.peek(&key).or(disk.get_record(&key).await?);
            if actual.as_ref().map(|record| record.class) != Some(expected.class) {
                return Err(KvError::InvalidData(
                    "stateful class diverged from the reference model",
                ));
            }
        }
    }

    use_case.shutdown_storage(Duration::from_secs(2)).await
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 48,
        max_shrink_iters: 2_048,
        ..ProptestConfig::default()
    })]

    #[test]
    fn generated_command_sequences_match_the_reference_model(
        operations in proptest::collection::vec(operation_strategy(), 1..48)
    ) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap_or_else(|err| panic!("stateful runtime construction failed: {err}"));
        let result = runtime.block_on(execute_sequence(operations));
        prop_assert!(result.is_ok(), "stateful sequence failed: {result:?}");
    }
}
