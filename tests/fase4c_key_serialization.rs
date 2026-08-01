use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use tokio::sync::{Semaphore, mpsc};
use ultra_kv::domain::entities::record::ValueRecord;
use ultra_kv::domain::entities::storage::StorageClass;
use ultra_kv::domain::ports::disk_repository::{DiskRepository, WriteDurability};
use ultra_kv::domain::services::{DefaultStoragePolicy, StoragePolicy};
use ultra_kv::infrastructure::memory::DashMapCacheRepository;
use ultra_kv::{KvError, KvResult, KvUseCase, stable_warm_partition};

struct GateDisk {
    records: Mutex<HashMap<Bytes, ValueRecord>>,
    blocking: AtomicBool,
    fail_next: AtomicBool,
    gate: Arc<Semaphore>,
    events: mpsc::UnboundedSender<Bytes>,
}

impl GateDisk {
    fn new() -> (Arc<Self>, mpsc::UnboundedReceiver<Bytes>) {
        let (events, receiver) = mpsc::unbounded_channel();
        (
            Arc::new(Self {
                records: Mutex::new(HashMap::new()),
                blocking: AtomicBool::new(false),
                fail_next: AtomicBool::new(false),
                gate: Arc::new(Semaphore::new(0)),
                events,
            }),
            receiver,
        )
    }

    fn set_blocking(&self, blocking: bool) {
        self.blocking.store(blocking, Ordering::Release);
    }

    fn fail_next_write(&self) {
        self.fail_next.store(true, Ordering::Release);
    }

    async fn before_write(&self, key: &[u8]) -> KvResult<()> {
        if !self.blocking.load(Ordering::Acquire) {
            return Ok(());
        }
        self.events
            .send(Bytes::copy_from_slice(key))
            .map_err(|_| KvError::Closed)?;
        self.gate
            .acquire()
            .await
            .map_err(|_| KvError::Closed)?
            .forget();
        Ok(())
    }

    fn records(&self) -> KvResult<std::sync::MutexGuard<'_, HashMap<Bytes, ValueRecord>>> {
        self.records
            .lock()
            .map_err(|_| KvError::InvalidData("test disk mutex poisoned"))
    }
}

#[async_trait]
impl DiskRepository for GateDisk {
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
        self.before_write(&key).await?;
        if self.fail_next.swap(false, Ordering::AcqRel) {
            return Err(KvError::Io(std::io::Error::other("injected set failure")));
        }
        self.records()?.insert(key, record);
        Ok(())
    }

    async fn delete_with_durability(
        &self,
        key: &[u8],
        _durability: WriteDurability,
    ) -> KvResult<()> {
        self.before_write(key).await?;
        if self.fail_next.swap(false, Ordering::AcqRel) {
            return Err(KvError::Io(std::io::Error::other(
                "injected delete failure",
            )));
        }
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
}

fn build(disk: Arc<GateDisk>) -> KvResult<Arc<KvUseCase>> {
    let cache = Arc::new(DashMapCacheRepository::new());
    let disk: Arc<dyn DiskRepository> = disk;
    let policy: Arc<dyn StoragePolicy> = Arc::new(DefaultStoragePolicy);
    Ok(Arc::new(KvUseCase::new(cache, disk, policy)?))
}

async fn next_event(receiver: &mut mpsc::UnboundedReceiver<Bytes>) -> KvResult<Bytes> {
    tokio::time::timeout(Duration::from_secs(1), receiver.recv())
        .await
        .map_err(|_| KvError::Message("test disk event timed out".to_string()))?
        .ok_or(KvError::Closed)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn set_delete_and_set_policy_are_serialized_for_the_same_key()
-> Result<(), Box<dyn std::error::Error>> {
    let (disk, mut events) = GateDisk::new();
    let use_case = build(Arc::clone(&disk))?;
    let key = Bytes::from_static(b"serialized-key");
    use_case
        .set(
            key.clone(),
            Bytes::from_static(b"initial"),
            None,
            StorageClass::Persistent,
        )
        .await?;
    disk.set_blocking(true);

    let first = {
        let use_case = Arc::clone(&use_case);
        let key = key.clone();
        tokio::spawn(async move {
            use_case
                .set(
                    key,
                    Bytes::from_static(b"blocked"),
                    None,
                    StorageClass::Persistent,
                )
                .await
        })
    };
    assert_eq!(next_event(&mut events).await?, key);

    let delete = {
        let use_case = Arc::clone(&use_case);
        let key = key.clone();
        tokio::spawn(async move { use_case.delete(&key).await })
    };
    let policy = {
        let use_case = Arc::clone(&use_case);
        let key = key.clone();
        tokio::spawn(async move { use_case.set_policy(&key, StorageClass::Cold).await })
    };

    for _ in 0..128 {
        tokio::task::yield_now().await;
    }
    assert!(!delete.is_finished());
    assert!(!policy.is_finished());
    assert!(matches!(
        events.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));

    disk.gate.add_permits(3);
    first.await??;
    let _ = delete.await??;
    let _ = policy.await??;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn independent_key_partitions_progress_while_another_key_is_blocked()
-> Result<(), Box<dyn std::error::Error>> {
    let (disk, mut events) = GateDisk::new();
    disk.set_blocking(true);
    let use_case = build(Arc::clone(&disk))?;
    let key_a = Bytes::from_static(b"partition-a");
    let partition_a = stable_warm_partition(&key_a, 256)?;
    let key_b = (0..1_024)
        .map(|index| Bytes::from(format!("partition-b-{index}")))
        .find(|key| stable_warm_partition(key, 256).ok() != Some(partition_a))
        .ok_or(KvError::InvalidData(
            "could not find a distinct test partition",
        ))?;

    let first = {
        let use_case = Arc::clone(&use_case);
        let key = key_a.clone();
        tokio::spawn(async move {
            use_case
                .set(
                    key,
                    Bytes::from_static(b"a"),
                    None,
                    StorageClass::Persistent,
                )
                .await
        })
    };
    assert_eq!(next_event(&mut events).await?, key_a);

    let second = {
        let use_case = Arc::clone(&use_case);
        let key = key_b.clone();
        tokio::spawn(async move {
            use_case
                .set(
                    key,
                    Bytes::from_static(b"b"),
                    None,
                    StorageClass::Persistent,
                )
                .await
        })
    };
    assert_eq!(next_event(&mut events).await?, key_b);

    disk.gate.add_permits(2);
    first.await??;
    second.await??;
    Ok(())
}

#[tokio::test]
async fn failed_disk_transitions_restore_the_previous_logical_state() -> KvResult<()> {
    let (disk, _events) = GateDisk::new();
    let use_case = build(Arc::clone(&disk))?;
    let key = Bytes::from_static(b"rollback-key");
    use_case
        .set(
            key.clone(),
            Bytes::from_static(b"stable"),
            None,
            StorageClass::Cold,
        )
        .await?;

    disk.fail_next_write();
    assert!(matches!(
        use_case.set_policy(&key, StorageClass::Hot).await,
        Err(KvError::Io(_))
    ));
    assert_eq!(
        use_case.get(&key).await?,
        Some(Bytes::from_static(b"stable"))
    );
    assert_eq!(
        disk.get_record(&key).await?.map(|record| record.class),
        Some(StorageClass::Cold)
    );

    disk.fail_next_write();
    assert!(matches!(
        use_case.set_policy(&key, StorageClass::Persistent).await,
        Err(KvError::Io(_))
    ));
    assert_eq!(
        disk.get_record(&key).await?.map(|record| record.class),
        Some(StorageClass::Cold)
    );
    Ok(())
}
