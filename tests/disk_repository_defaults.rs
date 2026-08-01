use std::sync::Mutex;

use async_trait::async_trait;
use bytes::Bytes;
use ultra_kv::domain::entities::record::ValueRecord;
use ultra_kv::domain::entities::storage::StorageClass;
use ultra_kv::domain::entities::warm_write::{
    WarmAdmission, WarmAdmissionStage, WarmWriteCommand, WarmWriteOperation, WarmWriteSequence,
};
use ultra_kv::domain::ports::disk_repository::{DiskRepository, WriteDurability};
use ultra_kv::shared::error::KvResult;

#[derive(Default)]
struct MinimalDisk {
    writes: Mutex<Vec<(Bytes, WriteDurability)>>,
    deletes: Mutex<Vec<(Bytes, WriteDurability)>>,
}

#[async_trait]
impl DiskRepository for MinimalDisk {
    async fn get(&self, _key: &[u8], _now_ms: u64) -> KvResult<Option<ValueRecord>> {
        Ok(None)
    }

    async fn set_with_durability(
        &self,
        key: Bytes,
        _record: ValueRecord,
        durability: WriteDurability,
    ) -> KvResult<()> {
        self.writes.lock().expect("writes").push((key, durability));
        Ok(())
    }

    async fn delete_with_durability(
        &self,
        key: &[u8],
        durability: WriteDurability,
    ) -> KvResult<()> {
        self.deletes
            .lock()
            .expect("deletes")
            .push((Bytes::copy_from_slice(key), durability));
        Ok(())
    }

    async fn sync(&self) -> KvResult<()> {
        Ok(())
    }

    fn len(&self) -> usize {
        7
    }

    fn is_empty(&self) -> bool {
        false
    }
}

fn record() -> ValueRecord {
    ValueRecord {
        value: Bytes::from_static(b"value"),
        class: StorageClass::Warm,
        expires_at_ms: None,
    }
}

#[tokio::test]
async fn disk_port_defaults_preserve_durability_and_safe_empty_queries() -> KvResult<()> {
    let disk = MinimalDisk::default();
    assert_eq!(disk.get_record(b"missing").await?, None);
    assert_eq!(disk.backend_name(), "posix-bitcask");

    disk.set(Bytes::from_static(b"set"), record()).await?;
    disk.set_durable(Bytes::from_static(b"durable"), record())
        .await?;
    disk.delete(b"delete").await?;
    disk.delete_durable(b"delete-durable").await?;

    let upsert = WarmWriteCommand::new(
        WarmWriteSequence::new(1)?,
        Bytes::from_static(b"warm"),
        WarmWriteOperation::Upsert(record()),
    )?;
    let delete = WarmWriteCommand::new(
        WarmWriteSequence::new(2)?,
        Bytes::from_static(b"warm-delete"),
        WarmWriteOperation::Delete,
    )?;
    disk.persist_warm_batch(0, &[upsert, delete]).await?;
    disk.sync().await?;

    assert_eq!(
        disk.writes.lock().expect("writes").as_slice(),
        [
            (Bytes::from_static(b"set"), WriteDurability::Eventual),
            (Bytes::from_static(b"durable"), WriteDurability::Durable),
            (Bytes::from_static(b"warm"), WriteDurability::Eventual),
        ]
    );
    assert_eq!(
        disk.deletes.lock().expect("deletes").as_slice(),
        [
            (Bytes::from_static(b"delete"), WriteDurability::Eventual),
            (
                Bytes::from_static(b"delete-durable"),
                WriteDurability::Durable
            ),
            (
                Bytes::from_static(b"warm-delete"),
                WriteDurability::Eventual
            ),
        ]
    );
    assert!(!disk.contains_key(b"missing"));
    assert!(!disk.contains_key_at(b"missing", 1));
    assert_eq!(disk.live_len(1), 7);
    assert_eq!(disk.expired_keys(1, 10), Vec::<Bytes>::new());
    assert_eq!(disk.sweep_expired(1, 10), 0);
    assert_eq!(disk.telemetry(), Default::default());
    assert!(!disk.is_empty());
    Ok(())
}

#[test]
fn warm_admission_accessors_track_the_exact_state_machine() {
    let sequence = WarmWriteSequence::new(9).expect("sequence");
    let mut admission = WarmAdmission::reserved(sequence);
    assert_eq!(admission.sequence(), sequence);
    assert_eq!(admission.stage(), WarmAdmissionStage::Reserved);
    assert!(!admission.can_ack());
    admission.publish_memory().expect("publish");
    assert_eq!(admission.stage(), WarmAdmissionStage::MemoryPublished);
    admission.mark_enqueued().expect("enqueue");
    assert_eq!(admission.stage(), WarmAdmissionStage::Enqueued);
    assert!(admission.can_ack());
}
