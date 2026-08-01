#![no_main]

use bytes::Bytes;
use libfuzzer_sys::fuzz_target;
use ultra_kv::domain::entities::record::ValueRecord;
use ultra_kv::domain::entities::storage::StorageClass;
use ultra_kv::{
    WarmAdmission, WarmPipelineConfig, WarmReplayCursor, WarmWriteCommand, WarmWriteOperation,
    WarmWriteSequence,
};

fuzz_target!(|data: &[u8]| {
    if data.len() < 10 {
        return;
    }

    let mut sequence_bytes = [0_u8; 8];
    sequence_bytes.copy_from_slice(&data[..8]);
    let sequence = match WarmWriteSequence::new(u64::from_le_bytes(sequence_bytes)) {
        Ok(sequence) => sequence,
        Err(_) => return,
    };
    let key_end = 9_usize.saturating_add(usize::from(data[8])).min(data.len());
    let key = Bytes::copy_from_slice(&data[9..key_end]);
    let operation = if data[9] & 1 == 0 {
        WarmWriteOperation::Delete
    } else {
        WarmWriteOperation::Upsert(ValueRecord {
            value: Bytes::copy_from_slice(&data[key_end..]),
            class: StorageClass::Warm,
            expires_at_ms: None,
        })
    };

    if let Ok(command) = WarmWriteCommand::new(sequence, key, operation) {
        let _ = command.estimated_bytes();
        let mut admission = WarmAdmission::reserved(sequence);
        let _ = admission.publish_memory();
        if data[9] & 2 == 0 {
            let _ = admission.mark_enqueued();
        } else {
            let _ = admission.mark_enqueue_failed_and_rolled_back();
        }
        let _ = admission.can_ack();
    }

    let cursor = WarmReplayCursor::new();
    let _ = cursor.commit_persisted(sequence);
    let _ = cursor.commit_persisted(sequence);

    let config = WarmPipelineConfig {
        worker_threads: usize::from(data[8]),
        queue_capacity: key_end,
        enqueue_timeout_ms: u64::from(data[9]),
        persistence_timeout_ms: u64::from(data[9]),
        batch_max_ops: data.len(),
        batch_max_bytes: data.len().saturating_mul(1024),
        batch_min_ms: 1,
        batch_max_ms: u64::from(data[9]),
        max_retries: usize::from(data[9]),
        retry_base_ms: u64::from(data[8]),
        retry_max_ms: u64::from(data[9]),
    };
    let _ = config.validate(data.len(), data.len());
});
