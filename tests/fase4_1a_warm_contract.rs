#[cfg(not(miri))]
use std::collections::BTreeSet;
#[cfg(not(miri))]
use std::sync::Arc;

use bytes::Bytes;
#[cfg(not(miri))]
use proptest::prelude::*;
#[cfg(not(miri))]
use ultra_kv::WarmWriteSequencer;
use ultra_kv::application::warm_pipeline::{
    MAX_PIPELINE_INTERVAL_MS, MAX_WAL_BATCH_BYTES, MAX_WARM_QUEUE_CAPACITY, MAX_WARM_WORKER_THREADS,
};
use ultra_kv::domain::entities::record::ValueRecord;
use ultra_kv::domain::entities::storage::StorageClass;
use ultra_kv::{
    WarmAdmission, WarmAdmissionStage, WarmPipelineConfig, WarmPipelineHealth,
    WarmPipelineHealthState, WarmReplayCursor, WarmWriteCommand, WarmWriteOperation,
    WarmWriteResult, WarmWriteSequence,
};

fn sequence(value: u64) -> WarmWriteSequence {
    WarmWriteSequence::new(value).unwrap_or_else(|err| panic!("valid sequence rejected: {err}"))
}

#[test]
fn warm_command_rejects_zero_sequence_and_empty_key() {
    assert!(WarmWriteSequence::new(0).is_err());
    assert!(WarmWriteCommand::new(sequence(1), Bytes::new(), WarmWriteOperation::Delete).is_err());
}

#[test]
fn warm_command_size_is_checked_and_includes_key_value_and_envelope() {
    let record = ValueRecord {
        value: Bytes::from_static(b"value"),
        class: StorageClass::Warm,
        expires_at_ms: None,
    };
    let command = WarmWriteCommand::new(
        sequence(1),
        Bytes::from_static(b"key"),
        WarmWriteOperation::Upsert(record),
    )
    .unwrap_or_else(|err| panic!("command rejected: {err}"));

    assert_eq!(
        command
            .estimated_bytes()
            .unwrap_or_else(|err| panic!("size rejected: {err}")),
        32 + 3 + 5
    );
}

#[test]
fn admission_requires_reserve_publish_enqueue_before_ack() {
    let mut admission = WarmAdmission::reserved(sequence(9));
    assert_eq!(admission.stage(), WarmAdmissionStage::Reserved);
    assert!(!admission.can_ack());
    assert!(admission.mark_enqueued().is_err());

    assert!(admission.publish_memory().is_ok());
    assert_eq!(admission.stage(), WarmAdmissionStage::MemoryPublished);
    assert!(!admission.can_ack());

    assert!(admission.mark_enqueued().is_ok());
    assert_eq!(admission.stage(), WarmAdmissionStage::Enqueued);
    assert!(admission.can_ack());
    assert!(admission.mark_enqueue_failed_and_rolled_back().is_err());
}

#[test]
fn failed_enqueue_transitions_only_to_rolled_back_without_ack() {
    let mut admission = WarmAdmission::reserved(sequence(3));
    assert!(admission.publish_memory().is_ok());
    assert!(admission.mark_enqueue_failed_and_rolled_back().is_ok());
    assert_eq!(admission.stage(), WarmAdmissionStage::RolledBack);
    assert!(!admission.can_ack());
    assert!(admission.publish_memory().is_err());
}

#[test]
fn replay_cursor_is_idempotent_and_never_reverts_newer_state() {
    let cursor = WarmReplayCursor::new();

    assert_eq!(
        cursor.commit_persisted(sequence(4)),
        WarmWriteResult::Persisted
    );
    assert_eq!(
        cursor.commit_persisted(sequence(4)),
        WarmWriteResult::Superseded
    );
    assert_eq!(
        cursor.commit_persisted(sequence(2)),
        WarmWriteResult::Superseded
    );
    assert_eq!(
        cursor.commit_persisted(sequence(8)),
        WarmWriteResult::Persisted
    );
    assert_eq!(cursor.last_applied(), Some(sequence(8)));
}

#[test]
#[cfg(not(miri))]
fn sequencer_assigns_unique_sequences_under_concurrency() {
    const WORKERS: usize = 8;
    const PER_WORKER: usize = 2_000;
    let sequencer = Arc::new(WarmWriteSequencer::new());
    let mut handles = Vec::with_capacity(WORKERS);

    for _ in 0..WORKERS {
        let sequencer = Arc::clone(&sequencer);
        handles.push(std::thread::spawn(move || {
            let mut values = Vec::with_capacity(PER_WORKER);
            for _ in 0..PER_WORKER {
                let value = sequencer
                    .next_sequence()
                    .unwrap_or_else(|err| panic!("sequencer failed: {err}"));
                values.push(value.get());
            }
            values
        }));
    }

    let mut observed = BTreeSet::new();
    for handle in handles {
        let values = handle
            .join()
            .unwrap_or_else(|_| panic!("sequencer worker panicked"));
        observed.extend(values);
    }

    assert_eq!(observed.len(), WORKERS * PER_WORKER);
    assert_eq!(observed.first(), Some(&1));
    assert_eq!(
        observed.last().copied(),
        Some((WORKERS * PER_WORKER) as u64)
    );
}

#[test]
fn pipeline_health_degrades_and_closes_without_reopening() {
    let health = WarmPipelineHealthState::new();
    assert_eq!(health.health(), WarmPipelineHealth::Healthy);
    assert!(health.is_accepting());

    health.mark_degraded();
    assert_eq!(health.health(), WarmPipelineHealth::Degraded);
    assert!(health.is_accepting());

    health.close();
    health.mark_degraded();
    assert_eq!(health.health(), WarmPipelineHealth::Closed);
    assert!(!health.is_accepting());
}

#[test]
fn warm_config_rejects_each_resource_exhaustion_boundary() {
    let valid = WarmPipelineConfig::default();
    assert!(valid.validate(64 * 1024, 4 * 1024 * 1024).is_ok());

    assert!(
        WarmPipelineConfig {
            worker_threads: 0,
            ..valid
        }
        .validate(1, 1)
        .is_err()
    );
    assert!(
        WarmPipelineConfig {
            worker_threads: 2,
            queue_capacity: 1,
            ..valid
        }
        .validate(1, 1)
        .is_err()
    );
    assert!(
        WarmPipelineConfig {
            enqueue_timeout_ms: 0,
            ..valid
        }
        .validate(1, 1)
        .is_err()
    );
    assert!(
        WarmPipelineConfig {
            persistence_timeout_ms: 0,
            ..valid
        }
        .validate(1, 1)
        .is_err()
    );
    assert!(
        WarmPipelineConfig {
            batch_max_ops: 0,
            ..valid
        }
        .validate(1, 1)
        .is_err()
    );
    assert!(
        WarmPipelineConfig {
            batch_max_bytes: 33,
            ..valid
        }
        .validate(1, 1)
        .is_err()
    );
    assert!(
        WarmPipelineConfig {
            batch_min_ms: 0,
            ..valid
        }
        .validate(1, 1)
        .is_err()
    );
    assert!(
        WarmPipelineConfig {
            batch_min_ms: 6,
            batch_max_ms: 5,
            ..valid
        }
        .validate(1, 1)
        .is_err()
    );
    assert!(
        WarmPipelineConfig {
            batch_min_ms: 1,
            batch_max_ms: 0,
            ..valid
        }
        .validate(1, 1)
        .is_err()
    );
    assert!(valid.validate(usize::MAX, usize::MAX).is_err());
}

#[test]
fn warm_config_limits_are_inclusive_and_reject_boundary_plus_one() {
    let upper_bound = WarmPipelineConfig {
        worker_threads: MAX_WARM_WORKER_THREADS,
        queue_capacity: MAX_WARM_QUEUE_CAPACITY,
        enqueue_timeout_ms: MAX_PIPELINE_INTERVAL_MS,
        persistence_timeout_ms: MAX_PIPELINE_INTERVAL_MS,
        batch_max_ops: MAX_WARM_QUEUE_CAPACITY,
        batch_max_bytes: MAX_WAL_BATCH_BYTES,
        batch_min_ms: 1,
        batch_max_ms: MAX_PIPELINE_INTERVAL_MS,
        max_retries: ultra_kv::application::warm_pipeline::MAX_WARM_RETRIES,
        retry_base_ms: MAX_PIPELINE_INTERVAL_MS,
        retry_max_ms: MAX_PIPELINE_INTERVAL_MS,
    };
    let validated = upper_bound
        .validate(1, 1)
        .unwrap_or_else(|err| panic!("inclusive upper boundary rejected: {err}"));
    assert_eq!(validated, upper_bound);

    assert!(
        WarmPipelineConfig {
            worker_threads: MAX_WARM_WORKER_THREADS + 1,
            ..upper_bound
        }
        .validate(1, 1)
        .is_err()
    );
    assert!(
        WarmPipelineConfig {
            queue_capacity: MAX_WARM_QUEUE_CAPACITY + 1,
            ..upper_bound
        }
        .validate(1, 1)
        .is_err()
    );
    assert!(
        WarmPipelineConfig {
            queue_capacity: 0,
            ..upper_bound
        }
        .validate(1, 1)
        .is_err()
    );
    assert!(
        WarmPipelineConfig {
            enqueue_timeout_ms: MAX_PIPELINE_INTERVAL_MS + 1,
            ..upper_bound
        }
        .validate(1, 1)
        .is_err()
    );
    assert!(
        WarmPipelineConfig {
            persistence_timeout_ms: MAX_PIPELINE_INTERVAL_MS + 1,
            ..upper_bound
        }
        .validate(1, 1)
        .is_err()
    );
    assert!(
        WarmPipelineConfig {
            batch_max_ops: MAX_WARM_QUEUE_CAPACITY + 1,
            ..upper_bound
        }
        .validate(1, 1)
        .is_err()
    );
    assert!(
        WarmPipelineConfig {
            batch_max_bytes: MAX_WAL_BATCH_BYTES + 1,
            ..upper_bound
        }
        .validate(1, 1)
        .is_err()
    );
    assert!(
        WarmPipelineConfig {
            batch_max_bytes: 0,
            ..upper_bound
        }
        .validate(1, 1)
        .is_err()
    );
    assert!(
        WarmPipelineConfig {
            batch_min_ms: 1,
            batch_max_ms: MAX_PIPELINE_INTERVAL_MS + 1,
            ..upper_bound
        }
        .validate(1, 1)
        .is_err()
    );
    assert!(
        WarmPipelineConfig {
            retry_base_ms: MAX_PIPELINE_INTERVAL_MS + 1,
            retry_max_ms: MAX_PIPELINE_INTERVAL_MS + 1,
            ..upper_bound
        }
        .validate(1, 1)
        .is_err()
    );
    assert!(
        WarmPipelineConfig {
            retry_base_ms: 1,
            retry_max_ms: MAX_PIPELINE_INTERVAL_MS + 1,
            ..upper_bound
        }
        .validate(1, 1)
        .is_err()
    );
}

#[test]
fn warm_batch_must_fit_exactly_one_largest_command() {
    let exact = WarmPipelineConfig {
        batch_max_bytes: 32 + 11 + 17,
        ..WarmPipelineConfig::default()
    };
    let validated = exact
        .validate(11, 17)
        .unwrap_or_else(|err| panic!("exact command boundary rejected: {err}"));
    assert_eq!(validated, exact);

    assert!(
        WarmPipelineConfig {
            batch_max_bytes: exact.batch_max_bytes - 1,
            ..exact
        }
        .validate(11, 17)
        .is_err()
    );
}

#[test]
fn worker_count_must_not_exceed_capacity_and_equality_is_valid() {
    let equal = WarmPipelineConfig {
        worker_threads: 1,
        queue_capacity: 1,
        enqueue_timeout_ms: 1,
        persistence_timeout_ms: 1,
        batch_max_ops: 1,
        batch_max_bytes: 34,
        batch_min_ms: 1,
        batch_max_ms: 1,
        max_retries: 0,
        retry_base_ms: 1,
        retry_max_ms: 1,
    };
    assert_eq!(
        equal
            .validate(1, 1)
            .unwrap_or_else(|err| panic!("worker/capacity equality rejected: {err}")),
        equal
    );
    assert!(
        WarmPipelineConfig {
            worker_threads: 2,
            ..equal
        }
        .validate(1, 1)
        .is_err()
    );
}

#[test]
fn sequence_freshness_rejects_equal_and_older_versions() {
    let current = sequence(10);

    assert!(!current.is_newer_than(Some(current)));
    assert!(!sequence(9).is_newer_than(Some(current)));
    assert!(sequence(11).is_newer_than(Some(current)));
    assert!(sequence(1).is_newer_than(None));
}

#[cfg(not(miri))]
proptest! {
    #[test]
    fn sequence_freshness_matches_strict_numeric_order(
        previous in 1u64..u64::MAX,
        next in 1u64..u64::MAX,
    ) {
        let previous = sequence(previous);
        let next_sequence = sequence(next);

        prop_assert_eq!(
            next_sequence.is_newer_than(Some(previous)),
            next_sequence.get() > previous.get()
        );
        prop_assert!(next_sequence.is_newer_than(None));
    }
}
