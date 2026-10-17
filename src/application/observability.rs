use std::array;

use crate::application::warm_pipeline::WarmPipelineMetricsSnapshot;
use crate::domain::entities::storage::StorageClass;
use crate::domain::entities::warm_write::WarmPipelineHealth;
use crate::domain::ports::disk_repository::DiskTelemetry;
use crate::shared::atomic::AlignedAtomicU64;
use crate::shared::error::{KvError, KvResult};
use crate::shared::metrics::{AtomicHistogram, PercentileSnapshot};

const STORAGE_CLASSES: [StorageClass; 4] = [
    StorageClass::Hot,
    StorageClass::Warm,
    StorageClass::Cold,
    StorageClass::Persistent,
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StorageClassMetricsSnapshot {
    pub class: StorageClass,
    pub accepted: u64,
    pub rejected: u64,
    pub queued: u64,
    pub persisted: u64,
    pub promoted: u64,
    pub demoted: u64,
    pub deleted: u64,
    pub expired: u64,
    pub durable_acks: u64,
    pub ack_latency_ns: PercentileSnapshot,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TransitionMetricsSnapshot {
    pub source: StorageClass,
    pub target: StorageClass,
    pub completed: u64,
    pub failed: u64,
    pub latency_ns: PercentileSnapshot,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PolicyMetricsSnapshot {
    pub classes: [StorageClassMetricsSnapshot; 4],
    pub transitions: [TransitionMetricsSnapshot; 16],
}

impl PolicyMetricsSnapshot {
    pub fn class(&self, class: StorageClass) -> &StorageClassMetricsSnapshot {
        &self.classes[class_index(class)]
    }

    pub fn transition(
        &self,
        source: StorageClass,
        target: StorageClass,
    ) -> &TransitionMetricsSnapshot {
        &self.transitions[transition_index(source, target)]
    }

    pub fn evaluate_latency_alerts(
        &self,
        thresholds: PolicyAlertThresholds,
    ) -> KvResult<Vec<PolicyAlert>> {
        let thresholds = thresholds.validate()?;
        Ok(self.evaluate_validated_latency_alerts(thresholds))
    }

    fn evaluate_validated_latency_alerts(
        &self,
        thresholds: PolicyAlertThresholds,
    ) -> Vec<PolicyAlert> {
        let mut alerts = Vec::with_capacity(20);
        for class in &self.classes {
            if class.ack_latency_ns.samples > 0
                && class.ack_latency_ns.p99 > thresholds.ack_p99_ns[class_index(class.class)]
            {
                alerts.push(PolicyAlert::AckP99Exceeded {
                    class: class.class,
                    observed_ns: class.ack_latency_ns.p99,
                    threshold_ns: thresholds.ack_p99_ns[class_index(class.class)],
                });
            }
        }
        for transition in &self.transitions {
            if transition.latency_ns.samples > 0
                && transition.latency_ns.p99 > thresholds.transition_p99_ns
            {
                alerts.push(PolicyAlert::TransitionP99Exceeded {
                    source: transition.source,
                    target: transition.target,
                    observed_ns: transition.latency_ns.p99,
                    threshold_ns: thresholds.transition_p99_ns,
                });
            }
        }
        alerts
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PolicyAlertThresholds {
    pub ack_p99_ns: [u64; 4],
    pub transition_p99_ns: u64,
}

impl PolicyAlertThresholds {
    pub fn validate(self) -> KvResult<Self> {
        if self.ack_p99_ns.contains(&0) {
            return Err(KvError::InvalidConfig(
                "every policy ACK p99 alert threshold must be > 0",
            ));
        }
        if self.transition_p99_ns == 0 {
            return Err(KvError::InvalidConfig(
                "policy transition p99 alert threshold must be > 0",
            ));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PolicyAlert {
    AckP99Exceeded {
        class: StorageClass,
        observed_ns: u64,
        threshold_ns: u64,
    },
    TransitionP99Exceeded {
        source: StorageClass,
        target: StorageClass,
        observed_ns: u64,
        threshold_ns: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EngineObservabilitySnapshot {
    pub policy: PolicyMetricsSnapshot,
    pub warm_pipeline: Option<WarmPipelineMetricsSnapshot>,
    pub disk: DiskTelemetry,
}

impl EngineObservabilitySnapshot {
    pub fn evaluate_alerts(
        &self,
        thresholds: OperationalAlertThresholds,
    ) -> KvResult<Vec<OperationalAlert>> {
        let thresholds = thresholds.validate()?;
        let mut alerts = self
            .policy
            .evaluate_validated_latency_alerts(thresholds.policy)
            .into_iter()
            .map(OperationalAlert::Policy)
            .collect::<Vec<_>>();

        if self.disk.wal_flush_latency_ns.samples > 0
            && self.disk.wal_flush_latency_ns.p99 > thresholds.wal_sync_p99_ns
        {
            alerts.push(OperationalAlert::WalSyncP99Exceeded {
                observed_ns: self.disk.wal_flush_latency_ns.p99,
                threshold_ns: thresholds.wal_sync_p99_ns,
            });
        }
        if self.disk.wal_sync_failure_count > 0 {
            alerts.push(OperationalAlert::WalSyncFailures {
                count: self.disk.wal_sync_failure_count,
            });
        }
        if self.disk.direct_io_cqe_errors > 0 {
            alerts.push(OperationalAlert::DirectIoCqeErrors {
                count: self.disk.direct_io_cqe_errors,
            });
        }
        if self.disk.direct_io_cancellations > 0 {
            alerts.push(OperationalAlert::DirectIoCancellations {
                count: self.disk.direct_io_cancellations,
            });
        }
        if self.disk.direct_io_fallback_activations > 0 {
            alerts.push(OperationalAlert::DirectIoFallbackActive {
                count: self.disk.direct_io_fallback_activations,
            });
        }

        if let Some(warm) = &self.warm_pipeline {
            if warm.health == WarmPipelineHealth::Degraded {
                alerts.push(OperationalAlert::WarmPipelineDegraded);
            }
            if warm.retries > 0 {
                alerts.push(OperationalAlert::WarmRetriesObserved {
                    count: warm.retries,
                });
            }
            for partition in &warm.partitions {
                let saturation_basis_points = if partition.queue_capacity == 0 {
                    10_000
                } else {
                    (u128::from(partition.queue_depth) * 10_000 / partition.queue_capacity as u128)
                        .min(10_000) as u16
                };
                if saturation_basis_points >= thresholds.warm_queue_saturation_basis_points {
                    alerts.push(OperationalAlert::WarmQueueSaturated {
                        partition: partition.partition,
                        depth: partition.queue_depth,
                        capacity: partition.queue_capacity,
                        saturation_basis_points,
                    });
                }
                if partition.queue_lag_ns.samples > 0
                    && partition.queue_lag_ns.p99 > thresholds.warm_queue_lag_p99_ns
                {
                    alerts.push(OperationalAlert::WarmQueueLagP99Exceeded {
                        partition: partition.partition,
                        observed_ns: partition.queue_lag_ns.p99,
                        threshold_ns: thresholds.warm_queue_lag_p99_ns,
                    });
                }
            }
        }
        Ok(alerts)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OperationalAlertThresholds {
    pub policy: PolicyAlertThresholds,
    pub warm_queue_saturation_basis_points: u16,
    pub warm_queue_lag_p99_ns: u64,
    pub wal_sync_p99_ns: u64,
}

impl OperationalAlertThresholds {
    pub fn validate(self) -> KvResult<Self> {
        self.policy.validate()?;
        if self.warm_queue_saturation_basis_points == 0
            || self.warm_queue_saturation_basis_points > 10_000
        {
            return Err(KvError::InvalidConfig(
                "WARM queue saturation alert must be within [1, 10000] basis points",
            ));
        }
        if self.warm_queue_lag_p99_ns == 0 {
            return Err(KvError::InvalidConfig(
                "WARM queue lag p99 alert threshold must be > 0",
            ));
        }
        if self.wal_sync_p99_ns == 0 {
            return Err(KvError::InvalidConfig(
                "WAL sync p99 alert threshold must be > 0",
            ));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OperationalAlert {
    Policy(PolicyAlert),
    WarmQueueSaturated {
        partition: usize,
        depth: u64,
        capacity: usize,
        saturation_basis_points: u16,
    },
    WarmQueueLagP99Exceeded {
        partition: usize,
        observed_ns: u64,
        threshold_ns: u64,
    },
    WarmPipelineDegraded,
    WarmRetriesObserved {
        count: u64,
    },
    WalSyncP99Exceeded {
        observed_ns: u64,
        threshold_ns: u64,
    },
    WalSyncFailures {
        count: u64,
    },
    DirectIoCqeErrors {
        count: u64,
    },
    DirectIoCancellations {
        count: u64,
    },
    DirectIoFallbackActive {
        count: u64,
    },
}

#[repr(align(64))]
struct StorageClassMetrics {
    accepted: AlignedAtomicU64,
    rejected: AlignedAtomicU64,
    queued: AlignedAtomicU64,
    persisted: AlignedAtomicU64,
    promoted: AlignedAtomicU64,
    demoted: AlignedAtomicU64,
    deleted: AlignedAtomicU64,
    expired: AlignedAtomicU64,
    durable_acks: AlignedAtomicU64,
    ack_latency_ns: AtomicHistogram,
}

impl StorageClassMetrics {
    fn new() -> Self {
        Self {
            accepted: AlignedAtomicU64::new(0),
            rejected: AlignedAtomicU64::new(0),
            queued: AlignedAtomicU64::new(0),
            persisted: AlignedAtomicU64::new(0),
            promoted: AlignedAtomicU64::new(0),
            demoted: AlignedAtomicU64::new(0),
            deleted: AlignedAtomicU64::new(0),
            expired: AlignedAtomicU64::new(0),
            durable_acks: AlignedAtomicU64::new(0),
            ack_latency_ns: AtomicHistogram::new(),
        }
    }

    fn snapshot(
        &self,
        class: StorageClass,
        warm_persisted_ops: u64,
    ) -> StorageClassMetricsSnapshot {
        let persisted = if class == StorageClass::Warm {
            warm_persisted_ops
        } else {
            self.persisted.get()
        };
        StorageClassMetricsSnapshot {
            class,
            accepted: self.accepted.get(),
            rejected: self.rejected.get(),
            queued: self.queued.get(),
            persisted,
            promoted: self.promoted.get(),
            demoted: self.demoted.get(),
            deleted: self.deleted.get(),
            expired: self.expired.get(),
            durable_acks: self.durable_acks.get(),
            ack_latency_ns: self.ack_latency_ns.snapshot(),
        }
    }
}

#[repr(align(64))]
struct TransitionMetrics {
    completed: AlignedAtomicU64,
    failed: AlignedAtomicU64,
    latency_ns: AtomicHistogram,
}

impl TransitionMetrics {
    fn new() -> Self {
        Self {
            completed: AlignedAtomicU64::new(0),
            failed: AlignedAtomicU64::new(0),
            latency_ns: AtomicHistogram::new(),
        }
    }

    fn snapshot(&self, source: StorageClass, target: StorageClass) -> TransitionMetricsSnapshot {
        TransitionMetricsSnapshot {
            source,
            target,
            completed: self.completed.get(),
            failed: self.failed.get(),
            latency_ns: self.latency_ns.snapshot(),
        }
    }
}

pub(crate) struct PolicyObservability {
    classes: [StorageClassMetrics; 4],
    transitions: [TransitionMetrics; 16],
}

impl PolicyObservability {
    pub(crate) fn new() -> Self {
        Self {
            classes: array::from_fn(|_| StorageClassMetrics::new()),
            transitions: array::from_fn(|_| TransitionMetrics::new()),
        }
    }

    pub(crate) fn accepted(&self, class: StorageClass, ack_latency_ns: u64) {
        let metrics = &self.classes[class_index(class)];
        metrics.accepted.inc();
        metrics.ack_latency_ns.observe(ack_latency_ns);
    }

    pub(crate) fn rejected(&self, class: StorageClass) {
        self.classes[class_index(class)].rejected.inc();
    }

    pub(crate) fn queued(&self, class: StorageClass) {
        self.classes[class_index(class)].queued.inc();
    }

    pub(crate) fn persisted(&self, class: StorageClass) {
        self.classes[class_index(class)].persisted.inc();
    }

    pub(crate) fn promoted(&self, class: StorageClass) {
        self.classes[class_index(class)].promoted.inc();
    }

    pub(crate) fn demoted(&self, class: StorageClass) {
        self.classes[class_index(class)].demoted.inc();
    }

    pub(crate) fn deleted(&self, class: StorageClass) {
        self.classes[class_index(class)].deleted.inc();
    }

    pub(crate) fn expired(&self, class: StorageClass) {
        self.classes[class_index(class)].expired.inc();
    }

    pub(crate) fn durable_ack(&self, class: StorageClass) {
        self.classes[class_index(class)].durable_acks.inc();
    }

    pub(crate) fn transition(
        &self,
        source: StorageClass,
        target: StorageClass,
        latency_ns: u64,
        completed: bool,
    ) {
        let metrics = &self.transitions[transition_index(source, target)];
        metrics.latency_ns.observe(latency_ns);
        if completed {
            metrics.completed.inc();
        } else {
            metrics.failed.inc();
        }
    }

    pub(crate) fn snapshot(&self, warm_persisted_ops: u64) -> PolicyMetricsSnapshot {
        PolicyMetricsSnapshot {
            classes: array::from_fn(|index| {
                self.classes[index].snapshot(STORAGE_CLASSES[index], warm_persisted_ops)
            }),
            transitions: array::from_fn(|index| {
                let source = STORAGE_CLASSES[index / STORAGE_CLASSES.len()];
                let target = STORAGE_CLASSES[index % STORAGE_CLASSES.len()];
                self.transitions[index].snapshot(source, target)
            }),
        }
    }

    pub(crate) fn empty_snapshot() -> PolicyMetricsSnapshot {
        PolicyMetricsSnapshot {
            classes: array::from_fn(|index| StorageClassMetricsSnapshot {
                class: STORAGE_CLASSES[index],
                accepted: 0,
                rejected: 0,
                queued: 0,
                persisted: 0,
                promoted: 0,
                demoted: 0,
                deleted: 0,
                expired: 0,
                durable_acks: 0,
                ack_latency_ns: PercentileSnapshot::default(),
            }),
            transitions: array::from_fn(|index| TransitionMetricsSnapshot {
                source: STORAGE_CLASSES[index / STORAGE_CLASSES.len()],
                target: STORAGE_CLASSES[index % STORAGE_CLASSES.len()],
                completed: 0,
                failed: 0,
                latency_ns: PercentileSnapshot::default(),
            }),
        }
    }
}

fn class_index(class: StorageClass) -> usize {
    usize::from(class.as_u8() - 1)
}

fn transition_index(source: StorageClass, target: StorageClass) -> usize {
    class_index(source) * STORAGE_CLASSES.len() + class_index(target)
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]
    use super::{
        EngineObservabilitySnapshot, OperationalAlert, OperationalAlertThresholds, PolicyAlert,
        PolicyAlertThresholds, PolicyObservability, STORAGE_CLASSES, StorageClass,
    };
    use crate::application::warm_pipeline::{
        WarmPartitionMetricsSnapshot, WarmPipelineMetricsSnapshot,
    };
    use crate::domain::entities::warm_write::WarmPipelineHealth;
    use crate::domain::ports::disk_repository::DiskTelemetry;
    use crate::domain::ports::warm_batch_sink::WarmSinkMetricsSnapshot;
    use crate::shared::metrics::PercentileSnapshot;

    fn percentiles(samples: u64, p99: u64) -> PercentileSnapshot {
        PercentileSnapshot {
            samples,
            p50: p99,
            p90: p99,
            p99,
            p99_9: p99,
            p99_99: p99,
            max: p99,
        }
    }

    fn thresholds() -> OperationalAlertThresholds {
        OperationalAlertThresholds {
            policy: PolicyAlertThresholds {
                ack_p99_ns: [u64::MAX; 4],
                transition_p99_ns: u64::MAX,
            },
            warm_queue_saturation_basis_points: 7_500,
            warm_queue_lag_p99_ns: 100,
            wal_sync_p99_ns: 100,
        }
    }

    fn warm_snapshot(
        health: WarmPipelineHealth,
        retries: u64,
        partition: WarmPartitionMetricsSnapshot,
    ) -> WarmPipelineMetricsSnapshot {
        WarmPipelineMetricsSnapshot {
            health,
            backend: "test",
            worker_starts: 0,
            worker_stops: 0,
            active_admissions: 0,
            active_admissions_max: 0,
            drains_completed: 0,
            enqueued: 0,
            rejected: 0,
            timed_out: 0,
            batches: 0,
            batched_ops: 0,
            batched_bytes: 0,
            batch_ops_max: 0,
            batch_bytes_max: 0,
            batch_immediate_flushes: 0,
            batch_min_delay_flushes: 0,
            batch_sustained_load_flushes: 0,
            persisted_ops: 0,
            persisted_bytes: 0,
            retries,
            failed_batches: 0,
            failed_ops: 0,
            enqueue_latency_ns: PercentileSnapshot::default(),
            batch_operations: PercentileSnapshot::default(),
            batch_size_bytes: PercentileSnapshot::default(),
            batch_target_delay_ns: PercentileSnapshot::default(),
            persistence_latency_ns: PercentileSnapshot::default(),
            end_to_end_latency_ns: PercentileSnapshot::default(),
            sink: WarmSinkMetricsSnapshot::default(),
            partitions: vec![partition],
        }
    }

    #[test]
    fn snapshot_has_fixed_low_cardinality_and_all_transition_cells() {
        let metrics = PolicyObservability::new();
        for source in STORAGE_CLASSES {
            for target in STORAGE_CLASSES {
                metrics.transition(source, target, 1_000, true);
            }
        }

        let snapshot = metrics.snapshot(0);
        assert_eq!(snapshot.classes.len(), 4);
        assert_eq!(snapshot.transitions.len(), 16);
        for source in STORAGE_CLASSES {
            for target in STORAGE_CLASSES {
                let transition = snapshot.transition(source, target);
                assert_eq!(transition.source, source);
                assert_eq!(transition.target, target);
                assert_eq!(transition.completed, 1);
                assert_eq!(transition.failed, 0);
                assert_eq!(transition.latency_ns.samples, 1);
            }
        }
    }

    #[test]
    fn class_counters_and_explicit_alert_thresholds_are_observable() {
        let metrics = PolicyObservability::new();
        metrics.accepted(StorageClass::Persistent, 2_000);
        metrics.persisted(StorageClass::Persistent);
        metrics.durable_ack(StorageClass::Persistent);
        metrics.rejected(StorageClass::Warm);
        metrics.queued(StorageClass::Warm);
        metrics.promoted(StorageClass::Warm);
        metrics.demoted(StorageClass::Warm);

        let snapshot = metrics.snapshot(3);
        let persistent = snapshot.class(StorageClass::Persistent);
        assert_eq!(persistent.accepted, 1);
        assert_eq!(persistent.persisted, 1);
        assert_eq!(persistent.durable_acks, 1);
        assert_eq!(persistent.ack_latency_ns.samples, 1);
        let warm = snapshot.class(StorageClass::Warm);
        assert_eq!(warm.persisted, 3);
        assert_eq!(warm.promoted, 1);
        assert_eq!(warm.demoted, 1);

        let alerts = snapshot
            .evaluate_latency_alerts(PolicyAlertThresholds {
                ack_p99_ns: [1; 4],
                transition_p99_ns: 1,
            })
            .expect("valid thresholds");
        assert!(matches!(
            alerts.as_slice(),
            [PolicyAlert::AckP99Exceeded {
                class: StorageClass::Persistent,
                ..
            }]
        ));
    }

    #[test]
    fn every_class_counter_and_transition_outcome_is_snapshotted() {
        let metrics = PolicyObservability::new();
        for class in STORAGE_CLASSES {
            metrics.accepted(class, 11);
            metrics.rejected(class);
            metrics.queued(class);
            metrics.persisted(class);
            metrics.promoted(class);
            metrics.demoted(class);
            metrics.deleted(class);
            metrics.expired(class);
            metrics.durable_ack(class);
        }
        for source in STORAGE_CLASSES {
            for target in STORAGE_CLASSES {
                metrics.transition(source, target, 17, true);
                metrics.transition(source, target, 19, false);
            }
        }

        let snapshot = metrics.snapshot(7);
        for class in STORAGE_CLASSES {
            let counters = snapshot.class(class);
            assert_eq!(counters.accepted, 1, "{class:?} accepted");
            assert_eq!(counters.rejected, 1, "{class:?} rejected");
            assert_eq!(counters.queued, 1, "{class:?} queued");
            assert_eq!(
                counters.persisted,
                if class == StorageClass::Warm { 7 } else { 1 },
                "{class:?} persisted"
            );
            assert_eq!(counters.promoted, 1, "{class:?} promoted");
            assert_eq!(counters.demoted, 1, "{class:?} demoted");
            assert_eq!(counters.deleted, 1, "{class:?} deleted");
            assert_eq!(counters.expired, 1, "{class:?} expired");
            assert_eq!(counters.durable_acks, 1, "{class:?} durable ACK");
            assert_eq!(counters.ack_latency_ns.samples, 1, "{class:?} latency");
        }
        for source in STORAGE_CLASSES {
            for target in STORAGE_CLASSES {
                let transition = snapshot.transition(source, target);
                assert_eq!(transition.completed, 1, "{source:?}->{target:?} completed");
                assert_eq!(transition.failed, 1, "{source:?}->{target:?} failed");
                assert_eq!(
                    transition.latency_ns.samples, 2,
                    "{source:?}->{target:?} latency"
                );
            }
        }
    }

    #[test]
    fn policy_latency_alerts_enforce_sample_guards_and_strict_thresholds() {
        let metrics = PolicyObservability::new();
        metrics.accepted(StorageClass::Hot, 100);
        metrics.transition(StorageClass::Hot, StorageClass::Warm, 200, true);
        let mut snapshot = metrics.snapshot(0);
        let ack_p99 = snapshot.class(StorageClass::Hot).ack_latency_ns.p99;
        let transition_p99 = snapshot
            .transition(StorageClass::Hot, StorageClass::Warm)
            .latency_ns
            .p99;

        let mut exact = PolicyAlertThresholds {
            ack_p99_ns: [u64::MAX; 4],
            transition_p99_ns: transition_p99,
        };
        exact.ack_p99_ns[0] = ack_p99;
        assert!(snapshot.evaluate_latency_alerts(exact).unwrap().is_empty());

        exact.ack_p99_ns[0] = ack_p99 - 1;
        exact.transition_p99_ns = transition_p99 - 1;
        let alerts = snapshot.evaluate_latency_alerts(exact).unwrap();
        assert!(alerts.contains(&PolicyAlert::AckP99Exceeded {
            class: StorageClass::Hot,
            observed_ns: ack_p99,
            threshold_ns: ack_p99 - 1,
        }));
        assert!(alerts.contains(&PolicyAlert::TransitionP99Exceeded {
            source: StorageClass::Hot,
            target: StorageClass::Warm,
            observed_ns: transition_p99,
            threshold_ns: transition_p99 - 1,
        }));

        snapshot.classes[1].ack_latency_ns = percentiles(0, 10);
        snapshot.transitions[0].latency_ns = percentiles(0, 10);
        let guarded = PolicyAlertThresholds {
            ack_p99_ns: [1; 4],
            transition_p99_ns: 1,
        };
        let alerts = snapshot.evaluate_latency_alerts(guarded).unwrap();
        assert!(!alerts.iter().any(|alert| {
            matches!(
                alert,
                PolicyAlert::AckP99Exceeded {
                    class: StorageClass::Warm,
                    ..
                }
            )
        }));
        assert!(!alerts.iter().any(|alert| {
            matches!(
                alert,
                PolicyAlert::TransitionP99Exceeded {
                    source: StorageClass::Hot,
                    target: StorageClass::Hot,
                    ..
                }
            )
        }));
    }

    #[test]
    fn operational_threshold_boundaries_are_exact() {
        let mut candidate = thresholds();
        candidate.policy.ack_p99_ns[0] = 0;
        assert!(candidate.validate().is_err());
        let policy_snapshot = PolicyObservability::new().snapshot(0);
        assert!(
            policy_snapshot
                .evaluate_latency_alerts(candidate.policy)
                .is_err()
        );
        let engine_snapshot = EngineObservabilitySnapshot {
            policy: policy_snapshot,
            warm_pipeline: None,
            disk: DiskTelemetry::default(),
        };
        assert!(engine_snapshot.evaluate_alerts(candidate).is_err());
        candidate.policy.ack_p99_ns[0] = 1;
        candidate.policy.transition_p99_ns = 0;
        assert!(candidate.validate().is_err());
        candidate.policy.transition_p99_ns = 1;
        candidate.warm_queue_saturation_basis_points = 0;
        assert!(candidate.validate().is_err());
        candidate.warm_queue_saturation_basis_points = 1;
        assert!(candidate.validate().is_ok());
        candidate.warm_queue_saturation_basis_points = 10_000;
        assert!(candidate.validate().is_ok());
        candidate.warm_queue_saturation_basis_points = 10_001;
        assert!(candidate.validate().is_err());
        candidate.warm_queue_saturation_basis_points = 1;
        candidate.warm_queue_lag_p99_ns = 0;
        assert!(candidate.validate().is_err());
        candidate.warm_queue_lag_p99_ns = 1;
        candidate.wal_sync_p99_ns = 0;
        assert!(candidate.validate().is_err());
        candidate.wal_sync_p99_ns = 1;
        assert!(candidate.validate().is_ok());
    }

    #[test]
    fn engine_alerts_cover_disk_counts_and_strict_wal_latency() {
        let policy = PolicyObservability::new().snapshot(0);
        let mut snapshot = EngineObservabilitySnapshot {
            policy,
            warm_pipeline: None,
            disk: DiskTelemetry {
                wal_flush_latency_ns: percentiles(1, 100),
                wal_sync_failure_count: 1,
                direct_io_cqe_errors: 2,
                direct_io_cancellations: 3,
                direct_io_fallback_activations: 4,
                ..DiskTelemetry::default()
            },
        };
        let alerts = snapshot.evaluate_alerts(thresholds()).unwrap();
        assert!(
            !alerts
                .iter()
                .any(|alert| matches!(alert, OperationalAlert::WalSyncP99Exceeded { .. }))
        );
        assert!(alerts.contains(&OperationalAlert::WalSyncFailures { count: 1 }));
        assert!(alerts.contains(&OperationalAlert::DirectIoCqeErrors { count: 2 }));
        assert!(alerts.contains(&OperationalAlert::DirectIoCancellations { count: 3 }));
        assert!(alerts.contains(&OperationalAlert::DirectIoFallbackActive { count: 4 }));

        snapshot.disk.wal_flush_latency_ns = percentiles(1, 101);
        assert!(snapshot.evaluate_alerts(thresholds()).unwrap().contains(
            &OperationalAlert::WalSyncP99Exceeded {
                observed_ns: 101,
                threshold_ns: 100,
            }
        ));

        snapshot.disk = DiskTelemetry {
            wal_flush_latency_ns: percentiles(0, 101),
            ..DiskTelemetry::default()
        };
        assert!(snapshot.evaluate_alerts(thresholds()).unwrap().is_empty());
    }

    #[test]
    fn warm_alerts_cover_health_retries_saturation_and_lag_boundaries() {
        let partition = WarmPartitionMetricsSnapshot {
            partition: 7,
            queue_capacity: 4,
            queue_depth: 3,
            queue_depth_max: 3,
            in_flight: 0,
            queue_lag_count: 1,
            queue_lag_total_us: 1,
            queue_lag_max_us: 1,
            queue_lag_ns: percentiles(1, 100),
        };
        let mut snapshot = EngineObservabilitySnapshot {
            policy: PolicyObservability::new().snapshot(0),
            warm_pipeline: Some(warm_snapshot(WarmPipelineHealth::Degraded, 2, partition)),
            disk: DiskTelemetry::default(),
        };
        let alerts = snapshot.evaluate_alerts(thresholds()).unwrap();
        assert!(alerts.contains(&OperationalAlert::WarmPipelineDegraded));
        assert!(alerts.contains(&OperationalAlert::WarmRetriesObserved { count: 2 }));
        assert!(alerts.contains(&OperationalAlert::WarmQueueSaturated {
            partition: 7,
            depth: 3,
            capacity: 4,
            saturation_basis_points: 7_500,
        }));
        assert!(
            !alerts
                .iter()
                .any(|alert| matches!(alert, OperationalAlert::WarmQueueLagP99Exceeded { .. }))
        );

        let warm = snapshot.warm_pipeline.as_mut().unwrap();
        warm.health = WarmPipelineHealth::Healthy;
        warm.retries = 0;
        warm.partitions[0].queue_depth = 0;
        warm.partitions[0].queue_lag_ns = percentiles(1, 101);
        let alerts = snapshot.evaluate_alerts(thresholds()).unwrap();
        assert_eq!(
            alerts,
            vec![OperationalAlert::WarmQueueLagP99Exceeded {
                partition: 7,
                observed_ns: 101,
                threshold_ns: 100,
            }]
        );

        let warm = snapshot.warm_pipeline.as_mut().unwrap();
        warm.partitions[0].queue_capacity = 0;
        warm.partitions[0].queue_lag_ns = percentiles(0, 101);
        assert_eq!(
            snapshot.evaluate_alerts(thresholds()).unwrap(),
            vec![OperationalAlert::WarmQueueSaturated {
                partition: 7,
                depth: 0,
                capacity: 0,
                saturation_basis_points: 10_000,
            }]
        );
    }
}
