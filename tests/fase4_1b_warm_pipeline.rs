use std::collections::{BTreeSet, VecDeque};
use std::future::{Future, poll_fn};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;

use async_trait::async_trait;
use bytes::Bytes;
use proptest::prelude::*;
use tempfile::tempdir;
use tokio::sync::{Semaphore, mpsc};
use ultra_kv::domain::entities::record::ValueRecord;
use ultra_kv::domain::entities::storage::StorageClass;
use ultra_kv::domain::ports::disk_repository::DiskRepository;
use ultra_kv::domain::ports::warm_batch_sink::WarmBatchSink;
use ultra_kv::infrastructure::disk::{BitcaskDiskRepository, DiskWarmBatchSink};
use ultra_kv::{
    KvError, KvResult, WarmBatchAdmission, WarmBatchBudget, WarmPipeline, WarmPipelineConfig,
    WarmPipelineHealth, WarmWriteCommand, WarmWriteOperation, WarmWriteSequence,
    stable_warm_partition, warm_retry_delay,
};

#[derive(Debug)]
struct SinkAttempt {
    partition: usize,
    sequences: Vec<u64>,
}

struct ControlledSink {
    attempts: AtomicUsize,
    failures: Mutex<VecDeque<bool>>,
    gate: Option<Arc<Semaphore>>,
    events: mpsc::UnboundedSender<SinkAttempt>,
}

impl ControlledSink {
    fn new(
        failures: impl IntoIterator<Item = bool>,
        gate: Option<Arc<Semaphore>>,
    ) -> (Arc<Self>, mpsc::UnboundedReceiver<SinkAttempt>) {
        let (events, receiver) = mpsc::unbounded_channel();
        (
            Arc::new(Self {
                attempts: AtomicUsize::new(0),
                failures: Mutex::new(failures.into_iter().collect()),
                gate,
                events,
            }),
            receiver,
        )
    }
}

#[async_trait]
impl WarmBatchSink for ControlledSink {
    async fn persist_batch(&self, partition: usize, commands: &[WarmWriteCommand]) -> KvResult<()> {
        self.attempts.fetch_add(1, Ordering::Relaxed);
        self.events
            .send(SinkAttempt {
                partition,
                sequences: commands
                    .iter()
                    .map(|command| command.sequence.get())
                    .collect(),
            })
            .map_err(|_| KvError::Closed)?;

        if let Some(gate) = &self.gate {
            gate.acquire().await.map_err(|_| KvError::Closed)?.forget();
        }

        let should_fail = self
            .failures
            .lock()
            .map_err(|_| KvError::InvalidData("test sink mutex poisoned"))?
            .pop_front()
            .unwrap_or(false);
        if should_fail {
            return Err(KvError::Io(std::io::Error::other(
                "injected POSIX persistence failure",
            )));
        }
        Ok(())
    }

    async fn sync(&self) -> KvResult<()> {
        Ok(())
    }

    fn backend_name(&self) -> &'static str {
        "controlled-test"
    }
}

fn config() -> WarmPipelineConfig {
    WarmPipelineConfig {
        worker_threads: 1,
        queue_capacity: 16,
        enqueue_timeout_ms: 10,
        persistence_timeout_ms: 1_000,
        batch_max_ops: 4,
        batch_max_bytes: 4 * 1024,
        batch_min_ms: 1,
        batch_max_ms: 10,
        max_retries: 2,
        retry_base_ms: 2,
        retry_max_ms: 8,
    }
}

fn sequence(value: u64) -> WarmWriteSequence {
    WarmWriteSequence::new(value)
        .unwrap_or_else(|err| panic!("valid WARM sequence rejected: {err}"))
}

fn delete_command(sequence_value: u64, key: &'static [u8]) -> WarmWriteCommand {
    WarmWriteCommand::new(
        sequence(sequence_value),
        Bytes::from_static(key),
        WarmWriteOperation::Delete,
    )
    .unwrap_or_else(|err| panic!("valid delete command rejected: {err}"))
}

fn upsert_command(
    sequence_value: u64,
    key: &'static [u8],
    value: &'static [u8],
) -> WarmWriteCommand {
    WarmWriteCommand::new(
        sequence(sequence_value),
        Bytes::from_static(key),
        WarmWriteOperation::Upsert(ValueRecord {
            value: Bytes::from_static(value),
            class: StorageClass::Warm,
            expires_at_ms: None,
        }),
    )
    .unwrap_or_else(|err| panic!("valid upsert command rejected: {err}"))
}

async fn next_attempt(receiver: &mut mpsc::UnboundedReceiver<SinkAttempt>) -> SinkAttempt {
    for _ in 0..256 {
        match receiver.try_recv() {
            Ok(attempt) => return attempt,
            Err(mpsc::error::TryRecvError::Empty) => tokio::task::yield_now().await,
            Err(mpsc::error::TryRecvError::Disconnected) => {
                panic!("WARM sink event channel closed")
            }
        }
    }
    panic!("WARM sink event was not emitted after bounded scheduler yields")
}

async fn yield_until(mut predicate: impl FnMut() -> bool) {
    for _ in 0..64 {
        if predicate() {
            return;
        }
        tokio::task::yield_now().await;
    }
    assert!(
        predicate(),
        "condition did not become true after scheduler yields"
    );
}

#[test]
fn stable_partition_is_total_deterministic_and_rejects_invalid_inputs() {
    assert!(stable_warm_partition(b"", 4).is_err());
    assert!(stable_warm_partition(b"key", 0).is_err());
    assert!(stable_warm_partition(b"key", 257).is_err());
    let first = stable_warm_partition(b"tenant:key", 8)
        .unwrap_or_else(|err| panic!("valid partition rejected: {err}"));
    let second = stable_warm_partition(b"tenant:key", 8)
        .unwrap_or_else(|err| panic!("valid partition rejected: {err}"));
    assert_eq!(first, second);
    assert!(
        stable_warm_partition(b"tenant:key", 8)
            .unwrap_or_else(|err| panic!("valid partition rejected: {err}"))
            < 8
    );
}

proptest! {
    #[test]
    fn stable_partition_always_stays_in_range(
        key in proptest::collection::vec(any::<u8>(), 1..1024),
        partitions in 1usize..=256,
    ) {
        let first = stable_warm_partition(&key, partitions)
            .unwrap_or_else(|err| panic!("valid partition rejected: {err}"));
        let second = stable_warm_partition(&key, partitions)
            .unwrap_or_else(|err| panic!("valid partition rejected: {err}"));
        prop_assert!(first < partitions);
        prop_assert_eq!(first, second);
    }

    #[test]
    fn batch_budget_never_exceeds_operation_or_byte_limits(
        max_ops in 1usize..256,
        max_bytes in 1usize..1_048_576,
        command_sizes in proptest::collection::vec(1usize..65_536, 0..512),
    ) {
        let mut budget = WarmBatchBudget::new(max_ops, max_bytes)
            .unwrap_or_else(|err| panic!("valid budget rejected: {err}"));
        for command_bytes in command_sizes {
            match budget.try_admit(command_bytes)
                .unwrap_or_else(|err| panic!("bounded addition failed: {err}"))
            {
                WarmBatchAdmission::Accepted => {
                    prop_assert!(budget.operations() <= max_ops);
                    prop_assert!(budget.bytes() <= max_bytes);
                }
                WarmBatchAdmission::Full => break,
            }
        }
    }
}

#[test]
fn batch_budget_and_retry_configuration_reject_invalid_boundaries() {
    assert!(WarmBatchBudget::new(0, 1).is_err());
    assert!(WarmBatchBudget::new(1, 0).is_err());
    let mut budget = WarmBatchBudget::new(1, usize::MAX)
        .unwrap_or_else(|err| panic!("valid budget rejected: {err}"));
    assert_eq!(
        budget
            .try_admit(usize::MAX)
            .unwrap_or_else(|err| panic!("first admission failed: {err}")),
        WarmBatchAdmission::Accepted
    );
    assert_eq!(
        budget
            .try_admit(1)
            .unwrap_or_else(|err| panic!("full admission failed: {err}")),
        WarmBatchAdmission::Full
    );

    assert!(
        WarmPipelineConfig {
            max_retries: 65,
            ..config()
        }
        .validate(1, 1)
        .is_err()
    );
    assert!(
        WarmPipelineConfig {
            retry_base_ms: 9,
            retry_max_ms: 8,
            ..config()
        }
        .validate(1, 1)
        .is_err()
    );
}

#[test]
fn retry_delay_has_deterministic_exponential_jitter_and_a_hard_cap() {
    let retry_config = WarmPipelineConfig {
        retry_base_ms: 4,
        retry_max_ms: 64,
        ..config()
    };
    assert!(warm_retry_delay(0, 0, retry_config).is_err());

    let observed: Vec<u64> = (1..=5)
        .map(|retry| {
            warm_retry_delay(0, retry, retry_config)
                .unwrap_or_else(|err| panic!("retry delay rejected: {err}"))
                .as_millis() as u64
        })
        .collect();
    assert_eq!(observed, vec![5, 10, 19, 36, 64]);
    assert_eq!(
        warm_retry_delay(0, 32, retry_config)
            .unwrap_or_else(|err| panic!("capped retry rejected: {err}"))
            .as_millis(),
        64
    );
    assert_eq!(
        warm_retry_delay(1, 1, retry_config)
            .unwrap_or_else(|err| panic!("partition jitter rejected: {err}"))
            .as_millis(),
        4
    );
}

#[tokio::test(start_paused = true)]
async fn capacity_is_partitioned_exactly_and_workers_are_persistent() {
    let (sink, _events) = ControlledSink::new([], None);
    let pipeline = WarmPipeline::start(
        WarmPipelineConfig {
            worker_threads: 3,
            queue_capacity: 8,
            ..config()
        },
        sink,
    )
    .unwrap_or_else(|err| panic!("pipeline failed to start: {err}"));

    assert_eq!(pipeline.partition_capacities(), vec![3, 3, 2]);
    yield_until(|| pipeline.metrics().worker_starts == 3).await;
    assert_eq!(pipeline.metrics().worker_starts, 3);
    pipeline
        .stop_now()
        .await
        .unwrap_or_else(|err| panic!("pipeline failed to stop: {err}"));
}

#[tokio::test(start_paused = true)]
async fn operation_limit_batches_fifo_commands_for_the_same_key() {
    let (sink, mut events) = ControlledSink::new([], None);
    let pipeline = WarmPipeline::start(
        WarmPipelineConfig {
            batch_max_ops: 3,
            ..config()
        },
        sink,
    )
    .unwrap_or_else(|err| panic!("pipeline failed to start: {err}"));

    for value in 1..=6 {
        pipeline
            .try_reserve(b"ordered")
            .unwrap_or_else(|err| panic!("reservation failed: {err}"))
            .send(delete_command(value, b"ordered"))
            .unwrap_or_else(|err| panic!("enqueue failed: {err}"));
    }

    let first = next_attempt(&mut events).await;
    let second = next_attempt(&mut events).await;
    assert_eq!(first.sequences, vec![1, 2, 3]);
    assert_eq!(second.sequences, vec![4, 5, 6]);
    assert_eq!(first.partition, second.partition);
    yield_until(|| pipeline.metrics().persisted_ops == 6).await;

    let metrics = pipeline.metrics();
    assert_eq!(metrics.batches, 2);
    assert_eq!(metrics.batched_ops, 6);
    assert_eq!(metrics.persisted_ops, 6);
    assert_eq!(metrics.batch_ops_max, 3);
    assert_eq!(metrics.batch_immediate_flushes, 2);
    assert_eq!(metrics.batch_min_delay_flushes, 0);
    assert_eq!(metrics.partitions[0].queue_depth, 0);
    assert_eq!(metrics.partitions[0].in_flight, 0);
    assert_eq!(metrics.partitions[0].queue_lag_count, 6);
    pipeline
        .stop_now()
        .await
        .unwrap_or_else(|err| panic!("pipeline failed to stop: {err}"));
}

#[tokio::test(start_paused = true)]
async fn concurrent_producers_persist_every_admitted_sequence_exactly_once() {
    const PRODUCERS: usize = 8;
    const COMMANDS_PER_PRODUCER: usize = 32;
    let expected = PRODUCERS * COMMANDS_PER_PRODUCER;
    let (sink, mut events) = ControlledSink::new([], None);
    let pipeline = Arc::new(
        WarmPipeline::start(
            WarmPipelineConfig {
                worker_threads: 4,
                queue_capacity: 512,
                batch_max_ops: 16,
                ..config()
            },
            sink,
        )
        .unwrap_or_else(|err| panic!("pipeline failed to start: {err}")),
    );
    let mut producers = Vec::with_capacity(PRODUCERS);
    for producer in 0..PRODUCERS {
        let pipeline = Arc::clone(&pipeline);
        producers.push(tokio::spawn(async move {
            let key = Bytes::from(format!("producer-{producer}"));
            for offset in 0..COMMANDS_PER_PRODUCER {
                let sequence_value = (producer * COMMANDS_PER_PRODUCER + offset + 1) as u64;
                let command = WarmWriteCommand::new(
                    sequence(sequence_value),
                    key.clone(),
                    WarmWriteOperation::Delete,
                )
                .unwrap_or_else(|err| panic!("command rejected: {err}"));
                pipeline
                    .enqueue(command)
                    .await
                    .unwrap_or_else(|err| panic!("concurrent enqueue failed: {err}"));
            }
        }));
    }
    for producer in producers {
        producer
            .await
            .unwrap_or_else(|err| panic!("producer failed: {err}"));
    }
    tokio::time::advance(std::time::Duration::from_millis(10)).await;

    let mut observed = BTreeSet::new();
    while observed.len() < expected {
        observed.extend(next_attempt(&mut events).await.sequences);
    }
    assert_eq!(observed.len(), expected);
    assert_eq!(observed.first(), Some(&1));
    assert_eq!(observed.last(), Some(&(expected as u64)));
    yield_until(|| pipeline.metrics().persisted_ops == expected as u64).await;

    let pipeline = Arc::try_unwrap(pipeline)
        .unwrap_or_else(|_| panic!("pipeline still has unexpected owners"));
    pipeline
        .stop_now()
        .await
        .unwrap_or_else(|err| panic!("pipeline failed to stop: {err}"));
}

#[tokio::test(start_paused = true)]
async fn byte_limit_defers_the_command_that_does_not_fit() {
    let command_bytes = delete_command(1, b"k")
        .estimated_bytes()
        .unwrap_or_else(|err| panic!("command size failed: {err}"));
    let (sink, mut events) = ControlledSink::new([], None);
    let pipeline = WarmPipeline::start(
        WarmPipelineConfig {
            batch_max_ops: 8,
            batch_max_bytes: command_bytes * 2,
            ..config()
        },
        sink,
    )
    .unwrap_or_else(|err| panic!("pipeline failed to start: {err}"));

    for value in 1..=3 {
        pipeline
            .try_reserve(b"k")
            .unwrap_or_else(|err| panic!("reservation failed: {err}"))
            .send(delete_command(value, b"k"))
            .unwrap_or_else(|err| panic!("enqueue failed: {err}"));
    }

    assert_eq!(next_attempt(&mut events).await.sequences, vec![1, 2]);
    tokio::time::advance(std::time::Duration::from_millis(10)).await;
    assert_eq!(next_attempt(&mut events).await.sequences, vec![3]);
    assert_eq!(
        pipeline.metrics().batch_bytes_max,
        (command_bytes * 2) as u64
    );
    pipeline
        .stop_now()
        .await
        .unwrap_or_else(|err| panic!("pipeline failed to stop: {err}"));
}

#[tokio::test(start_paused = true)]
async fn low_load_uses_the_minimum_adaptive_delay_under_paused_time() {
    let (sink, mut events) = ControlledSink::new([], None);
    let pipeline = WarmPipeline::start(config(), sink)
        .unwrap_or_else(|err| panic!("pipeline failed to start: {err}"));
    pipeline
        .try_reserve(b"timer")
        .unwrap_or_else(|err| panic!("reservation failed: {err}"))
        .send(delete_command(1, b"timer"))
        .unwrap_or_else(|err| panic!("enqueue failed: {err}"));

    tokio::task::yield_now().await;
    assert!(events.try_recv().is_err());
    tokio::time::advance(std::time::Duration::from_millis(1)).await;
    assert_eq!(next_attempt(&mut events).await.sequences, vec![1]);
    let metrics = pipeline.metrics();
    assert_eq!(metrics.batch_min_delay_flushes, 1);
    assert_eq!(metrics.batch_immediate_flushes, 0);
    assert_eq!(metrics.batch_sustained_load_flushes, 0);
    assert_eq!(metrics.batch_target_delay_ns.samples, 1);
    assert!((1_000_000..2_000_000).contains(&metrics.batch_target_delay_ns.p99));
    pipeline
        .stop_now()
        .await
        .unwrap_or_else(|err| panic!("pipeline failed to stop: {err}"));
}

#[tokio::test(start_paused = true)]
async fn saturation_returns_typed_full_and_timeout_without_growing() {
    let gate = Arc::new(Semaphore::new(0));
    let (sink, mut events) = ControlledSink::new([], Some(Arc::clone(&gate)));
    let pipeline = WarmPipeline::start(
        WarmPipelineConfig {
            queue_capacity: 1,
            batch_max_ops: 1,
            ..config()
        },
        sink,
    )
    .unwrap_or_else(|err| panic!("pipeline failed to start: {err}"));

    pipeline
        .try_reserve(b"blocked")
        .unwrap_or_else(|err| panic!("first reservation failed: {err}"))
        .send(delete_command(1, b"blocked"))
        .unwrap_or_else(|err| panic!("first enqueue failed: {err}"));
    assert_eq!(next_attempt(&mut events).await.sequences, vec![1]);

    pipeline
        .try_reserve(b"blocked")
        .unwrap_or_else(|err| panic!("second reservation failed: {err}"))
        .send(delete_command(2, b"blocked"))
        .unwrap_or_else(|err| panic!("second enqueue failed: {err}"));
    assert!(matches!(
        pipeline.try_reserve(b"blocked"),
        Err(KvError::WarmQueueFull { partition: 0 })
    ));

    let timeout_result = {
        let reservation = pipeline.reserve(b"blocked");
        tokio::pin!(reservation);
        poll_fn(|context| {
            assert!(matches!(reservation.as_mut().poll(context), Poll::Pending));
            Poll::Ready(())
        })
        .await;
        tokio::time::advance(std::time::Duration::from_millis(10)).await;
        reservation.await
    };
    assert!(matches!(
        timeout_result,
        Err(KvError::WarmEnqueueTimeout {
            partition: 0,
            timeout_ms: 10
        })
    ));

    let saturated = pipeline.metrics();
    assert_eq!(saturated.rejected, 1);
    assert_eq!(saturated.timed_out, 1);
    assert_eq!(saturated.partitions[0].queue_depth, 1);
    assert_eq!(saturated.partitions[0].queue_depth_max, 1);

    gate.add_permits(2);
    assert_eq!(next_attempt(&mut events).await.sequences, vec![2]);
    yield_until(|| pipeline.metrics().persisted_ops == 2).await;
    pipeline
        .stop_now()
        .await
        .unwrap_or_else(|err| panic!("pipeline failed to stop: {err}"));
}

#[tokio::test(start_paused = true)]
async fn retry_is_bounded_and_recovers_before_the_limit() {
    let (sink, mut events) = ControlledSink::new([true, true, false], None);
    let pipeline = WarmPipeline::start(
        WarmPipelineConfig {
            batch_max_ops: 1,
            ..config()
        },
        sink,
    )
    .unwrap_or_else(|err| panic!("pipeline failed to start: {err}"));
    pipeline
        .try_reserve(b"retry")
        .unwrap_or_else(|err| panic!("reservation failed: {err}"))
        .send(delete_command(1, b"retry"))
        .unwrap_or_else(|err| panic!("enqueue failed: {err}"));

    assert_eq!(next_attempt(&mut events).await.sequences, vec![1]);
    tokio::time::advance(std::time::Duration::from_millis(8)).await;
    assert_eq!(next_attempt(&mut events).await.sequences, vec![1]);
    tokio::time::advance(std::time::Duration::from_millis(8)).await;
    assert_eq!(next_attempt(&mut events).await.sequences, vec![1]);
    yield_until(|| pipeline.metrics().persisted_ops == 1).await;

    let metrics = pipeline.metrics();
    assert_eq!(metrics.retries, 2);
    assert_eq!(metrics.failed_batches, 0);
    assert_eq!(metrics.health, WarmPipelineHealth::Healthy);
    pipeline
        .stop_now()
        .await
        .unwrap_or_else(|err| panic!("pipeline failed to stop: {err}"));
}

#[tokio::test(start_paused = true)]
async fn exhausted_retry_budget_degrades_and_rejects_new_admission() {
    let (sink, mut events) = ControlledSink::new([true, true, true], None);
    let pipeline = WarmPipeline::start(
        WarmPipelineConfig {
            batch_max_ops: 1,
            ..config()
        },
        sink,
    )
    .unwrap_or_else(|err| panic!("pipeline failed to start: {err}"));
    pipeline
        .try_reserve(b"degraded")
        .unwrap_or_else(|err| panic!("reservation failed: {err}"))
        .send(delete_command(1, b"degraded"))
        .unwrap_or_else(|err| panic!("enqueue failed: {err}"));

    assert_eq!(next_attempt(&mut events).await.sequences, vec![1]);
    tokio::time::advance(std::time::Duration::from_millis(8)).await;
    assert_eq!(next_attempt(&mut events).await.sequences, vec![1]);
    tokio::time::advance(std::time::Duration::from_millis(8)).await;
    assert_eq!(next_attempt(&mut events).await.sequences, vec![1]);
    yield_until(|| pipeline.health() == WarmPipelineHealth::Degraded).await;

    assert!(matches!(
        pipeline.try_reserve(b"another"),
        Err(KvError::WarmPipelineDegraded)
    ));
    let metrics = pipeline.metrics();
    assert_eq!(metrics.retries, 2);
    assert_eq!(metrics.failed_batches, 1);
    assert_eq!(metrics.failed_ops, 1);
    assert_eq!(metrics.persisted_ops, 0);
    assert_eq!(metrics.rejected, 1);
    pipeline
        .stop_now()
        .await
        .unwrap_or_else(|err| panic!("pipeline failed to stop: {err}"));
}

#[tokio::test(start_paused = true)]
async fn closed_pipeline_rejects_admission_with_a_typed_error() {
    let (sink, _events) = ControlledSink::new([], None);
    let pipeline = WarmPipeline::start(config(), sink)
        .unwrap_or_else(|err| panic!("pipeline failed to start: {err}"));
    pipeline.close_admission();

    assert!(matches!(
        pipeline.try_reserve(b"closed"),
        Err(KvError::WarmPipelineClosed)
    ));
    assert_eq!(pipeline.metrics().rejected, 1);
    pipeline
        .stop_now()
        .await
        .unwrap_or_else(|err| panic!("pipeline failed to stop: {err}"));
}

#[tokio::test(start_paused = true)]
async fn oversized_or_partition_mismatched_commands_are_rejected() {
    let (sink, _events) = ControlledSink::new([], None);
    let pipeline = WarmPipeline::start(
        WarmPipelineConfig {
            worker_threads: 2,
            queue_capacity: 2,
            batch_max_ops: 2,
            batch_max_bytes: 34,
            ..config()
        },
        sink,
    )
    .unwrap_or_else(|err| panic!("pipeline failed to start: {err}"));

    let oversized = upsert_command(1, b"k", b"too-large");
    assert!(matches!(
        pipeline.enqueue(oversized).await,
        Err(KvError::WarmCommandTooLarge { .. })
    ));

    let reserved_key = b"partition-a";
    let permit = pipeline
        .try_reserve(reserved_key)
        .unwrap_or_else(|err| panic!("reservation failed: {err}"));
    let different_key = (0_u16..=u16::MAX)
        .map(|suffix| format!("partition-{suffix}").into_bytes())
        .find(|candidate| {
            pipeline
                .partition_for_key(candidate)
                .is_ok_and(|partition| partition != permit.partition())
        })
        .unwrap_or_else(|| panic!("failed to find a key in another partition"));
    let mismatched = WarmWriteCommand::new(
        sequence(2),
        Bytes::from(different_key),
        WarmWriteOperation::Delete,
    )
    .unwrap_or_else(|err| panic!("command failed: {err}"));
    assert!(matches!(
        permit.send(mismatched),
        Err(KvError::WarmPartitionMismatch)
    ));
    assert_eq!(pipeline.metrics().rejected, 2);
    pipeline
        .stop_now()
        .await
        .unwrap_or_else(|err| panic!("pipeline failed to stop: {err}"));
}

#[tokio::test]
async fn disk_sink_applies_ordered_upserts_and_tombstones_to_bitcask() {
    let directory = tempdir().unwrap_or_else(|err| panic!("tempdir failed: {err}"));
    let disk = Arc::new(
        BitcaskDiskRepository::open(&directory.path().join("warm.log"))
            .unwrap_or_else(|err| panic!("Bitcask open failed: {err}")),
    );
    let sink = DiskWarmBatchSink::new(disk.clone());
    let commands = vec![
        upsert_command(1, b"removed", b"old"),
        upsert_command(2, b"kept", b"value"),
        delete_command(3, b"removed"),
    ];

    sink.persist_batch(0, &commands)
        .await
        .unwrap_or_else(|err| panic!("POSIX batch failed: {err}"));

    assert!(
        disk.get(b"removed", 0)
            .await
            .unwrap_or_else(|err| panic!("disk read failed: {err}"))
            .is_none()
    );
    assert_eq!(
        disk.get(b"kept", 0)
            .await
            .unwrap_or_else(|err| panic!("disk read failed: {err}"))
            .map(|record| record.value),
        Some(Bytes::from_static(b"value"))
    );
}
