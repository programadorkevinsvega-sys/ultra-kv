use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use dashmap::DashMap;
use dashmap::mapref::entry::Entry;
use tokio::sync::{Notify, mpsc};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, debug, error, info_span, warn};

use crate::domain::entities::warm_write::{
    WarmPipelineHealth, WarmWriteCommand, WarmWriteResult, WarmWriteSequence,
};
use crate::domain::ports::warm_batch_sink::{WarmBatchSink, WarmSinkMetricsSnapshot};
use crate::shared::atomic::AlignedAtomicU64;
use crate::shared::error::{KvError, KvResult};
use crate::shared::metrics::{AtomicHistogram, PercentileSnapshot};

pub const MAX_WARM_WORKER_THREADS: usize = 256;
pub const MAX_WARM_QUEUE_CAPACITY: usize = 16 * 1024 * 1024;
pub const MAX_WAL_BATCH_BYTES: usize = 1024 * 1024 * 1024;
pub const MAX_PIPELINE_INTERVAL_MS: u64 = 60_000;
pub const MAX_WARM_RETRIES: usize = 64;
const WARM_COMMAND_ENVELOPE_BYTES: usize = 32;
const LOAD_SCALE_BASIS_POINTS: u64 = 10_000;
const ADAPTIVE_LOAD_HISTORY_PARTS: u64 = 2;
const FNV_OFFSET_BASIS_64: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME_64: u64 = 0x0000_0100_0000_01b3;

trait HealthAtomicU8 {
    fn load_acquire(&self) -> u8;
    fn fetch_max_acq_rel(&self, value: u8) -> u8;
}

impl HealthAtomicU8 for AtomicU8 {
    fn load_acquire(&self) -> u8 {
        self.load(Ordering::Acquire)
    }

    fn fetch_max_acq_rel(&self, value: u8) -> u8 {
        self.fetch_max(value, Ordering::AcqRel)
    }
}

trait AdmissionAtomicU64 {
    fn load_acquire(&self) -> u64;
    fn compare_exchange_weak_acq_rel(&self, current: u64, next: u64) -> Result<u64, u64>;
    fn fetch_or_acq_rel(&self, value: u64) -> u64;
    fn fetch_sub_release(&self, value: u64) -> u64;
}

impl AdmissionAtomicU64 for AtomicU64 {
    fn load_acquire(&self) -> u64 {
        self.load(Ordering::Acquire)
    }

    fn compare_exchange_weak_acq_rel(&self, current: u64, next: u64) -> Result<u64, u64> {
        self.compare_exchange_weak(current, next, Ordering::AcqRel, Ordering::Acquire)
    }

    fn fetch_or_acq_rel(&self, value: u64) -> u64 {
        self.fetch_or(value, Ordering::AcqRel)
    }

    fn fetch_sub_release(&self, value: u64) -> u64 {
        self.fetch_sub(value, Ordering::Release)
    }
}

#[cfg(feature = "loom-tests")]
impl HealthAtomicU8 for loom::sync::atomic::AtomicU8 {
    fn load_acquire(&self) -> u8 {
        self.load(loom::sync::atomic::Ordering::Acquire)
    }

    fn fetch_max_acq_rel(&self, value: u8) -> u8 {
        self.fetch_max(value, loom::sync::atomic::Ordering::AcqRel)
    }
}

#[cfg(feature = "loom-tests")]
impl AdmissionAtomicU64 for loom::sync::atomic::AtomicU64 {
    fn load_acquire(&self) -> u64 {
        self.load(loom::sync::atomic::Ordering::Acquire)
    }

    fn compare_exchange_weak_acq_rel(&self, current: u64, next: u64) -> Result<u64, u64> {
        self.compare_exchange_weak(
            current,
            next,
            loom::sync::atomic::Ordering::AcqRel,
            loom::sync::atomic::Ordering::Acquire,
        )
    }

    fn fetch_or_acq_rel(&self, value: u64) -> u64 {
        self.fetch_or(value, loom::sync::atomic::Ordering::AcqRel)
    }

    fn fetch_sub_release(&self, value: u64) -> u64 {
        self.fetch_sub(value, loom::sync::atomic::Ordering::Release)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WarmPipelineConfig {
    pub worker_threads: usize,
    pub queue_capacity: usize,
    pub enqueue_timeout_ms: u64,
    pub persistence_timeout_ms: u64,
    pub batch_max_ops: usize,
    pub batch_max_bytes: usize,
    pub batch_min_ms: u64,
    pub batch_max_ms: u64,
    pub max_retries: usize,
    pub retry_base_ms: u64,
    pub retry_max_ms: u64,
}

impl WarmPipelineConfig {
    pub fn validate(self, max_key_bytes: usize, max_value_bytes: usize) -> KvResult<Self> {
        if self.worker_threads == 0 || self.worker_threads > MAX_WARM_WORKER_THREADS {
            return Err(KvError::InvalidConfig(
                "warm worker threads must be within [1, 256]",
            ));
        }
        if self.queue_capacity == 0 || self.queue_capacity > MAX_WARM_QUEUE_CAPACITY {
            return Err(KvError::InvalidConfig(
                "warm queue capacity is outside supported bounds",
            ));
        }
        if self.worker_threads > self.queue_capacity {
            return Err(KvError::InvalidConfig(
                "warm worker threads must not exceed queue capacity",
            ));
        }
        if self.enqueue_timeout_ms == 0
            || self.enqueue_timeout_ms > MAX_PIPELINE_INTERVAL_MS
            || self.persistence_timeout_ms == 0
            || self.persistence_timeout_ms > MAX_PIPELINE_INTERVAL_MS
        {
            return Err(KvError::InvalidConfig(
                "warm pipeline timeouts must be within [1, 60000] ms",
            ));
        }
        if self.batch_min_ms == 0
            || self.batch_min_ms > self.batch_max_ms
            || self.batch_max_ms > MAX_PIPELINE_INTERVAL_MS
        {
            return Err(KvError::InvalidConfig(
                "adaptive WAL batch delay must satisfy 1 <= min <= max <= 60000 ms",
            ));
        }
        if self.batch_max_ops == 0 || self.batch_max_ops > self.queue_capacity {
            return Err(KvError::InvalidConfig(
                "WAL batch operations must be within queue capacity",
            ));
        }
        if self.batch_max_bytes == 0 || self.batch_max_bytes > MAX_WAL_BATCH_BYTES {
            return Err(KvError::InvalidConfig(
                "WAL batch bytes are outside supported bounds",
            ));
        }
        if self.max_retries > MAX_WARM_RETRIES {
            return Err(KvError::InvalidConfig(
                "warm retries must be within [0, 64]",
            ));
        }
        if self.retry_base_ms == 0
            || self.retry_base_ms > MAX_PIPELINE_INTERVAL_MS
            || self.retry_max_ms < self.retry_base_ms
            || self.retry_max_ms > MAX_PIPELINE_INTERVAL_MS
        {
            return Err(KvError::InvalidConfig(
                "warm retry delays must satisfy 1 <= base <= max <= 60000 ms",
            ));
        }
        let largest_command = max_key_bytes
            .checked_add(max_value_bytes)
            .and_then(|bytes| bytes.checked_add(WARM_COMMAND_ENVELOPE_BYTES))
            .ok_or(KvError::InvalidConfig(
                "maximum warm command size overflows usize",
            ))?;
        if self.batch_max_bytes < largest_command {
            return Err(KvError::InvalidConfig(
                "WAL batch bytes must fit one maximum-size command",
            ));
        }
        Ok(self)
    }
}

impl Default for WarmPipelineConfig {
    fn default() -> Self {
        Self {
            worker_threads: 2,
            queue_capacity: 4_096,
            enqueue_timeout_ms: 50,
            persistence_timeout_ms: 5_000,
            batch_max_ops: 128,
            batch_max_bytes: 8 * 1024 * 1024,
            batch_min_ms: 1,
            batch_max_ms: 5,
            max_retries: 3,
            retry_base_ms: 2,
            retry_max_ms: 50,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WarmBatchAdmission {
    Accepted,
    Full,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WarmBatchBudget {
    max_ops: usize,
    max_bytes: usize,
    operations: usize,
    bytes: usize,
}

impl WarmBatchBudget {
    pub fn new(max_ops: usize, max_bytes: usize) -> KvResult<Self> {
        if max_ops == 0 || max_bytes == 0 {
            return Err(KvError::InvalidConfig(
                "WARM batch budget limits must be greater than zero",
            ));
        }
        Ok(Self {
            max_ops,
            max_bytes,
            operations: 0,
            bytes: 0,
        })
    }

    pub fn try_admit(&mut self, command_bytes: usize) -> KvResult<WarmBatchAdmission> {
        if command_bytes == 0 {
            return Err(KvError::InvalidData(
                "WARM batch command size must be greater than zero",
            ));
        }
        if self.operations >= self.max_ops {
            return Ok(WarmBatchAdmission::Full);
        }
        let next_bytes = self
            .bytes
            .checked_add(command_bytes)
            .ok_or(KvError::InvalidData(
                "WARM batch byte count overflows usize",
            ))?;
        if next_bytes > self.max_bytes {
            return Ok(WarmBatchAdmission::Full);
        }
        // `operations < max_ops` above proves the increment cannot overflow.
        self.operations += 1;
        self.bytes = next_bytes;
        Ok(WarmBatchAdmission::Accepted)
    }

    pub const fn operations(self) -> usize {
        self.operations
    }

    pub const fn bytes(self) -> usize {
        self.bytes
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AdaptiveFlushMode {
    ImmediateCapacity,
    MinimumLatency,
    SustainedLoad,
}

impl AdaptiveFlushMode {
    const fn as_str(self) -> &'static str {
        match self {
            Self::ImmediateCapacity => "immediate_capacity",
            Self::MinimumLatency => "minimum_latency",
            Self::SustainedLoad => "sustained_load",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct AdaptiveBatchPlan {
    delay: Duration,
    load_basis_points: u16,
    mode: AdaptiveFlushMode,
}

#[derive(Debug, Default)]
struct AdaptiveBatchController {
    smoothed_load_basis_points: u16,
}

impl AdaptiveBatchController {
    fn plan(
        &self,
        queued_commands: usize,
        queue_capacity: usize,
        config: WarmPipelineConfig,
    ) -> AdaptiveBatchPlan {
        let fills_operation_budget = queued_commands >= config.batch_max_ops.saturating_sub(1);
        let was_at_queue_capacity = queued_commands.saturating_add(1) >= queue_capacity;
        if fills_operation_budget || was_at_queue_capacity {
            return AdaptiveBatchPlan {
                delay: Duration::ZERO,
                load_basis_points: LOAD_SCALE_BASIS_POINTS as u16,
                mode: AdaptiveFlushMode::ImmediateCapacity,
            };
        }

        let queue_load = load_basis_points(queued_commands, queue_capacity);
        let load = queue_load.max(self.smoothed_load_basis_points);
        let delay_range_ms = config.batch_max_ms.saturating_sub(config.batch_min_ms);
        let adaptive_delay_ms = ((u128::from(delay_range_ms) * u128::from(load)
            + u128::from(LOAD_SCALE_BASIS_POINTS / 2))
            / u128::from(LOAD_SCALE_BASIS_POINTS)) as u64;
        let delay_ms = config
            .batch_min_ms
            .saturating_add(adaptive_delay_ms)
            .min(config.batch_max_ms);
        AdaptiveBatchPlan {
            delay: Duration::from_millis(delay_ms),
            load_basis_points: load,
            mode: if delay_ms == config.batch_min_ms {
                AdaptiveFlushMode::MinimumLatency
            } else {
                AdaptiveFlushMode::SustainedLoad
            },
        }
    }

    fn observe(
        &mut self,
        operations: usize,
        bytes: usize,
        queued_commands: usize,
        queue_capacity: usize,
        config: WarmPipelineConfig,
    ) {
        let sample = load_basis_points(operations, config.batch_max_ops)
            .max(load_basis_points(bytes, config.batch_max_bytes))
            .max(load_basis_points(queued_commands, queue_capacity));
        self.smoothed_load_basis_points = ((u64::from(self.smoothed_load_basis_points)
            + u64::from(sample))
            / ADAPTIVE_LOAD_HISTORY_PARTS) as u16;
    }
}

fn load_basis_points(value: usize, capacity: usize) -> u16 {
    if capacity == 0 {
        return LOAD_SCALE_BASIS_POINTS as u16;
    }
    ((value as u128 * u128::from(LOAD_SCALE_BASIS_POINTS) / capacity as u128)
        .min(u128::from(LOAD_SCALE_BASIS_POINTS))) as u16
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WarmPartitionMetricsSnapshot {
    pub partition: usize,
    pub queue_capacity: usize,
    pub queue_depth: u64,
    pub queue_depth_max: u64,
    pub in_flight: u64,
    pub queue_lag_count: u64,
    pub queue_lag_total_us: u64,
    pub queue_lag_max_us: u64,
    pub queue_lag_ns: PercentileSnapshot,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WarmPipelineMetricsSnapshot {
    pub health: WarmPipelineHealth,
    pub backend: &'static str,
    pub worker_starts: u64,
    pub worker_stops: u64,
    pub active_admissions: u64,
    pub active_admissions_max: u64,
    pub drains_completed: u64,
    pub enqueued: u64,
    pub rejected: u64,
    pub timed_out: u64,
    pub batches: u64,
    pub batched_ops: u64,
    pub batched_bytes: u64,
    pub batch_ops_max: u64,
    pub batch_bytes_max: u64,
    pub batch_immediate_flushes: u64,
    pub batch_min_delay_flushes: u64,
    pub batch_sustained_load_flushes: u64,
    pub persisted_ops: u64,
    pub persisted_bytes: u64,
    pub retries: u64,
    pub failed_batches: u64,
    pub failed_ops: u64,
    pub enqueue_latency_ns: PercentileSnapshot,
    pub batch_operations: PercentileSnapshot,
    pub batch_size_bytes: PercentileSnapshot,
    pub batch_target_delay_ns: PercentileSnapshot,
    pub persistence_latency_ns: PercentileSnapshot,
    pub end_to_end_latency_ns: PercentileSnapshot,
    pub sink: WarmSinkMetricsSnapshot,
    pub partitions: Vec<WarmPartitionMetricsSnapshot>,
}

#[repr(align(64))]
struct WarmGlobalMetrics {
    worker_stops: AlignedAtomicU64,
    observed: Option<Box<WarmObservedMetrics>>,
}

struct WarmObservedMetrics {
    worker_starts: AlignedAtomicU64,
    drains_completed: AlignedAtomicU64,
    enqueued: AlignedAtomicU64,
    rejected: AlignedAtomicU64,
    timed_out: AlignedAtomicU64,
    batches: AlignedAtomicU64,
    batched_ops: AlignedAtomicU64,
    batched_bytes: AlignedAtomicU64,
    batch_ops_max: AlignedAtomicU64,
    batch_bytes_max: AlignedAtomicU64,
    batch_immediate_flushes: AlignedAtomicU64,
    batch_min_delay_flushes: AlignedAtomicU64,
    batch_sustained_load_flushes: AlignedAtomicU64,
    persisted_ops: AlignedAtomicU64,
    persisted_bytes: AlignedAtomicU64,
    retries: AlignedAtomicU64,
    failed_batches: AlignedAtomicU64,
    failed_ops: AlignedAtomicU64,
    enqueue_latency_ns: AtomicHistogram,
    batch_operations: AtomicHistogram,
    batch_size_bytes: AtomicHistogram,
    batch_target_delay_ns: AtomicHistogram,
    persistence_latency_ns: AtomicHistogram,
    end_to_end_latency_ns: AtomicHistogram,
}

impl WarmGlobalMetrics {
    #[cfg(test)]
    fn new() -> Self {
        Self::with_enabled(true)
    }

    fn with_enabled(enabled: bool) -> Self {
        Self {
            worker_stops: AlignedAtomicU64::new(0),
            observed: enabled.then(|| Box::new(WarmObservedMetrics::new())),
        }
    }

    #[inline]
    fn record(&self, update: impl FnOnce(&WarmObservedMetrics)) {
        if let Some(metrics) = self.observed.as_deref() {
            update(metrics);
        }
    }
}

impl WarmObservedMetrics {
    fn new() -> Self {
        Self {
            worker_starts: AlignedAtomicU64::new(0),
            drains_completed: AlignedAtomicU64::new(0),
            enqueued: AlignedAtomicU64::new(0),
            rejected: AlignedAtomicU64::new(0),
            timed_out: AlignedAtomicU64::new(0),
            batches: AlignedAtomicU64::new(0),
            batched_ops: AlignedAtomicU64::new(0),
            batched_bytes: AlignedAtomicU64::new(0),
            batch_ops_max: AlignedAtomicU64::new(0),
            batch_bytes_max: AlignedAtomicU64::new(0),
            batch_immediate_flushes: AlignedAtomicU64::new(0),
            batch_min_delay_flushes: AlignedAtomicU64::new(0),
            batch_sustained_load_flushes: AlignedAtomicU64::new(0),
            persisted_ops: AlignedAtomicU64::new(0),
            persisted_bytes: AlignedAtomicU64::new(0),
            retries: AlignedAtomicU64::new(0),
            failed_batches: AlignedAtomicU64::new(0),
            failed_ops: AlignedAtomicU64::new(0),
            enqueue_latency_ns: AtomicHistogram::new(),
            batch_operations: AtomicHistogram::new(),
            batch_size_bytes: AtomicHistogram::new(),
            batch_target_delay_ns: AtomicHistogram::new(),
            persistence_latency_ns: AtomicHistogram::new(),
            end_to_end_latency_ns: AtomicHistogram::new(),
        }
    }
}

#[repr(align(64))]
struct WarmPartitionMetrics {
    queue_capacity: usize,
    queue_depth: AlignedAtomicU64,
    in_flight: AlignedAtomicU64,
    observed: Option<Box<WarmPartitionObservedMetrics>>,
}

struct WarmPartitionObservedMetrics {
    queue_depth_max: AlignedAtomicU64,
    queue_lag_count: AlignedAtomicU64,
    queue_lag_total_us: AlignedAtomicU64,
    queue_lag_max_us: AlignedAtomicU64,
    queue_lag_ns: AtomicHistogram,
}

impl WarmPartitionMetrics {
    #[cfg(test)]
    fn new(queue_capacity: usize) -> Self {
        Self::with_enabled(queue_capacity, true)
    }

    fn with_enabled(queue_capacity: usize, metrics_enabled: bool) -> Self {
        Self {
            queue_capacity,
            queue_depth: AlignedAtomicU64::new(0),
            in_flight: AlignedAtomicU64::new(0),
            observed: metrics_enabled.then(|| Box::new(WarmPartitionObservedMetrics::new())),
        }
    }

    fn on_enqueued(&self) {
        let depth = self.queue_depth.inc_and_get();
        if let Some(metrics) = &self.observed {
            metrics.queue_depth_max.update_max(depth);
        }
    }

    fn on_dequeued(&self, enqueued_at: Instant) {
        self.in_flight.inc();
        // Publish in-flight before releasing queue depth so drain observers
        // cannot mistake the handoff between both counters for an idle worker.
        self.queue_depth.dec_saturating();
        if let Some(metrics) = &self.observed {
            let lag_us = enqueued_at.elapsed().as_micros().min(u128::from(u64::MAX)) as u64;
            metrics.queue_lag_count.inc();
            metrics.queue_lag_total_us.inc_by(lag_us);
            metrics.queue_lag_max_us.update_max(lag_us);
            metrics.queue_lag_ns.observe(elapsed_ns(enqueued_at));
        }
    }

    fn on_batch_finished(&self, operations: usize) {
        for _ in 0..operations {
            self.in_flight.dec_saturating();
        }
    }

    fn snapshot(&self, partition: usize) -> WarmPartitionMetricsSnapshot {
        let observed = self.observed.as_deref();
        WarmPartitionMetricsSnapshot {
            partition,
            queue_capacity: self.queue_capacity,
            queue_depth: self.queue_depth.get(),
            queue_depth_max: observed.map_or(0, |metrics| metrics.queue_depth_max.get()),
            in_flight: self.in_flight.get(),
            queue_lag_count: observed.map_or(0, |metrics| metrics.queue_lag_count.get()),
            queue_lag_total_us: observed.map_or(0, |metrics| metrics.queue_lag_total_us.get()),
            queue_lag_max_us: observed.map_or(0, |metrics| metrics.queue_lag_max_us.get()),
            queue_lag_ns: observed
                .map(|metrics| metrics.queue_lag_ns.snapshot())
                .unwrap_or_default(),
        }
    }
}

impl WarmPartitionObservedMetrics {
    fn new() -> Self {
        Self {
            queue_depth_max: AlignedAtomicU64::new(0),
            queue_lag_count: AlignedAtomicU64::new(0),
            queue_lag_total_us: AlignedAtomicU64::new(0),
            queue_lag_max_us: AlignedAtomicU64::new(0),
            queue_lag_ns: AtomicHistogram::new(),
        }
    }
}

struct QueuedWarmCommand {
    command: WarmWriteCommand,
    estimated_bytes: usize,
    enqueued_at: Instant,
}

struct WarmWorkerContext {
    partition: usize,
    config: WarmPipelineConfig,
    sink: Arc<dyn WarmBatchSink>,
    health: Arc<WarmPipelineHealthState>,
    metrics: Arc<WarmGlobalMetrics>,
    partition_metrics: Arc<WarmPartitionMetrics>,
    persisted_sequences: Arc<AlignedPersistedSequenceMap>,
    persisted_notify: Arc<Notify>,
    idle_notify: Arc<Notify>,
    worker_stop_notify: Arc<Notify>,
    cancellation: CancellationToken,
}

const ADMISSION_CLOSED: u64 = 1 << 63;
const ADMISSION_COUNT_MASK: u64 = ADMISSION_CLOSED - 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AdmissionAcquireResult {
    Acquired(u64),
    Closed,
    Overflow,
}

fn acquire_admission_state(state: &impl AdmissionAtomicU64) -> AdmissionAcquireResult {
    let mut observed = state.load_acquire();
    loop {
        if observed & ADMISSION_CLOSED != 0 {
            return AdmissionAcquireResult::Closed;
        }
        let active = observed & ADMISSION_COUNT_MASK;
        if active == ADMISSION_COUNT_MASK {
            return AdmissionAcquireResult::Overflow;
        }
        match state.compare_exchange_weak_acq_rel(observed, observed + 1) {
            Ok(_) => return AdmissionAcquireResult::Acquired(active + 1),
            Err(current) => observed = current,
        }
    }
}

fn close_admission_state(state: &impl AdmissionAtomicU64) {
    state.fetch_or_acq_rel(ADMISSION_CLOSED);
}

fn release_admission_state(state: &impl AdmissionAtomicU64) {
    state.fetch_sub_release(1);
}

fn active_admission_count(state: &impl AdmissionAtomicU64) -> u64 {
    state.load_acquire() & ADMISSION_COUNT_MASK
}

#[repr(align(64))]
struct WarmAdmissionTracker {
    state: AtomicU64,
    active_max: Option<AlignedAtomicU64>,
    idle_notify: Arc<Notify>,
}

impl WarmAdmissionTracker {
    fn new(idle_notify: Arc<Notify>, metrics_enabled: bool) -> Self {
        Self {
            state: AtomicU64::new(0),
            active_max: metrics_enabled.then(|| AlignedAtomicU64::new(0)),
            idle_notify,
        }
    }

    fn acquire(self: &Arc<Self>) -> KvResult<WarmAdmissionToken> {
        match acquire_admission_state(&self.state) {
            AdmissionAcquireResult::Acquired(active) => {
                if let Some(active_max) = &self.active_max {
                    active_max.update_max(active);
                }
                Ok(WarmAdmissionToken {
                    tracker: Arc::clone(self),
                })
            }
            AdmissionAcquireResult::Closed => Err(KvError::WarmPipelineClosed),
            AdmissionAcquireResult::Overflow => Err(KvError::InvalidData(
                "WARM active admission counter overflow",
            )),
        }
    }

    fn close(&self) {
        // ORDEN: el bit terminal y el contador comparten el mismo CAS/fetch_or;
        // una reserva queda totalmente antes del cierre o lo observa y falla.
        close_admission_state(&self.state);
    }

    fn active(&self) -> u64 {
        active_admission_count(&self.state)
    }
}

struct WarmAdmissionToken {
    tracker: Arc<WarmAdmissionTracker>,
}

impl Drop for WarmAdmissionToken {
    fn drop(&mut self) {
        // ORDEN: Release publica la finalizacion de la reserva antes de que el
        // drenaje observe cero admisiones con Acquire.
        release_admission_state(&self.tracker.state);
        self.tracker.idle_notify.notify_waiters();
    }
}

struct WarmWorkerStopGuard {
    metrics: Arc<WarmGlobalMetrics>,
    notify: Arc<Notify>,
}

impl Drop for WarmWorkerStopGuard {
    fn drop(&mut self) {
        self.metrics.worker_stops.inc();
        self.notify.notify_waiters();
    }
}

#[repr(align(64))]
struct AlignedPersistedSequenceMap(DashMap<Bytes, WarmWriteSequence>);

impl AlignedPersistedSequenceMap {
    fn mark_batch_persisted(&self, commands: &[WarmWriteCommand]) {
        for command in commands {
            match self.0.entry(command.key.clone()) {
                Entry::Occupied(mut entry) => {
                    let newest = std::cmp::max(*entry.get(), command.sequence);
                    entry.insert(newest);
                }
                Entry::Vacant(entry) => {
                    entry.insert(command.sequence);
                }
            }
        }
    }

    fn sequence_for(&self, key: &[u8]) -> Option<WarmWriteSequence> {
        self.0.get(key).map(|sequence| *sequence)
    }
}

pub struct WarmQueuePermit {
    partition: usize,
    partition_count: usize,
    max_batch_bytes: usize,
    permit: Option<mpsc::OwnedPermit<QueuedWarmCommand>>,
    metrics: Arc<WarmGlobalMetrics>,
    partition_metrics: Arc<WarmPartitionMetrics>,
    reserved_at: Instant,
    _admission: WarmAdmissionToken,
}

impl WarmQueuePermit {
    pub const fn partition(&self) -> usize {
        self.partition
    }

    pub fn send(self, command: WarmWriteCommand) -> KvResult<()> {
        let estimated_bytes = command.estimated_bytes();
        self.send_with_estimate(command, estimated_bytes)
    }

    fn send_with_estimate(
        mut self,
        command: WarmWriteCommand,
        estimated_bytes: KvResult<usize>,
    ) -> KvResult<()> {
        if stable_partition(&command.key, self.partition_count) != self.partition {
            self.metrics.record(|metrics| metrics.rejected.inc());
            return Err(KvError::WarmPartitionMismatch);
        }
        let estimated_bytes = estimated_bytes?;
        if estimated_bytes > self.max_batch_bytes {
            self.metrics.record(|metrics| metrics.rejected.inc());
            return Err(KvError::WarmCommandTooLarge {
                estimated_bytes,
                max_batch_bytes: self.max_batch_bytes,
            });
        }
        let permit = self.permit.take().ok_or(KvError::WarmPipelineClosed)?;
        self.partition_metrics.on_enqueued();
        self.metrics.record(|metrics| {
            metrics.enqueued.inc();
            metrics
                .enqueue_latency_ns
                .observe(elapsed_ns(self.reserved_at));
        });
        permit.send(QueuedWarmCommand {
            command,
            estimated_bytes,
            enqueued_at: Instant::now(),
        });
        Ok(())
    }
}

pub struct WarmPipeline {
    config: WarmPipelineConfig,
    sink: Arc<dyn WarmBatchSink>,
    senders: Vec<mpsc::Sender<QueuedWarmCommand>>,
    workers: Vec<JoinHandle<()>>,
    cancellation: CancellationToken,
    health: Arc<WarmPipelineHealthState>,
    metrics: Arc<WarmGlobalMetrics>,
    partition_metrics: Vec<Arc<WarmPartitionMetrics>>,
    persisted_sequences: Arc<AlignedPersistedSequenceMap>,
    persisted_notifies: Vec<Arc<Notify>>,
    admission: Arc<WarmAdmissionTracker>,
    idle_notify: Arc<Notify>,
    worker_stop_notify: Arc<Notify>,
    backend: &'static str,
}

impl WarmPipeline {
    pub fn start(config: WarmPipelineConfig, sink: Arc<dyn WarmBatchSink>) -> KvResult<Self> {
        let config = config.validate(0, 0)?;
        Ok(Self::start_validated(config, sink))
    }

    pub(crate) fn start_validated(
        config: WarmPipelineConfig,
        sink: Arc<dyn WarmBatchSink>,
    ) -> Self {
        Self::start_validated_with_metrics(config, sink, true)
    }

    pub(crate) fn start_validated_with_metrics(
        config: WarmPipelineConfig,
        sink: Arc<dyn WarmBatchSink>,
        metrics_enabled: bool,
    ) -> Self {
        let health = Arc::new(WarmPipelineHealthState::new());
        let metrics = Arc::new(WarmGlobalMetrics::with_enabled(metrics_enabled));
        let persisted_sequences = Arc::new(AlignedPersistedSequenceMap(DashMap::new()));
        let idle_notify = Arc::new(Notify::new());
        let worker_stop_notify = Arc::new(Notify::new());
        let admission = Arc::new(WarmAdmissionTracker::new(
            Arc::clone(&idle_notify),
            metrics_enabled,
        ));
        let cancellation = CancellationToken::new();
        let backend = sink.backend_name();
        let capacities = partition_capacities(config.queue_capacity, config.worker_threads);
        let mut senders = Vec::with_capacity(config.worker_threads);
        let mut workers = Vec::with_capacity(config.worker_threads);
        let mut partition_metrics = Vec::with_capacity(config.worker_threads);
        let mut persisted_notifies = Vec::with_capacity(config.worker_threads);

        for (partition, capacity) in capacities.into_iter().enumerate() {
            let (sender, receiver) = mpsc::channel(capacity);
            let worker_metrics = Arc::new(WarmPartitionMetrics::with_enabled(
                capacity,
                metrics_enabled,
            ));
            let persisted_notify = Arc::new(Notify::new());
            workers.push(tokio::spawn(run_partition_worker(
                receiver,
                WarmWorkerContext {
                    partition,
                    config,
                    sink: Arc::clone(&sink),
                    health: Arc::clone(&health),
                    metrics: Arc::clone(&metrics),
                    partition_metrics: Arc::clone(&worker_metrics),
                    persisted_sequences: Arc::clone(&persisted_sequences),
                    persisted_notify: Arc::clone(&persisted_notify),
                    idle_notify: Arc::clone(&idle_notify),
                    worker_stop_notify: Arc::clone(&worker_stop_notify),
                    cancellation: cancellation.clone(),
                },
            )));
            senders.push(sender);
            partition_metrics.push(worker_metrics);
            persisted_notifies.push(persisted_notify);
        }

        Self {
            config,
            sink,
            senders,
            workers,
            cancellation,
            health,
            metrics,
            partition_metrics,
            persisted_sequences,
            persisted_notifies,
            admission,
            idle_notify,
            worker_stop_notify,
            backend,
        }
    }

    pub fn partition_for_key(&self, key: &[u8]) -> KvResult<usize> {
        stable_warm_partition(key, self.senders.len())
    }

    pub fn partition_capacities(&self) -> Vec<usize> {
        self.partition_metrics
            .iter()
            .map(|metrics| metrics.queue_capacity)
            .collect()
    }

    pub fn partition_count(&self) -> usize {
        self.senders.len()
    }

    pub fn persisted_sequence(&self, key: &[u8]) -> Option<WarmWriteSequence> {
        self.persisted_sequences.sequence_for(key)
    }

    pub fn is_persisted(&self, key: &[u8], sequence: WarmWriteSequence) -> bool {
        self.persisted_sequence(key)
            .is_some_and(|persisted| persisted >= sequence)
    }

    pub fn try_reserve(&self, key: &[u8]) -> KvResult<WarmQueuePermit> {
        let reserved_at = Instant::now();
        let partition = self.partition_for_key(key)?;
        let admission = self.admission.acquire().inspect_err(|_err| {
            self.metrics.record(|metrics| metrics.rejected.inc());
        })?;
        if let Err(err) = self.ensure_healthy() {
            self.metrics.record(|metrics| metrics.rejected.inc());
            return Err(err);
        }
        let sender = self.senders[partition].clone();
        match sender.try_reserve_owned() {
            Ok(permit) => self.finish_reservation(partition, permit, admission, reserved_at),
            Err(mpsc::error::TrySendError::Full(_)) => {
                self.metrics.record(|metrics| metrics.rejected.inc());
                Err(KvError::WarmQueueFull { partition })
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                self.metrics.record(|metrics| metrics.rejected.inc());
                Err(KvError::WarmPipelineClosed)
            }
        }
    }

    pub async fn reserve(&self, key: &[u8]) -> KvResult<WarmQueuePermit> {
        let reserved_at = Instant::now();
        let partition = self.partition_for_key(key)?;
        let admission = self.admission.acquire().inspect_err(|_err| {
            self.metrics.record(|metrics| metrics.rejected.inc());
        })?;
        if let Err(err) = self.ensure_healthy() {
            self.metrics.record(|metrics| metrics.rejected.inc());
            return Err(err);
        }
        let timeout_ms = self.config.enqueue_timeout_ms;
        let sender = self.senders[partition].clone();
        let permit =
            match tokio::time::timeout(Duration::from_millis(timeout_ms), sender.reserve_owned())
                .await
            {
                Ok(Ok(permit)) => permit,
                Ok(Err(_)) => {
                    self.metrics.record(|metrics| metrics.rejected.inc());
                    return Err(KvError::WarmPipelineClosed);
                }
                Err(_) => {
                    self.metrics.record(|metrics| metrics.timed_out.inc());
                    return Err(KvError::WarmEnqueueTimeout {
                        partition,
                        timeout_ms,
                    });
                }
            };
        self.finish_reservation(partition, permit, admission, reserved_at)
    }

    pub async fn enqueue(&self, command: WarmWriteCommand) -> KvResult<()> {
        let estimated_bytes = command.estimated_bytes();
        self.enqueue_with_estimate(command, estimated_bytes).await
    }

    async fn enqueue_with_estimate(
        &self,
        command: WarmWriteCommand,
        estimated_bytes: KvResult<usize>,
    ) -> KvResult<()> {
        let estimated_bytes = estimated_bytes?;
        if estimated_bytes > self.config.batch_max_bytes {
            self.metrics.record(|metrics| metrics.rejected.inc());
            return Err(KvError::WarmCommandTooLarge {
                estimated_bytes,
                max_batch_bytes: self.config.batch_max_bytes,
            });
        }
        self.reserve(&command.key).await?.send(command)
    }

    pub fn health(&self) -> WarmPipelineHealth {
        self.health.health()
    }

    pub async fn wait_for_sequence(&self, key: &[u8], sequence: WarmWriteSequence) -> KvResult<()> {
        let partition = self.partition_for_key(key)?;
        let timeout_ms = self.config.persistence_timeout_ms;
        let wait = async {
            loop {
                let notified = self.persisted_notifies[partition].notified();
                if self.is_persisted(key, sequence) {
                    return Ok(());
                }
                if self.health.was_degraded() {
                    return Err(KvError::WarmPipelineDegraded);
                }
                if self.cancellation.is_cancelled() {
                    return Err(KvError::WarmPipelineClosed);
                }
                notified.await;
            }
        };
        tokio::time::timeout(Duration::from_millis(timeout_ms), wait)
            .await
            .map_err(|_| KvError::WarmPersistenceTimeout {
                sequence: sequence.get(),
                timeout_ms,
            })?
    }

    pub fn metrics(&self) -> WarmPipelineMetricsSnapshot {
        let Some(metrics) = self.metrics.observed.as_deref() else {
            return WarmPipelineMetricsSnapshot {
                health: self.health.health(),
                backend: self.backend,
                worker_starts: 0,
                worker_stops: 0,
                active_admissions: self.admission.active(),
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
                retries: 0,
                failed_batches: 0,
                failed_ops: 0,
                enqueue_latency_ns: PercentileSnapshot::default(),
                batch_operations: PercentileSnapshot::default(),
                batch_size_bytes: PercentileSnapshot::default(),
                batch_target_delay_ns: PercentileSnapshot::default(),
                persistence_latency_ns: PercentileSnapshot::default(),
                end_to_end_latency_ns: PercentileSnapshot::default(),
                sink: WarmSinkMetricsSnapshot::default(),
                partitions: self
                    .partition_metrics
                    .iter()
                    .enumerate()
                    .map(|(partition, metrics)| metrics.snapshot(partition))
                    .collect(),
            };
        };
        WarmPipelineMetricsSnapshot {
            health: self.health.health(),
            backend: self.backend,
            worker_starts: metrics.worker_starts.get(),
            worker_stops: self.metrics.worker_stops.get(),
            active_admissions: self.admission.active(),
            active_admissions_max: self
                .admission
                .active_max
                .as_ref()
                .map_or(0, AlignedAtomicU64::get),
            drains_completed: metrics.drains_completed.get(),
            enqueued: metrics.enqueued.get(),
            rejected: metrics.rejected.get(),
            timed_out: metrics.timed_out.get(),
            batches: metrics.batches.get(),
            batched_ops: metrics.batched_ops.get(),
            batched_bytes: metrics.batched_bytes.get(),
            batch_ops_max: metrics.batch_ops_max.get(),
            batch_bytes_max: metrics.batch_bytes_max.get(),
            batch_immediate_flushes: metrics.batch_immediate_flushes.get(),
            batch_min_delay_flushes: metrics.batch_min_delay_flushes.get(),
            batch_sustained_load_flushes: metrics.batch_sustained_load_flushes.get(),
            persisted_ops: metrics.persisted_ops.get(),
            persisted_bytes: metrics.persisted_bytes.get(),
            retries: metrics.retries.get(),
            failed_batches: metrics.failed_batches.get(),
            failed_ops: metrics.failed_ops.get(),
            enqueue_latency_ns: metrics.enqueue_latency_ns.snapshot(),
            batch_operations: metrics.batch_operations.snapshot(),
            batch_size_bytes: metrics.batch_size_bytes.snapshot(),
            batch_target_delay_ns: metrics.batch_target_delay_ns.snapshot(),
            persistence_latency_ns: metrics.persistence_latency_ns.snapshot(),
            end_to_end_latency_ns: metrics.end_to_end_latency_ns.snapshot(),
            sink: self.sink.metrics(),
            partitions: self
                .partition_metrics
                .iter()
                .enumerate()
                .map(|(partition, metrics)| metrics.snapshot(partition))
                .collect(),
        }
    }

    pub fn close_admission(&self) {
        self.admission.close();
        self.health.close();
    }

    pub async fn wait_until_idle(&self, timeout: Duration) -> KvResult<()> {
        let wait = async {
            loop {
                let notified = self.idle_notify.notified();
                if self.health.was_degraded() {
                    return Err(KvError::WarmPipelineDegraded);
                }
                let idle =
                    self.partition_metrics.iter().all(|metrics| {
                        metrics.queue_depth.get() == 0 && metrics.in_flight.get() == 0
                    }) && self.admission.active() == 0;
                if idle {
                    return Ok(());
                }
                notified.await;
            }
        };
        tokio::time::timeout(timeout, wait)
            .await
            .map_err(|_| KvError::WarmDrainTimeout {
                timeout_ms: timeout.as_millis().min(u128::from(u64::MAX)) as u64,
            })??;
        self.metrics
            .record(|metrics| metrics.drains_completed.inc());
        Ok(())
    }

    pub async fn stop_workers(&self, timeout: Duration) -> KvResult<()> {
        self.cancel_workers_now();
        let wait = async {
            loop {
                let notified = self.worker_stop_notify.notified();
                if self.metrics.worker_stops.get() >= self.config.worker_threads as u64 {
                    return;
                }
                notified.await;
            }
        };
        tokio::time::timeout(timeout, wait)
            .await
            .map_err(|_| KvError::StorageShutdownTimeout {
                stage: "worker-stop",
                timeout_ms: timeout.as_millis().min(u128::from(u64::MAX)) as u64,
            })
    }

    pub fn cancel_workers_now(&self) {
        self.cancellation.cancel();
        for notify in &self.persisted_notifies {
            notify.notify_waiters();
        }
    }

    pub async fn sync_backend(&self) -> KvResult<()> {
        self.sink.sync().await
    }

    pub async fn stop_now(mut self) -> KvResult<()> {
        self.close_admission();
        self.cancellation.cancel();
        self.senders.clear();
        for worker in self.workers.drain(..) {
            worker
                .await
                .map_err(|err| KvError::Message(format!("WARM worker join failed: {err}")))?;
        }
        Ok(())
    }

    fn ensure_healthy(&self) -> KvResult<()> {
        match self.health.health() {
            WarmPipelineHealth::Healthy => Ok(()),
            WarmPipelineHealth::Degraded => Err(KvError::WarmPipelineDegraded),
            WarmPipelineHealth::Closed => Err(KvError::WarmPipelineClosed),
        }
    }

    fn make_permit(
        &self,
        partition: usize,
        permit: mpsc::OwnedPermit<QueuedWarmCommand>,
        admission: WarmAdmissionToken,
        reserved_at: Instant,
    ) -> WarmQueuePermit {
        WarmQueuePermit {
            partition,
            partition_count: self.senders.len(),
            max_batch_bytes: self.config.batch_max_bytes,
            permit: Some(permit),
            metrics: Arc::clone(&self.metrics),
            partition_metrics: Arc::clone(&self.partition_metrics[partition]),
            reserved_at,
            _admission: admission,
        }
    }

    fn finish_reservation(
        &self,
        partition: usize,
        permit: mpsc::OwnedPermit<QueuedWarmCommand>,
        admission: WarmAdmissionToken,
        reserved_at: Instant,
    ) -> KvResult<WarmQueuePermit> {
        if let Err(error) = self.ensure_healthy() {
            self.metrics.record(|metrics| metrics.rejected.inc());
            return Err(error);
        }
        Ok(self.make_permit(partition, permit, admission, reserved_at))
    }
}

impl Drop for WarmPipeline {
    fn drop(&mut self) {
        self.health.close();
        self.cancellation.cancel();
        for worker in &self.workers {
            worker.abort();
        }
    }
}

fn stable_partition(key: &[u8], partition_count: usize) -> usize {
    let mut hash = FNV_OFFSET_BASIS_64;
    for byte in key {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(FNV_PRIME_64);
    }
    (hash % partition_count as u64) as usize
}

pub fn stable_warm_partition(key: &[u8], partition_count: usize) -> KvResult<usize> {
    if key.is_empty() {
        return Err(KvError::InvalidRequest("key must not be empty"));
    }
    if partition_count == 0 || partition_count > MAX_WARM_WORKER_THREADS {
        return Err(KvError::InvalidConfig(
            "warm partition count must be within [1, 256]",
        ));
    }
    Ok(stable_partition(key, partition_count))
}

fn partition_capacities(total_capacity: usize, partition_count: usize) -> Vec<usize> {
    let base = total_capacity / partition_count;
    let remainder = total_capacity % partition_count;
    (0..partition_count)
        .map(|partition| base + usize::from(partition < remainder))
        .collect()
}

async fn run_partition_worker(
    mut receiver: mpsc::Receiver<QueuedWarmCommand>,
    context: WarmWorkerContext,
) {
    let WarmWorkerContext {
        partition,
        config,
        sink,
        health,
        metrics,
        partition_metrics,
        persisted_sequences,
        persisted_notify,
        idle_notify,
        worker_stop_notify,
        cancellation,
    } = context;
    metrics.record(|metrics| metrics.worker_starts.inc());
    let _stop_guard = WarmWorkerStopGuard {
        metrics: Arc::clone(&metrics),
        notify: worker_stop_notify,
    };
    let mut pending = None;
    let mut batch = Vec::with_capacity(config.batch_max_ops);
    let mut batch_controller = AdaptiveBatchController::default();

    loop {
        let first = match pending.take() {
            Some(command) => command,
            None => {
                tokio::select! {
                    _ = cancellation.cancelled() => return,
                    command = receiver.recv() => match command {
                        Some(command) => {
                            partition_metrics.on_dequeued(command.enqueued_at);
                            command
                        }
                        None => return,
                    }
                }
            }
        };

        let batch_plan =
            batch_controller.plan(receiver.len(), partition_metrics.queue_capacity, config);
        let deadline = first.enqueued_at + batch_plan.delay;
        let oldest_enqueued_at = first.enqueued_at;
        let mut budget = match WarmBatchBudget::new(config.batch_max_ops, config.batch_max_bytes) {
            Ok(budget) => budget,
            Err(err) => {
                health.mark_degraded();
                error!(partition, error = %err, "validated WARM batch budget became invalid");
                return;
            }
        };
        match budget.try_admit(first.estimated_bytes) {
            Ok(WarmBatchAdmission::Accepted) => {}
            Ok(WarmBatchAdmission::Full) => {
                health.mark_degraded();
                error!(
                    partition,
                    command_bytes = first.estimated_bytes,
                    "WARM batch could not fit a prevalidated first command"
                );
                return;
            }
            Err(err) => {
                health.mark_degraded();
                error!(partition, error = %err, "WARM batch rejected its first command");
                return;
            }
        }
        batch.push(first.command);

        let mut receiver_closed = false;
        while budget.operations() < config.batch_max_ops {
            match receiver.try_recv() {
                Ok(command) => {
                    if !append_queued_command(
                        command,
                        &mut budget,
                        &mut batch,
                        &mut pending,
                        partition_metrics.as_ref(),
                    ) {
                        break;
                    }
                }
                Err(mpsc::error::TryRecvError::Empty) => break,
                Err(mpsc::error::TryRecvError::Disconnected) => {
                    receiver_closed = true;
                    break;
                }
            }
        }

        if batch_plan.delay != Duration::ZERO && pending.is_none() && !receiver_closed {
            while budget.operations() < config.batch_max_ops {
                tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => break,
                    _ = tokio::time::sleep_until(deadline) => break,
                    command = receiver.recv() => {
                        let Some(command) = command else {
                            break;
                        };
                        if !append_queued_command(
                            command,
                            &mut budget,
                            &mut batch,
                            &mut pending,
                            partition_metrics.as_ref(),
                        ) {
                            break;
                        }
                    }
                }
            }
        }

        let batch_bytes = budget.bytes();
        metrics.record(|metrics| {
            metrics.batches.inc();
            metrics.batched_ops.inc_by(batch.len() as u64);
            metrics.batched_bytes.inc_by(batch_bytes as u64);
            metrics.batch_ops_max.update_max(batch.len() as u64);
            metrics.batch_bytes_max.update_max(batch_bytes as u64);
            metrics.batch_operations.observe(batch.len() as u64);
            metrics.batch_size_bytes.observe(batch_bytes as u64);
            metrics
                .batch_target_delay_ns
                .observe(duration_ns(batch_plan.delay));
            match batch_plan.mode {
                AdaptiveFlushMode::ImmediateCapacity => metrics.batch_immediate_flushes.inc(),
                AdaptiveFlushMode::MinimumLatency => metrics.batch_min_delay_flushes.inc(),
                AdaptiveFlushMode::SustainedLoad => {
                    metrics.batch_sustained_load_flushes.inc();
                }
            }
        });
        batch_controller.observe(
            batch.len(),
            batch_bytes,
            receiver.len(),
            partition_metrics.queue_capacity,
            config,
        );

        let persistence_started = metrics.observed.is_some().then(Instant::now);
        let first_sequence = batch.first().map_or(0, |command| command.sequence.get());
        let last_sequence = batch.last().map_or(0, |command| command.sequence.get());
        let batch_span = info_span!(
            "warm.batch.persist",
            partition,
            batch_ops = batch.len(),
            batch_bytes,
            batch_target_ms = batch_plan.delay.as_millis() as u64,
            batch_load_basis_points = batch_plan.load_basis_points,
            batch_flush_mode = batch_plan.mode.as_str(),
            first_sequence,
            last_sequence,
            backend = sink.backend_name()
        );
        let result = persist_with_retry(
            partition,
            &batch,
            batch_bytes,
            config,
            sink.as_ref(),
            metrics.as_ref(),
            cancellation.clone(),
        )
        .instrument(batch_span)
        .await;
        if let Some(persistence_started) = persistence_started {
            metrics.record(|metrics| {
                metrics
                    .persistence_latency_ns
                    .observe(elapsed_ns(persistence_started));
            });
        }

        match result {
            Ok(()) => {
                persisted_sequences.mark_batch_persisted(&batch);
                persisted_notify.notify_waiters();
                metrics.record(|metrics| {
                    metrics.persisted_ops.inc_by(batch.len() as u64);
                    metrics.persisted_bytes.inc_by(batch_bytes as u64);
                    metrics
                        .end_to_end_latency_ns
                        .observe(elapsed_ns(oldest_enqueued_at));
                });
                partition_metrics.on_batch_finished(batch.len());
                idle_notify.notify_waiters();
            }
            Err(err) => {
                if cancellation.is_cancelled() {
                    partition_metrics.on_batch_finished(batch.len());
                    idle_notify.notify_waiters();
                    return;
                }
                metrics.record(|metrics| {
                    metrics.failed_batches.inc();
                    metrics.failed_ops.inc_by(batch.len() as u64);
                });
                health.mark_degraded();
                persisted_notify.notify_waiters();
                partition_metrics.on_batch_finished(batch.len());
                idle_notify.notify_waiters();
                let batch_operations = batch.len();
                error!(
                    partition,
                    batch_ops = batch_operations,
                    batch_bytes,
                    error = %err,
                    "WARM partition degraded after bounded persistence retries"
                );
                cancellation.cancelled().await;
                return;
            }
        }
        batch.clear();

        if cancellation.is_cancelled() {
            return;
        }
    }
}

fn append_queued_command(
    command: QueuedWarmCommand,
    budget: &mut WarmBatchBudget,
    batch: &mut Vec<WarmWriteCommand>,
    pending: &mut Option<QueuedWarmCommand>,
    partition_metrics: &WarmPartitionMetrics,
) -> bool {
    partition_metrics.on_dequeued(command.enqueued_at);
    match budget.try_admit(command.estimated_bytes) {
        Ok(WarmBatchAdmission::Accepted) => {
            batch.push(command.command);
            true
        }
        Ok(WarmBatchAdmission::Full) | Err(_) => {
            *pending = Some(command);
            false
        }
    }
}

async fn persist_with_retry(
    partition: usize,
    batch: &[WarmWriteCommand],
    batch_bytes: usize,
    config: WarmPipelineConfig,
    sink: &dyn WarmBatchSink,
    metrics: &WarmGlobalMetrics,
    cancellation: CancellationToken,
) -> KvResult<()> {
    let mut retries = 0_usize;
    loop {
        match sink.persist_batch(partition, batch).await {
            Ok(()) => {
                debug!(
                    partition,
                    batch_ops = batch.len(),
                    batch_bytes,
                    retries,
                    backend = sink.backend_name(),
                    "WARM batch persisted"
                );
                return Ok(());
            }
            Err(err) if retries < config.max_retries => {
                retries += 1;
                metrics.record(|metrics| metrics.retries.inc());
                let delay = calculate_retry_delay(partition, retries, config);
                let batch_operations = batch.len();
                let delay_ms = delay.as_millis() as u64;
                warn!(
                    partition,
                    batch_ops = batch_operations,
                    retry = retries,
                    max_retries = config.max_retries,
                    delay_ms,
                    error = %err,
                    "WARM batch persistence retry scheduled"
                );
                tokio::select! {
                    _ = cancellation.cancelled() => return Err(KvError::WarmPipelineClosed),
                    _ = tokio::time::sleep(delay) => {}
                }
            }
            Err(err) => return Err(err),
        }
    }
}

fn elapsed_ns(started: Instant) -> u64 {
    started.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64
}

fn duration_ns(duration: Duration) -> u64 {
    duration.as_nanos().min(u128::from(u64::MAX)) as u64
}

pub fn warm_retry_delay(
    partition: usize,
    retry: usize,
    config: WarmPipelineConfig,
) -> KvResult<Duration> {
    if retry == 0 {
        return Err(KvError::InvalidRequest(
            "WARM retry ordinal must be greater than zero",
        ));
    }
    config.validate(0, 0)?;
    Ok(calculate_retry_delay(partition, retry, config))
}

fn calculate_retry_delay(partition: usize, retry: usize, config: WarmPipelineConfig) -> Duration {
    let exponent = retry.saturating_sub(1).min(62) as u32;
    let base_delay = config
        .retry_base_ms
        .saturating_mul(1_u64 << exponent)
        .min(config.retry_max_ms);
    let jitter_window = base_delay / 4;
    let jitter = if jitter_window == 0 {
        0
    } else {
        let seed = (partition as u64)
            .wrapping_mul(0x9e37_79b9_7f4a_7c15)
            .wrapping_add(retry as u64);
        seed % jitter_window.saturating_add(1)
    };
    Duration::from_millis(base_delay.saturating_add(jitter).min(config.retry_max_ms))
}

#[repr(align(64))]
pub struct WarmWriteSequencer {
    next: AtomicU64,
}

impl WarmWriteSequencer {
    pub const fn new() -> Self {
        Self {
            next: AtomicU64::new(1),
        }
    }

    pub fn next_sequence(&self) -> KvResult<WarmWriteSequence> {
        // ORDEN: este atomico solo asigna identidad monotona; no publica el comando.
        let sequence = self
            .next
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                current.checked_add(1)
            })
            .map_err(|_| KvError::Closed)?;
        WarmWriteSequence::new(sequence)
    }
}

impl Default for WarmWriteSequencer {
    fn default() -> Self {
        Self::new()
    }
}

#[repr(align(64))]
pub struct WarmReplayCursor {
    last_applied: AtomicU64,
}

impl WarmReplayCursor {
    pub const fn new() -> Self {
        Self {
            last_applied: AtomicU64::new(0),
        }
    }

    pub fn commit_persisted(&self, sequence: WarmWriteSequence) -> WarmWriteResult {
        // ORDEN: fetch_max se ejecuta despues del write y conserva el mayor cursor persistido.
        let observed = self
            .last_applied
            .fetch_max(sequence.get(), Ordering::Relaxed);
        if sequence.get() > observed {
            WarmWriteResult::Persisted
        } else {
            WarmWriteResult::Superseded
        }
    }

    pub fn last_applied(&self) -> Option<WarmWriteSequence> {
        // ORDEN: lectura observacional del mismo cursor, sin publicar memoria asociada.
        WarmWriteSequence::new(self.last_applied.load(Ordering::Relaxed)).ok()
    }
}

impl Default for WarmReplayCursor {
    fn default() -> Self {
        Self::new()
    }
}

#[repr(align(64))]
pub struct WarmPipelineHealthState {
    state: AtomicU8,
    was_degraded: AtomicBool,
}

impl WarmPipelineHealthState {
    const HEALTHY: u8 = 0;
    const DEGRADED: u8 = 1;
    const CLOSED: u8 = 2;

    pub const fn new() -> Self {
        Self {
            state: AtomicU8::new(Self::HEALTHY),
            was_degraded: AtomicBool::new(false),
        }
    }

    pub fn health(&self) -> WarmPipelineHealth {
        // ORDEN: Acquire observa el cierre publicado antes de rechazar nuevos productores.
        match self.state.load_acquire() {
            Self::HEALTHY => WarmPipelineHealth::Healthy,
            Self::DEGRADED => WarmPipelineHealth::Degraded,
            _ => WarmPipelineHealth::Closed,
        }
    }

    pub fn mark_degraded(&self) {
        // ORDEN: la marca separada conserva el fallo aunque un cierre concurrente
        // haga que el estado terminal visible pase de Degraded a Closed.
        self.was_degraded.store(true, Ordering::Release);
        self.state.fetch_max_acq_rel(Self::DEGRADED);
    }

    fn was_degraded(&self) -> bool {
        self.was_degraded.load(Ordering::Acquire)
    }

    pub fn close(&self) {
        // ORDEN: AcqRel publica el maximo terminal y evita reapertura concurrente.
        self.state.fetch_max_acq_rel(Self::CLOSED);
    }

    pub fn is_accepting(&self) -> bool {
        !matches!(self.health(), WarmPipelineHealth::Closed)
    }
}

impl Default for WarmPipelineHealthState {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    use async_trait::async_trait;
    use bytes::Bytes;
    use dashmap::DashMap;
    use tokio::sync::Notify;
    use tokio::sync::mpsc;
    use tokio::time::Instant;
    use tokio_util::sync::CancellationToken;
    use tracing::instrument::WithSubscriber as _;

    use super::{
        ADMISSION_COUNT_MASK, AdaptiveBatchController, AdaptiveFlushMode, AdmissionAcquireResult,
        AlignedPersistedSequenceMap, QueuedWarmCommand, WarmAdmissionTracker, WarmBatchAdmission,
        WarmBatchBudget, WarmGlobalMetrics, WarmPartitionMetrics, WarmPipeline, WarmPipelineConfig,
        WarmPipelineHealthState, WarmReplayCursor, WarmWorkerContext, WarmWriteSequencer,
        acquire_admission_state, active_admission_count, close_admission_state, load_basis_points,
        persist_with_retry, release_admission_state, run_partition_worker, warm_retry_delay,
    };
    use crate::domain::entities::warm_write::{
        WarmWriteCommand, WarmWriteOperation, WarmWriteSequence,
    };
    use crate::domain::ports::warm_batch_sink::WarmBatchSink;
    use crate::shared::error::{KvError, KvResult};

    struct ImmediateSink;

    #[test]
    fn adaptive_batching_is_bounded_and_tracks_queue_pressure() {
        let config = WarmPipelineConfig {
            worker_threads: 1,
            queue_capacity: 16,
            enqueue_timeout_ms: 10,
            persistence_timeout_ms: 10,
            batch_max_ops: 8,
            batch_max_bytes: 800,
            batch_min_ms: 1,
            batch_max_ms: 5,
            max_retries: 0,
            retry_base_ms: 1,
            retry_max_ms: 1,
        };
        let mut controller = AdaptiveBatchController::default();

        let idle = controller.plan(0, 16, config);
        assert_eq!(idle.delay, Duration::from_millis(1));
        assert_eq!(idle.load_basis_points, 0);
        assert_eq!(idle.mode, AdaptiveFlushMode::MinimumLatency);
        controller.observe(1, 1, 0, 16, config);
        assert_eq!(
            controller.plan(0, 16, config).delay,
            Duration::from_millis(1)
        );

        let operation_full = controller.plan(7, 16, config);
        assert_eq!(operation_full.delay, Duration::ZERO);
        assert_eq!(operation_full.mode, AdaptiveFlushMode::ImmediateCapacity);
        let queue_full = controller.plan(
            15,
            16,
            WarmPipelineConfig {
                batch_max_ops: 16,
                ..config
            },
        );
        assert_eq!(queue_full.delay, Duration::ZERO);

        for _ in 0..3 {
            controller.observe(8, 800, 0, 16, config);
        }
        let sustained = controller.plan(0, 16, config);
        assert_eq!(sustained.delay, Duration::from_millis(5));
        assert_eq!(sustained.mode, AdaptiveFlushMode::SustainedLoad);
        assert!(sustained.load_basis_points < 10_000);

        assert_eq!(load_basis_points(usize::MAX, 1), 10_000);
        assert_eq!(load_basis_points(1, 0), 10_000);
    }

    #[async_trait]
    impl WarmBatchSink for ImmediateSink {
        async fn persist_batch(
            &self,
            _partition: usize,
            _commands: &[WarmWriteCommand],
        ) -> KvResult<()> {
            Ok(())
        }

        async fn sync(&self) -> KvResult<()> {
            Ok(())
        }

        fn backend_name(&self) -> &'static str {
            "unit-immediate"
        }
    }

    struct PanicSink {
        entered: Arc<Notify>,
    }

    #[async_trait]
    impl WarmBatchSink for PanicSink {
        async fn persist_batch(
            &self,
            _partition: usize,
            _commands: &[WarmWriteCommand],
        ) -> KvResult<()> {
            self.entered.notify_one();
            panic!("WARM persist panic fixture");
        }

        async fn sync(&self) -> KvResult<()> {
            Ok(())
        }

        fn backend_name(&self) -> &'static str {
            "unit-panic"
        }
    }

    struct HeldSink {
        entered: Arc<Notify>,
        release: Arc<Notify>,
    }

    struct HeldFailSink {
        entered: Arc<Notify>,
        release: Arc<Notify>,
    }

    #[async_trait]
    impl WarmBatchSink for HeldFailSink {
        async fn persist_batch(
            &self,
            _partition: usize,
            _commands: &[WarmWriteCommand],
        ) -> KvResult<()> {
            self.entered.notify_one();
            self.release.notified().await;
            Err(crate::shared::error::KvError::Io(std::io::Error::other(
                "held failure fixture",
            )))
        }

        async fn sync(&self) -> KvResult<()> {
            Ok(())
        }

        fn backend_name(&self) -> &'static str {
            "unit-held-fail"
        }
    }

    async fn run_worker_with_first_command(
        config: WarmPipelineConfig,
        estimated_bytes: usize,
    ) -> WarmPipelineHealthState {
        let (sender, receiver) = mpsc::channel(1);
        let health = Arc::new(WarmPipelineHealthState::new());
        let metrics = Arc::new(WarmGlobalMetrics::new());
        let partition_metrics = Arc::new(WarmPartitionMetrics::new(1));
        let persisted_notify = Arc::new(Notify::new());
        let idle_notify = Arc::new(Notify::new());
        let worker_stop_notify = Arc::new(Notify::new());
        let context = WarmWorkerContext {
            partition: 0,
            config,
            sink: Arc::new(ImmediateSink),
            health: Arc::clone(&health),
            metrics,
            partition_metrics,
            persisted_sequences: Arc::new(AlignedPersistedSequenceMap(DashMap::new())),
            persisted_notify,
            idle_notify,
            worker_stop_notify,
            cancellation: CancellationToken::new(),
        };
        sender
            .send(QueuedWarmCommand {
                command: WarmWriteCommand::new(
                    WarmWriteSequence::new(1).expect("sequence"),
                    Bytes::from_static(b"worker-first"),
                    WarmWriteOperation::Delete,
                )
                .expect("command"),
                estimated_bytes,
                enqueued_at: Instant::now(),
            })
            .await
            .expect("send worker fixture");
        drop(sender);
        let subscriber = tracing_subscriber::fmt()
            .with_test_writer()
            .with_max_level(tracing::Level::TRACE)
            .finish();
        run_partition_worker(receiver, context)
            .with_subscriber(subscriber)
            .await;
        match Arc::try_unwrap(health) {
            Ok(health) => health,
            Err(_) => panic!("worker retained health state"),
        }
    }

    async fn run_failed_worker_event(config: WarmPipelineConfig) -> WarmPipelineHealthState {
        let (sender, receiver) = mpsc::channel(1);
        let health = Arc::new(WarmPipelineHealthState::new());
        let cancellation = CancellationToken::new();
        let release = Arc::new(Notify::new());
        release.notify_one();
        let context = WarmWorkerContext {
            partition: 0,
            config,
            sink: Arc::new(HeldFailSink {
                entered: Arc::new(Notify::new()),
                release,
            }),
            health: Arc::clone(&health),
            metrics: Arc::new(WarmGlobalMetrics::new()),
            partition_metrics: Arc::new(WarmPartitionMetrics::new(1)),
            persisted_sequences: Arc::new(AlignedPersistedSequenceMap(DashMap::new())),
            persisted_notify: Arc::new(Notify::new()),
            idle_notify: Arc::new(Notify::new()),
            worker_stop_notify: Arc::new(Notify::new()),
            cancellation: cancellation.clone(),
        };
        sender
            .send(QueuedWarmCommand {
                command: WarmWriteCommand::new(
                    WarmWriteSequence::new(1).expect("sequence"),
                    Bytes::from_static(b"worker-failure"),
                    WarmWriteOperation::Delete,
                )
                .expect("command"),
                estimated_bytes: 48,
                enqueued_at: Instant::now(),
            })
            .await
            .expect("send failure fixture");
        drop(sender);

        let subscriber = tracing_subscriber::fmt()
            .with_test_writer()
            .with_max_level(tracing::Level::TRACE)
            .finish();
        let worker =
            tokio::spawn(run_partition_worker(receiver, context).with_subscriber(subscriber));
        tokio::time::timeout(Duration::from_secs(1), async {
            while health.health()
                == crate::domain::entities::warm_write::WarmPipelineHealth::Healthy
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("failed worker must degrade");
        cancellation.cancel();
        worker.await.expect("failed worker join");

        match Arc::try_unwrap(health) {
            Ok(health) => health,
            Err(_) => panic!("failed worker retained health state"),
        }
    }

    #[async_trait]
    impl WarmBatchSink for HeldSink {
        async fn persist_batch(
            &self,
            _partition: usize,
            _commands: &[WarmWriteCommand],
        ) -> KvResult<()> {
            self.entered.notify_one();
            self.release.notified().await;
            Ok(())
        }

        async fn sync(&self) -> KvResult<()> {
            Ok(())
        }

        fn backend_name(&self) -> &'static str {
            "unit-held"
        }
    }

    #[test]
    fn sequencer_reports_exhaustion_without_wrapping() {
        let sequencer = WarmWriteSequencer {
            next: std::sync::atomic::AtomicU64::new(u64::MAX),
        };

        assert!(sequencer.next_sequence().is_err());
        assert!(sequencer.next_sequence().is_err());
    }

    #[test]
    fn admission_state_tracks_exact_count_and_terminal_close() {
        let state = AtomicU64::new(0);

        assert_eq!(
            acquire_admission_state(&state),
            AdmissionAcquireResult::Acquired(1)
        );
        assert_eq!(active_admission_count(&state), 1);
        release_admission_state(&state);
        assert_eq!(active_admission_count(&state), 0);

        close_admission_state(&state);
        assert_eq!(
            acquire_admission_state(&state),
            AdmissionAcquireResult::Closed
        );

        let overflow = AtomicU64::new(ADMISSION_COUNT_MASK);
        assert_eq!(
            acquire_admission_state(&overflow),
            AdmissionAcquireResult::Overflow
        );
        let tracker = Arc::new(WarmAdmissionTracker::new(Arc::new(Notify::new()), true));
        tracker.state.store(ADMISSION_COUNT_MASK, Ordering::Relaxed);
        assert!(tracker.acquire().is_err());
    }

    #[test]
    fn defaults_and_zero_sized_batch_admission_are_explicit() {
        let mut budget = WarmBatchBudget::new(1, 8).expect("budget");
        assert!(budget.try_admit(0).is_err());
        assert_eq!(
            budget.try_admit(8).expect("exact batch"),
            WarmBatchAdmission::Accepted
        );
        let mut overflowing_budget = WarmBatchBudget::new(2, usize::MAX).expect("overflow budget");
        assert_eq!(
            overflowing_budget
                .try_admit(usize::MAX)
                .expect("first maximum-sized command"),
            WarmBatchAdmission::Accepted
        );
        assert!(overflowing_budget.try_admit(1).is_err());

        let _ = WarmWriteSequencer::default();
        let replay = WarmReplayCursor::default();
        assert_eq!(replay.last_applied(), None);
        let health = WarmPipelineHealthState::default();
        assert!(health.is_accepting());
    }

    #[tokio::test]
    async fn closed_pipeline_reports_partition_count_and_rejects_both_reservation_modes()
    -> KvResult<()> {
        let pipeline = WarmPipeline::start(
            WarmPipelineConfig {
                worker_threads: 2,
                queue_capacity: 4,
                enqueue_timeout_ms: 10,
                persistence_timeout_ms: 10,
                batch_max_ops: 1,
                batch_max_bytes: 128,
                batch_min_ms: 1,
                batch_max_ms: 1,
                max_retries: 0,
                retry_base_ms: 1,
                retry_max_ms: 1,
            },
            Arc::new(ImmediateSink),
        )?;
        assert_eq!(pipeline.partition_count(), 2);
        assert!(pipeline.try_reserve(b"").is_err());
        assert!(pipeline.reserve(b"").await.is_err());
        assert!(
            pipeline
                .wait_for_sequence(b"", WarmWriteSequence::new(1)?)
                .await
                .is_err()
        );

        let key = Bytes::from_static(b"missing-permit");
        let command = WarmWriteCommand::new(
            WarmWriteSequence::new(1)?,
            key.clone(),
            WarmWriteOperation::Delete,
        )?;
        let mut permit = pipeline.try_reserve(&key)?;
        drop(permit.permit.take());
        assert!(permit.send(command.clone()).is_err());

        let permit = pipeline.try_reserve(&key)?;
        assert!(
            permit
                .send_with_estimate(
                    command.clone(),
                    Err(KvError::InvalidData("injected command-size failure")),
                )
                .is_err()
        );
        assert!(
            pipeline
                .enqueue_with_estimate(
                    command,
                    Err(KvError::InvalidData("injected enqueue-size failure")),
                )
                .await
                .is_err()
        );
        assert!(
            pipeline
                .enqueue(WarmWriteCommand {
                    sequence: WarmWriteSequence::new(2)?,
                    key: Bytes::new(),
                    operation: WarmWriteOperation::Delete,
                })
                .await
                .is_err()
        );
        pipeline.close_admission();
        assert!(pipeline.try_reserve(b"closed").is_err());
        assert!(pipeline.reserve(b"closed").await.is_err());
        assert!(
            pipeline
                .enqueue(WarmWriteCommand::new(
                    WarmWriteSequence::new(3)?,
                    Bytes::from_static(b"closed-enqueue"),
                    WarmWriteOperation::Delete,
                )?)
                .await
                .is_err()
        );
        pipeline.stop_now().await?;
        tokio::time::sleep(Duration::from_millis(1)).await;
        Ok(())
    }

    #[tokio::test]
    async fn worker_stop_timeout_and_join_panic_are_typed() -> KvResult<()> {
        let config = WarmPipelineConfig {
            worker_threads: 1,
            queue_capacity: 2,
            enqueue_timeout_ms: 10,
            persistence_timeout_ms: 100,
            batch_max_ops: 1,
            batch_max_bytes: 128,
            batch_min_ms: 1,
            batch_max_ms: 1,
            max_retries: 0,
            retry_base_ms: 1,
            retry_max_ms: 1,
        };
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let pipeline = WarmPipeline::start(
            config,
            Arc::new(HeldSink {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
            }),
        )?;
        let entered_wait = entered.notified();
        pipeline
            .enqueue(WarmWriteCommand::new(
                WarmWriteSequence::new(1)?,
                Bytes::from_static(b"held"),
                WarmWriteOperation::Delete,
            )?)
            .await?;
        entered_wait.await;
        let error = pipeline
            .stop_workers(Duration::from_millis(1))
            .await
            .expect_err("held worker-stop timeout");
        assert!(error.to_string().contains("worker-stop"));
        release.notify_one();
        pipeline.stop_workers(Duration::from_secs(1)).await?;

        let entered = Arc::new(Notify::new());
        let pipeline = WarmPipeline::start(
            config,
            Arc::new(PanicSink {
                entered: Arc::clone(&entered),
            }),
        )?;
        let entered_wait = entered.notified();
        pipeline
            .enqueue(WarmWriteCommand::new(
                WarmWriteSequence::new(1)?,
                Bytes::from_static(b"panic"),
                WarmWriteOperation::Delete,
            )?)
            .await?;
        entered_wait.await;
        let error = pipeline.stop_now().await.expect_err("panicked worker join");
        assert!(error.to_string().contains("WARM worker join failed"));
        Ok(())
    }

    #[tokio::test]
    async fn reservation_worker_and_cancellation_terminal_paths_are_explicit() -> KvResult<()> {
        let config = WarmPipelineConfig {
            worker_threads: 1,
            queue_capacity: 2,
            enqueue_timeout_ms: 10,
            persistence_timeout_ms: 10,
            batch_max_ops: 2,
            batch_max_bytes: 128,
            batch_min_ms: 1,
            batch_max_ms: 1,
            max_retries: 0,
            retry_base_ms: 1,
            retry_max_ms: 1,
        };

        let pipeline = WarmPipeline::start(config, Arc::new(ImmediateSink))?;
        let permit = pipeline.senders[0]
            .clone()
            .try_reserve_owned()
            .expect("channel permit");
        let admission = pipeline.admission.acquire()?;
        pipeline.health.close();
        assert!(
            pipeline
                .finish_reservation(0, permit, admission, Instant::now())
                .is_err()
        );
        assert!(pipeline.ensure_healthy().is_err());
        pipeline.stop_now().await?;

        for asynchronous in [false, true] {
            let pipeline = WarmPipeline::start(config, Arc::new(ImmediateSink))?;
            for worker in &pipeline.workers {
                worker.abort();
            }
            tokio::task::yield_now().await;
            let result = if asynchronous {
                pipeline.reserve(b"closed-receiver").await.map(drop)
            } else {
                pipeline.try_reserve(b"closed-receiver").map(drop)
            };
            assert!(result.is_err());
            assert!(pipeline.stop_now().await.is_err());
        }

        let pipeline = WarmPipeline::start(config, Arc::new(ImmediateSink))?;
        pipeline.cancel_workers_now();
        assert!(
            pipeline
                .wait_for_sequence(b"cancelled", WarmWriteSequence::new(1)?)
                .await
                .is_err()
        );
        pipeline.stop_workers(Duration::from_secs(1)).await?;

        let batching_pipeline = WarmPipeline::start(
            WarmPipelineConfig {
                batch_min_ms: 1,
                batch_max_ms: 1_000,
                ..config
            },
            Arc::new(ImmediateSink),
        )?;
        batching_pipeline
            .enqueue(WarmWriteCommand::new(
                WarmWriteSequence::new(1)?,
                Bytes::from_static(b"cancel-batching"),
                WarmWriteOperation::Delete,
            )?)
            .await?;
        tokio::time::timeout(Duration::from_secs(1), async {
            while batching_pipeline.metrics().partitions[0].queue_depth != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .map_err(|_| KvError::Message("batching cancellation fixture timed out".into()))?;
        batching_pipeline.cancel_workers_now();
        batching_pipeline
            .stop_workers(Duration::from_secs(1))
            .await?;

        let valid = run_worker_with_first_command(config, 16).await;
        assert_eq!(
            valid.health(),
            crate::domain::entities::warm_write::WarmPipelineHealth::Healthy
        );

        let invalid_budget = run_worker_with_first_command(
            WarmPipelineConfig {
                batch_max_ops: 0,
                ..config
            },
            16,
        )
        .await;
        assert_eq!(
            invalid_budget.health(),
            crate::domain::entities::warm_write::WarmPipelineHealth::Degraded
        );

        let full_budget = run_worker_with_first_command(
            WarmPipelineConfig {
                batch_max_bytes: 1,
                ..config
            },
            2,
        )
        .await;
        assert_eq!(
            full_budget.health(),
            crate::domain::entities::warm_write::WarmPipelineHealth::Degraded
        );

        let invalid_first = run_worker_with_first_command(config, 0).await;
        assert_eq!(
            invalid_first.health(),
            crate::domain::entities::warm_write::WarmPipelineHealth::Degraded
        );
        let failed_worker = run_failed_worker_event(config).await;
        assert_eq!(
            failed_worker.health(),
            crate::domain::entities::warm_write::WarmPipelineHealth::Degraded
        );

        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let pipeline = WarmPipeline::start(
            WarmPipelineConfig {
                batch_max_ops: 1,
                ..config
            },
            Arc::new(HeldFailSink {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
            }),
        )?;
        let entered_wait = entered.notified();
        pipeline
            .enqueue(WarmWriteCommand::new(
                WarmWriteSequence::new(1)?,
                Bytes::from_static(b"cancel-failure"),
                WarmWriteOperation::Delete,
            )?)
            .await?;
        entered_wait.await;
        pipeline.cancel_workers_now();
        release.notify_one();
        pipeline.stop_workers(Duration::from_secs(1)).await?;

        let retry_release = Arc::new(Notify::new());
        retry_release.notify_one();
        let retry_cancellation = CancellationToken::new();
        retry_cancellation.cancel();
        let retry_metrics = WarmGlobalMetrics::new();
        assert!(matches!(
            persist_with_retry(
                0,
                &[WarmWriteCommand::new(
                    WarmWriteSequence::new(1)?,
                    Bytes::from_static(b"retry-cancelled"),
                    WarmWriteOperation::Delete,
                )?],
                48,
                WarmPipelineConfig {
                    max_retries: 1,
                    ..config
                },
                &HeldFailSink {
                    entered: Arc::new(Notify::new()),
                    release: retry_release,
                },
                &retry_metrics,
                retry_cancellation,
            )
            .with_subscriber(
                tracing_subscriber::fmt()
                    .with_test_writer()
                    .with_max_level(tracing::Level::TRACE)
                    .finish(),
            )
            .await,
            Err(KvError::WarmPipelineClosed)
        ));

        assert!(
            WarmPipeline::start(
                WarmPipelineConfig {
                    worker_threads: 0,
                    ..config
                },
                Arc::new(ImmediateSink),
            )
            .is_err()
        );
        assert!(
            warm_retry_delay(
                0,
                1,
                WarmPipelineConfig {
                    retry_base_ms: 0,
                    ..config
                },
            )
            .is_err()
        );
        Ok(())
    }
}

#[cfg(all(test, feature = "loom-tests"))]
mod loom_tests {
    #![cfg_attr(coverage_nightly, coverage(off))]
    use loom::sync::Arc;
    use loom::sync::atomic::{AtomicU8, AtomicU64};
    use loom::thread;

    use super::{
        ADMISSION_CLOSED, AdmissionAcquireResult, HealthAtomicU8, WarmPipelineHealthState,
        acquire_admission_state, active_admission_count, close_admission_state,
        release_admission_state,
    };

    #[test]
    fn close_is_terminal_under_concurrent_degradation() {
        loom::model(|| {
            let state = Arc::new(AtomicU8::new(WarmPipelineHealthState::HEALTHY));
            let closing = Arc::clone(&state);
            let degrading = Arc::clone(&state);

            let close = thread::spawn(move || {
                closing.fetch_max_acq_rel(WarmPipelineHealthState::CLOSED);
            });
            let degrade = thread::spawn(move || {
                degrading.fetch_max_acq_rel(WarmPipelineHealthState::DEGRADED);
            });

            assert!(close.join().is_ok());
            assert!(degrade.join().is_ok());
            assert_eq!(state.load_acquire(), WarmPipelineHealthState::CLOSED);
        });
    }

    #[test]
    fn close_and_reserve_have_no_untracked_interleaving() {
        loom::model(|| {
            let state = Arc::new(AtomicU64::new(0));
            let producer_state = Arc::clone(&state);
            let closer_state = Arc::clone(&state);

            let producer = thread::spawn(move || {
                if matches!(
                    acquire_admission_state(producer_state.as_ref()),
                    AdmissionAcquireResult::Acquired(_)
                ) {
                    release_admission_state(producer_state.as_ref());
                }
            });
            let closer = thread::spawn(move || {
                close_admission_state(closer_state.as_ref());
            });

            assert!(producer.join().is_ok());
            assert!(closer.join().is_ok());
            assert_eq!(active_admission_count(state.as_ref()), 0);
            assert_ne!(
                state.load(loom::sync::atomic::Ordering::Acquire) & ADMISSION_CLOSED,
                0
            );
            assert_eq!(
                acquire_admission_state(state.as_ref()),
                AdmissionAcquireResult::Closed
            );
        });
    }
}
