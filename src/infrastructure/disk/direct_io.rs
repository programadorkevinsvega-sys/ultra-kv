use std::alloc::{Layout, alloc_zeroed, dealloc};
use std::fs::{File, OpenOptions};
use std::mem::ManuallyDrop;
#[cfg(not(miri))]
use std::os::fd::AsRawFd;
#[cfg(miri)]
use std::os::unix::fs::FileExt;
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;
use std::ptr::NonNull;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

#[cfg(not(miri))]
use io_uring::{IoUring, types};
#[cfg(not(miri))]
use io_uring::{opcode, squeue};

use crate::shared::atomic::AlignedAtomicU64;
use crate::shared::error::{KvError, KvResult};
use crate::shared::metrics::{AtomicHistogram, PercentileSnapshot};

const MIN_DIRECT_IO_ALIGNMENT: usize = 512;
const MAX_DIRECT_IO_ALIGNMENT: usize = 64 * 1024;
const MAX_DIRECT_IO_QUEUE_DEPTH: u32 = 32_768;
const MAX_DIRECT_IO_BUFFERS: usize = 4_096;
const MAX_DIRECT_IO_BUFFER_BYTES: usize = 64 * 1024 * 1024;
const MAX_DIRECT_IO_EAGAIN_RETRIES: usize = 64;
#[cfg(not(miri))]
const MAX_WAIT_INTERRUPT_RETRIES: usize = 64;
#[cfg(not(miri))]
const WRITE_USER_DATA: u64 = 1;
#[cfg(not(miri))]
const READ_USER_DATA: u64 = 2;
#[cfg(not(miri))]
const SYNC_USER_DATA: u64 = 3;
#[cfg(not(miri))]
const TRUNCATE_USER_DATA: u64 = 4;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg(not(miri))]
struct RingCompletion {
    user_data: u64,
    result: i32,
}

trait DirectIoRing: Send {
    #[cfg(not(miri))]
    fn push(&mut self, entry: &squeue::Entry) -> Result<(), ()>;
    #[cfg(not(miri))]
    fn submit(&mut self) -> std::io::Result<usize>;
    #[cfg(not(miri))]
    fn next_completion(&mut self) -> Option<RingCompletion>;
    #[cfg(not(miri))]
    fn submit_and_wait(&mut self, want: usize) -> std::io::Result<usize>;
    #[cfg(not(miri))]
    fn cancel(&mut self, user_data: u64) -> std::io::Result<()>;
}

trait DirectIoRingFactory: Send + Sync {
    fn create(&self, queue_depth: u32, operation: &'static str) -> KvResult<Box<dyn DirectIoRing>>;
}

#[cfg(not(miri))]
struct KernelDirectIoRingFactory;

#[cfg(not(miri))]
impl DirectIoRingFactory for KernelDirectIoRingFactory {
    fn create(&self, queue_depth: u32, operation: &'static str) -> KvResult<Box<dyn DirectIoRing>> {
        create_kernel_ring(queue_depth, operation)
    }
}

#[cfg(miri)]
struct MiriDirectIoRingFactory;

#[cfg(miri)]
impl DirectIoRingFactory for MiriDirectIoRingFactory {
    fn create(&self, queue_depth: u32, operation: &'static str) -> KvResult<Box<dyn DirectIoRing>> {
        if queue_depth == 0 || operation.is_empty() {
            return Err(KvError::InvalidData(
                "Miri Direct I/O ring configuration is invalid",
            ));
        }
        Ok(Box::new(MiriDirectIoRing))
    }
}

#[cfg(miri)]
struct MiriDirectIoRing;

#[cfg(miri)]
impl DirectIoRing for MiriDirectIoRing {}

#[cfg(not(miri))]
struct KernelDirectIoRing {
    ring: IoUring,
}

#[cfg(not(miri))]
impl DirectIoRing for KernelDirectIoRing {
    #[cfg(not(miri))]
    fn push(&mut self, entry: &squeue::Entry) -> Result<(), ()> {
        let mut submission = self.ring.submission();
        // SAFETY: callers retain ownership of every file and buffer referenced
        // by the SQE until the corresponding completion has been consumed.
        unsafe { submission.push(entry).map_err(|_| ()) }
    }

    #[cfg(not(miri))]
    fn submit(&mut self) -> std::io::Result<usize> {
        self.ring.submit()
    }

    #[cfg(not(miri))]
    fn next_completion(&mut self) -> Option<RingCompletion> {
        self.ring.completion().next().map(|entry| RingCompletion {
            user_data: entry.user_data(),
            result: entry.result(),
        })
    }

    #[cfg(not(miri))]
    fn submit_and_wait(&mut self, want: usize) -> std::io::Result<usize> {
        self.ring.submit_and_wait(want)
    }

    #[cfg(not(miri))]
    fn cancel(&mut self, user_data: u64) -> std::io::Result<()> {
        self.ring
            .submitter()
            .register_sync_cancel(None, types::CancelBuilder::user_data(user_data))
    }
}

#[cfg(not(miri))]
fn create_kernel_ring(
    queue_depth: u32,
    operation: &'static str,
) -> KvResult<Box<dyn DirectIoRing>> {
    create_kernel_ring_with(queue_depth, operation, IoUring::new, probe_sync_cancel)
}

#[cfg(not(miri))]
fn create_kernel_ring_with(
    queue_depth: u32,
    operation: &'static str,
    create: fn(u32) -> std::io::Result<IoUring>,
    probe: fn(&IoUring) -> KvResult<()>,
) -> KvResult<Box<dyn DirectIoRing>> {
    let ring = create(queue_depth).map_err(|error| direct_io_open_error(operation, error))?;
    probe(&ring)?;
    Ok(Box::new(KernelDirectIoRing { ring }))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DirectIoFallbackPolicy {
    Deny,
    UnsupportedOnly,
}

impl DirectIoFallbackPolicy {
    pub fn parse(value: &str) -> KvResult<Self> {
        match value {
            "deny" => Ok(Self::Deny),
            "unsupported-only" => Ok(Self::UnsupportedOnly),
            _ => Err(KvError::InvalidConfig(
                "direct I/O fallback must be deny or unsupported-only",
            )),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DirectIoConfig {
    pub queue_depth: u32,
    pub alignment: usize,
    pub buffer_count: usize,
    pub buffer_bytes: usize,
    pub max_eagain_retries: usize,
    pub fallback: DirectIoFallbackPolicy,
}

impl DirectIoConfig {
    pub fn validate(self, max_batch_bytes: usize) -> KvResult<Self> {
        if self.queue_depth == 0 || self.queue_depth > MAX_DIRECT_IO_QUEUE_DEPTH {
            return Err(KvError::InvalidConfig(
                "direct I/O queue depth is outside supported bounds",
            ));
        }
        if self.alignment < MIN_DIRECT_IO_ALIGNMENT
            || self.alignment > MAX_DIRECT_IO_ALIGNMENT
            || !self.alignment.is_power_of_two()
        {
            return Err(KvError::InvalidConfig(
                "direct I/O alignment must be a power of two within [512, 65536]",
            ));
        }
        if self.buffer_count == 0 || self.buffer_count > MAX_DIRECT_IO_BUFFERS {
            return Err(KvError::InvalidConfig(
                "direct I/O buffer count is outside supported bounds",
            ));
        }
        if self.buffer_bytes == 0
            || self.buffer_bytes > MAX_DIRECT_IO_BUFFER_BYTES
            || !self.buffer_bytes.is_multiple_of(self.alignment)
        {
            return Err(KvError::InvalidConfig(
                "direct I/O buffer bytes must be aligned and within supported bounds",
            ));
        }
        let required_bytes =
            max_batch_bytes
                .checked_add(self.alignment)
                .ok_or(KvError::InvalidConfig(
                    "direct I/O buffer requirement overflows usize",
                ))?;
        if self.buffer_bytes < required_bytes {
            return Err(KvError::InvalidConfig(
                "direct I/O buffer must fit one WAL batch plus tail alignment",
            ));
        }
        if self.max_eagain_retries > MAX_DIRECT_IO_EAGAIN_RETRIES {
            return Err(KvError::InvalidConfig(
                "direct I/O EAGAIN retries must be within [0, 64]",
            ));
        }
        Ok(self)
    }
}

impl Default for DirectIoConfig {
    fn default() -> Self {
        Self {
            queue_depth: 256,
            alignment: 4_096,
            buffer_count: 4,
            buffer_bytes: 8 * 1024 * 1024 + 4_096,
            max_eagain_retries: 8,
            fallback: DirectIoFallbackPolicy::Deny,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DirectIoMetricsSnapshot {
    pub submissions: u64,
    pub completions: u64,
    pub submitted_bytes: u64,
    pub logical_bytes: u64,
    pub short_writes: u64,
    pub eagain_retries: u64,
    pub queue_full: u64,
    pub cqe_errors: u64,
    pub cancellations: u64,
    pub syncs: u64,
    pub buffers_total: u64,
    pub buffers_free: u64,
    pub buffers_in_use: u64,
    pub buffers_in_use_max: u64,
    pub in_flight: u64,
    pub in_flight_max: u64,
    pub submit_time_total_us: u64,
    pub submit_time_max_us: u64,
    pub completion_time_total_us: u64,
    pub completion_time_max_us: u64,
    pub submit_latency_ns: PercentileSnapshot,
    pub completion_latency_ns: PercentileSnapshot,
}

#[repr(align(64))]
struct DirectIoMetrics {
    submissions: AlignedAtomicU64,
    completions: AlignedAtomicU64,
    submitted_bytes: AlignedAtomicU64,
    logical_bytes: AlignedAtomicU64,
    short_writes: AlignedAtomicU64,
    eagain_retries: AlignedAtomicU64,
    queue_full: AlignedAtomicU64,
    cqe_errors: AlignedAtomicU64,
    cancellations: AlignedAtomicU64,
    syncs: AlignedAtomicU64,
    buffers_in_use: AlignedAtomicU64,
    buffers_in_use_max: AlignedAtomicU64,
    in_flight: AlignedAtomicU64,
    in_flight_max: AlignedAtomicU64,
    submit_time_total_us: AlignedAtomicU64,
    submit_time_max_us: AlignedAtomicU64,
    completion_time_total_us: AlignedAtomicU64,
    completion_time_max_us: AlignedAtomicU64,
    submit_latency_ns: AtomicHistogram,
    completion_latency_ns: AtomicHistogram,
}

impl DirectIoMetrics {
    fn new() -> Self {
        Self {
            submissions: AlignedAtomicU64::new(0),
            completions: AlignedAtomicU64::new(0),
            submitted_bytes: AlignedAtomicU64::new(0),
            logical_bytes: AlignedAtomicU64::new(0),
            short_writes: AlignedAtomicU64::new(0),
            eagain_retries: AlignedAtomicU64::new(0),
            queue_full: AlignedAtomicU64::new(0),
            cqe_errors: AlignedAtomicU64::new(0),
            cancellations: AlignedAtomicU64::new(0),
            syncs: AlignedAtomicU64::new(0),
            buffers_in_use: AlignedAtomicU64::new(0),
            buffers_in_use_max: AlignedAtomicU64::new(0),
            in_flight: AlignedAtomicU64::new(0),
            in_flight_max: AlignedAtomicU64::new(0),
            submit_time_total_us: AlignedAtomicU64::new(0),
            submit_time_max_us: AlignedAtomicU64::new(0),
            completion_time_total_us: AlignedAtomicU64::new(0),
            completion_time_max_us: AlignedAtomicU64::new(0),
            submit_latency_ns: AtomicHistogram::new(),
            completion_latency_ns: AtomicHistogram::new(),
        }
    }
}

struct AlignedBuffer {
    pointer: NonNull<u8>,
    capacity: usize,
    alignment: usize,
}

// SAFETY: AlignedBuffer has unique ownership of its allocation. Moving that
// ownership between threads does not expose aliases, and access requires &mut.
unsafe impl Send for AlignedBuffer {}

impl AlignedBuffer {
    fn new_with_allocator(
        capacity: usize,
        alignment: usize,
        allocator: unsafe fn(Layout) -> *mut u8,
    ) -> KvResult<Self> {
        // SAFETY: AlignedBuffer is private and all construction comes through a
        // validated DirectIoConfig: size is non-zero and alignment is a power of two.
        let layout = unsafe { Layout::from_size_align_unchecked(capacity, alignment) };
        // SAFETY: allocator follows the GlobalAlloc contract for the supplied
        // layout. The returned allocation is owned exclusively by this buffer.
        let pointer = unsafe { allocator(layout) };
        let pointer = NonNull::new(pointer).ok_or(KvError::DirectIoBufferAllocation {
            bytes: capacity,
            alignment,
        })?;
        Ok(Self {
            pointer,
            capacity,
            alignment,
        })
    }

    fn as_mut_slice(&mut self) -> &mut [u8] {
        // SAFETY: pointer addresses a live allocation of exactly capacity bytes,
        // and &mut self guarantees exclusive access for the returned lifetime.
        unsafe { std::slice::from_raw_parts_mut(self.pointer.as_ptr(), self.capacity) }
    }
}

impl Drop for AlignedBuffer {
    fn drop(&mut self) {
        // SAFETY: capacity and alignment are immutable copies of the validated
        // layout used by new_with_allocator.
        let layout = unsafe { Layout::from_size_align_unchecked(self.capacity, self.alignment) };
        // SAFETY: pointer was allocated with this exact layout in AlignedBuffer::new
        // and Drop runs exactly once for the unique owner.
        unsafe { dealloc(self.pointer.as_ptr(), layout) };
    }
}

pub struct AlignedBufferPool {
    buffers: Mutex<Vec<AlignedBuffer>>,
    available: Condvar,
    total: usize,
    buffer_bytes: usize,
    alignment: usize,
    metrics: Option<Arc<DirectIoMetrics>>,
}

impl AlignedBufferPool {
    pub fn new(config: DirectIoConfig) -> KvResult<Arc<Self>> {
        Self::new_with_allocator(config, alloc_zeroed)
    }

    pub(crate) fn new_with_metrics(
        config: DirectIoConfig,
        metrics_enabled: bool,
    ) -> KvResult<Arc<Self>> {
        Self::new_with_allocator_and_metrics(config, alloc_zeroed, metrics_enabled)
    }

    fn new_with_allocator(
        config: DirectIoConfig,
        allocator: unsafe fn(Layout) -> *mut u8,
    ) -> KvResult<Arc<Self>> {
        Self::new_with_allocator_and_metrics(config, allocator, true)
    }

    fn new_with_allocator_and_metrics(
        config: DirectIoConfig,
        allocator: unsafe fn(Layout) -> *mut u8,
        metrics_enabled: bool,
    ) -> KvResult<Arc<Self>> {
        let config = config.validate(0)?;
        let mut buffers = Vec::with_capacity(config.buffer_count);
        for _ in 0..config.buffer_count {
            buffers.push(AlignedBuffer::new_with_allocator(
                config.buffer_bytes,
                config.alignment,
                allocator,
            )?);
        }
        Ok(Arc::new(Self {
            buffers: Mutex::new(buffers),
            available: Condvar::new(),
            total: config.buffer_count,
            buffer_bytes: config.buffer_bytes,
            alignment: config.alignment,
            metrics: metrics_enabled.then(|| Arc::new(DirectIoMetrics::new())),
        }))
    }

    pub fn try_acquire(self: &Arc<Self>) -> KvResult<AlignedBufferLease> {
        let buffer = self
            .buffers
            .lock()
            .map_err(|_| KvError::InvalidData("direct I/O buffer pool mutex poisoned"))?
            .pop()
            .ok_or(KvError::DirectIoBufferPoolExhausted)?;
        if let Some(metrics) = &self.metrics {
            let in_use = metrics.buffers_in_use.inc_and_get();
            metrics.buffers_in_use_max.update_max(in_use);
        }
        Ok(AlignedBufferLease {
            pool: Arc::clone(self),
            buffer: ManuallyDrop::new(buffer),
        })
    }

    pub fn acquire_timeout(self: &Arc<Self>, timeout: Duration) -> KvResult<AlignedBufferLease> {
        let started = Instant::now();
        let mut buffers = self
            .buffers
            .lock()
            .map_err(|_| KvError::InvalidData("direct I/O buffer pool mutex poisoned"))?;
        loop {
            if let Some(buffer) = buffers.pop() {
                drop(buffers);
                if let Some(metrics) = &self.metrics {
                    let in_use = metrics.buffers_in_use.inc_and_get();
                    metrics.buffers_in_use_max.update_max(in_use);
                }
                return Ok(AlignedBufferLease {
                    pool: Arc::clone(self),
                    buffer: ManuallyDrop::new(buffer),
                });
            }
            let remaining = timeout.saturating_sub(started.elapsed());
            if remaining.is_zero() {
                return Err(KvError::DirectIoBufferAcquireTimeout {
                    timeout_ms: timeout.as_millis().min(u128::from(u64::MAX)) as u64,
                });
            }
            let (next, result) = self
                .available
                .wait_timeout(buffers, remaining)
                .map_err(|_| KvError::InvalidData("direct I/O buffer pool mutex poisoned"))?;
            buffers = next;
            if result.timed_out() && buffers.is_empty() {
                return Err(KvError::DirectIoBufferAcquireTimeout {
                    timeout_ms: timeout.as_millis().min(u128::from(u64::MAX)) as u64,
                });
            }
        }
    }

    pub const fn buffer_bytes(&self) -> usize {
        self.buffer_bytes
    }

    pub const fn alignment(&self) -> usize {
        self.alignment
    }

    pub fn free_buffers(&self) -> KvResult<usize> {
        self.buffers
            .lock()
            .map(|buffers| buffers.len())
            .map_err(|_| KvError::InvalidData("direct I/O buffer pool mutex poisoned"))
    }

    #[inline]
    fn record_metrics(&self, update: impl FnOnce(&DirectIoMetrics)) {
        if let Some(metrics) = &self.metrics {
            update(metrics);
        }
    }

    fn release(&self, buffer: AlignedBuffer) {
        match self.buffers.lock() {
            Ok(mut buffers) => {
                buffers.push(buffer);
                self.available.notify_one();
                if let Some(metrics) = &self.metrics {
                    metrics.buffers_in_use.dec_saturating();
                }
            }
            Err(_) => {
                if let Some(metrics) = &self.metrics {
                    metrics.buffers_in_use.dec_saturating();
                }
            }
        }
    }
}

pub struct AlignedBufferLease {
    pool: Arc<AlignedBufferPool>,
    buffer: ManuallyDrop<AlignedBuffer>,
}

impl AlignedBufferLease {
    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        self.buffer.as_mut_slice()
    }

    pub fn pointer_alignment(&self) -> usize {
        self.buffer.pointer.as_ptr() as usize % self.pool.alignment
    }
}

impl Drop for AlignedBufferLease {
    fn drop(&mut self) {
        // SAFETY: Drop runs once and buffer remains initialized until this take.
        let buffer = unsafe { ManuallyDrop::take(&mut self.buffer) };
        self.pool.release(buffer);
    }
}

pub struct DirectIoWriter {
    file: File,
    #[cfg(not(miri))]
    ring: Option<Box<dyn DirectIoRing>>,
    #[cfg(not(miri))]
    ring_factory: Arc<dyn DirectIoRingFactory>,
    #[cfg(not(miri))]
    cancel_failure: fn() -> !,
    config: DirectIoConfig,
    pool: Arc<AlignedBufferPool>,
    tail: Vec<u8>,
    tail_block_offset: Option<u64>,
    logical_end: u64,
}

impl DirectIoWriter {
    pub fn open(path: &Path, config: DirectIoConfig, logical_end: u64) -> KvResult<Self> {
        #[cfg(not(miri))]
        {
            Self::open_with_resources(
                path,
                config,
                logical_end,
                Arc::new(KernelDirectIoRingFactory),
                alloc_zeroed,
                true,
            )
        }
        #[cfg(miri)]
        {
            Self::open_with_resources(
                path,
                config,
                logical_end,
                Arc::new(MiriDirectIoRingFactory),
                alloc_zeroed,
                false,
            )
        }
    }

    pub(crate) fn open_without_metrics(
        path: &Path,
        config: DirectIoConfig,
        logical_end: u64,
    ) -> KvResult<Self> {
        #[cfg(not(miri))]
        {
            Self::open_with_resources_and_metrics(
                path,
                config,
                logical_end,
                Arc::new(KernelDirectIoRingFactory),
                alloc_zeroed,
                false,
                true,
            )
        }
        #[cfg(miri)]
        {
            Self::open_with_resources_and_metrics(
                path,
                config,
                logical_end,
                Arc::new(MiriDirectIoRingFactory),
                alloc_zeroed,
                false,
                false,
            )
        }
    }

    fn open_with_resources(
        path: &Path,
        config: DirectIoConfig,
        logical_end: u64,
        ring_factory: Arc<dyn DirectIoRingFactory>,
        allocator: unsafe fn(Layout) -> *mut u8,
        direct_io: bool,
    ) -> KvResult<Self> {
        Self::open_with_resources_and_metrics(
            path,
            config,
            logical_end,
            ring_factory,
            allocator,
            true,
            direct_io,
        )
    }

    fn open_with_resources_and_metrics(
        path: &Path,
        config: DirectIoConfig,
        logical_end: u64,
        ring_factory: Arc<dyn DirectIoRingFactory>,
        allocator: unsafe fn(Layout) -> *mut u8,
        metrics_enabled: bool,
        direct_io: bool,
    ) -> KvResult<Self> {
        let config = config.validate(0)?;
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .custom_flags(libc::O_CLOEXEC | if direct_io { libc::O_DIRECT } else { 0 })
            .open(path)
            .map_err(|error| direct_io_open_error("open direct-I/O backing file", error))?;
        #[cfg(not(miri))]
        let ring = Some(ring_factory.create(config.queue_depth, "create io_uring")?);
        #[cfg(miri)]
        std::mem::drop(ring_factory.create(config.queue_depth, "model direct I/O")?);
        let pool =
            AlignedBufferPool::new_with_allocator_and_metrics(config, allocator, metrics_enabled)?;
        let mut writer = Self {
            file,
            #[cfg(not(miri))]
            ring,
            #[cfg(not(miri))]
            ring_factory,
            #[cfg(not(miri))]
            cancel_failure: std::process::abort,
            config,
            pool,
            tail: vec![0; config.alignment],
            tail_block_offset: None,
            logical_end,
        };
        writer.reload_tail()?;
        Ok(writer)
    }

    pub fn reopen(&mut self, path: &Path, logical_end: u64) -> KvResult<()> {
        let mut options = OpenOptions::new();
        options.create(true).read(true).write(true).truncate(false);
        #[cfg(miri)]
        options.custom_flags(libc::O_CLOEXEC);
        #[cfg(not(miri))]
        options.custom_flags(libc::O_DIRECT | libc::O_CLOEXEC);
        let file = options
            .open(path)
            .map_err(|error| direct_io_open_error("reopen direct-I/O file", error))?;
        self.file = file;
        self.logical_end = logical_end;
        self.reload_tail()
    }

    pub fn write_with(
        &mut self,
        logical_offset: u64,
        payload_len: usize,
        encode: &mut dyn FnMut(&mut [u8]) -> KvResult<()>,
    ) -> KvResult<()> {
        if payload_len == 0 {
            return Err(KvError::InvalidData("direct I/O payload must not be empty"));
        }
        if logical_offset != self.logical_end {
            return Err(KvError::DirectIoLogicalOffsetMismatch {
                expected: self.logical_end,
                actual: logical_offset,
            });
        }
        let alignment = self.config.alignment;
        let alignment_u64 = alignment as u64;
        let block_offset = logical_offset / alignment_u64 * alignment_u64;
        // The difference is strictly less than alignment, which is validated
        // to fit usize.
        let prefix = (logical_offset - block_offset) as usize;
        let unaligned_len = prefix
            .checked_add(payload_len)
            .ok_or(KvError::InvalidData("direct I/O request length overflow"))?;
        let io_len = align_up(unaligned_len, alignment)?;
        if io_len > self.pool.buffer_bytes() {
            return Err(KvError::DirectIoBufferTooSmall {
                required: io_len,
                available: self.pool.buffer_bytes(),
            });
        }
        let logical_end = logical_offset
            .checked_add(payload_len as u64)
            .ok_or(KvError::InvalidData("direct I/O logical offset overflow"))?;

        let mut lease = self.pool.try_acquire()?;
        let buffer = &mut lease.as_mut_slice()[..io_len];
        buffer.fill(0);
        if prefix > 0 {
            if self.tail_block_offset == Some(block_offset) {
                buffer[..prefix].copy_from_slice(&self.tail[..prefix]);
            } else {
                self.read_tail(block_offset, &mut buffer[..alignment], prefix)?;
            }
        }
        encode(&mut buffer[prefix..prefix + payload_len])?;

        if let Err(error) = self.write_all(block_offset, buffer) {
            let _ = self.truncate(logical_offset);
            return Err(error);
        }
        let final_block_offset = (logical_end - 1) / alignment_u64 * alignment_u64;
        // Both offsets delimit the current bounded I/O buffer.
        let final_block_start = (final_block_offset - block_offset) as usize;
        self.tail
            .copy_from_slice(&buffer[final_block_start..final_block_start + alignment]);
        self.tail_block_offset = Some(final_block_offset);
        self.logical_end = logical_end;
        self.pool
            .record_metrics(|metrics| metrics.logical_bytes.inc_by(payload_len as u64));
        Ok(())
    }

    pub fn sync(&mut self) -> KvResult<()> {
        #[cfg(miri)]
        self.file.sync_data().map_err(KvError::Io)?;
        #[cfg(not(miri))]
        {
            let entry = opcode::Fsync::new(types::Fd(self.file.as_raw_fd()))
                .flags(types::FsyncFlags::DATASYNC)
                .build()
                .user_data(SYNC_USER_DATA);
            let result = self.submit_one(entry, "fsync")?;
            if result != 0 {
                self.pool.record_metrics(|metrics| metrics.cqe_errors.inc());
                return Err(KvError::DirectIoUnexpectedCompletion {
                    operation: "fsync",
                    result,
                });
            }
        }
        self.pool.record_metrics(|metrics| metrics.syncs.inc());
        Ok(())
    }

    pub fn finalize(&mut self) -> KvResult<()> {
        self.truncate(self.logical_end)?;
        self.sync()
    }

    pub fn metrics(&self) -> DirectIoMetricsSnapshot {
        let Some(metrics) = self.pool.metrics.as_deref() else {
            return DirectIoMetricsSnapshot::default();
        };
        let buffers_in_use = metrics.buffers_in_use.get();
        DirectIoMetricsSnapshot {
            submissions: metrics.submissions.get(),
            completions: metrics.completions.get(),
            submitted_bytes: metrics.submitted_bytes.get(),
            logical_bytes: metrics.logical_bytes.get(),
            short_writes: metrics.short_writes.get(),
            eagain_retries: metrics.eagain_retries.get(),
            queue_full: metrics.queue_full.get(),
            cqe_errors: metrics.cqe_errors.get(),
            cancellations: metrics.cancellations.get(),
            syncs: metrics.syncs.get(),
            buffers_total: self.pool.total as u64,
            buffers_free: (self.pool.total as u64).saturating_sub(buffers_in_use),
            buffers_in_use,
            buffers_in_use_max: metrics.buffers_in_use_max.get(),
            in_flight: metrics.in_flight.get(),
            in_flight_max: metrics.in_flight_max.get(),
            submit_time_total_us: metrics.submit_time_total_us.get(),
            submit_time_max_us: metrics.submit_time_max_us.get(),
            completion_time_total_us: metrics.completion_time_total_us.get(),
            completion_time_max_us: metrics.completion_time_max_us.get(),
            submit_latency_ns: metrics.submit_latency_ns.snapshot(),
            completion_latency_ns: metrics.completion_latency_ns.snapshot(),
        }
    }

    pub const fn logical_end(&self) -> u64 {
        self.logical_end
    }

    fn read_tail(&mut self, offset: u64, buffer: &mut [u8], required: usize) -> KvResult<()> {
        #[cfg(miri)]
        let completed = self.file.read_at(buffer, offset).map_err(KvError::Io)?;
        #[cfg(not(miri))]
        let completed = {
            // DirectIoConfig caps buffers at 64 MiB, below u32::MAX.
            let len = buffer.len() as u32;
            let entry =
                opcode::Read::new(types::Fd(self.file.as_raw_fd()), buffer.as_mut_ptr(), len)
                    .offset(offset)
                    .build()
                    .user_data(READ_USER_DATA);
            let result = self.submit_with_eagain(entry, "read")?;
            // submit_with_eagain rejects negative completions other than EAGAIN.
            result as usize
        };
        if completed < required {
            return Err(KvError::DirectIoShortRead {
                required,
                completed,
            });
        }
        Ok(())
    }

    fn reload_tail(&mut self) -> KvResult<()> {
        self.tail.fill(0);
        self.tail_block_offset = None;
        if self.logical_end == 0 {
            return Ok(());
        }
        let alignment_u64 = self.config.alignment as u64;
        let block_offset = (self.logical_end - 1) / alignment_u64 * alignment_u64;
        // The tail length is at most one validated alignment block.
        let required = (self.logical_end - block_offset) as usize;
        let mut lease = self.pool.try_acquire()?;
        let buffer = &mut lease.as_mut_slice()[..self.config.alignment];
        buffer.fill(0);
        self.read_tail(block_offset, buffer, required)?;
        self.tail.copy_from_slice(buffer);
        self.tail_block_offset = Some(block_offset);
        Ok(())
    }

    fn write_all(&mut self, offset: u64, buffer: &[u8]) -> KvResult<()> {
        #[cfg(miri)]
        {
            let mut completed = 0usize;
            while completed < buffer.len() {
                let remaining = &buffer[completed..];
                let current_offset = offset + completed as u64;
                let written = self
                    .file
                    .write_at(remaining, current_offset)
                    .map_err(KvError::Io)?;
                if written == 0 {
                    return Err(KvError::DirectIoUnexpectedCompletion {
                        operation: "write",
                        result: 0,
                    });
                }
                completed += written;
            }
            self.pool
                .record_metrics(|metrics| metrics.submitted_bytes.inc_by(buffer.len() as u64));
        }
        #[cfg(not(miri))]
        {
            let mut completed = 0usize;
            while completed < buffer.len() {
                let remaining = &buffer[completed..];
                // DirectIoConfig caps buffers at 64 MiB, below u32::MAX.
                let len = remaining.len() as u32;
                // write_with validates logical_end before entering this loop.
                let current_offset = offset + completed as u64;
                let entry =
                    opcode::Write::new(types::Fd(self.file.as_raw_fd()), remaining.as_ptr(), len)
                        .offset(current_offset)
                        .build()
                        .user_data(WRITE_USER_DATA);
                let result = self.submit_with_eagain(entry, "write")?;
                let written =
                    validate_write_progress(result, remaining.len(), self.config.alignment)?;
                if written < remaining.len() {
                    self.pool
                        .record_metrics(|metrics| metrics.short_writes.inc());
                }
                completed += written;
                self.pool
                    .record_metrics(|metrics| metrics.submitted_bytes.inc_by(written as u64));
            }
        }
        Ok(())
    }

    fn truncate(&mut self, len: u64) -> KvResult<()> {
        #[cfg(miri)]
        self.file.set_len(len).map_err(KvError::Io)?;
        #[cfg(not(miri))]
        {
            let entry = opcode::Ftruncate::new(types::Fd(self.file.as_raw_fd()), len)
                .build()
                .user_data(TRUNCATE_USER_DATA);
            let result = self.submit_one(entry, "ftruncate")?;
            if result != 0 {
                self.pool.record_metrics(|metrics| metrics.cqe_errors.inc());
                return Err(KvError::DirectIoUnexpectedCompletion {
                    operation: "ftruncate",
                    result,
                });
            }
        }
        Ok(())
    }

    #[cfg(not(miri))]
    fn submit_with_eagain(
        &mut self,
        entry: squeue::Entry,
        operation: &'static str,
    ) -> KvResult<i32> {
        let mut retries = 0usize;
        loop {
            let result = self.submit_one(entry.clone(), operation)?;
            match classify_eagain(result, operation, retries, self.config.max_eagain_retries)? {
                EagainAction::Complete(result) => return Ok(result),
                EagainAction::Retry => {
                    retries += 1;
                    self.pool
                        .record_metrics(|metrics| metrics.eagain_retries.inc());
                }
            }
        }
    }

    #[cfg(not(miri))]
    fn submit_one(&mut self, entry: squeue::Entry, operation: &'static str) -> KvResult<i32> {
        let user_data = entry.get_user_data();
        let operation_span = tracing::debug_span!("io_uring.operation", operation, user_data);
        let _operation_guard = operation_span.enter();
        let submit_started = self.pool.metrics.is_some().then(Instant::now);
        let submission = {
            let Some(ring) = self.ring.as_mut() else {
                return Err(KvError::DirectIoRingUnavailable { operation });
            };
            ring.push(&entry).map_err(|()| {
                self.pool.record_metrics(|metrics| metrics.queue_full.inc());
                KvError::DirectIoSubmissionQueueFull
            })?;
            ring.submit()
        };
        match submission {
            Ok(0) => {
                self.reset_ring(operation)?;
                return Err(KvError::DirectIoMissingSubmission { operation });
            }
            Ok(_) => {}
            Err(error) => {
                // A failed io_uring_enter did not publish this SQE. Replacing
                // the ring discards it before the caller-owned buffer is reused.
                self.reset_ring(operation)?;
                return Err(KvError::DirectIoSubmit {
                    operation,
                    source: error,
                });
            }
        }
        self.pool.record_metrics(|metrics| {
            metrics.submissions.inc();
            let in_flight = metrics.in_flight.inc_and_get();
            metrics.in_flight_max.update_max(in_flight);
        });
        if let Some(submit_started) = submit_started {
            let submit_elapsed = submit_started.elapsed();
            let submit_us = submit_elapsed.as_micros() as u64;
            self.pool.record_metrics(|metrics| {
                metrics.submit_time_total_us.inc_by(submit_us);
                metrics.submit_time_max_us.update_max(submit_us);
                metrics
                    .submit_latency_ns
                    .observe(duration_ns(submit_elapsed));
            });
        }

        let completion_started = self.pool.metrics.is_some().then(Instant::now);
        let completion = match self.wait_for_completion(entry.get_user_data(), operation) {
            Ok(completion) => completion,
            Err(error) => {
                self.pool
                    .record_metrics(|metrics| metrics.in_flight.dec_saturating());
                return Err(error);
            }
        };
        self.pool
            .record_metrics(|metrics| metrics.in_flight.dec_saturating());
        if completion.user_data != entry.get_user_data() {
            self.pool.record_metrics(|metrics| metrics.cqe_errors.inc());
            return Err(KvError::DirectIoCompletionMismatch {
                expected: entry.get_user_data(),
                actual: completion.user_data,
            });
        }
        self.pool
            .record_metrics(|metrics| metrics.completions.inc());
        if let Some(completion_started) = completion_started {
            let completion_elapsed = completion_started.elapsed();
            let completion_us = completion_elapsed.as_micros() as u64;
            self.pool.record_metrics(|metrics| {
                metrics.completion_time_total_us.inc_by(completion_us);
                metrics.completion_time_max_us.update_max(completion_us);
                metrics
                    .completion_latency_ns
                    .observe(duration_ns(completion_elapsed));
            });
        }

        classify_cqe_result(completion.result, operation).inspect_err(|_error| {
            self.pool.record_metrics(|metrics| metrics.cqe_errors.inc());
        })
    }

    #[cfg(not(miri))]
    fn wait_for_completion(
        &mut self,
        user_data: u64,
        operation: &'static str,
    ) -> KvResult<RingCompletion> {
        let mut interrupted = 0usize;
        loop {
            let Some(ring) = self.ring.as_mut() else {
                return Err(KvError::DirectIoRingUnavailable { operation });
            };
            if let Some(completion) = ring.next_completion() {
                return Ok(completion);
            }
            match ring.submit_and_wait(1) {
                Ok(_) => {}
                Err(error)
                    if is_transient_wait_error(&error)
                        && interrupted < MAX_WAIT_INTERRUPT_RETRIES =>
                {
                    interrupted += 1;
                }
                Err(error) => {
                    self.cancel_in_flight(user_data, operation)?;
                    return Err(KvError::DirectIoWaitCancelled {
                        operation,
                        source: error,
                    });
                }
            }
        }
    }

    #[cfg(not(miri))]
    fn cancel_in_flight(&mut self, user_data: u64, operation: &'static str) -> KvResult<()> {
        self.pool
            .record_metrics(|metrics| metrics.cancellations.inc());
        let mut interrupted = 0usize;
        let mut recovery_failures = 0usize;
        loop {
            let Some(ring) = self.ring.as_mut() else {
                return Err(KvError::DirectIoRingUnavailable { operation });
            };
            match ring.cancel(user_data) {
                Ok(()) => break,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => break,
                Err(error)
                    if is_transient_wait_error(&error)
                        && interrupted < MAX_WAIT_INTERRUPT_RETRIES =>
                {
                    interrupted += 1;
                }
                Err(error) => {
                    // Never return while the kernel may still own a pointer to
                    // the caller's buffer. The startup probe guarantees this
                    // operation exists; retrying also converges to NotFound if
                    // the request completes before cancellation is registered.
                    recovery_failures += 1;
                    if recovery_failures >= MAX_WAIT_INTERRUPT_RETRIES {
                        tracing::error!(
                            operation,
                            user_data,
                            error = %error,
                            "io_uring sync cancellation could not establish buffer ownership; aborting"
                        );
                        (self.cancel_failure)();
                    }
                    std::thread::sleep(std::time::Duration::from_millis(1));
                }
            }
        }

        // register_sync_cancel returns only after the matched operation no
        // longer references its buffer. A fresh ring prevents a late cancel
        // CQE from being mistaken for the next synchronous operation.
        self.reset_ring(operation)
    }

    #[cfg(not(miri))]
    fn reset_ring(&mut self, operation: &'static str) -> KvResult<()> {
        // Drop the old ring first. This discards any SQE that was never
        // submitted and prevents a later call from publishing stale pointers.
        self.ring.take();
        let ring = self
            .ring_factory
            .create(self.config.queue_depth, operation)
            .map_err(|error| match error {
                KvError::Io(source) => KvError::DirectIoRingRecovery { operation, source },
                other => other,
            })?;
        self.ring = Some(ring);
        Ok(())
    }
}

#[cfg(not(miri))]
fn duration_ns(duration: std::time::Duration) -> u64 {
    duration.as_nanos().min(u128::from(u64::MAX)) as u64
}

#[cfg(not(miri))]
fn is_transient_wait_error(error: &std::io::Error) -> bool {
    matches!(
        error.kind(),
        std::io::ErrorKind::Interrupted | std::io::ErrorKind::WouldBlock
    )
}

#[cfg(not(miri))]
fn probe_sync_cancel(ring: &IoUring) -> KvResult<()> {
    classify_sync_cancel_probe(
        ring.submitter()
            .register_sync_cancel(None, types::CancelBuilder::user_data(u64::MAX)),
    )
}

#[cfg(not(miri))]
fn classify_sync_cancel_probe(result: std::io::Result<()>) -> KvResult<()> {
    match result {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(direct_io_open_error("probe io_uring sync cancel", error)),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg(not(miri))]
enum EagainAction {
    Complete(i32),
    Retry,
}

#[cfg(not(miri))]
fn classify_eagain(
    result: i32,
    operation: &'static str,
    retries: usize,
    max_retries: usize,
) -> KvResult<EagainAction> {
    if result != -libc::EAGAIN {
        return Ok(EagainAction::Complete(result));
    }
    if retries >= max_retries {
        return Err(KvError::DirectIoEagainExhausted { operation, retries });
    }
    Ok(EagainAction::Retry)
}

#[cfg(not(miri))]
fn classify_cqe_result(result: i32, operation: &'static str) -> KvResult<i32> {
    if result < 0 && result != -libc::EAGAIN {
        return Err(KvError::DirectIoCompletion {
            operation,
            errno: -result,
        });
    }
    Ok(result)
}

#[cfg(not(miri))]
fn validate_write_progress(result: i32, remaining: usize, alignment: usize) -> KvResult<usize> {
    let written = usize::try_from(result)
        .map_err(|_| KvError::InvalidData("direct I/O write completion is negative"))?;
    if written == 0 || written > remaining {
        return Err(KvError::DirectIoUnexpectedCompletion {
            operation: "write",
            result,
        });
    }
    if written < remaining && !written.is_multiple_of(alignment) {
        return Err(KvError::DirectIoUnalignedShortWrite {
            completed: written,
            alignment,
        });
    }
    Ok(written)
}

fn align_up(value: usize, alignment: usize) -> KvResult<usize> {
    value
        .checked_add(alignment - 1)
        .map(|value| value & !(alignment - 1))
        .ok_or(KvError::InvalidData("direct I/O alignment overflow"))
}

fn direct_io_open_error(operation: &'static str, error: std::io::Error) -> KvError {
    match error.raw_os_error() {
        Some(errno)
            if matches!(
                errno,
                libc::EINVAL | libc::EOPNOTSUPP | libc::ENOSYS | libc::EPERM
            ) =>
        {
            KvError::DirectIoUnsupported { operation, errno }
        }
        _ => KvError::Io(error),
    }
}

pub fn is_direct_io_unsupported(error: &KvError) -> bool {
    matches!(error, KvError::DirectIoUnsupported { .. })
}

#[cfg(all(test, not(miri)))]
mod tests {
    use std::collections::VecDeque;
    use std::fs::OpenOptions;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use io_uring::squeue;
    use tempfile::{TempDir, tempdir};

    use crate::KvError;

    use super::{
        AlignedBufferPool, DirectIoConfig, DirectIoFallbackPolicy, DirectIoRing,
        DirectIoRingFactory, DirectIoWriter, EagainAction, RingCompletion, align_up,
        classify_cqe_result, classify_eagain, classify_sync_cancel_probe, create_kernel_ring,
        create_kernel_ring_with, direct_io_open_error, is_direct_io_unsupported,
        is_transient_wait_error, validate_write_progress,
    };

    #[derive(Default)]
    struct ScriptedRing {
        pushes: VecDeque<Result<(), ()>>,
        submits: VecDeque<std::io::Result<usize>>,
        completions: VecDeque<Option<RingCompletion>>,
        waits: VecDeque<std::io::Result<usize>>,
        cancellations: VecDeque<std::io::Result<()>>,
    }

    #[cfg_attr(coverage_nightly, coverage(off))]
    impl DirectIoRing for ScriptedRing {
        fn push(&mut self, _entry: &squeue::Entry) -> Result<(), ()> {
            self.pushes.pop_front().unwrap_or(Ok(()))
        }

        fn submit(&mut self) -> std::io::Result<usize> {
            self.submits.pop_front().unwrap_or(Ok(1))
        }

        fn next_completion(&mut self) -> Option<RingCompletion> {
            self.completions.pop_front().flatten()
        }

        fn submit_and_wait(&mut self, _want: usize) -> std::io::Result<usize> {
            self.waits.pop_front().unwrap_or(Ok(1))
        }

        fn cancel(&mut self, _user_data: u64) -> std::io::Result<()> {
            self.cancellations.pop_front().unwrap_or(Ok(()))
        }
    }

    #[derive(Default)]
    struct ScriptedRingFactory {
        results: Mutex<VecDeque<super::KvResult<Box<dyn DirectIoRing>>>>,
    }

    #[cfg_attr(coverage_nightly, coverage(off))]
    impl DirectIoRingFactory for ScriptedRingFactory {
        fn create(
            &self,
            _queue_depth: u32,
            _operation: &'static str,
        ) -> super::KvResult<Box<dyn DirectIoRing>> {
            self.results
                .lock()
                .expect("scripted ring factory lock")
                .pop_front()
                .unwrap_or_else(|| Ok(Box::new(ScriptedRing::default())))
        }
    }

    #[cfg_attr(coverage_nightly, coverage(off))]
    fn panic_after_cancel_failure() -> ! {
        panic!("injected terminal cancellation failure")
    }

    #[cfg_attr(coverage_nightly, coverage(off))]
    fn scripted_writer(
        ring: Option<ScriptedRing>,
        logical_end: u64,
        max_eagain_retries: usize,
    ) -> Result<(DirectIoWriter, TempDir), Box<dyn std::error::Error>> {
        let directory = tempdir()?;
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(true)
            .open(directory.path().join("scripted-direct.fixture"))?;
        let config = DirectIoConfig {
            queue_depth: 2,
            alignment: 512,
            buffer_count: 1,
            buffer_bytes: 1_024,
            max_eagain_retries,
            fallback: DirectIoFallbackPolicy::Deny,
        };
        let pool = AlignedBufferPool::new(config)?;
        Ok((
            DirectIoWriter {
                file,
                ring: ring.map(|ring| Box::new(ring) as Box<dyn DirectIoRing>),
                ring_factory: Arc::new(ScriptedRingFactory::default()),
                cancel_failure: std::process::abort,
                config,
                pool,
                tail: vec![0; config.alignment],
                tail_block_offset: None,
                logical_end,
            },
            directory,
        ))
    }

    #[test]
    #[cfg_attr(coverage_nightly, coverage(off))]
    fn aligned_pool_preserves_alignment_and_returns_capacity() {
        let config = DirectIoConfig {
            queue_depth: 8,
            alignment: 4_096,
            buffer_count: 2,
            buffer_bytes: 8_192,
            max_eagain_retries: 2,
            fallback: DirectIoFallbackPolicy::Deny,
        };
        let pool = AlignedBufferPool::new(config).expect("pool");
        assert_eq!(pool.alignment(), 4_096);
        assert_eq!(pool.buffer_bytes(), 8_192);
        assert_eq!(pool.free_buffers().expect("free"), 2);
        {
            let lease = pool.try_acquire().expect("lease");
            assert_eq!(lease.pointer_alignment(), 0);
            assert_eq!(pool.free_buffers().expect("free"), 1);
        }
        assert_eq!(pool.free_buffers().expect("free"), 2);
    }

    #[test]
    #[cfg_attr(coverage_nightly, coverage(off))]
    fn aligned_pool_exhaustion_is_typed_and_capacity_never_grows() {
        let config = DirectIoConfig {
            queue_depth: 8,
            alignment: 4_096,
            buffer_count: 2,
            buffer_bytes: 8_192,
            max_eagain_retries: 2,
            fallback: DirectIoFallbackPolicy::Deny,
        };
        let pool = AlignedBufferPool::new(config).expect("pool");
        let first = pool.try_acquire().expect("first");
        let second = pool.try_acquire().expect("second");
        assert!(matches!(
            pool.try_acquire(),
            Err(KvError::DirectIoBufferPoolExhausted)
        ));
        drop(first);
        drop(second);
        assert_eq!(pool.free_buffers().expect("free"), 2);
    }

    #[test]
    #[cfg_attr(coverage_nightly, coverage(off))]
    fn aligned_pool_wait_is_bounded_and_release_restores_capacity() {
        let pool = AlignedBufferPool::new(DirectIoConfig {
            queue_depth: 2,
            alignment: 512,
            buffer_count: 1,
            buffer_bytes: 1_024,
            max_eagain_retries: 0,
            fallback: DirectIoFallbackPolicy::Deny,
        })
        .expect("pool");
        let held = pool.try_acquire().expect("held");
        assert!(matches!(
            pool.acquire_timeout(Duration::from_millis(1)),
            Err(KvError::DirectIoBufferAcquireTimeout { timeout_ms: 1 })
        ));
        drop(held);
        let returned = pool
            .acquire_timeout(Duration::from_millis(10))
            .expect("returned buffer");
        assert_eq!(returned.pointer_alignment(), 0);
        drop(returned);
        assert_eq!(pool.free_buffers().expect("free"), 1);
    }

    #[test]
    #[cfg_attr(coverage_nightly, coverage(off))]
    fn alignment_rounding_is_exact_and_checked() {
        assert_eq!(align_up(1, 4_096).expect("align"), 4_096);
        assert_eq!(align_up(4_096, 4_096).expect("align"), 4_096);
        assert_eq!(align_up(4_097, 4_096).expect("align"), 8_192);
        assert!(align_up(usize::MAX, 4_096).is_err());
    }

    #[test]
    #[cfg_attr(coverage_nightly, coverage(off))]
    fn direct_config_rejects_every_unbounded_resource() {
        let valid = DirectIoConfig {
            queue_depth: 8,
            alignment: 4_096,
            buffer_count: 2,
            buffer_bytes: 12_288,
            max_eagain_retries: 2,
            fallback: DirectIoFallbackPolicy::Deny,
        };
        assert!(valid.validate(8_192).is_ok());
        let defaults = DirectIoConfig::default();
        assert_eq!(defaults.queue_depth, 256);
        for queue_depth in [0, super::MAX_DIRECT_IO_QUEUE_DEPTH + 1] {
            assert!(
                DirectIoConfig {
                    queue_depth,
                    ..valid
                }
                .validate(8_192)
                .is_err()
            );
        }
        for alignment in [256, super::MAX_DIRECT_IO_ALIGNMENT * 2, 1_000] {
            assert!(
                DirectIoConfig { alignment, ..valid }
                    .validate(8_192)
                    .is_err()
            );
        }
        for buffer_count in [0, super::MAX_DIRECT_IO_BUFFERS + 1] {
            assert!(
                DirectIoConfig {
                    buffer_count,
                    ..valid
                }
                .validate(8_192)
                .is_err()
            );
        }
        assert!(
            DirectIoConfig {
                buffer_bytes: 8_192,
                ..valid
            }
            .validate(8_192)
            .is_err()
        );
        for buffer_bytes in [0, 1, 12_289, 64 * 1024 * 1024 + 4_096] {
            assert!(
                DirectIoConfig {
                    buffer_bytes,
                    ..valid
                }
                .validate(8_192)
                .is_err()
            );
        }
        assert!(valid.validate(usize::MAX).is_err());
        assert!(
            DirectIoConfig {
                max_eagain_retries: 65,
                ..valid
            }
            .validate(8_192)
            .is_err()
        );
    }

    #[test]
    #[cfg_attr(coverage_nightly, coverage(off))]
    fn aligned_short_write_can_continue_but_unaligned_progress_is_rejected() {
        assert_eq!(
            validate_write_progress(4_096, 8_192, 4_096).expect("aligned short write"),
            4_096
        );
        assert!(matches!(
            validate_write_progress(2_048, 8_192, 4_096),
            Err(KvError::DirectIoUnalignedShortWrite { .. })
        ));
        assert!(validate_write_progress(0, 8_192, 4_096).is_err());
        assert!(validate_write_progress(-1, 8_192, 4_096).is_err());
        assert!(validate_write_progress(12_288, 8_192, 4_096).is_err());
    }

    #[test]
    #[cfg_attr(coverage_nightly, coverage(off))]
    fn eagain_retry_budget_and_cqe_errno_are_typed() {
        assert_eq!(
            classify_eagain(-libc::EAGAIN, "write", 0, 2).expect("retry"),
            EagainAction::Retry
        );
        assert!(matches!(
            classify_eagain(-libc::EAGAIN, "write", 2, 2),
            Err(KvError::DirectIoEagainExhausted {
                operation: "write",
                retries: 2
            })
        ));
        assert!(matches!(
            classify_cqe_result(-libc::EIO, "write"),
            Err(KvError::DirectIoCompletion {
                operation: "write",
                errno: libc::EIO
            })
        ));
        assert_eq!(classify_cqe_result(4_096, "write").expect("success"), 4_096);
        assert_eq!(
            classify_eagain(-libc::EIO, "write", 0, 2).expect("non-EAGAIN completion"),
            EagainAction::Complete(-libc::EIO)
        );
        assert!(matches!(
            classify_cqe_result(-libc::ENOSPC, "write"),
            Err(KvError::DirectIoCompletion {
                operation: "write",
                errno: libc::ENOSPC
            })
        ));
        assert!(matches!(
            classify_cqe_result(-libc::EIO, "fsync"),
            Err(KvError::DirectIoCompletion {
                operation: "fsync",
                errno: libc::EIO
            })
        ));
    }

    #[test]
    #[cfg_attr(coverage_nightly, coverage(off))]
    fn scripted_ring_covers_retry_short_write_and_tail_read_contracts()
    -> Result<(), Box<dyn std::error::Error>> {
        let ring = ScriptedRing {
            completions: VecDeque::from([
                Some(RingCompletion {
                    user_data: super::WRITE_USER_DATA,
                    result: -libc::EAGAIN,
                }),
                Some(RingCompletion {
                    user_data: super::WRITE_USER_DATA,
                    result: 512,
                }),
            ]),
            ..ScriptedRing::default()
        };
        let (mut writer, _directory) = scripted_writer(Some(ring), 0, 1)?;
        writer.write_with(0, 1, &mut |destination| {
            destination[0] = 7;
            Ok(())
        })?;
        assert_eq!(writer.logical_end(), 1);
        assert_eq!(writer.metrics().eagain_retries, 1);

        let ring = ScriptedRing {
            completions: VecDeque::from([
                Some(RingCompletion {
                    user_data: super::WRITE_USER_DATA,
                    result: 512,
                }),
                Some(RingCompletion {
                    user_data: super::WRITE_USER_DATA,
                    result: 512,
                }),
            ]),
            ..ScriptedRing::default()
        };
        let (mut writer, _directory) = scripted_writer(Some(ring), 0, 0)?;
        writer.write_with(0, 600, &mut |destination| {
            destination.fill(9);
            Ok(())
        })?;
        assert_eq!(writer.metrics().short_writes, 1);
        assert_eq!(writer.metrics().submitted_bytes, 1_024);

        let ring = ScriptedRing {
            completions: VecDeque::from([Some(RingCompletion {
                user_data: super::READ_USER_DATA,
                result: 0,
            })]),
            ..ScriptedRing::default()
        };
        let (mut writer, _directory) = scripted_writer(Some(ring), 1, 0)?;
        assert!(matches!(
            writer.reload_tail(),
            Err(KvError::DirectIoShortRead {
                required: 1,
                completed: 0
            })
        ));

        let ring = ScriptedRing {
            completions: VecDeque::from([Some(RingCompletion {
                user_data: super::READ_USER_DATA,
                result: -libc::EIO,
            })]),
            ..ScriptedRing::default()
        };
        let (mut writer, _directory) = scripted_writer(Some(ring), 1, 0)?;
        assert!(matches!(
            writer.reload_tail(),
            Err(KvError::DirectIoCompletion {
                operation: "read",
                errno: libc::EIO
            })
        ));

        for (write_result, expected_eagain) in [(0, false), (-libc::EAGAIN, true)] {
            let ring = ScriptedRing {
                completions: VecDeque::from([
                    Some(RingCompletion {
                        user_data: super::WRITE_USER_DATA,
                        result: write_result,
                    }),
                    Some(RingCompletion {
                        user_data: super::TRUNCATE_USER_DATA,
                        result: 0,
                    }),
                ]),
                ..ScriptedRing::default()
            };
            let (mut writer, _directory) = scripted_writer(Some(ring), 0, 0)?;
            let error = writer
                .write_with(0, 1, &mut |_| Ok(()))
                .expect_err("injected write completion must fail");
            assert_eq!(
                matches!(error, KvError::DirectIoEagainExhausted { .. }),
                expected_eagain
            );
        }
        Ok(())
    }

    #[test]
    #[cfg_attr(coverage_nightly, coverage(off))]
    fn scripted_ring_covers_submission_completion_sync_and_truncate_failures()
    -> Result<(), Box<dyn std::error::Error>> {
        let ring = ScriptedRing {
            pushes: VecDeque::from([Err(())]),
            ..ScriptedRing::default()
        };
        let (mut writer, _directory) = scripted_writer(Some(ring), 0, 0)?;
        assert!(matches!(
            writer.sync(),
            Err(KvError::DirectIoSubmissionQueueFull)
        ));
        assert_eq!(writer.metrics().queue_full, 1);

        let ring = ScriptedRing {
            completions: VecDeque::from([Some(RingCompletion {
                user_data: u64::MAX,
                result: 0,
            })]),
            ..ScriptedRing::default()
        };
        let (mut writer, _directory) = scripted_writer(Some(ring), 0, 0)?;
        assert!(matches!(
            writer.sync(),
            Err(KvError::DirectIoCompletionMismatch { .. })
        ));

        let ring = ScriptedRing {
            completions: VecDeque::from([Some(RingCompletion {
                user_data: super::SYNC_USER_DATA,
                result: -libc::EIO,
            })]),
            ..ScriptedRing::default()
        };
        let (mut writer, _directory) = scripted_writer(Some(ring), 0, 0)?;
        assert!(matches!(
            writer.sync(),
            Err(KvError::DirectIoCompletion {
                errno: libc::EIO,
                ..
            })
        ));
        assert_eq!(writer.metrics().cqe_errors, 1);

        for (user_data, operation) in [
            (super::SYNC_USER_DATA, "fsync"),
            (super::TRUNCATE_USER_DATA, "ftruncate"),
        ] {
            let ring = ScriptedRing {
                completions: VecDeque::from([Some(RingCompletion {
                    user_data,
                    result: 1,
                })]),
                ..ScriptedRing::default()
            };
            let (mut writer, _directory) = scripted_writer(Some(ring), 0, 0)?;
            let error = if operation == "fsync" {
                writer.sync().expect_err("unexpected fsync CQE")
            } else {
                writer.finalize().expect_err("unexpected truncate CQE")
            };
            assert!(matches!(
                error,
                KvError::DirectIoUnexpectedCompletion { operation: actual, result: 1 }
                    if actual == operation
            ));
        }
        Ok(())
    }

    #[test]
    #[cfg_attr(coverage_nightly, coverage(off))]
    fn scripted_ring_covers_wait_cancellation_and_probe_classification()
    -> Result<(), Box<dyn std::error::Error>> {
        let ring = ScriptedRing {
            completions: VecDeque::from([
                None,
                None,
                Some(RingCompletion {
                    user_data: super::SYNC_USER_DATA,
                    result: 0,
                }),
            ]),
            waits: VecDeque::from([
                Err(std::io::Error::from(std::io::ErrorKind::Interrupted)),
                Ok(1),
            ]),
            ..ScriptedRing::default()
        };
        let (mut writer, _directory) = scripted_writer(Some(ring), 0, 0)?;
        writer.sync()?;
        assert_eq!(writer.metrics().syncs, 1);

        let ring = ScriptedRing {
            completions: VecDeque::from([None]),
            waits: VecDeque::from([Err(std::io::Error::other("injected wait failure"))]),
            cancellations: VecDeque::from([Ok(())]),
            ..ScriptedRing::default()
        };
        let (mut writer, _directory) = scripted_writer(Some(ring), 0, 0)?;
        assert!(matches!(
            writer.sync(),
            Err(KvError::DirectIoWaitCancelled { .. })
        ));
        assert_eq!(writer.metrics().cancellations, 1);

        let ring = ScriptedRing {
            waits: (0..=super::MAX_WAIT_INTERRUPT_RETRIES)
                .map(|_| Err(std::io::Error::from(std::io::ErrorKind::Interrupted)))
                .collect(),
            cancellations: VecDeque::from([Ok(())]),
            ..ScriptedRing::default()
        };
        let (mut writer, _directory) = scripted_writer(Some(ring), 0, 0)?;
        assert!(matches!(
            writer.sync(),
            Err(KvError::DirectIoWaitCancelled { .. })
        ));

        let ring = ScriptedRing {
            cancellations: VecDeque::from([
                Err(std::io::Error::from(std::io::ErrorKind::Interrupted)),
                Err(std::io::Error::from(std::io::ErrorKind::NotFound)),
            ]),
            ..ScriptedRing::default()
        };
        let (mut writer, _directory) = scripted_writer(Some(ring), 0, 0)?;
        writer.cancel_in_flight(7, "cancel")?;

        let ring = ScriptedRing {
            cancellations: (0..=super::MAX_WAIT_INTERRUPT_RETRIES)
                .map(|_| Err(std::io::Error::from(std::io::ErrorKind::Interrupted)))
                .collect(),
            ..ScriptedRing::default()
        };
        let (mut writer, _directory) = scripted_writer(Some(ring), 0, 0)?;
        writer.cancel_in_flight(7, "cancel")?;

        let (mut writer, _directory) = scripted_writer(None, 0, 0)?;
        assert!(matches!(
            writer.cancel_in_flight(7, "cancel"),
            Err(KvError::DirectIoRingUnavailable { .. })
        ));
        writer.reset_ring("unit reset")?;

        assert!(classify_sync_cancel_probe(Ok(())).is_ok());
        assert!(
            classify_sync_cancel_probe(Err(std::io::Error::from(std::io::ErrorKind::NotFound)))
                .is_ok()
        );
        assert!(
            classify_sync_cancel_probe(Err(std::io::Error::from_raw_os_error(libc::EIO))).is_err()
        );
        Ok(())
    }

    #[test]
    #[cfg_attr(coverage_nightly, coverage(off))]
    fn scripted_ring_covers_submit_recovery_and_terminal_cancellation()
    -> Result<(), Box<dyn std::error::Error>> {
        for submit in [Ok(0), Err(std::io::Error::from_raw_os_error(libc::EIO))] {
            let ring = ScriptedRing {
                submits: VecDeque::from([submit]),
                ..ScriptedRing::default()
            };
            let (mut writer, _directory) = scripted_writer(Some(ring), 0, 0)?;
            let error = writer.sync().expect_err("submission must fail");
            assert!(matches!(
                error,
                KvError::DirectIoMissingSubmission { .. } | KvError::DirectIoSubmit { .. }
            ));
            assert!(writer.ring.is_some());
        }

        let ring = ScriptedRing {
            submits: VecDeque::from([Ok(0)]),
            ..ScriptedRing::default()
        };
        let (mut writer, _directory) = scripted_writer(Some(ring), 0, 0)?;
        writer.ring_factory = Arc::new(ScriptedRingFactory {
            results: Mutex::new(VecDeque::from([Err(KvError::Io(
                std::io::Error::from_raw_os_error(libc::EIO),
            ))])),
        });
        assert!(matches!(
            writer.sync(),
            Err(KvError::DirectIoRingRecovery { .. })
        ));
        assert!(writer.ring.is_none());

        let ring = ScriptedRing {
            submits: VecDeque::from([Err(std::io::Error::from_raw_os_error(libc::EIO))]),
            ..ScriptedRing::default()
        };
        let (mut writer, _directory) = scripted_writer(Some(ring), 0, 0)?;
        writer.ring_factory = Arc::new(ScriptedRingFactory {
            results: Mutex::new(VecDeque::from([Err(KvError::Io(
                std::io::Error::from_raw_os_error(libc::EIO),
            ))])),
        });
        assert!(matches!(
            writer.sync(),
            Err(KvError::DirectIoRingRecovery { .. })
        ));

        writer.ring_factory = Arc::new(ScriptedRingFactory {
            results: Mutex::new(VecDeque::from([Err(KvError::DirectIoUnsupported {
                operation: "injected factory",
                errno: libc::EOPNOTSUPP,
            })])),
        });
        assert!(matches!(
            writer.reset_ring("unsupported reset"),
            Err(KvError::DirectIoUnsupported { .. })
        ));

        let cancellations = (0..super::MAX_WAIT_INTERRUPT_RETRIES)
            .map(|_| Err(std::io::Error::other("injected cancellation failure")))
            .collect();
        let ring = ScriptedRing {
            cancellations,
            ..ScriptedRing::default()
        };
        let (mut writer, _directory) = scripted_writer(Some(ring), 0, 0)?;
        writer.cancel_failure = panic_after_cancel_failure;
        let terminal = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = writer.cancel_in_flight(7, "cancel");
        }));
        assert!(terminal.is_err());

        let ring = ScriptedRing {
            completions: VecDeque::from([None]),
            waits: VecDeque::from([Err(std::io::Error::other("injected wait failure"))]),
            cancellations: VecDeque::from([Ok(())]),
            ..ScriptedRing::default()
        };
        let (mut writer, _directory) = scripted_writer(Some(ring), 0, 0)?;
        writer.ring_factory = Arc::new(ScriptedRingFactory {
            results: Mutex::new(VecDeque::from([Err(KvError::Io(
                std::io::Error::from_raw_os_error(libc::EIO),
            ))])),
        });
        assert!(matches!(
            writer.sync(),
            Err(KvError::DirectIoRingRecovery { .. })
        ));
        Ok(())
    }

    #[test]
    #[cfg_attr(coverage_nightly, coverage(off))]
    fn scripted_ring_reads_an_uncached_partial_tail_and_reports_missing_wait_ring()
    -> Result<(), Box<dyn std::error::Error>> {
        let ring = ScriptedRing {
            completions: VecDeque::from([
                Some(RingCompletion {
                    user_data: super::READ_USER_DATA,
                    result: 512,
                }),
                Some(RingCompletion {
                    user_data: super::WRITE_USER_DATA,
                    result: 512,
                }),
            ]),
            ..ScriptedRing::default()
        };
        let (mut writer, _directory) = scripted_writer(Some(ring), 1, 0)?;
        writer.tail_block_offset = Some(512);
        writer.write_with(1, 1, &mut |destination| {
            destination[0] = 3;
            Ok(())
        })?;
        assert_eq!(writer.logical_end(), 2);

        let ring = ScriptedRing {
            completions: VecDeque::from([Some(RingCompletion {
                user_data: super::READ_USER_DATA,
                result: -libc::EIO,
            })]),
            ..ScriptedRing::default()
        };
        let (mut writer, _directory) = scripted_writer(Some(ring), 1, 0)?;
        writer.tail_block_offset = Some(512);
        assert!(matches!(
            writer.write_with(1, 1, &mut |_| Ok(())),
            Err(KvError::DirectIoCompletion {
                operation: "read",
                errno: libc::EIO
            })
        ));

        let ring = ScriptedRing {
            completions: VecDeque::from([Some(RingCompletion {
                user_data: super::WRITE_USER_DATA,
                result: 512,
            })]),
            ..ScriptedRing::default()
        };
        let (mut writer, _directory) = scripted_writer(Some(ring), 1, 0)?;
        writer.tail_block_offset = Some(0);
        writer.tail[0] = 5;
        writer.write_with(1, 1, &mut |destination| {
            destination[0] = 6;
            Ok(())
        })?;
        assert_eq!(writer.logical_end(), 2);

        let (mut writer, _directory) = scripted_writer(None, 0, 0)?;
        assert!(matches!(
            writer.wait_for_completion(1, "wait"),
            Err(KvError::DirectIoRingUnavailable { .. })
        ));
        Ok(())
    }

    #[test]
    #[cfg_attr(coverage_nightly, coverage(off))]
    fn kernel_ring_exposes_sync_cancellation_through_the_internal_port()
    -> Result<(), Box<dyn std::error::Error>> {
        fn fail_create(_queue_depth: u32) -> std::io::Result<io_uring::IoUring> {
            Err(std::io::Error::from_raw_os_error(libc::EIO))
        }

        fn fail_probe(_ring: &io_uring::IoUring) -> super::KvResult<()> {
            Err(KvError::Io(std::io::Error::from_raw_os_error(libc::EIO)))
        }

        assert!(matches!(
            create_kernel_ring_with(2, "create failure", fail_create, super::probe_sync_cancel),
            Err(KvError::Io(_))
        ));
        assert!(matches!(
            create_kernel_ring_with(2, "probe failure", io_uring::IoUring::new, fail_probe),
            Err(KvError::Io(_))
        ));

        let mut ring = create_kernel_ring(2, "kernel cancellation fixture")?;
        let result = ring.cancel(u64::MAX);
        assert!(
            result.is_ok()
                || result
                    .as_ref()
                    .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
        );

        let directory = tempdir()?;
        let path = directory.path().join("unit-kernel.data");
        let config = DirectIoConfig {
            queue_depth: 2,
            alignment: 512,
            buffer_count: 1,
            buffer_bytes: 1_024,
            max_eagain_retries: 0,
            fallback: DirectIoFallbackPolicy::Deny,
        };
        let mut writer = DirectIoWriter::open(&path, config, 0)?;
        writer.write_with(0, 1, &mut |destination| {
            destination[0] = 9;
            Ok(())
        })?;
        writer.reopen(&path, 1)?;
        writer.finalize()?;
        Ok(())
    }

    #[test]
    #[cfg_attr(coverage_nightly, coverage(off))]
    fn fallback_policy_is_explicit_and_rejects_unknown_values() {
        assert_eq!(
            DirectIoFallbackPolicy::parse("deny").expect("deny"),
            DirectIoFallbackPolicy::Deny
        );
        assert_eq!(
            DirectIoFallbackPolicy::parse("unsupported-only").expect("fallback"),
            DirectIoFallbackPolicy::UnsupportedOnly
        );
        assert!(DirectIoFallbackPolicy::parse("always").is_err());
        assert!(DirectIoFallbackPolicy::parse("").is_err());
    }

    #[test]
    #[cfg_attr(coverage_nightly, coverage(off))]
    fn only_interrupted_and_would_block_wait_errors_are_retried() {
        assert!(is_transient_wait_error(&std::io::Error::from(
            std::io::ErrorKind::Interrupted
        )));
        assert!(is_transient_wait_error(&std::io::Error::from(
            std::io::ErrorKind::WouldBlock
        )));
        assert!(!is_transient_wait_error(&std::io::Error::from(
            std::io::ErrorKind::Other
        )));
    }

    #[test]
    #[cfg_attr(coverage_nightly, coverage(off))]
    fn kernel_open_errors_are_classified_for_fallback_only_when_unsupported() {
        for errno in [libc::EINVAL, libc::EOPNOTSUPP, libc::ENOSYS, libc::EPERM] {
            let error = direct_io_open_error("fixture", std::io::Error::from_raw_os_error(errno));
            assert!(is_direct_io_unsupported(&error));
        }
        let error = direct_io_open_error("fixture", std::io::Error::from_raw_os_error(libc::EIO));
        assert!(!is_direct_io_unsupported(&error));
        assert!(matches!(error, KvError::Io(_)));
    }

    #[test]
    #[cfg_attr(coverage_nightly, coverage(off))]
    fn writer_rejects_invalid_requests_before_touching_the_ring()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempdir()?;
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(true)
            .open(dir.path().join("direct.fixture"))?;
        let config = DirectIoConfig {
            queue_depth: 2,
            alignment: 512,
            buffer_count: 1,
            buffer_bytes: 1_024,
            max_eagain_retries: 0,
            fallback: DirectIoFallbackPolicy::Deny,
        };
        let pool = AlignedBufferPool::new(config)?;
        let mut writer = DirectIoWriter {
            file,
            ring: None,
            ring_factory: Arc::new(ScriptedRingFactory::default()),
            cancel_failure: std::process::abort,
            config,
            pool,
            tail: vec![0; config.alignment],
            tail_block_offset: None,
            logical_end: 0,
        };

        assert_eq!(writer.logical_end(), 0);
        assert!(writer.write_with(0, 0, &mut |_| Ok(())).is_err());
        assert!(matches!(
            writer.write_with(1, 1, &mut |_| Ok(())),
            Err(KvError::DirectIoLogicalOffsetMismatch { .. })
        ));
        assert!(matches!(
            writer.write_with(0, 1_025, &mut |_| Ok(())),
            Err(KvError::DirectIoBufferTooSmall { .. })
        ));
        writer.logical_end = 1;
        assert!(writer.write_with(1, usize::MAX, &mut |_| Ok(())).is_err());
        writer.logical_end = 0;
        assert!(writer.write_with(0, usize::MAX, &mut |_| Ok(())).is_err());
        writer.logical_end = u64::MAX;
        assert!(writer.write_with(u64::MAX, 1, &mut |_| Ok(())).is_err());
        writer.logical_end = 0;
        assert!(matches!(
            writer.write_with(0, 1, &mut |_| Err(KvError::InvalidData(
                "injected encoder failure"
            ))),
            Err(KvError::InvalidData("injected encoder failure"))
        ));
        assert!(matches!(
            writer.write_with(0, 1, &mut |buffer| {
                buffer[0] = 1;
                Ok(())
            }),
            Err(KvError::DirectIoRingUnavailable { .. })
        ));
        assert!(matches!(
            writer.sync(),
            Err(KvError::DirectIoRingUnavailable { .. })
        ));

        let (mut writer, _directory) = scripted_writer(Some(ScriptedRing::default()), 0, 0)?;
        let held = writer.pool.try_acquire()?;
        assert!(matches!(
            writer.write_with(0, 1, &mut |_| Ok(())),
            Err(KvError::DirectIoBufferPoolExhausted)
        ));
        drop(held);

        writer.logical_end = 1;
        let held = writer.pool.try_acquire()?;
        assert!(matches!(
            writer.reload_tail(),
            Err(KvError::DirectIoBufferPoolExhausted)
        ));
        drop(held);
        Ok(())
    }

    #[test]
    #[cfg_attr(coverage_nightly, coverage(off))]
    fn allocation_and_file_open_failures_are_typed_before_state_changes()
    -> Result<(), Box<dyn std::error::Error>> {
        unsafe fn null_allocator(_layout: std::alloc::Layout) -> *mut u8 {
            std::ptr::null_mut()
        }

        assert!(matches!(
            super::AlignedBuffer::new_with_allocator(512, 512, null_allocator),
            Err(KvError::DirectIoBufferAllocation {
                bytes: 512,
                alignment: 512
            })
        ));
        assert!(
            AlignedBufferPool::new(DirectIoConfig {
                queue_depth: 0,
                ..DirectIoConfig::default()
            })
            .is_err()
        );
        assert!(matches!(
            AlignedBufferPool::new_with_allocator(
                DirectIoConfig {
                    queue_depth: 2,
                    alignment: 512,
                    buffer_count: 1,
                    buffer_bytes: 1_024,
                    max_eagain_retries: 0,
                    fallback: DirectIoFallbackPolicy::Deny,
                },
                null_allocator,
            ),
            Err(KvError::DirectIoBufferAllocation { .. })
        ));

        let directory = tempdir()?;
        let missing = directory.path().join("missing").join("segment.data");
        let config = DirectIoConfig {
            queue_depth: 2,
            alignment: 512,
            buffer_count: 1,
            buffer_bytes: 1_024,
            max_eagain_retries: 0,
            fallback: DirectIoFallbackPolicy::Deny,
        };
        assert!(matches!(
            DirectIoWriter::open(&missing, config, 0),
            Err(KvError::Io(_))
        ));
        assert!(matches!(
            DirectIoWriter::open(
                &directory.path().join("invalid-config.data"),
                DirectIoConfig {
                    queue_depth: 0,
                    ..config
                },
                0,
            ),
            Err(KvError::InvalidConfig(_))
        ));

        let path = directory.path().join("injected-open.data");
        let failed_factory = Arc::new(ScriptedRingFactory {
            results: Mutex::new(VecDeque::from([Err(KvError::Io(
                std::io::Error::from_raw_os_error(libc::EIO),
            ))])),
        });
        assert!(matches!(
            DirectIoWriter::open_with_resources(
                &path,
                config,
                0,
                failed_factory,
                std::alloc::alloc_zeroed,
                true,
            ),
            Err(KvError::Io(_))
        ));
        assert!(matches!(
            DirectIoWriter::open_with_resources(
                &path,
                config,
                0,
                Arc::new(ScriptedRingFactory::default()),
                null_allocator,
                true,
            ),
            Err(KvError::DirectIoBufferAllocation { .. })
        ));
        let short_read_factory = Arc::new(ScriptedRingFactory {
            results: Mutex::new(VecDeque::from([Ok(Box::new(ScriptedRing {
                completions: VecDeque::from([Some(RingCompletion {
                    user_data: super::READ_USER_DATA,
                    result: 0,
                })]),
                ..ScriptedRing::default()
            })
                as Box<dyn DirectIoRing>)])),
        });
        assert!(matches!(
            DirectIoWriter::open_with_resources(
                &path,
                config,
                1,
                short_read_factory,
                std::alloc::alloc_zeroed,
                true,
            ),
            Err(KvError::DirectIoShortRead { .. })
        ));

        let (mut writer, _fixture) = scripted_writer(Some(ScriptedRing::default()), 7, 0)?;
        assert!(matches!(writer.reopen(&missing, 0), Err(KvError::Io(_))));
        assert_eq!(writer.logical_end(), 7);
        Ok(())
    }

    #[test]
    #[cfg_attr(coverage_nightly, coverage(off))]
    fn poisoned_pool_release_restores_the_in_use_counter() {
        let config = DirectIoConfig {
            queue_depth: 2,
            alignment: 512,
            buffer_count: 1,
            buffer_bytes: 1_024,
            max_eagain_retries: 0,
            fallback: DirectIoFallbackPolicy::Deny,
        };
        let pool = AlignedBufferPool::new(config).expect("pool");
        let lease = pool.try_acquire().expect("lease");
        let poison_target = pool.clone();
        let _ = std::thread::spawn(move || {
            let _guard = poison_target.buffers.lock().expect("buffer lock");
            panic!("intentional mutex poison fixture");
        })
        .join();

        drop(lease);
        assert_eq!(
            pool.metrics
                .as_ref()
                .expect("test pool metrics")
                .buffers_in_use
                .get(),
            0
        );
        assert!(pool.try_acquire().is_err());
        assert!(pool.free_buffers().is_err());
    }
}
