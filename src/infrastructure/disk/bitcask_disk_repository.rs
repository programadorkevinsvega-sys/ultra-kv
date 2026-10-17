use std::collections::BTreeMap;
use std::fs::{File, OpenOptions, create_dir_all, read_dir, remove_file, rename};
use std::io::{self, BufReader, Read, Seek, SeekFrom, Write};
#[cfg(miri)]
use std::os::unix::fs::MetadataExt;
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use bytes::Bytes;
use crc32fast::Hasher;
use dashmap::DashMap;
use tracing::{error, info};

use crate::domain::entities::record::ValueRecord;
use crate::domain::entities::storage::StorageClass;
use crate::domain::entities::warm_write::{
    WarmWriteCommand, WarmWriteOperation, WarmWriteSequence,
};
use crate::domain::ports::disk_repository::{DiskRepository, DiskTelemetry, WriteDurability};
use crate::infrastructure::disk::direct_io::{
    AlignedBufferPool, DirectIoConfig, DirectIoFallbackPolicy, DirectIoWriter,
    is_direct_io_unsupported,
};
use crate::shared::atomic::AlignedAtomicU64;
use crate::shared::error::{KvError, KvResult};
use crate::shared::metrics::AtomicHistogram;

const OP_SET_V1: u8 = 1;
const OP_DELETE_V1: u8 = 2;
const OP_SET_V2: u8 = 11;
const OP_DELETE_V2: u8 = 12;

const HEADER_V1_SIZE: usize = 22;
const HEADER_V2_SIZE: usize = 30;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct DiskPointer {
    file_id: u64,
    offset: u64,
    total_len: u32,
    written_at_ms: u64,
    expires_at_ms: Option<u64>,
}

impl DiskPointer {
    fn is_expired(self, now_ms: u64) -> bool {
        self.expires_at_ms
            .is_some_and(|expires_at| now_ms >= expires_at)
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct SegmentStats {
    size_bytes: u64,
    stale_bytes: u64,
}

struct ReplayResult {
    size_bytes: u64,
    truncated_tail: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReplayOperation {
    Set,
    Delete,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReplayOpRead {
    Entry,
    End,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BitcaskStage {
    CleanupReadDir,
    CleanupEntry,
    CleanupRemove,
    CleanupSync,
    DiscoverReadDir,
    DiscoverEntry,
    BootstrapOpen,
    BootstrapFlush,
    BootstrapSync,
    BootstrapDirectorySync,
    ActiveOpen,
    ActiveSeek,
    ReplayClone,
    ReplayOperationRead,
    ReplayTruncate,
    ReplaySync,
    ReplayEndSeek,
    AppendSetSync,
    AppendDeleteRotate,
    AppendDeleteSync,
    WarmRotate,
    WarmDirectRequired,
    WarmRecoverySeek,
    WarmLogicalEnd,
    CompactSegmentId,
    CompactTempOpen,
    CompactRead,
    CompactWrite,
    CompactSync,
    CompactDirectoryBeforeActivation,
    CompactDirectReopen,
    CompactRemoveOld,
    CompactDirectoryAfterRemove,
    RotateSync,
    RotateDirectFinalize,
    RotateSegmentId,
    RotateFileSync,
    RotateDirectorySync,
    RotateDirectReopen,
    ReadSeek,
    ReadExact,
    SyncDirectoryOpen,
    SyncDirectoryFlush,
    WriteSetSize,
    WriteDeleteSize,
    EncodeWarmSize,
    StageRollback,
    RollbackSeek,
    CompactedOpen,
    CompactedSeek,
}

trait BitcaskFaults: Send + Sync {
    fn check(&self, _stage: BitcaskStage) -> KvResult<()> {
        Ok(())
    }
}

trait DirectorySync: Send + Sync {
    fn sync(&self, directory: &File) -> KvResult<()>;
}

#[cfg(not(miri))]
struct SystemDirectorySync;

#[cfg(not(miri))]
impl DirectorySync for SystemDirectorySync {
    fn sync(&self, directory: &File) -> KvResult<()> {
        directory.sync_all().map_err(KvError::Io)
    }
}

#[cfg(miri)]
struct MiriDirectorySync;

#[cfg(miri)]
impl DirectorySync for MiriDirectorySync {
    fn sync(&self, directory: &File) -> KvResult<()> {
        // Miri cannot emulate fsync on directory descriptors. The native
        // Bitcask test step exercises SystemDirectorySync against the OS.
        if directory.metadata()?.is_dir() {
            Ok(())
        } else {
            Err(KvError::InvalidData(
                "Bitcask directory sync target is not a directory",
            ))
        }
    }
}

fn platform_directory_sync() -> Arc<dyn DirectorySync> {
    #[cfg(miri)]
    {
        Arc::new(MiriDirectorySync)
    }
    #[cfg(not(miri))]
    {
        Arc::new(SystemDirectorySync)
    }
}

fn sync_file_data(file: &File) -> io::Result<()> {
    #[cfg(miri)]
    {
        let target = file.metadata()?;
        let full_device = std::fs::metadata("/dev/full")?;
        if (target.dev(), target.ino()) == (full_device.dev(), full_device.ino()) {
            return Err(io::Error::new(
                io::ErrorKind::Other,
                "Miri models /dev/full synchronization failure",
            ));
        }
    }
    file.sync_data()
}

struct NoBitcaskFaults;

impl BitcaskFaults for NoBitcaskFaults {}

fn platform_direct_io_open(
    path: &Path,
    config: DirectIoConfig,
    logical_end: u64,
) -> KvResult<DirectIoWriter> {
    DirectIoWriter::open(path, config, logical_end)
}

fn platform_direct_io_open_with_metrics(
    metrics_enabled: bool,
) -> fn(&Path, DirectIoConfig, u64) -> KvResult<DirectIoWriter> {
    if metrics_enabled {
        DirectIoWriter::open
    } else {
        DirectIoWriter::open_without_metrics
    }
}

fn run_bitcask_stage<T>(
    faults: &dyn BitcaskFaults,
    stage: BitcaskStage,
    operation: impl FnOnce() -> KvResult<T>,
) -> KvResult<T> {
    faults.check(stage)?;
    operation()
}

struct WriterState {
    file_id: u64,
    file: File,
    direct_io: Option<DirectIoWriter>,
    size_bytes: u64,
    pending_writes_since_sync: u64,
    last_sync_at: Instant,
}

struct DiskQueueGuard<'repo> {
    repo: &'repo BitcaskDiskRepository,
    active: bool,
}

impl<'repo> Drop for DiskQueueGuard<'repo> {
    fn drop(&mut self) {
        if self.active {
            self.repo.exit_disk_queue();
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct BitcaskOptions {
    pub max_segment_bytes: u64,
    pub compaction_min_stale_ratio: f64,
    pub compaction_min_stale_bytes: u64,
    pub wal_sync_every_n_writes: u64,
    pub wal_sync_max_interval_ms: u64,
    pub max_key_bytes: usize,
    pub max_value_bytes: usize,
    pub read_buffer_count: usize,
    pub read_buffer_bytes: usize,
    pub read_buffer_alignment: usize,
    pub read_buffer_acquire_timeout_ms: u64,
}

impl Default for BitcaskOptions {
    fn default() -> Self {
        Self {
            max_segment_bytes: 8 * 1024 * 1024,
            compaction_min_stale_ratio: 0.35,
            compaction_min_stale_bytes: 256 * 1024,
            wal_sync_every_n_writes: 64,
            wal_sync_max_interval_ms: 25,
            max_key_bytes: 64 * 1024,
            max_value_bytes: 4 * 1024 * 1024,
            read_buffer_count: 8,
            read_buffer_bytes: 4_268_032,
            read_buffer_alignment: 4_096,
            read_buffer_acquire_timeout_ms: 50,
        }
    }
}

impl BitcaskOptions {
    pub fn validate(self) -> KvResult<Self> {
        if self.max_segment_bytes == 0 {
            return Err(KvError::InvalidConfig("max_segment_bytes must be > 0"));
        }

        if !(0.0..=1.0).contains(&self.compaction_min_stale_ratio) {
            return Err(KvError::InvalidConfig(
                "compaction_min_stale_ratio must be within [0, 1]",
            ));
        }

        if self.wal_sync_every_n_writes == 0 {
            return Err(KvError::InvalidConfig(
                "wal_sync_every_n_writes must be > 0",
            ));
        }

        if self.wal_sync_max_interval_ms == 0 {
            return Err(KvError::InvalidConfig(
                "wal_sync_max_interval_ms must be > 0",
            ));
        }
        if self.max_key_bytes == 0 || self.max_key_bytes > u32::MAX as usize {
            return Err(KvError::InvalidConfig(
                "max_key_bytes must be within 1..=u32::MAX",
            ));
        }
        if self.max_value_bytes == 0 || self.max_value_bytes > u32::MAX as usize {
            return Err(KvError::InvalidConfig(
                "max_value_bytes must be within 1..=u32::MAX",
            ));
        }
        let max_record_bytes =
            HEADER_V2_SIZE as u64 + self.max_key_bytes as u64 + self.max_value_bytes as u64;
        if max_record_bytes > u64::from(u32::MAX) {
            return Err(KvError::InvalidConfig(
                "combined record size must fit within u32",
            ));
        }
        let read_config = DirectIoConfig {
            queue_depth: 1,
            alignment: self.read_buffer_alignment,
            buffer_count: self.read_buffer_count,
            buffer_bytes: self.read_buffer_bytes,
            max_eagain_retries: 0,
            fallback: DirectIoFallbackPolicy::Deny,
        }
        .validate(0)?;
        let worst_case_read = (max_record_bytes as usize)
            .checked_add(read_config.alignment - 1)
            .and_then(|bytes| bytes.checked_add(read_config.alignment - 1))
            .map(|bytes| bytes / read_config.alignment * read_config.alignment)
            .ok_or(KvError::InvalidConfig(
                "Bitcask read buffer requirement overflows usize",
            ))?;
        if read_config.buffer_bytes < worst_case_read {
            return Err(KvError::InvalidConfig(
                "Bitcask read buffer must fit one maximum record plus alignment",
            ));
        }
        if self.read_buffer_acquire_timeout_ms == 0 || self.read_buffer_acquire_timeout_ms > 60_000
        {
            return Err(KvError::InvalidConfig(
                "Bitcask read buffer timeout must be within [1, 60000] ms",
            ));
        }

        Ok(self)
    }
}

pub struct BitcaskDiskRepository {
    base_dir: PathBuf,
    base_name: String,
    options: BitcaskOptions,
    faults: Arc<dyn BitcaskFaults>,
    directory_sync: Arc<dyn DirectorySync>,
    writer: Mutex<WriterState>,
    keydir: DashMap<Bytes, DiskPointer>,
    segment_readers: DashMap<u64, Arc<File>>,
    reader_pool: Arc<AlignedBufferPool>,
    reader_direct: bool,
    segment_generation: RwLock<()>,
    segment_stats: Mutex<BTreeMap<u64, SegmentStats>>,
    direct_io_fallback_active: bool,
    metrics: Option<Box<BitcaskMetrics>>,
}

struct BitcaskMetrics {
    bytes_read: AlignedAtomicU64,
    bytes_written: AlignedAtomicU64,
    disk_queue_depth_current: AlignedAtomicU64,
    disk_queue_depth_max: AlignedAtomicU64,
    wal_flush_count: AlignedAtomicU64,
    wal_flush_time_total_us: AlignedAtomicU64,
    wal_flush_time_max_us: AlignedAtomicU64,
    wal_flush_latency_ns: AtomicHistogram,
    durable_write_count: AlignedAtomicU64,
    wal_sync_failure_count: AlignedAtomicU64,
    recovery_truncation_count: AlignedAtomicU64,
    compaction_count: AlignedAtomicU64,
    compaction_failure_count: AlignedAtomicU64,
    direct_io_fallback_activations: AlignedAtomicU64,
}

impl BitcaskMetrics {
    fn new(recovery_truncation_count: u64, fallback_activated: bool) -> Self {
        Self {
            bytes_read: AlignedAtomicU64::new(0),
            bytes_written: AlignedAtomicU64::new(0),
            disk_queue_depth_current: AlignedAtomicU64::new(0),
            disk_queue_depth_max: AlignedAtomicU64::new(0),
            wal_flush_count: AlignedAtomicU64::new(0),
            wal_flush_time_total_us: AlignedAtomicU64::new(0),
            wal_flush_time_max_us: AlignedAtomicU64::new(0),
            wal_flush_latency_ns: AtomicHistogram::new(),
            durable_write_count: AlignedAtomicU64::new(0),
            wal_sync_failure_count: AlignedAtomicU64::new(0),
            recovery_truncation_count: AlignedAtomicU64::new(recovery_truncation_count),
            compaction_count: AlignedAtomicU64::new(0),
            compaction_failure_count: AlignedAtomicU64::new(0),
            direct_io_fallback_activations: AlignedAtomicU64::new(u64::from(fallback_activated)),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum BitcaskWriteBackend {
    #[default]
    Posix,
    IoUring(DirectIoConfig),
}

impl BitcaskDiskRepository {
    pub fn open(path: &Path) -> KvResult<Self> {
        Self::open_with_options(path, BitcaskOptions::default())
    }

    pub fn open_with_options(path: &Path, options: BitcaskOptions) -> KvResult<Self> {
        Self::open_with_options_and_backend(path, options, BitcaskWriteBackend::Posix)
    }

    pub fn open_with_options_and_backend(
        path: &Path,
        options: BitcaskOptions,
        backend: BitcaskWriteBackend,
    ) -> KvResult<Self> {
        Self::open_with_options_backend_factory(path, options, backend, platform_direct_io_open)
    }

    pub(crate) fn open_with_options_backend_and_metrics(
        path: &Path,
        options: BitcaskOptions,
        backend: BitcaskWriteBackend,
        metrics_enabled: bool,
    ) -> KvResult<Self> {
        let open_direct = platform_direct_io_open_with_metrics(metrics_enabled);
        Self::open_with_options_backend_factory_and_metrics(
            path,
            options,
            backend,
            open_direct,
            metrics_enabled,
        )
    }

    fn open_with_options_backend_factory(
        path: &Path,
        options: BitcaskOptions,
        backend: BitcaskWriteBackend,
        open_direct: fn(&Path, DirectIoConfig, u64) -> KvResult<DirectIoWriter>,
    ) -> KvResult<Self> {
        Self::open_with_options_backend_factory_and_metrics(
            path,
            options,
            backend,
            open_direct,
            true,
        )
    }

    fn open_with_options_backend_factory_and_metrics(
        path: &Path,
        options: BitcaskOptions,
        backend: BitcaskWriteBackend,
        open_direct: fn(&Path, DirectIoConfig, u64) -> KvResult<DirectIoWriter>,
        metrics_enabled: bool,
    ) -> KvResult<Self> {
        Self::open_with_options_backend_factory_and_faults(
            path,
            options,
            backend,
            open_direct,
            Arc::new(NoBitcaskFaults),
            metrics_enabled,
        )
    }

    fn open_with_options_backend_factory_and_faults(
        path: &Path,
        options: BitcaskOptions,
        backend: BitcaskWriteBackend,
        open_direct: fn(&Path, DirectIoConfig, u64) -> KvResult<DirectIoWriter>,
        faults: Arc<dyn BitcaskFaults>,
        metrics_enabled: bool,
    ) -> KvResult<Self> {
        let options = options.validate()?;
        let directory_sync = platform_directory_sync();
        let base_dir = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .map(Path::to_path_buf)
            .unwrap_or_else(|| PathBuf::from("."));
        create_dir_all(&base_dir)?;

        let base_name = path
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or(KvError::InvalidConfig("invalid data path filename"))?
            .to_string();

        Self::cleanup_stale_temp_files(
            &base_dir,
            &base_name,
            faults.as_ref(),
            directory_sync.as_ref(),
        )?;
        let mut segment_ids = Self::discover_segment_ids(&base_dir, &base_name, faults.as_ref())?;
        if segment_ids.is_empty() {
            segment_ids.push(1);
            let bootstrap_segment = Self::segment_path_for(&base_dir, &base_name, 1);
            let mut bootstrap_file =
                run_bitcask_stage(faults.as_ref(), BitcaskStage::BootstrapOpen, || {
                    OpenOptions::new()
                        .create(true)
                        .read(true)
                        .write(true)
                        .truncate(false)
                        .open(bootstrap_segment)
                        .map_err(KvError::Io)
                })?;
            run_bitcask_stage(faults.as_ref(), BitcaskStage::BootstrapFlush, || {
                bootstrap_file.flush().map_err(KvError::Io)
            })?;
            run_bitcask_stage(faults.as_ref(), BitcaskStage::BootstrapSync, || {
                bootstrap_file.sync_data().map_err(KvError::Io)
            })?;
            Self::sync_directory(
                &base_dir,
                faults.as_ref(),
                directory_sync.as_ref(),
                BitcaskStage::BootstrapDirectorySync,
            )?;
        }

        segment_ids.sort_unstable();
        let last_segment_id = segment_ids.last().copied().unwrap_or(1);

        let keydir = DashMap::new();
        let mut stale_by_file = BTreeMap::<u64, u64>::new();
        let mut segment_stats = BTreeMap::<u64, SegmentStats>::new();
        let mut recovery_truncation_count = 0u64;

        for file_id in &segment_ids {
            let path = Self::segment_path_for(&base_dir, &base_name, *file_id);
            let is_last = *file_id == last_segment_id;
            let replay = Self::replay_segment(
                &path,
                *file_id,
                is_last,
                &options,
                &keydir,
                &mut stale_by_file,
                faults.as_ref(),
            )?;
            recovery_truncation_count =
                recovery_truncation_count.saturating_add(u64::from(replay.truncated_tail));
            segment_stats.insert(
                *file_id,
                SegmentStats {
                    size_bytes: replay.size_bytes,
                    stale_bytes: 0,
                },
            );
        }

        for (file_id, stale_bytes) in stale_by_file {
            let stats = segment_stats.entry(file_id).or_default();
            stats.stale_bytes = stats.stale_bytes.saturating_add(stale_bytes);
        }

        let active_path = Self::segment_path_for(&base_dir, &base_name, last_segment_id);
        let mut active_writer =
            run_bitcask_stage(faults.as_ref(), BitcaskStage::ActiveOpen, || {
                OpenOptions::new()
                    .read(true)
                    .write(true)
                    .create(true)
                    .truncate(false)
                    .open(&active_path)
                    .map_err(KvError::Io)
            })?;
        let active_size = run_bitcask_stage(faults.as_ref(), BitcaskStage::ActiveSeek, || {
            active_writer.seek(SeekFrom::End(0)).map_err(KvError::Io)
        })?;
        let (direct_io, fallback_activated) = match backend {
            BitcaskWriteBackend::Posix => (None, false),
            BitcaskWriteBackend::IoUring(config) => {
                let config = config.validate(0)?;
                match open_direct(&active_path, config, active_size) {
                    Ok(writer) => (Some(writer), false),
                    Err(error)
                        if config.fallback
                            == crate::infrastructure::disk::DirectIoFallbackPolicy::UnsupportedOnly
                            && is_direct_io_unsupported(&error) =>
                    {
                        tracing::warn!(
                            error = %error,
                            "io_uring/O_DIRECT unsupported; using explicitly allowed POSIX fallback"
                        );
                        (None, true)
                    }
                    Err(error) => return Err(error),
                }
            }
        };
        let reader_direct = direct_io.is_some() && !cfg!(miri);
        let reader_pool = AlignedBufferPool::new_with_metrics(
            DirectIoConfig {
                queue_depth: 1,
                alignment: options.read_buffer_alignment,
                buffer_count: options.read_buffer_count,
                buffer_bytes: options.read_buffer_bytes,
                max_eagain_retries: 0,
                fallback: DirectIoFallbackPolicy::Deny,
            },
            metrics_enabled,
        )?;
        let segment_readers = DashMap::with_capacity(segment_ids.len());
        for file_id in &segment_ids {
            let segment_path = Self::segment_path_for(&base_dir, &base_name, *file_id);
            segment_readers.insert(
                *file_id,
                Arc::new(Self::open_segment_reader(&segment_path, reader_direct)?),
            );
        }
        info!(
            base_dir = %base_dir.display(),
            base_name = %base_name,
            segments = segment_ids.len(),
            entries = keydir.len(),
            "bitcask repository ready"
        );

        Ok(Self {
            base_dir,
            base_name,
            options,
            faults,
            directory_sync,
            writer: Mutex::new(WriterState {
                file_id: last_segment_id,
                file: active_writer,
                direct_io,
                size_bytes: active_size,
                pending_writes_since_sync: 0,
                last_sync_at: Instant::now(),
            }),
            keydir,
            segment_readers,
            reader_pool,
            reader_direct,
            segment_generation: RwLock::new(()),
            segment_stats: Mutex::new(segment_stats),
            direct_io_fallback_active: fallback_activated,
            metrics: metrics_enabled.then(|| {
                Box::new(BitcaskMetrics::new(
                    recovery_truncation_count,
                    fallback_activated,
                ))
            }),
        })
    }

    fn open_segment_reader(path: &Path, direct: bool) -> KvResult<File> {
        let mut options = OpenOptions::new();
        options.read(true);
        if direct {
            options.custom_flags(libc::O_DIRECT | libc::O_CLOEXEC);
        }
        options.open(path).map_err(KvError::Io)
    }

    fn enter_disk_queue(&self) -> DiskQueueGuard<'_> {
        let Some(metrics) = self.metrics.as_deref() else {
            return DiskQueueGuard {
                repo: self,
                active: false,
            };
        };
        let depth = metrics.disk_queue_depth_current.inc_and_get();
        metrics.disk_queue_depth_max.update_max(depth);
        DiskQueueGuard {
            repo: self,
            active: true,
        }
    }

    fn exit_disk_queue(&self) {
        if let Some(metrics) = self.metrics.as_deref() {
            metrics.disk_queue_depth_current.dec_saturating();
        }
    }

    #[inline]
    fn record_metrics(&self, record: impl FnOnce(&BitcaskMetrics)) {
        if let Some(metrics) = self.metrics.as_deref() {
            record(metrics);
        }
    }

    fn sync_file_with_telemetry(&self, file: &mut File) -> KvResult<()> {
        let started = self.metrics.is_some().then(Instant::now);
        let result = file.flush().and_then(|()| sync_file_data(file));
        let elapsed = started.map(|started| started.elapsed());
        if let (Some(metrics), Some(elapsed)) = (self.metrics.as_deref(), elapsed) {
            metrics.wal_flush_latency_ns.observe(duration_ns(elapsed));
        }
        if let Err(err) = result {
            self.record_metrics(|metrics| metrics.wal_sync_failure_count.inc());
            return Err(KvError::Io(err));
        }
        if let Some(elapsed) = elapsed {
            let elapsed_us = elapsed.as_micros() as u64;
            self.record_metrics(|metrics| {
                metrics.wal_flush_count.inc();
                metrics.wal_flush_time_total_us.inc_by(elapsed_us);
                metrics.wal_flush_time_max_us.update_max(elapsed_us);
            });
        }
        Ok(())
    }

    fn sync_writer_with_telemetry(&self, writer: &mut WriterState) -> KvResult<()> {
        let started = self.metrics.is_some().then(Instant::now);
        let result = match writer.direct_io.as_mut() {
            Some(direct_io) => direct_io.sync(),
            None => writer
                .file
                .flush()
                .and_then(|()| sync_file_data(&writer.file))
                .map_err(KvError::Io),
        };
        let elapsed = started.map(|started| started.elapsed());
        if let (Some(metrics), Some(elapsed)) = (self.metrics.as_deref(), elapsed) {
            metrics.wal_flush_latency_ns.observe(duration_ns(elapsed));
        }
        if let Err(error) = result {
            self.record_metrics(|metrics| metrics.wal_sync_failure_count.inc());
            return Err(error);
        }
        if let Some(elapsed) = elapsed {
            let elapsed_us = elapsed.as_micros() as u64;
            self.record_metrics(|metrics| {
                metrics.wal_flush_count.inc();
                metrics.wal_flush_time_total_us.inc_by(elapsed_us);
                metrics.wal_flush_time_max_us.update_max(elapsed_us);
            });
        }
        Ok(())
    }

    fn should_sync_writer(&self, writer: &WriterState) -> bool {
        if writer.pending_writes_since_sync == 0 {
            return false;
        }

        if writer.pending_writes_since_sync >= self.options.wal_sync_every_n_writes {
            return true;
        }

        writer.last_sync_at.elapsed()
            >= Duration::from_millis(self.options.wal_sync_max_interval_ms)
    }

    fn maybe_sync_writer(&self, writer: &mut WriterState, force: bool) -> KvResult<()> {
        if !force && !self.should_sync_writer(writer) {
            return Ok(());
        }

        if writer.pending_writes_since_sync == 0 {
            return Ok(());
        }

        self.sync_writer_with_telemetry(writer)?;
        writer.pending_writes_since_sync = 0;
        writer.last_sync_at = Instant::now();
        Ok(())
    }

    fn current_telemetry(&self) -> DiskTelemetry {
        let Some(metrics) = self.metrics.as_deref() else {
            return DiskTelemetry::default();
        };
        let wal_pending_writes = self
            .writer
            .lock()
            .map(|writer| writer.pending_writes_since_sync)
            .unwrap_or(0);
        let (segment_count, segment_total_bytes) = self
            .segment_stats
            .lock()
            .map(|stats| {
                let total_bytes: u64 = stats.values().map(|entry| entry.size_bytes).sum();
                (stats.len() as u64, total_bytes)
            })
            .unwrap_or((0, 0));

        let direct = self
            .writer
            .lock()
            .ok()
            .and_then(|writer| writer.direct_io.as_ref().map(DirectIoWriter::metrics))
            .unwrap_or_default();
        DiskTelemetry {
            bytes_read: metrics.bytes_read.get(),
            bytes_written: metrics.bytes_written.get(),
            disk_queue_depth_current: metrics.disk_queue_depth_current.get(),
            disk_queue_depth_max: metrics.disk_queue_depth_max.get(),
            wal_flush_count: metrics.wal_flush_count.get(),
            wal_flush_time_total_us: metrics.wal_flush_time_total_us.get(),
            wal_flush_time_max_us: metrics.wal_flush_time_max_us.get(),
            wal_flush_latency_ns: metrics.wal_flush_latency_ns.snapshot(),
            wal_pending_writes,
            durable_write_count: metrics.durable_write_count.get(),
            wal_sync_failure_count: metrics.wal_sync_failure_count.get(),
            recovery_truncation_count: metrics.recovery_truncation_count.get(),
            compaction_count: metrics.compaction_count.get(),
            compaction_failure_count: metrics.compaction_failure_count.get(),
            segment_count,
            segment_total_bytes,
            direct_io_submissions: direct.submissions,
            direct_io_completions: direct.completions,
            direct_io_submitted_bytes: direct.submitted_bytes,
            direct_io_logical_bytes: direct.logical_bytes,
            direct_io_short_writes: direct.short_writes,
            direct_io_eagain_retries: direct.eagain_retries,
            direct_io_queue_full: direct.queue_full,
            direct_io_cqe_errors: direct.cqe_errors,
            direct_io_cancellations: direct.cancellations,
            direct_io_syncs: direct.syncs,
            direct_io_buffers_total: direct.buffers_total,
            direct_io_buffers_free: direct.buffers_free,
            direct_io_buffers_in_use_max: direct.buffers_in_use_max,
            direct_io_in_flight: direct.in_flight,
            direct_io_in_flight_max: direct.in_flight_max,
            direct_io_submit_latency_ns: direct.submit_latency_ns,
            direct_io_completion_latency_ns: direct.completion_latency_ns,
            direct_io_fallback_activations: metrics.direct_io_fallback_activations.get(),
        }
    }

    fn replay_segment(
        path: &Path,
        file_id: u64,
        is_last: bool,
        options: &BitcaskOptions,
        keydir: &DashMap<Bytes, DiskPointer>,
        stale_by_file: &mut BTreeMap<u64, u64>,
        faults: &dyn BitcaskFaults,
    ) -> KvResult<ReplayResult> {
        let mut file = OpenOptions::new().read(true).write(true).open(path)?;
        let reader_file = run_bitcask_stage(faults, BitcaskStage::ReplayClone, || {
            file.try_clone().map_err(KvError::Io)
        })?;
        let mut reader = BufReader::new(reader_file);

        let mut offset = 0u64;
        let mut valid_end = 0u64;
        let mut truncated_tail = false;

        loop {
            let entry_start = offset;
            let mut op_buf = [0u8; 1];
            match run_bitcask_stage(faults, BitcaskStage::ReplayOperationRead, || {
                classify_replay_op_read(reader.read_exact(&mut op_buf))
            })? {
                ReplayOpRead::Entry => {}
                ReplayOpRead::End => break,
            }

            let op = op_buf[0];
            let (header_size, remaining_header_len, has_written_at, replay_operation) = match op {
                OP_SET_V1 => (
                    HEADER_V1_SIZE,
                    HEADER_V1_SIZE - 1,
                    false,
                    ReplayOperation::Set,
                ),
                OP_DELETE_V1 => (
                    HEADER_V1_SIZE,
                    HEADER_V1_SIZE - 1,
                    false,
                    ReplayOperation::Delete,
                ),
                OP_SET_V2 => (
                    HEADER_V2_SIZE,
                    HEADER_V2_SIZE - 1,
                    true,
                    ReplayOperation::Set,
                ),
                OP_DELETE_V2 => (
                    HEADER_V2_SIZE,
                    HEADER_V2_SIZE - 1,
                    true,
                    ReplayOperation::Delete,
                ),
                _ => {
                    if is_last {
                        truncated_tail = true;
                        break;
                    }
                    return Err(KvError::InvalidData(
                        "invalid op code in historical segment",
                    ));
                }
            };

            let mut remaining_header = vec![0u8; remaining_header_len];
            match reader.read_exact(&mut remaining_header) {
                Ok(()) => {}
                Err(err) if is_recoverable_active_tail(&err, is_last) => {
                    truncated_tail = true;
                    break;
                }
                Err(err) => return Err(KvError::Io(err)),
            }

            let key_len = u32::from_le_bytes([
                remaining_header[0],
                remaining_header[1],
                remaining_header[2],
                remaining_header[3],
            ]) as usize;
            let value_len = u32::from_le_bytes([
                remaining_header[4],
                remaining_header[5],
                remaining_header[6],
                remaining_header[7],
            ]) as usize;
            validate_record_lengths(options, key_len, value_len)?;
            let total_len = (header_size as u64 + key_len as u64 + value_len as u64) as u32;

            let expires_raw = u64::from_le_bytes([
                remaining_header[8],
                remaining_header[9],
                remaining_header[10],
                remaining_header[11],
                remaining_header[12],
                remaining_header[13],
                remaining_header[14],
                remaining_header[15],
            ]);
            let class_raw = remaining_header[16];
            let (written_at_ms, crc_expected, metadata_for_crc) = if has_written_at {
                let written = u64::from_le_bytes([
                    remaining_header[17],
                    remaining_header[18],
                    remaining_header[19],
                    remaining_header[20],
                    remaining_header[21],
                    remaining_header[22],
                    remaining_header[23],
                    remaining_header[24],
                ]);
                let crc = u32::from_le_bytes([
                    remaining_header[25],
                    remaining_header[26],
                    remaining_header[27],
                    remaining_header[28],
                ]);
                let mut metadata = [0u8; 17];
                metadata[..8].copy_from_slice(&expires_raw.to_le_bytes());
                metadata[8] = class_raw;
                metadata[9..].copy_from_slice(&written.to_le_bytes());
                (written, crc, metadata.to_vec())
            } else {
                let crc = u32::from_le_bytes([
                    remaining_header[17],
                    remaining_header[18],
                    remaining_header[19],
                    remaining_header[20],
                ]);
                let mut metadata = [0u8; 9];
                metadata[..8].copy_from_slice(&expires_raw.to_le_bytes());
                metadata[8] = class_raw;
                (entry_start, crc, metadata.to_vec())
            };

            let mut key_buf = vec![0u8; key_len];
            match reader.read_exact(&mut key_buf) {
                Ok(()) => {}
                Err(err) if is_recoverable_active_tail(&err, is_last) => {
                    truncated_tail = true;
                    break;
                }
                Err(err) => return Err(KvError::Io(err)),
            }

            let mut value_buf = vec![0u8; value_len];
            if value_len > 0 {
                match reader.read_exact(&mut value_buf) {
                    Ok(()) => {}
                    Err(err) if is_recoverable_active_tail(&err, is_last) => {
                        truncated_tail = true;
                        break;
                    }
                    Err(err) => return Err(KvError::Io(err)),
                }
            }

            let crc_actual = crc_for(
                op,
                key_len as u32,
                value_len as u32,
                metadata_for_crc.as_slice(),
                &key_buf,
                &value_buf,
            );
            if crc_actual != crc_expected {
                if is_last {
                    truncated_tail = true;
                    break;
                }
                return Err(KvError::InvalidData("crc mismatch in historical segment"));
            }

            let key = Bytes::from(key_buf);
            let pointer = DiskPointer {
                file_id,
                offset: entry_start,
                total_len,
                written_at_ms,
                expires_at_ms: (expires_raw != 0).then_some(expires_raw),
            };

            match replay_operation {
                ReplayOperation::Set => {
                    if let Some(previous) = keydir.insert(key, pointer) {
                        add_stale(stale_by_file, previous);
                    }
                }
                ReplayOperation::Delete => {
                    keydir
                        .remove(&key)
                        .into_iter()
                        .for_each(|(_, previous)| add_stale(stale_by_file, previous));
                    *stale_by_file.entry(file_id).or_insert(0) =
                        stale_by_file.get(&file_id).copied().unwrap_or(0) + u64::from(total_len);
                }
            }

            // A successfully read record is physically contained by this u64-sized file.
            offset += u64::from(total_len);
            valid_end = offset;
        }

        if truncated_tail {
            run_bitcask_stage(faults, BitcaskStage::ReplayTruncate, || {
                file.set_len(valid_end).map_err(KvError::Io)
            })?;
            run_bitcask_stage(faults, BitcaskStage::ReplaySync, || {
                file.sync_data().map_err(KvError::Io)
            })?;
            return Ok(ReplayResult {
                size_bytes: valid_end,
                truncated_tail: true,
            });
        }

        let end = run_bitcask_stage(faults, BitcaskStage::ReplayEndSeek, || {
            file.seek(SeekFrom::End(0)).map_err(KvError::Io)
        })?;
        Ok(ReplayResult {
            size_bytes: end,
            truncated_tail: false,
        })
    }

    fn append_set(
        &self,
        key: &Bytes,
        record: &ValueRecord,
        durability: WriteDurability,
        defer_sync: bool,
        writer: &mut WriterState,
        stats: &mut BTreeMap<u64, SegmentStats>,
    ) -> KvResult<()> {
        validate_record_lengths(&self.options, key.len(), record.value.len())?;
        let entry_size = validated_record_size_u64(key.len(), record.value.len());
        if writer.size_bytes > 0
            && writer.size_bytes.saturating_add(entry_size) > self.options.max_segment_bytes
        {
            self.rotate_segment(writer, stats)?;
        }

        let written_at_ms = now_ms();
        let offset = writer.size_bytes;
        let previous_pending = writer.pending_writes_since_sync;
        let mut write =
            |file: &mut File| write_set_entry(file, key.as_ref(), record, written_at_ms);
        let total_len = write_entry_with_rollback(&mut writer.file, offset, &mut write)?;
        let force_sync = durability == WriteDurability::Durable;
        if defer_sync {
            writer.pending_writes_since_sync = previous_pending.saturating_add(1);
        } else {
            let mut sync = |writer: &mut WriterState| self.maybe_sync_writer(writer, force_sync);
            run_bitcask_stage(self.faults.as_ref(), BitcaskStage::AppendSetSync, || {
                stage_and_sync_append(writer, offset, previous_pending, &mut sync)
            })?;
        }
        self.record_metrics(|metrics| {
            if force_sync && !defer_sync {
                metrics.durable_write_count.inc();
            }
            metrics.bytes_written.inc_by(total_len);
        });
        writer.size_bytes = writer.size_bytes.saturating_add(total_len);

        let pointer = DiskPointer {
            file_id: writer.file_id,
            offset,
            total_len: total_len as u32,
            written_at_ms,
            expires_at_ms: record.expires_at_ms,
        };

        if let Some(previous) = self.keydir.insert(key.clone(), pointer) {
            mark_stale(stats, previous);
        }
        mark_size(stats, writer.file_id, writer.size_bytes);

        Ok(())
    }

    fn append_delete(
        &self,
        key: &[u8],
        durability: WriteDurability,
        defer_sync: bool,
        writer: &mut WriterState,
        stats: &mut BTreeMap<u64, SegmentStats>,
    ) -> KvResult<()> {
        validate_record_lengths(&self.options, key.len(), 0)?;
        if !self.keydir.contains_key(key) {
            return Ok(());
        }

        let entry_size = validated_record_size_u64(key.len(), 0);
        if writer.size_bytes > 0
            && writer.size_bytes.saturating_add(entry_size) > self.options.max_segment_bytes
        {
            run_bitcask_stage(
                self.faults.as_ref(),
                BitcaskStage::AppendDeleteRotate,
                || self.rotate_segment(writer, stats),
            )?;
        }

        let offset = writer.size_bytes;
        let written_at_ms = now_ms();
        let previous_pending = writer.pending_writes_since_sync;
        let mut write = |file: &mut File| write_delete_entry(file, key, written_at_ms);
        let total_len = write_entry_with_rollback(&mut writer.file, offset, &mut write)?;
        let force_sync = durability == WriteDurability::Durable;
        if defer_sync {
            writer.pending_writes_since_sync = previous_pending.saturating_add(1);
        } else {
            let mut sync = |writer: &mut WriterState| self.maybe_sync_writer(writer, force_sync);
            run_bitcask_stage(self.faults.as_ref(), BitcaskStage::AppendDeleteSync, || {
                stage_and_sync_append(writer, offset, previous_pending, &mut sync)
            })?;
        }
        self.record_metrics(|metrics| {
            if force_sync && !defer_sync {
                metrics.durable_write_count.inc();
            }
            metrics.bytes_written.inc_by(total_len);
        });
        writer.size_bytes = writer.size_bytes.saturating_add(total_len);

        self.keydir
            .remove(key)
            .into_iter()
            .for_each(|(_, previous)| mark_stale(stats, previous));
        mark_stale(
            stats,
            DiskPointer {
                file_id: writer.file_id,
                offset,
                total_len: total_len as u32,
                written_at_ms,
                expires_at_ms: None,
            },
        );
        mark_size(stats, writer.file_id, writer.size_bytes);

        Ok(())
    }

    fn append_warm_batch_direct(
        &self,
        commands: &[WarmWriteCommand],
        writer: &mut WriterState,
        stats: &mut BTreeMap<u64, SegmentStats>,
    ) -> KvResult<()> {
        if commands.is_empty() {
            return Ok(());
        }
        for command in commands {
            let value_len = match &command.operation {
                WarmWriteOperation::Upsert(record) => record.value.len(),
                WarmWriteOperation::Delete => 0,
            };
            validate_record_lengths(&self.options, command.key.len(), value_len)?;
        }

        let mut chunk_start = 0usize;
        while chunk_start < commands.len() {
            let first_size = warm_command_record_size(&commands[chunk_start]);
            if writer.size_bytes > 0
                && writer.size_bytes.saturating_add(first_size) > self.options.max_segment_bytes
            {
                run_bitcask_stage(self.faults.as_ref(), BitcaskStage::WarmRotate, || {
                    self.rotate_segment(writer, stats)
                })?;
            }

            let mut chunk_end = chunk_start;
            let mut chunk_bytes = 0u64;
            while chunk_end < commands.len() {
                let record_bytes = warm_command_record_size(&commands[chunk_end]);
                // The slice and all command payloads coexist in the process address space.
                let next_bytes = chunk_bytes + record_bytes;
                let projected = writer.size_bytes.saturating_add(next_bytes);
                if chunk_end > chunk_start && projected > self.options.max_segment_bytes {
                    break;
                }
                chunk_bytes = next_bytes;
                chunk_end += 1;
                if projected >= self.options.max_segment_bytes {
                    break;
                }
            }

            self.append_warm_chunk_direct(
                &commands[chunk_start..chunk_end],
                chunk_bytes,
                writer,
                stats,
            )?;
            chunk_start = chunk_end;
        }
        Ok(())
    }

    fn append_warm_chunk_direct(
        &self,
        commands: &[WarmWriteCommand],
        chunk_bytes: u64,
        writer: &mut WriterState,
        stats: &mut BTreeMap<u64, SegmentStats>,
    ) -> KvResult<()> {
        let logical_offset = writer.size_bytes;
        #[cfg(target_pointer_width = "64")]
        let payload_len = chunk_bytes as usize;
        #[cfg(not(target_pointer_width = "64"))]
        let payload_len = usize::try_from(chunk_bytes)
            .map_err(|_| KvError::InvalidData("direct WARM batch exceeds usize"))?;
        let written_at_ms = now_ms();
        let direct_io = run_bitcask_stage(
            self.faults.as_ref(),
            BitcaskStage::WarmDirectRequired,
            || {
                writer
                    .direct_io
                    .as_mut()
                    .ok_or(KvError::InvalidData("direct WARM writer is not configured"))
            },
        )?;

        let mut encode =
            |destination: &mut [u8]| encode_warm_batch_into(destination, commands, written_at_ms);
        let write_result = direct_io.write_with(logical_offset, payload_len, &mut encode);
        if let Err(error) = write_result {
            run_bitcask_stage(self.faults.as_ref(), BitcaskStage::WarmRecoverySeek, || {
                writer.file.seek(SeekFrom::End(0)).map_err(KvError::Io)
            })?;
            return Err(error);
        }
        let expected_end =
            run_bitcask_stage(self.faults.as_ref(), BitcaskStage::WarmLogicalEnd, || {
                logical_offset
                    .checked_add(chunk_bytes)
                    .ok_or(KvError::InvalidData("direct WARM logical end overflow"))
            })?;

        let mut record_offset = logical_offset;
        for command in commands {
            let total_len = warm_command_record_size(command);
            match &command.operation {
                WarmWriteOperation::Upsert(record) => {
                    let pointer = DiskPointer {
                        file_id: writer.file_id,
                        offset: record_offset,
                        total_len: total_len as u32,
                        written_at_ms,
                        expires_at_ms: record.expires_at_ms,
                    };
                    if let Some(previous) = self.keydir.insert(command.key.clone(), pointer) {
                        mark_stale(stats, previous);
                    }
                }
                WarmWriteOperation::Delete => {
                    self.keydir
                        .remove(&command.key)
                        .into_iter()
                        .for_each(|(_, previous)| mark_stale(stats, previous));
                    mark_stale(
                        stats,
                        DiskPointer {
                            file_id: writer.file_id,
                            offset: record_offset,
                            total_len: total_len as u32,
                            written_at_ms,
                            expires_at_ms: None,
                        },
                    );
                }
            }
            record_offset += total_len;
        }

        writer.size_bytes = expected_end;
        writer.pending_writes_since_sync = writer
            .pending_writes_since_sync
            .saturating_add(commands.len() as u64);
        self.record_metrics(|metrics| metrics.bytes_written.inc_by(chunk_bytes));
        mark_size(stats, writer.file_id, writer.size_bytes);
        Ok(())
    }

    fn compact_if_needed_locked(
        &self,
        writer: &mut WriterState,
        stats: &mut BTreeMap<u64, SegmentStats>,
    ) -> KvResult<bool> {
        let total_bytes: u64 = stats.values().map(|entry| entry.size_bytes).sum();
        let stale_bytes: u64 = stats.values().map(|entry| entry.stale_bytes).sum();
        if total_bytes == 0 {
            return Ok(false);
        }
        if stale_bytes < self.options.compaction_min_stale_bytes {
            return Ok(false);
        }
        let stale_ratio = stale_bytes as f64 / total_bytes as f64;
        if stale_ratio < self.options.compaction_min_stale_ratio {
            return Ok(false);
        }

        self.compact_runtime(writer, stats)?;
        Ok(true)
    }

    fn compact_runtime(
        &self,
        writer: &mut WriterState,
        stats: &mut BTreeMap<u64, SegmentStats>,
    ) -> KvResult<()> {
        self.compact_runtime_with(writer, stats, open_compacted_writer)
    }

    fn compact_runtime_with(
        &self,
        writer: &mut WriterState,
        stats: &mut BTreeMap<u64, SegmentStats>,
        open_compacted: fn(&Path, u64) -> KvResult<File>,
    ) -> KvResult<()> {
        let _generation = self
            .segment_generation
            .write()
            .map_err(|_| KvError::InvalidData("segment generation lock poisoned"))?;
        let mut live_entries = Vec::<(Bytes, DiskPointer)>::with_capacity(self.keydir.len());
        for entry in &self.keydir {
            live_entries.push((entry.key().clone(), *entry.value()));
        }
        live_entries.sort_by_key(|(_, pointer)| (pointer.file_id, pointer.offset));

        let new_file_id =
            run_bitcask_stage(self.faults.as_ref(), BitcaskStage::CompactSegmentId, || {
                writer
                    .file_id
                    .checked_add(1)
                    .ok_or(KvError::InvalidData("bitcask segment id exhausted"))
            })?;
        let temp_path = self.segment_temp_path(new_file_id);
        let final_path = self.segment_path(new_file_id);

        let mut temp_file =
            run_bitcask_stage(self.faults.as_ref(), BitcaskStage::CompactTempOpen, || {
                OpenOptions::new()
                    .create(true)
                    .read(true)
                    .write(true)
                    .truncate(true)
                    .open(&temp_path)
                    .map_err(KvError::Io)
            })?;

        let now = now_ms();
        let mut new_offset = 0u64;
        let mut new_index = Vec::<(Bytes, DiskPointer)>::with_capacity(live_entries.len());

        for (key, pointer) in live_entries {
            let maybe_record =
                run_bitcask_stage(self.faults.as_ref(), BitcaskStage::CompactRead, || {
                    self.read_record(pointer, now)
                })?;
            let record = match maybe_record {
                Some(record) => record,
                None => continue,
            };

            let total_len =
                run_bitcask_stage(self.faults.as_ref(), BitcaskStage::CompactWrite, || {
                    write_set_entry(&mut temp_file, key.as_ref(), &record, pointer.written_at_ms)
                })? as u64;
            self.record_metrics(|metrics| metrics.bytes_written.inc_by(total_len));
            let new_pointer = DiskPointer {
                file_id: new_file_id,
                offset: new_offset,
                total_len: total_len as u32,
                written_at_ms: pointer.written_at_ms,
                expires_at_ms: record.expires_at_ms,
            };
            new_offset += total_len;
            new_index.push((key, new_pointer));
        }

        run_bitcask_stage(self.faults.as_ref(), BitcaskStage::CompactSync, || {
            self.sync_file_with_telemetry(&mut temp_file)
        })?;
        rename(&temp_path, &final_path)?;
        Self::sync_directory(
            &self.base_dir,
            self.faults.as_ref(),
            self.directory_sync.as_ref(),
            BitcaskStage::CompactDirectoryBeforeActivation,
        )?;

        let new_writer_file = open_compacted(&final_path, new_offset)?;
        let new_reader = Arc::new(Self::open_segment_reader(&final_path, self.reader_direct)?);
        if let Some(direct_io) = writer.direct_io.as_mut() {
            run_bitcask_stage(
                self.faults.as_ref(),
                BitcaskStage::CompactDirectReopen,
                || direct_io.reopen(&final_path, new_offset),
            )?;
        }

        let previous_writer_file = std::mem::replace(&mut writer.file, new_writer_file);
        drop(previous_writer_file);
        writer.file_id = new_file_id;
        writer.size_bytes = new_offset;
        writer.pending_writes_since_sync = 0;
        writer.last_sync_at = Instant::now();

        self.keydir.clear();
        for (key, pointer) in new_index {
            self.keydir.insert(key, pointer);
        }
        self.segment_readers.clear();
        self.segment_readers.insert(new_file_id, new_reader);

        let old_ids: Vec<u64> = stats.keys().copied().collect();
        for file_id in old_ids {
            if file_id == new_file_id {
                continue;
            }
            run_bitcask_stage(self.faults.as_ref(), BitcaskStage::CompactRemoveOld, || {
                self.remove_segment_file(file_id)
            })?;
        }
        Self::sync_directory(
            &self.base_dir,
            self.faults.as_ref(),
            self.directory_sync.as_ref(),
            BitcaskStage::CompactDirectoryAfterRemove,
        )?;

        stats.clear();
        stats.insert(
            new_file_id,
            SegmentStats {
                size_bytes: new_offset,
                stale_bytes: 0,
            },
        );

        info!(
            new_file_id,
            size_bytes = new_offset,
            "runtime bitcask compaction completed"
        );
        self.record_metrics(|metrics| metrics.compaction_count.inc());
        Ok(())
    }

    fn rotate_segment(
        &self,
        writer: &mut WriterState,
        stats: &mut BTreeMap<u64, SegmentStats>,
    ) -> KvResult<()> {
        run_bitcask_stage(self.faults.as_ref(), BitcaskStage::RotateSync, || {
            self.maybe_sync_writer(writer, true)
        })?;
        if let Some(direct_io) = writer.direct_io.as_mut() {
            run_bitcask_stage(
                self.faults.as_ref(),
                BitcaskStage::RotateDirectFinalize,
                || direct_io.finalize(),
            )?;
        }
        let new_file_id =
            run_bitcask_stage(self.faults.as_ref(), BitcaskStage::RotateSegmentId, || {
                writer
                    .file_id
                    .checked_add(1)
                    .ok_or(KvError::InvalidData("bitcask segment id exhausted"))
            })?;
        let new_path = self.segment_path(new_file_id);
        let new_file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&new_path)?;
        run_bitcask_stage(self.faults.as_ref(), BitcaskStage::RotateFileSync, || {
            new_file.sync_data().map_err(KvError::Io)
        })?;
        Self::sync_directory(
            &self.base_dir,
            self.faults.as_ref(),
            self.directory_sync.as_ref(),
            BitcaskStage::RotateDirectorySync,
        )?;
        if let Some(direct_io) = writer.direct_io.as_mut() {
            run_bitcask_stage(
                self.faults.as_ref(),
                BitcaskStage::RotateDirectReopen,
                || direct_io.reopen(&new_path, 0),
            )?;
        }
        let new_reader = Arc::new(Self::open_segment_reader(&new_path, self.reader_direct)?);

        let old_writer_file = std::mem::replace(&mut writer.file, new_file);
        drop(old_writer_file);
        writer.file_id = new_file_id;
        writer.size_bytes = 0;
        stats.entry(new_file_id).or_default();
        self.segment_readers.insert(new_file_id, new_reader);
        Ok(())
    }

    fn read_record(&self, pointer: DiskPointer, now_ms: u64) -> KvResult<Option<ValueRecord>> {
        let reader = self
            .segment_readers
            .get(&pointer.file_id)
            .map(|entry| Arc::clone(entry.value()))
            .ok_or_else(|| {
                KvError::Io(std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    "Bitcask segment reader is unavailable",
                ))
            })?;
        let mut lease = self.reader_pool.acquire_timeout(Duration::from_millis(
            self.options.read_buffer_acquire_timeout_ms,
        ))?;
        let record_len = pointer.total_len as usize;
        run_bitcask_stage(self.faults.as_ref(), BitcaskStage::ReadSeek, || Ok(()))?;

        let record = if self.reader_direct {
            let alignment = self.options.read_buffer_alignment;
            let alignment_u64 = alignment as u64;
            let block_offset = pointer.offset / alignment_u64 * alignment_u64;
            let prefix = (pointer.offset - block_offset) as usize;
            let required = prefix
                .checked_add(record_len)
                .ok_or(KvError::InvalidData("Bitcask direct read length overflow"))?;
            let io_len = required
                .checked_add(alignment - 1)
                .map(|bytes| bytes / alignment * alignment)
                .ok_or(KvError::InvalidData("Bitcask aligned read length overflow"))?;
            if io_len > lease.as_mut_slice().len() {
                return Err(KvError::DirectIoBufferTooSmall {
                    required: io_len,
                    available: lease.as_mut_slice().len(),
                });
            }
            let buffer = &mut lease.as_mut_slice()[..io_len];
            let completed =
                run_bitcask_stage(self.faults.as_ref(), BitcaskStage::ReadExact, || {
                    read_at_retry(reader.as_ref(), buffer, block_offset)
                })?;
            if completed < required {
                return Err(KvError::DirectIoShortRead {
                    required,
                    completed,
                });
            }
            &buffer[prefix..required]
        } else {
            let buffer = &mut lease.as_mut_slice()[..record_len];
            run_bitcask_stage(self.faults.as_ref(), BitcaskStage::ReadExact, || {
                reader
                    .read_exact_at(buffer, pointer.offset)
                    .map_err(KvError::Io)
            })?;
            buffer
        };
        self.record_metrics(|metrics| metrics.bytes_read.inc_by(record_len as u64));

        match decode_set_record(record, now_ms) {
            Ok(record) => Ok(record),
            Err(err) => Err(KvError::Message(format!(
                "read_record failed: file_id={}, offset={}, total_len={}, err={}",
                pointer.file_id, pointer.offset, pointer.total_len, err
            ))),
        }
    }

    fn discover_segment_ids(
        base_dir: &Path,
        base_name: &str,
        faults: &dyn BitcaskFaults,
    ) -> KvResult<Vec<u64>> {
        let mut ids = Vec::new();
        let entries = run_bitcask_stage(faults, BitcaskStage::DiscoverReadDir, || {
            read_dir(base_dir).map_err(KvError::Io)
        })?;
        for entry in entries {
            let entry = run_bitcask_stage(faults, BitcaskStage::DiscoverEntry, || {
                entry.map_err(KvError::Io)
            })?;
            let name = match entry.file_name().into_string() {
                Ok(name) => name,
                Err(_) => continue,
            };
            if let Some(id) = parse_segment_id(base_name, &name) {
                ids.push(id);
            }
        }
        ids.sort_unstable();
        Ok(ids)
    }

    fn cleanup_stale_temp_files(
        base_dir: &Path,
        base_name: &str,
        faults: &dyn BitcaskFaults,
        directory_sync: &dyn DirectorySync,
    ) -> KvResult<()> {
        let prefix = format!("{base_name}.segment.");
        let mut removed_any = false;
        let entries = run_bitcask_stage(faults, BitcaskStage::CleanupReadDir, || {
            read_dir(base_dir).map_err(KvError::Io)
        })?;
        for entry in entries {
            let entry = run_bitcask_stage(faults, BitcaskStage::CleanupEntry, || {
                entry.map_err(KvError::Io)
            })?;
            let name = match entry.file_name().into_string() {
                Ok(name) => name,
                Err(_) => continue,
            };
            let is_owned_temp = name
                .strip_prefix(&prefix)
                .and_then(|suffix| suffix.strip_suffix(".tmp"))
                .is_some_and(|id| id.parse::<u64>().is_ok());
            if is_owned_temp {
                run_bitcask_stage(faults, BitcaskStage::CleanupRemove, || {
                    remove_file(entry.path()).map_err(KvError::Io)
                })?;
                removed_any = true;
            }
        }
        if removed_any {
            Self::sync_directory(base_dir, faults, directory_sync, BitcaskStage::CleanupSync)?;
        }
        Ok(())
    }

    fn sync_directory(
        path: &Path,
        faults: &dyn BitcaskFaults,
        directory_sync: &dyn DirectorySync,
        stage: BitcaskStage,
    ) -> KvResult<()> {
        let directory = run_bitcask_stage(faults, BitcaskStage::SyncDirectoryOpen, || {
            File::open(path).map_err(KvError::Io)
        })?;
        run_bitcask_stage(faults, stage, || {
            run_bitcask_stage(faults, BitcaskStage::SyncDirectoryFlush, || {
                directory_sync.sync(&directory)
            })
        })
    }

    fn segment_path(&self, file_id: u64) -> PathBuf {
        Self::segment_path_for(&self.base_dir, &self.base_name, file_id)
    }

    fn segment_path_for(base_dir: &Path, base_name: &str, file_id: u64) -> PathBuf {
        let file_name = format!("{base_name}.segment.{file_id:020}");
        base_dir.join(file_name)
    }

    fn segment_temp_path(&self, file_id: u64) -> PathBuf {
        self.base_dir
            .join(format!("{}.segment.{file_id:020}.tmp", self.base_name))
    }

    fn remove_segment_file(&self, file_id: u64) -> KvResult<()> {
        let path = self.segment_path(file_id);
        match remove_file(path) {
            Ok(()) => Ok(()),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(err) => Err(KvError::Io(err)),
        }
    }
}

#[async_trait]
impl DiskRepository for BitcaskDiskRepository {
    async fn get(&self, key: &[u8], now_ms: u64) -> KvResult<Option<ValueRecord>> {
        let _queue_guard = self.enter_disk_queue();
        for _attempt in 0..3 {
            let (pointer, read_result) = {
                let _generation = self
                    .segment_generation
                    .read()
                    .map_err(|_| KvError::InvalidData("segment generation lock poisoned"))?;
                let pointer = match self.keydir.get(key) {
                    Some(pointer) => *pointer,
                    None => return Ok(None),
                };
                (pointer, self.read_record(pointer, now_ms))
            };

            match read_result {
                Ok(Some(value)) => return Ok(Some(value)),
                Ok(None) => {
                    if self
                        .keydir
                        .remove_if(key, |_, current| *current == pointer)
                        .is_some()
                    {
                        let mut stats = self
                            .segment_stats
                            .lock()
                            .map_err(|_| KvError::InvalidData("segment stats mutex poisoned"))?;
                        mark_stale(&mut stats, pointer);
                    }
                    return Ok(None);
                }
                Err(KvError::Io(err)) if err.kind() == std::io::ErrorKind::NotFound => continue,
                Err(err) => {
                    let current_pointer = self.keydir.get(key).map(|entry| *entry);
                    if let Some(current_pointer) = current_pointer
                        && current_pointer != pointer
                    {
                        continue;
                    }
                    if current_pointer.is_none() {
                        return Ok(None);
                    }
                    return Err(err);
                }
            }
        }

        Ok(None)
    }

    #[tracing::instrument(
        name = "wal.append",
        skip_all,
        fields(
            key_len = key.len(),
            value_len = record.value.len(),
            storage_class = ?record.class,
            ?durability,
            backend = self.backend_name()
        )
    )]
    async fn set_with_durability(
        &self,
        key: Bytes,
        record: ValueRecord,
        durability: WriteDurability,
    ) -> KvResult<()> {
        let _queue_guard = self.enter_disk_queue();
        let mut writer = self
            .writer
            .lock()
            .map_err(|_| KvError::InvalidData("writer mutex poisoned"))?;
        let mut stats = self
            .segment_stats
            .lock()
            .map_err(|_| KvError::InvalidData("segment stats mutex poisoned"))?;

        if writer.direct_io.is_some() {
            let command = WarmWriteCommand::new(
                WarmWriteSequence::new(1)?,
                key,
                WarmWriteOperation::Upsert(record),
            )?;
            self.append_warm_batch_direct(std::slice::from_ref(&command), &mut writer, &mut stats)?;
            if durability == WriteDurability::Durable {
                self.maybe_sync_writer(&mut writer, true)?;
                self.record_metrics(|metrics| metrics.durable_write_count.inc());
            }
            return Ok(());
        }
        self.append_set(&key, &record, durability, false, &mut writer, &mut stats)
    }

    #[tracing::instrument(
        name = "wal.delete",
        skip_all,
        fields(key_len = key.len(), ?durability, backend = self.backend_name())
    )]
    async fn delete_with_durability(
        &self,
        key: &[u8],
        durability: WriteDurability,
    ) -> KvResult<()> {
        let _queue_guard = self.enter_disk_queue();
        let mut writer = self
            .writer
            .lock()
            .map_err(|_| KvError::InvalidData("writer mutex poisoned"))?;
        let mut stats = self
            .segment_stats
            .lock()
            .map_err(|_| KvError::InvalidData("segment stats mutex poisoned"))?;

        if writer.direct_io.is_some() {
            if !self.keydir.contains_key(key) {
                return Ok(());
            }
            let command = WarmWriteCommand::new(
                WarmWriteSequence::new(1)?,
                Bytes::copy_from_slice(key),
                WarmWriteOperation::Delete,
            )?;
            self.append_warm_batch_direct(std::slice::from_ref(&command), &mut writer, &mut stats)?;
            if durability == WriteDurability::Durable {
                self.maybe_sync_writer(&mut writer, true)?;
                self.record_metrics(|metrics| metrics.durable_write_count.inc());
            }
            return Ok(());
        }
        self.append_delete(key, durability, false, &mut writer, &mut stats)
    }

    #[tracing::instrument(
        name = "wal.sync",
        skip_all,
        fields(backend = self.backend_name())
    )]
    async fn sync(&self) -> KvResult<()> {
        let _queue_guard = self.enter_disk_queue();
        let mut writer = self
            .writer
            .lock()
            .map_err(|_| KvError::InvalidData("writer mutex poisoned"))?;
        self.maybe_sync_writer(&mut writer, true)
    }

    async fn compact_if_needed(&self) -> KvResult<bool> {
        let _queue_guard = self.enter_disk_queue();
        let mut writer = self
            .writer
            .lock()
            .map_err(|_| KvError::InvalidData("writer mutex poisoned"))?;
        let mut stats = self
            .segment_stats
            .lock()
            .map_err(|_| KvError::InvalidData("segment stats mutex poisoned"))?;
        self.compact_if_needed_locked(&mut writer, &mut stats)
            .inspect_err(|error| {
                self.record_metrics(|metrics| metrics.compaction_failure_count.inc());
                report_compaction_failure(error);
            })
    }

    #[tracing::instrument(
        name = "wal.warm_batch",
        skip_all,
        fields(
            partition,
            batch_ops = commands.len(),
            first_sequence = commands.first().map_or(0, |command| command.sequence.get()),
            last_sequence = commands.last().map_or(0, |command| command.sequence.get()),
            backend = self.backend_name()
        )
    )]
    async fn persist_warm_batch(
        &self,
        partition: usize,
        commands: &[WarmWriteCommand],
    ) -> KvResult<()> {
        self.persist_batch_with_durability(partition, commands, WriteDurability::Eventual)
            .await
    }

    #[tracing::instrument(
        name = "wal.batch",
        skip_all,
        fields(
            partition = _partition,
            batch_ops = commands.len(),
            ?durability,
            backend = self.backend_name()
        )
    )]
    async fn persist_batch_with_durability(
        &self,
        _partition: usize,
        commands: &[WarmWriteCommand],
        durability: WriteDurability,
    ) -> KvResult<()> {
        let _queue_guard = self.enter_disk_queue();
        let mut writer = self
            .writer
            .lock()
            .map_err(|_| KvError::InvalidData("writer mutex poisoned"))?;
        let mut stats = self
            .segment_stats
            .lock()
            .map_err(|_| KvError::InvalidData("segment stats mutex poisoned"))?;
        if writer.direct_io.is_some() {
            self.append_warm_batch_direct(commands, &mut writer, &mut stats)?;
            if durability == WriteDurability::Durable && !commands.is_empty() {
                self.maybe_sync_writer(&mut writer, true)?;
                self.record_metrics(|metrics| {
                    metrics.durable_write_count.inc_by(commands.len() as u64);
                });
            }
            return Ok(());
        }
        for command in commands {
            match &command.operation {
                WarmWriteOperation::Upsert(record) => self.append_set(
                    &command.key,
                    record,
                    WriteDurability::Eventual,
                    true,
                    &mut writer,
                    &mut stats,
                )?,
                WarmWriteOperation::Delete => self.append_delete(
                    &command.key,
                    WriteDurability::Eventual,
                    true,
                    &mut writer,
                    &mut stats,
                )?,
            }
        }
        if durability == WriteDurability::Durable && !commands.is_empty() {
            self.maybe_sync_writer(&mut writer, true)?;
            self.record_metrics(|metrics| {
                metrics.durable_write_count.inc_by(commands.len() as u64);
            });
        }
        Ok(())
    }

    fn backend_name(&self) -> &'static str {
        match self.writer.lock() {
            Ok(writer) if writer.direct_io.is_some() => "io-uring-odirect-bitcask",
            _ if self.direct_io_fallback_active => "posix-bitcask-fallback",
            _ => "posix-bitcask",
        }
    }

    fn contains_key(&self, key: &[u8]) -> bool {
        self.keydir.contains_key(key)
    }

    fn contains_key_at(&self, key: &[u8], now_ms: u64) -> bool {
        self.keydir
            .get(key)
            .is_some_and(|pointer| !pointer.is_expired(now_ms))
    }

    fn len(&self) -> usize {
        self.keydir.len()
    }

    fn live_len(&self, now_ms: u64) -> usize {
        self.keydir
            .iter()
            .filter(|entry| !entry.value().is_expired(now_ms))
            .count()
    }

    fn is_empty(&self) -> bool {
        self.keydir.is_empty()
    }

    fn expired_keys(&self, now_ms: u64, limit: usize) -> Vec<Bytes> {
        self.keydir
            .iter()
            .filter(|entry| entry.value().is_expired(now_ms))
            .take(limit)
            .map(|entry| entry.key().clone())
            .collect()
    }

    fn sweep_expired(&self, now_ms: u64, limit: usize) -> usize {
        if limit == 0 {
            return 0;
        }

        let expired: Vec<(Bytes, DiskPointer)> = self
            .keydir
            .iter()
            .filter(|entry| entry.value().is_expired(now_ms))
            .take(limit)
            .map(|entry| (entry.key().clone(), *entry.value()))
            .collect();
        let mut removed = Vec::with_capacity(expired.len());
        for (key, pointer) in expired {
            removed.extend(
                self.keydir
                    .remove_if(&key, |_, current| *current == pointer)
                    .map(|_| pointer),
            );
        }

        if !removed.is_empty() {
            match self.segment_stats.lock() {
                Ok(mut stats) => {
                    for pointer in &removed {
                        mark_stale(&mut stats, *pointer);
                    }
                }
                Err(_) => error!("segment stats mutex poisoned during TTL sweep"),
            }
        }
        removed.len()
    }

    fn telemetry(&self) -> DiskTelemetry {
        self.current_telemetry()
    }
}

impl Drop for BitcaskDiskRepository {
    fn drop(&mut self) {
        let Ok(writer) = self.writer.get_mut() else {
            error!("writer mutex poisoned during bitcask drop");
            return;
        };
        if writer.pending_writes_since_sync == 0 {
            return;
        }
        let result = match writer.direct_io.as_mut() {
            Some(direct_io) => direct_io.finalize(),
            None => writer
                .file
                .flush()
                .and_then(|()| writer.file.sync_data())
                .map_err(KvError::Io),
        };
        if let Err(err) = result {
            error!(error = %err, "best-effort bitcask drop sync failed");
        }
    }
}

fn decode_set_record(frame: &[u8], now_ms: u64) -> KvResult<Option<ValueRecord>> {
    if frame.len() < HEADER_V1_SIZE {
        return Err(KvError::InvalidData("bitcask entry too short"));
    }

    let op = frame[0];
    let has_written_at = match op {
        OP_SET_V1 => false,
        OP_SET_V2 => true,
        OP_DELETE_V1 | OP_DELETE_V2 => return Ok(None),
        _ => {
            let preview_len = frame.len().min(12);
            return Err(KvError::Message(format!(
                "invalid op code in data frame: op={op}, len={}, preview={:?}",
                frame.len(),
                &frame[..preview_len]
            )));
        }
    };

    let key_len = u32::from_le_bytes([frame[1], frame[2], frame[3], frame[4]]) as usize;
    let value_len = u32::from_le_bytes([frame[5], frame[6], frame[7], frame[8]]) as usize;
    let expires_raw = u64::from_le_bytes([
        frame[9], frame[10], frame[11], frame[12], frame[13], frame[14], frame[15], frame[16],
    ]);
    let class_raw = frame[17];

    let (header_size, crc_expected, metadata_for_crc) = if has_written_at {
        if frame.len() < HEADER_V2_SIZE {
            return Err(KvError::InvalidData("bitcask v2 entry too short"));
        }
        let written_at = u64::from_le_bytes([
            frame[18], frame[19], frame[20], frame[21], frame[22], frame[23], frame[24], frame[25],
        ]);
        let crc_expected = u32::from_le_bytes([frame[26], frame[27], frame[28], frame[29]]);
        let mut metadata = [0u8; 17];
        metadata[..8].copy_from_slice(&expires_raw.to_le_bytes());
        metadata[8] = class_raw;
        metadata[9..].copy_from_slice(&written_at.to_le_bytes());
        (HEADER_V2_SIZE, crc_expected, metadata.to_vec())
    } else {
        let crc_expected = u32::from_le_bytes([frame[18], frame[19], frame[20], frame[21]]);
        let mut metadata = [0u8; 9];
        metadata[..8].copy_from_slice(&expires_raw.to_le_bytes());
        metadata[8] = class_raw;
        (HEADER_V1_SIZE, crc_expected, metadata.to_vec())
    };

    let key_start = header_size;
    let key_end = key_start.saturating_add(key_len);
    let value_end = key_end.saturating_add(value_len);
    if value_end != frame.len() {
        return Err(KvError::InvalidData("bitcask frame length mismatch"));
    }

    let key = &frame[key_start..key_end];
    let value = &frame[key_end..value_end];

    let crc_actual = crc_for(
        op,
        key_len as u32,
        value_len as u32,
        metadata_for_crc.as_slice(),
        key,
        value,
    );
    if crc_actual != crc_expected {
        return Err(KvError::InvalidData("crc mismatch on read"));
    }

    let class = StorageClass::from_u8(class_raw).ok_or(KvError::InvalidData("invalid class"))?;
    let expires_at_ms = if expires_raw == 0 {
        None
    } else {
        Some(expires_raw)
    };
    if expires_at_ms.is_some_and(|expires_at| now_ms >= expires_at) {
        return Ok(None);
    }

    Ok(Some(ValueRecord {
        value: Bytes::copy_from_slice(value),
        class,
        expires_at_ms,
    }))
}

fn write_set_entry(
    file: &mut impl Write,
    key: &[u8],
    record: &ValueRecord,
    written_at_ms: u64,
) -> KvResult<u32> {
    write_set_entry_with_faults(file, key, record, written_at_ms, &NoBitcaskFaults)
}

fn write_set_entry_with_faults(
    file: &mut impl Write,
    key: &[u8],
    record: &ValueRecord,
    written_at_ms: u64,
    faults: &dyn BitcaskFaults,
) -> KvResult<u32> {
    let total_len = run_bitcask_stage(faults, BitcaskStage::WriteSetSize, || {
        record_size_u32(key.len(), record.value.len())
    })?;
    let key_len = key.len() as u32;
    let value_len = record.value.len() as u32;
    let expires_raw = record.expires_at_ms.unwrap_or(0);
    let class_raw = record.class.as_u8();

    let mut metadata = [0u8; 17];
    metadata[..8].copy_from_slice(&expires_raw.to_le_bytes());
    metadata[8] = class_raw;
    metadata[9..].copy_from_slice(&written_at_ms.to_le_bytes());

    let crc = crc_for(
        OP_SET_V2,
        key_len,
        value_len,
        &metadata,
        key,
        record.value.as_ref(),
    );

    file.write_all(&[OP_SET_V2])?;
    file.write_all(&key_len.to_le_bytes())?;
    file.write_all(&value_len.to_le_bytes())?;
    file.write_all(&expires_raw.to_le_bytes())?;
    file.write_all(&[class_raw])?;
    file.write_all(&written_at_ms.to_le_bytes())?;
    file.write_all(&crc.to_le_bytes())?;
    file.write_all(key)?;
    file.write_all(record.value.as_ref())?;

    Ok(total_len)
}

fn write_delete_entry(file: &mut impl Write, key: &[u8], written_at_ms: u64) -> KvResult<u32> {
    write_delete_entry_with_faults(file, key, written_at_ms, &NoBitcaskFaults)
}

fn write_delete_entry_with_faults(
    file: &mut impl Write,
    key: &[u8],
    written_at_ms: u64,
    faults: &dyn BitcaskFaults,
) -> KvResult<u32> {
    let total_len = run_bitcask_stage(faults, BitcaskStage::WriteDeleteSize, || {
        record_size_u32(key.len(), 0)
    })?;
    let key_len = key.len() as u32;
    let value_len = 0u32;
    let mut metadata = [0u8; 17];
    metadata[9..].copy_from_slice(&written_at_ms.to_le_bytes());
    let crc = crc_for(OP_DELETE_V2, key_len, value_len, &metadata, key, &[]);

    file.write_all(&[OP_DELETE_V2])?;
    file.write_all(&key_len.to_le_bytes())?;
    file.write_all(&value_len.to_le_bytes())?;
    file.write_all(&0u64.to_le_bytes())?;
    file.write_all(&[0u8])?;
    file.write_all(&written_at_ms.to_le_bytes())?;
    file.write_all(&crc.to_le_bytes())?;
    file.write_all(key)?;

    Ok(total_len)
}

fn warm_command_record_size(command: &WarmWriteCommand) -> u64 {
    let value_len = match &command.operation {
        WarmWriteOperation::Upsert(record) => record.value.len(),
        WarmWriteOperation::Delete => 0,
    };
    validated_record_size_u64(command.key.len(), value_len)
}

fn encode_warm_entry_into(
    destination: &mut [u8],
    command: &WarmWriteCommand,
    written_at_ms: u64,
) -> KvResult<u32> {
    encode_warm_entry_into_with_faults(destination, command, written_at_ms, &NoBitcaskFaults)
}

fn encode_warm_entry_into_with_faults(
    destination: &mut [u8],
    command: &WarmWriteCommand,
    written_at_ms: u64,
    faults: &dyn BitcaskFaults,
) -> KvResult<u32> {
    let (op, value, expires_raw, class_raw) = match &command.operation {
        WarmWriteOperation::Upsert(record) => (
            OP_SET_V2,
            record.value.as_ref(),
            record.expires_at_ms.unwrap_or(0),
            record.class.as_u8(),
        ),
        WarmWriteOperation::Delete => (OP_DELETE_V2, &[][..], 0, 0),
    };
    let total_len = run_bitcask_stage(faults, BitcaskStage::EncodeWarmSize, || {
        record_size_u32(command.key.len(), value.len())
    })?;
    let key_len = command.key.len() as u32;
    let value_len = value.len() as u32;
    if destination.len() < total_len as usize {
        return Err(KvError::InvalidData(
            "direct WARM destination is smaller than encoded record",
        ));
    }

    let mut metadata = [0u8; 17];
    metadata[..8].copy_from_slice(&expires_raw.to_le_bytes());
    metadata[8] = class_raw;
    metadata[9..].copy_from_slice(&written_at_ms.to_le_bytes());
    let crc = crc_for(op, key_len, value_len, &metadata, &command.key, value);

    destination[0] = op;
    destination[1..5].copy_from_slice(&key_len.to_le_bytes());
    destination[5..9].copy_from_slice(&value_len.to_le_bytes());
    destination[9..17].copy_from_slice(&expires_raw.to_le_bytes());
    destination[17] = class_raw;
    destination[18..26].copy_from_slice(&written_at_ms.to_le_bytes());
    destination[26..30].copy_from_slice(&crc.to_le_bytes());
    let key_end = HEADER_V2_SIZE + command.key.len();
    destination[HEADER_V2_SIZE..key_end].copy_from_slice(&command.key);
    destination[key_end..total_len as usize].copy_from_slice(value);
    Ok(total_len)
}

fn encode_warm_batch_into(
    destination: &mut [u8],
    commands: &[WarmWriteCommand],
    written_at_ms: u64,
) -> KvResult<()> {
    let mut cursor = 0usize;
    for command in commands {
        let written = encode_warm_entry_into(&mut destination[cursor..], command, written_at_ms)?;
        cursor += written as usize;
    }
    validate_exact_size(
        cursor as u64,
        destination.len() as u64,
        "direct WARM encoded length does not match batch length",
    )
}

fn validate_record_lengths(
    options: &BitcaskOptions,
    key_len: usize,
    value_len: usize,
) -> KvResult<()> {
    if key_len == 0 {
        return Err(KvError::InvalidData("bitcask key must not be empty"));
    }
    if key_len > options.max_key_bytes {
        return Err(KvError::InvalidData("bitcask key exceeds configured limit"));
    }
    if value_len > options.max_value_bytes {
        return Err(KvError::InvalidData(
            "bitcask value exceeds configured limit",
        ));
    }
    record_size_u32(key_len, value_len)?;
    Ok(())
}

fn record_size_u32(key_len: usize, value_len: usize) -> KvResult<u32> {
    let size = HEADER_V2_SIZE
        .checked_add(key_len)
        .and_then(|size| size.checked_add(value_len))
        .ok_or(KvError::InvalidData("bitcask record length overflow"))?;
    u32::try_from(size).map_err(|_| KvError::InvalidData("bitcask record exceeds u32"))
}

fn validated_record_size_u64(key_len: usize, value_len: usize) -> u64 {
    HEADER_V2_SIZE as u64 + key_len as u64 + value_len as u64
}

fn write_entry_with_rollback(
    file: &mut File,
    committed_size: u64,
    write: &mut dyn FnMut(&mut File) -> KvResult<u32>,
) -> KvResult<u64> {
    match write(file) {
        Ok(total_len) => Ok(u64::from(total_len)),
        Err(error) => {
            rollback_append(file, committed_size)?;
            Err(error)
        }
    }
}

fn stage_and_sync_append(
    writer: &mut WriterState,
    committed_size: u64,
    previous_pending: u64,
    sync: &mut dyn FnMut(&mut WriterState) -> KvResult<()>,
) -> KvResult<()> {
    stage_and_sync_append_with_faults(
        writer,
        committed_size,
        previous_pending,
        sync,
        &NoBitcaskFaults,
    )
}

fn stage_and_sync_append_with_faults(
    writer: &mut WriterState,
    committed_size: u64,
    previous_pending: u64,
    sync: &mut dyn FnMut(&mut WriterState) -> KvResult<()>,
    faults: &dyn BitcaskFaults,
) -> KvResult<()> {
    writer.pending_writes_since_sync = previous_pending.saturating_add(1);
    if let Err(error) = sync(writer) {
        writer.pending_writes_since_sync = previous_pending;
        run_bitcask_stage(faults, BitcaskStage::StageRollback, || {
            rollback_append(&mut writer.file, committed_size)
        })?;
        return Err(error);
    }
    Ok(())
}

fn rollback_append(file: &mut File, committed_size: u64) -> KvResult<()> {
    rollback_append_with_faults(file, committed_size, &NoBitcaskFaults)
}

fn rollback_append_with_faults(
    file: &mut File,
    committed_size: u64,
    faults: &dyn BitcaskFaults,
) -> KvResult<()> {
    file.set_len(committed_size)?;
    run_bitcask_stage(faults, BitcaskStage::RollbackSeek, || {
        file.seek(SeekFrom::End(0)).map_err(KvError::Io)
    })?;
    Ok(())
}

fn is_recoverable_active_tail(error: &io::Error, is_last: bool) -> bool {
    error.kind() == io::ErrorKind::UnexpectedEof && is_last
}

fn report_compaction_failure(error: &KvError) {
    error!(error = %error, "runtime bitcask compaction failed");
}

fn classify_replay_op_read(result: io::Result<()>) -> KvResult<ReplayOpRead> {
    match result {
        Ok(()) => Ok(ReplayOpRead::Entry),
        Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => Ok(ReplayOpRead::End),
        Err(error) => Err(KvError::Io(error)),
    }
}

fn validate_exact_size(actual: u64, expected: u64, message: &'static str) -> KvResult<()> {
    if actual == expected {
        return Ok(());
    }
    Err(KvError::InvalidData(message))
}

fn open_compacted_writer(path: &Path, expected_size: u64) -> KvResult<File> {
    open_compacted_writer_with_faults(path, expected_size, &NoBitcaskFaults)
}

fn open_compacted_writer_with_faults(
    path: &Path,
    expected_size: u64,
    faults: &dyn BitcaskFaults,
) -> KvResult<File> {
    let mut file = run_bitcask_stage(faults, BitcaskStage::CompactedOpen, || {
        OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(path)
            .map_err(KvError::Io)
    })?;
    let actual_size = run_bitcask_stage(faults, BitcaskStage::CompactedSeek, || {
        file.seek(SeekFrom::End(0)).map_err(KvError::Io)
    })?;
    validate_exact_size(
        actual_size,
        expected_size,
        "compacted segment size changed before activation",
    )?;
    Ok(file)
}

fn parse_segment_id(base_name: &str, file_name: &str) -> Option<u64> {
    let prefix = format!("{base_name}.segment.");
    let raw = file_name.strip_prefix(&prefix)?;
    raw.parse::<u64>().ok()
}

fn mark_size(stats: &mut BTreeMap<u64, SegmentStats>, file_id: u64, size_bytes: u64) {
    let entry = stats.entry(file_id).or_default();
    entry.size_bytes = size_bytes;
}

fn mark_stale(stats: &mut BTreeMap<u64, SegmentStats>, pointer: DiskPointer) {
    let entry = stats.entry(pointer.file_id).or_default();
    entry.stale_bytes = entry
        .stale_bytes
        .saturating_add(u64::from(pointer.total_len));
}

fn add_stale(stale_by_file: &mut BTreeMap<u64, u64>, pointer: DiskPointer) {
    let current = stale_by_file.get(&pointer.file_id).copied().unwrap_or(0);
    stale_by_file.insert(
        pointer.file_id,
        current.saturating_add(u64::from(pointer.total_len)),
    );
}

fn unix_time_ms(time: SystemTime) -> u64 {
    match time.duration_since(UNIX_EPOCH) {
        Ok(duration) => duration.as_millis() as u64,
        Err(_) => 0,
    }
}

fn now_ms() -> u64 {
    unix_time_ms(SystemTime::now())
}

fn duration_ns(duration: Duration) -> u64 {
    duration.as_nanos().min(u128::from(u64::MAX)) as u64
}

fn read_at_retry(file: &File, buffer: &mut [u8], offset: u64) -> KvResult<usize> {
    loop {
        match file.read_at(buffer, offset) {
            Ok(completed) => return Ok(completed),
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(KvError::Io(error)),
        }
    }
}

fn crc_for(op: u8, key_len: u32, value_len: u32, metadata: &[u8], key: &[u8], value: &[u8]) -> u32 {
    let mut hasher = Hasher::new();
    hasher.update(&[op]);
    hasher.update(&key_len.to_le_bytes());
    hasher.update(&value_len.to_le_bytes());
    hasher.update(metadata);
    hasher.update(key);
    hasher.update(value);
    hasher.finalize()
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]
    use std::collections::BTreeMap;
    use std::fs::{OpenOptions, create_dir, metadata, read_dir, remove_file};
    use std::io::{Read, Seek, SeekFrom, Write};
    use std::sync::Arc;
    use std::time::{Duration, Instant, UNIX_EPOCH};

    use bytes::Bytes;
    use dashmap::DashMap;
    use tempfile::tempdir;

    use crate::domain::entities::record::ValueRecord;
    use crate::domain::entities::storage::StorageClass;
    use crate::domain::entities::warm_write::{
        WarmWriteCommand, WarmWriteOperation, WarmWriteSequence,
    };
    use crate::domain::ports::disk_repository::{DiskRepository, WriteDurability};

    use super::{
        BitcaskDiskRepository, BitcaskFaults, BitcaskOptions, BitcaskStage, BitcaskWriteBackend,
        DiskPointer, HEADER_V1_SIZE, NoBitcaskFaults, OP_DELETE_V1, OP_DELETE_V2, OP_SET_V1,
        OP_SET_V2, ReplayOpRead, ReplayResult, SegmentStats, classify_replay_op_read, crc_for,
        decode_set_record, encode_warm_batch_into, encode_warm_entry_into,
        encode_warm_entry_into_with_faults, is_recoverable_active_tail, mark_size,
        open_compacted_writer, open_compacted_writer_with_faults, parse_segment_id,
        platform_direct_io_open, platform_directory_sync, report_compaction_failure,
        rollback_append, rollback_append_with_faults, stage_and_sync_append,
        stage_and_sync_append_with_faults, unix_time_ms, validate_exact_size,
        validate_record_lengths, warm_command_record_size, write_delete_entry,
        write_delete_entry_with_faults, write_entry_with_rollback, write_set_entry,
        write_set_entry_with_faults,
    };
    use crate::infrastructure::disk::{DirectIoConfig, DirectIoFallbackPolicy};
    use crate::shared::error::{KvError, KvResult};

    fn test_options() -> BitcaskOptions {
        BitcaskOptions {
            max_segment_bytes: 220,
            compaction_min_stale_ratio: 0.20,
            compaction_min_stale_bytes: 64,
            wal_sync_every_n_writes: 8,
            wal_sync_max_interval_ms: 25,
            ..BitcaskOptions::default()
        }
    }

    fn count_segments(dir: &std::path::Path) -> Result<usize, Box<dyn std::error::Error>> {
        let mut count = 0usize;
        for entry in read_dir(dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let name = match name.into_string() {
                Ok(name) => name,
                Err(_) => continue,
            };
            if name.contains(".segment.") && !name.ends_with(".tmp") {
                count = count.saturating_add(1);
            }
        }
        Ok(count)
    }

    fn v1_frame(op: u8, class: u8, expires_at_ms: u64, key: &[u8], value: &[u8]) -> Vec<u8> {
        let mut metadata = [0u8; 9];
        metadata[..8].copy_from_slice(&expires_at_ms.to_le_bytes());
        metadata[8] = class;
        let crc = crc_for(
            op,
            key.len() as u32,
            value.len() as u32,
            &metadata,
            key,
            value,
        );
        let mut frame = Vec::with_capacity(HEADER_V1_SIZE + key.len() + value.len());
        frame.push(op);
        frame.extend_from_slice(&(key.len() as u32).to_le_bytes());
        frame.extend_from_slice(&(value.len() as u32).to_le_bytes());
        frame.extend_from_slice(&expires_at_ms.to_le_bytes());
        frame.push(class);
        frame.extend_from_slice(&crc.to_le_bytes());
        frame.extend_from_slice(key);
        frame.extend_from_slice(value);
        frame
    }

    fn replay_bytes(bytes: &[u8], is_last: bool) -> KvResult<ReplayResult> {
        let directory = tempdir()?;
        let path = directory.path().join("fixture.segment");
        std::fs::write(&path, bytes)?;
        BitcaskDiskRepository::replay_segment(
            &path,
            1,
            is_last,
            &BitcaskOptions::default(),
            &DashMap::new(),
            &mut BTreeMap::new(),
            &NoBitcaskFaults,
        )
    }

    struct FailOnWrite {
        call: usize,
        fail_at: usize,
    }

    impl Write for FailOnWrite {
        fn write(&mut self, buffer: &[u8]) -> std::io::Result<usize> {
            self.call += 1;
            if self.call == self.fail_at {
                return Err(std::io::Error::other("injected staged write failure"));
            }
            Ok(buffer.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    struct InjectedBitcaskFault(BitcaskStage);

    impl BitcaskFaults for InjectedBitcaskFault {
        fn check(&self, stage: BitcaskStage) -> KvResult<()> {
            if self.0 == stage {
                return Err(KvError::Message(format!("injected {stage:?} failure")));
            }
            Ok(())
        }
    }

    fn faulted_repo(
        path: &std::path::Path,
        options: BitcaskOptions,
        backend: BitcaskWriteBackend,
        stage: BitcaskStage,
    ) -> KvResult<BitcaskDiskRepository> {
        BitcaskDiskRepository::open_with_options_backend_factory_and_faults(
            path,
            options,
            backend,
            platform_direct_io_open,
            Arc::new(InjectedBitcaskFault(stage)),
            true,
        )
    }

    fn assert_stage_error<T>(result: KvResult<T>, stage: BitcaskStage) {
        let error = result.err().expect("injected Bitcask stage must fail");
        assert!(
            error.to_string().contains(&format!("{stage:?}")),
            "unexpected {stage:?} error: {error}"
        );
    }

    fn warm_record(value: &'static [u8]) -> ValueRecord {
        ValueRecord {
            value: Bytes::from_static(value),
            class: StorageClass::Warm,
            expires_at_ms: None,
        }
    }

    #[test]
    fn repository_open_propagates_every_staged_filesystem_failure()
    -> Result<(), Box<dyn std::error::Error>> {
        for stage in [
            BitcaskStage::CleanupReadDir,
            BitcaskStage::CleanupEntry,
            BitcaskStage::CleanupRemove,
            BitcaskStage::CleanupSync,
            BitcaskStage::DiscoverReadDir,
            BitcaskStage::DiscoverEntry,
            BitcaskStage::BootstrapOpen,
            BitcaskStage::BootstrapFlush,
            BitcaskStage::BootstrapSync,
            BitcaskStage::BootstrapDirectorySync,
            BitcaskStage::ActiveOpen,
            BitcaskStage::ActiveSeek,
            BitcaskStage::ReplayClone,
            BitcaskStage::ReplayOperationRead,
            BitcaskStage::ReplayTruncate,
            BitcaskStage::ReplaySync,
            BitcaskStage::ReplayEndSeek,
            BitcaskStage::SyncDirectoryOpen,
            BitcaskStage::SyncDirectoryFlush,
        ] {
            let directory = tempdir()?;
            let path = directory.path().join("data");
            match stage {
                BitcaskStage::CleanupEntry | BitcaskStage::DiscoverEntry => {
                    std::fs::write(directory.path().join("unrelated"), b"fixture")?;
                }
                BitcaskStage::CleanupRemove | BitcaskStage::CleanupSync => {
                    std::fs::write(
                        directory
                            .path()
                            .join("data.segment.00000000000000000001.tmp"),
                        b"stale",
                    )?;
                }
                BitcaskStage::ReplayClone
                | BitcaskStage::ReplayOperationRead
                | BitcaskStage::ReplayEndSeek => {
                    std::fs::write(
                        directory.path().join("data.segment.00000000000000000001"),
                        b"",
                    )?;
                }
                BitcaskStage::ReplayTruncate | BitcaskStage::ReplaySync => {
                    std::fs::write(
                        directory.path().join("data.segment.00000000000000000001"),
                        [OP_SET_V1],
                    )?;
                }
                _ => {}
            }

            assert_stage_error(
                faulted_repo(
                    &path,
                    BitcaskOptions::default(),
                    BitcaskWriteBackend::Posix,
                    stage,
                ),
                stage,
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn posix_operations_propagate_every_staged_failure()
    -> Result<(), Box<dyn std::error::Error>> {
        for stage in [
            BitcaskStage::AppendSetSync,
            BitcaskStage::AppendDeleteSync,
            BitcaskStage::AppendDeleteRotate,
        ] {
            let directory = tempdir()?;
            let options = if stage == BitcaskStage::AppendDeleteRotate {
                BitcaskOptions {
                    max_segment_bytes: 32,
                    ..BitcaskOptions::default()
                }
            } else {
                BitcaskOptions::default()
            };
            let repo = faulted_repo(
                &directory.path().join("data"),
                options,
                BitcaskWriteBackend::Posix,
                stage,
            )?;
            if stage == BitcaskStage::AppendSetSync {
                assert_stage_error(
                    repo.set(Bytes::from_static(b"k"), warm_record(b"v")).await,
                    stage,
                );
            } else {
                repo.set(Bytes::from_static(b"k"), warm_record(b"v"))
                    .await?;
                assert_stage_error(repo.delete(b"k").await, stage);
            }
        }

        for stage in [BitcaskStage::WarmRotate, BitcaskStage::WarmDirectRequired] {
            let directory = tempdir()?;
            let options = if stage == BitcaskStage::WarmRotate {
                BitcaskOptions {
                    max_segment_bytes: 32,
                    ..BitcaskOptions::default()
                }
            } else {
                BitcaskOptions::default()
            };
            let repo = faulted_repo(
                &directory.path().join("data"),
                options,
                BitcaskWriteBackend::Posix,
                stage,
            )?;
            if stage == BitcaskStage::WarmRotate {
                repo.set(Bytes::from_static(b"k"), warm_record(b"v"))
                    .await?;
            }
            let command = WarmWriteCommand::new(
                WarmWriteSequence::new(1)?,
                Bytes::from_static(b"w"),
                WarmWriteOperation::Upsert(warm_record(b"x")),
            )?;
            let mut writer = repo.writer.lock().expect("writer");
            let mut stats = repo.segment_stats.lock().expect("stats");
            assert_stage_error(
                repo.append_warm_batch_direct(
                    std::slice::from_ref(&command),
                    &mut writer,
                    &mut stats,
                ),
                stage,
            );
        }

        for stage in [
            BitcaskStage::RotateSync,
            BitcaskStage::RotateSegmentId,
            BitcaskStage::RotateFileSync,
            BitcaskStage::RotateDirectorySync,
        ] {
            let directory = tempdir()?;
            let repo = faulted_repo(
                &directory.path().join("data"),
                BitcaskOptions::default(),
                BitcaskWriteBackend::Posix,
                stage,
            )?;
            let mut writer = repo.writer.lock().expect("writer");
            let mut stats = repo.segment_stats.lock().expect("stats");
            assert_stage_error(repo.rotate_segment(&mut writer, &mut stats), stage);
        }

        for stage in [BitcaskStage::ReadSeek, BitcaskStage::ReadExact] {
            let directory = tempdir()?;
            let repo = faulted_repo(
                &directory.path().join("data"),
                BitcaskOptions::default(),
                BitcaskWriteBackend::Posix,
                stage,
            )?;
            assert_stage_error(
                repo.read_record(
                    DiskPointer {
                        file_id: 1,
                        offset: 0,
                        total_len: 1,
                        written_at_ms: 0,
                        expires_at_ms: None,
                    },
                    0,
                ),
                stage,
            );
        }

        let record = warm_record(b"value");
        let command = WarmWriteCommand::new(
            WarmWriteSequence::new(1)?,
            Bytes::from_static(b"k"),
            WarmWriteOperation::Upsert(record.clone()),
        )?;
        for stage in [
            BitcaskStage::WriteSetSize,
            BitcaskStage::WriteDeleteSize,
            BitcaskStage::EncodeWarmSize,
        ] {
            let faults = InjectedBitcaskFault(stage);
            let result = match stage {
                BitcaskStage::WriteSetSize => {
                    write_set_entry_with_faults(&mut Vec::new(), b"k", &record, 1, &faults)
                }
                BitcaskStage::WriteDeleteSize => {
                    write_delete_entry_with_faults(&mut Vec::new(), b"k", 1, &faults)
                }
                BitcaskStage::EncodeWarmSize => {
                    encode_warm_entry_into_with_faults(&mut [0; 64], &command, 1, &faults)
                }
                _ => unreachable!(),
            };
            assert_stage_error(result, stage);
        }

        let directory = tempdir()?;
        let repo = BitcaskDiskRepository::open(&directory.path().join("rollback.data"))?;
        let mut writer = repo.writer.lock().expect("writer");
        let mut fail_sync = |_writer: &mut super::WriterState| {
            Err(KvError::Io(std::io::Error::other("injected sync failure")))
        };
        assert_stage_error(
            stage_and_sync_append_with_faults(
                &mut writer,
                0,
                0,
                &mut fail_sync,
                &InjectedBitcaskFault(BitcaskStage::StageRollback),
            ),
            BitcaskStage::StageRollback,
        );
        assert_stage_error(
            rollback_append_with_faults(
                &mut writer.file,
                0,
                &InjectedBitcaskFault(BitcaskStage::RollbackSeek),
            ),
            BitcaskStage::RollbackSeek,
        );
        drop(writer);

        for stage in [BitcaskStage::CompactedOpen, BitcaskStage::CompactedSeek] {
            assert_stage_error(
                open_compacted_writer_with_faults(
                    &directory.path().join(format!("compacted-{stage:?}")),
                    0,
                    &InjectedBitcaskFault(stage),
                ),
                stage,
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn compaction_propagates_every_staged_posix_failure()
    -> Result<(), Box<dyn std::error::Error>> {
        for stage in [
            BitcaskStage::CompactSegmentId,
            BitcaskStage::CompactTempOpen,
            BitcaskStage::CompactRead,
            BitcaskStage::CompactWrite,
            BitcaskStage::CompactSync,
            BitcaskStage::CompactDirectoryBeforeActivation,
            BitcaskStage::CompactRemoveOld,
            BitcaskStage::CompactDirectoryAfterRemove,
        ] {
            let directory = tempdir()?;
            let repo = faulted_repo(
                &directory.path().join("data"),
                BitcaskOptions::default(),
                BitcaskWriteBackend::Posix,
                stage,
            )?;
            repo.set(Bytes::from_static(b"live"), warm_record(b"value"))
                .await?;
            let mut writer = repo.writer.lock().expect("writer");
            let mut stats = repo.segment_stats.lock().expect("stats");
            assert_stage_error(repo.compact_runtime(&mut writer, &mut stats), stage);
        }
        Ok(())
    }

    #[tokio::test]
    async fn direct_operations_propagate_every_staged_failure()
    -> Result<(), Box<dyn std::error::Error>> {
        let direct_config = DirectIoConfig {
            queue_depth: 8,
            alignment: 4_096,
            buffer_count: 1,
            buffer_bytes: 4_096,
            max_eagain_retries: 1,
            fallback: DirectIoFallbackPolicy::Deny,
        };
        for stage in [
            BitcaskStage::WarmRecoverySeek,
            BitcaskStage::WarmLogicalEnd,
            BitcaskStage::CompactDirectReopen,
            BitcaskStage::RotateDirectFinalize,
            BitcaskStage::RotateDirectReopen,
        ] {
            let directory = tempdir()?;
            let repo = faulted_repo(
                &directory.path().join("data"),
                BitcaskOptions::default(),
                BitcaskWriteBackend::IoUring(direct_config),
                stage,
            )?;
            match stage {
                BitcaskStage::WarmRecoverySeek | BitcaskStage::WarmLogicalEnd => {
                    let command = WarmWriteCommand::new(
                        WarmWriteSequence::new(1)?,
                        Bytes::from_static(b"k"),
                        WarmWriteOperation::Upsert(warm_record(b"value")),
                    )?;
                    let chunk_bytes = warm_command_record_size(&command)
                        + u64::from(stage == BitcaskStage::WarmRecoverySeek);
                    let mut writer = repo.writer.lock().expect("writer");
                    let mut stats = repo.segment_stats.lock().expect("stats");
                    assert_stage_error(
                        repo.append_warm_chunk_direct(
                            std::slice::from_ref(&command),
                            chunk_bytes,
                            &mut writer,
                            &mut stats,
                        ),
                        stage,
                    );
                }
                BitcaskStage::CompactDirectReopen => {
                    repo.set(Bytes::from_static(b"live"), warm_record(b"value"))
                        .await?;
                    let mut writer = repo.writer.lock().expect("writer");
                    let mut stats = repo.segment_stats.lock().expect("stats");
                    assert_stage_error(repo.compact_runtime(&mut writer, &mut stats), stage);
                }
                BitcaskStage::RotateDirectFinalize | BitcaskStage::RotateDirectReopen => {
                    let mut writer = repo.writer.lock().expect("writer");
                    let mut stats = repo.segment_stats.lock().expect("stats");
                    assert_stage_error(repo.rotate_segment(&mut writer, &mut stats), stage);
                }
                _ => unreachable!(),
            }
        }
        Ok(())
    }

    #[test]
    fn options_reject_every_invalid_storage_bound() {
        let mut cases = vec![
            BitcaskOptions {
                max_segment_bytes: 0,
                ..BitcaskOptions::default()
            },
            BitcaskOptions {
                compaction_min_stale_ratio: f64::NAN,
                ..BitcaskOptions::default()
            },
            BitcaskOptions {
                compaction_min_stale_ratio: 1.01,
                ..BitcaskOptions::default()
            },
            BitcaskOptions {
                wal_sync_every_n_writes: 0,
                ..BitcaskOptions::default()
            },
            BitcaskOptions {
                wal_sync_max_interval_ms: 0,
                ..BitcaskOptions::default()
            },
            BitcaskOptions {
                max_key_bytes: 0,
                ..BitcaskOptions::default()
            },
            BitcaskOptions {
                max_value_bytes: 0,
                ..BitcaskOptions::default()
            },
            BitcaskOptions {
                max_key_bytes: u32::MAX as usize,
                max_value_bytes: 1,
                ..BitcaskOptions::default()
            },
            BitcaskOptions {
                read_buffer_count: 0,
                ..BitcaskOptions::default()
            },
            BitcaskOptions {
                read_buffer_bytes: 0,
                ..BitcaskOptions::default()
            },
            BitcaskOptions {
                read_buffer_alignment: 3_000,
                ..BitcaskOptions::default()
            },
            BitcaskOptions {
                read_buffer_bytes: 4_096,
                ..BitcaskOptions::default()
            },
            BitcaskOptions {
                read_buffer_acquire_timeout_ms: 0,
                ..BitcaskOptions::default()
            },
            BitcaskOptions {
                read_buffer_acquire_timeout_ms: 60_001,
                ..BitcaskOptions::default()
            },
        ];
        #[cfg(target_pointer_width = "64")]
        {
            cases.push(BitcaskOptions {
                max_key_bytes: u32::MAX as usize + 1,
                ..BitcaskOptions::default()
            });
            cases.push(BitcaskOptions {
                max_value_bytes: u32::MAX as usize + 1,
                ..BitcaskOptions::default()
            });
        }
        for options in cases {
            assert!(options.validate().is_err());
        }
        assert!(is_recoverable_active_tail(
            &std::io::Error::from(std::io::ErrorKind::UnexpectedEof),
            true
        ));
        assert!(!is_recoverable_active_tail(
            &std::io::Error::from(std::io::ErrorKind::UnexpectedEof),
            false
        ));
        assert!(!is_recoverable_active_tail(
            &std::io::Error::other("non-tail read failure"),
            true
        ));
        assert!(BitcaskOptions::default().validate().is_ok());
        assert!(BitcaskDiskRepository::open(std::path::Path::new("/")).is_err());
        let directory = tempdir().expect("invalid options directory");
        assert!(
            BitcaskDiskRepository::open_with_options(
                &directory.path().join("invalid-options.data"),
                BitcaskOptions {
                    max_segment_bytes: 0,
                    ..BitcaskOptions::default()
                },
            )
            .is_err()
        );
        assert!(
            BitcaskDiskRepository::open_with_options_and_backend(
                &directory.path().join("invalid-direct.data"),
                BitcaskOptions::default(),
                BitcaskWriteBackend::IoUring(DirectIoConfig {
                    queue_depth: 0,
                    ..DirectIoConfig::default()
                }),
            )
            .is_err()
        );
    }

    #[test]
    fn historical_frames_reject_corruption_and_preserve_v1_compatibility() {
        let valid = v1_frame(OP_SET_V1, StorageClass::Warm.as_u8(), 0, b"k", b"value");
        let decoded = decode_set_record(&valid, 1)
            .expect("valid historical frame")
            .expect("live historical value");
        assert_eq!(decoded.value, Bytes::from_static(b"value"));
        assert_eq!(decoded.class, StorageClass::Warm);

        assert!(decode_set_record(&[], 0).is_err());
        assert_eq!(
            decode_set_record(&[OP_DELETE_V1; HEADER_V1_SIZE], 0).expect("v1 tombstone"),
            None
        );
        assert_eq!(
            decode_set_record(&[OP_DELETE_V2; HEADER_V1_SIZE], 0).expect("v2 tombstone"),
            None
        );
        assert!(decode_set_record(&[255; HEADER_V1_SIZE], 0).is_err());

        let mut short_v2 = vec![0; HEADER_V1_SIZE];
        short_v2[0] = OP_SET_V2;
        assert!(decode_set_record(&short_v2, 0).is_err());

        let mut wrong_length = valid.clone();
        wrong_length.pop();
        assert!(decode_set_record(&wrong_length, 0).is_err());

        let mut wrong_crc = valid.clone();
        *wrong_crc.last_mut().expect("frame value") ^= 1;
        assert!(decode_set_record(&wrong_crc, 0).is_err());

        let invalid_class = v1_frame(OP_SET_V1, u8::MAX, 0, b"k", b"value");
        assert!(decode_set_record(&invalid_class, 0).is_err());

        let expired = v1_frame(OP_SET_V1, StorageClass::Warm.as_u8(), 10, b"k", b"value");
        assert_eq!(
            decode_set_record(&expired, 10).expect("expired frame"),
            None
        );
    }

    #[test]
    fn replay_distinguishes_historical_corruption_from_recoverable_active_tail() {
        let set = v1_frame(OP_SET_V1, StorageClass::Warm.as_u8(), 0, b"k", b"value");
        let delete = v1_frame(OP_DELETE_V1, StorageClass::Warm.as_u8(), 0, b"k", b"");
        let mut valid = set.clone();
        valid.extend_from_slice(&delete);
        let replay = replay_bytes(&valid, false).expect("valid v1 set/delete replay");
        assert_eq!(replay.size_bytes, valid.len() as u64);
        assert!(!replay.truncated_tail);

        assert!(replay_bytes(&[u8::MAX], false).is_err());
        assert!(replay_bytes(&[OP_SET_V1, 1], false).is_err());

        let mut short_key = v1_frame(OP_SET_V1, StorageClass::Warm.as_u8(), 0, b"k", b"");
        short_key.pop();
        assert!(replay_bytes(&short_key, false).is_err());
        assert!(
            replay_bytes(&short_key, true)
                .expect("active short key")
                .truncated_tail
        );

        let mut short_value = set.clone();
        short_value.pop();
        assert!(replay_bytes(&short_value, false).is_err());
        assert!(
            replay_bytes(&short_value, true)
                .expect("active short value")
                .truncated_tail
        );

        let mut wrong_crc = set;
        *wrong_crc.last_mut().expect("value byte") ^= 1;
        assert!(replay_bytes(&wrong_crc, false).is_err());
        assert!(
            replay_bytes(&wrong_crc, true)
                .expect("active CRC tail")
                .truncated_tail
        );

        assert!(
            replay_bytes(&[u8::MAX], true)
                .expect("active invalid op tail")
                .truncated_tail
        );
        assert!(
            replay_bytes(&[OP_SET_V1, 1], true)
                .expect("active short header")
                .truncated_tail
        );
    }

    #[test]
    fn direct_backend_fallback_is_limited_to_explicit_unsupported_errors()
    -> Result<(), Box<dyn std::error::Error>> {
        let directory = tempdir()?;
        let subscriber = tracing_subscriber::fmt()
            .with_test_writer()
            .with_max_level(tracing::Level::TRACE)
            .finish();
        let config = DirectIoConfig {
            fallback: DirectIoFallbackPolicy::UnsupportedOnly,
            ..DirectIoConfig::default()
        };
        let fallback = tracing::subscriber::with_default(subscriber, || {
            report_compaction_failure(&KvError::InvalidData("compaction fixture"));
            BitcaskDiskRepository::open_with_options_backend_factory(
                &directory.path().join("fallback.data"),
                BitcaskOptions::default(),
                BitcaskWriteBackend::IoUring(config),
                |_, _, _| {
                    Err(KvError::DirectIoUnsupported {
                        operation: "injected",
                        errno: libc::EOPNOTSUPP,
                    })
                },
            )
        })?;
        assert_eq!(fallback.backend_name(), "posix-bitcask-fallback");
        assert_eq!(fallback.telemetry().direct_io_fallback_activations, 1);

        let deny = DirectIoConfig {
            fallback: DirectIoFallbackPolicy::Deny,
            ..config
        };
        assert!(matches!(
            BitcaskDiskRepository::open_with_options_backend_factory(
                &directory.path().join("deny.data"),
                BitcaskOptions::default(),
                BitcaskWriteBackend::IoUring(deny),
                |_, _, _| Err(KvError::DirectIoUnsupported {
                    operation: "injected",
                    errno: libc::EOPNOTSUPP,
                }),
            ),
            Err(KvError::DirectIoUnsupported { .. })
        ));
        assert!(matches!(
            BitcaskDiskRepository::open_with_options_backend_factory(
                &directory.path().join("io-error.data"),
                BitcaskOptions::default(),
                BitcaskWriteBackend::IoUring(config),
                |_, _, _| Err(KvError::Io(std::io::Error::other("injected"))),
            ),
            Err(KvError::Io(_))
        ));
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn injected_posix_failures_preserve_errors_metrics_and_drop_safety()
    -> Result<(), Box<dyn std::error::Error>> {
        fn full_device() -> std::io::Result<std::fs::File> {
            OpenOptions::new().read(true).write(true).open("/dev/full")
        }

        let directory = tempdir()?;
        let sync_repo = BitcaskDiskRepository::open(&directory.path().join("sync-failure.data"))?;
        sync_repo.writer.lock().expect("writer").direct_io = None;
        let mut full = full_device()?;
        assert!(sync_repo.sync_file_with_telemetry(&mut full).is_err());
        assert_eq!(sync_repo.telemetry().wal_sync_failure_count, 1);
        sync_repo
            .set(
                Bytes::from_static(b"pending"),
                ValueRecord {
                    value: Bytes::from_static(b"value"),
                    class: StorageClass::Warm,
                    expires_at_ms: None,
                },
            )
            .await?;
        {
            let mut writer = sync_repo.writer.lock().expect("writer");
            writer.direct_io = None;
            writer.file = full_device()?;
            writer.pending_writes_since_sync = 1;
        }
        assert!(sync_repo.sync().await.is_err());
        assert_eq!(sync_repo.telemetry().wal_sync_failure_count, 2);

        let set_repo = BitcaskDiskRepository::open(&directory.path().join("set-failure.data"))?;
        {
            let mut writer = set_repo.writer.lock().expect("writer");
            writer.direct_io = None;
            writer.file = full_device()?;
        }
        assert!(
            set_repo
                .set(
                    Bytes::from_static(b"set-failure"),
                    ValueRecord {
                        value: Bytes::from_static(b"value"),
                        class: StorageClass::Warm,
                        expires_at_ms: None,
                    },
                )
                .await
                .is_err()
        );
        assert!(!set_repo.contains_key(b"set-failure"));

        let delete_repo =
            BitcaskDiskRepository::open(&directory.path().join("delete-failure.data"))?;
        delete_repo.keydir.insert(
            Bytes::from_static(b"delete-failure"),
            DiskPointer {
                file_id: 1,
                offset: 0,
                total_len: 1,
                written_at_ms: 0,
                expires_at_ms: None,
            },
        );
        {
            let mut writer = delete_repo.writer.lock().expect("writer");
            writer.direct_io = None;
            writer.file = full_device()?;
        }
        assert!(delete_repo.delete(b"delete-failure").await.is_err());
        assert!(delete_repo.contains_key(b"delete-failure"));

        let drop_repo = BitcaskDiskRepository::open(&directory.path().join("drop-failure.data"))?;
        drop_repo
            .set(
                Bytes::from_static(b"drop"),
                ValueRecord {
                    value: Bytes::from_static(b"value"),
                    class: StorageClass::Warm,
                    expires_at_ms: None,
                },
            )
            .await?;
        {
            let mut writer = drop_repo.writer.lock().expect("writer");
            writer.direct_io = None;
            writer.file = full_device()?;
        }
        drop(drop_repo);
        Ok(())
    }

    #[test]
    fn append_transactions_rollback_partial_writes_and_failed_syncs()
    -> Result<(), Box<dyn std::error::Error>> {
        let directory = tempdir()?;
        let repo = BitcaskDiskRepository::open(&directory.path().join("rollback.data"))?;
        let mut writer = repo.writer.lock().expect("writer");

        writer.file.write_all(b"committed")?;
        writer.file.flush()?;
        writer.size_bytes = 9;
        let mut fail_write = |file: &mut std::fs::File| {
            file.write_all(b"-partial")?;
            Err(KvError::Io(std::io::Error::other(
                "injected append failure",
            )))
        };
        assert!(write_entry_with_rollback(&mut writer.file, 9, &mut fail_write).is_err());
        assert_eq!(metadata(repo.segment_path(1))?.len(), 9);
        assert_eq!(writer.file.stream_position()?, 9);

        writer.file.write_all(b"-unsynced")?;
        writer.pending_writes_since_sync = 4;
        let mut fail_sync = |_writer: &mut super::WriterState| {
            Err(KvError::Io(std::io::Error::other("injected sync failure")))
        };
        assert!(stage_and_sync_append(&mut writer, 9, 4, &mut fail_sync).is_err());
        assert_eq!(writer.pending_writes_since_sync, 4);
        assert_eq!(metadata(repo.segment_path(1))?.len(), 9);
        assert_eq!(writer.file.stream_position()?, 9);
        Ok(())
    }

    #[test]
    fn replay_time_size_and_batch_validators_cover_every_outcome()
    -> Result<(), Box<dyn std::error::Error>> {
        assert_eq!(classify_replay_op_read(Ok(()))?, ReplayOpRead::Entry);
        assert_eq!(
            classify_replay_op_read(Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof)))?,
            ReplayOpRead::End
        );
        assert!(matches!(
            classify_replay_op_read(Err(std::io::Error::other("injected read failure"))),
            Err(KvError::Io(_))
        ));

        assert_eq!(
            unix_time_ms(UNIX_EPOCH + Duration::from_millis(1_234)),
            1_234
        );
        assert_eq!(unix_time_ms(UNIX_EPOCH - Duration::from_millis(1)), 0);
        validate_exact_size(7, 7, "equal")?;
        assert!(validate_exact_size(7, 8, "different").is_err());

        let command = WarmWriteCommand::new(
            WarmWriteSequence::new(1)?,
            Bytes::from_static(b"k"),
            WarmWriteOperation::Upsert(ValueRecord {
                value: Bytes::from_static(b"value"),
                class: StorageClass::Warm,
                expires_at_ms: None,
            }),
        )?;
        let encoded_len = warm_command_record_size(&command) as usize;
        let mut exact = vec![0; encoded_len];
        encode_warm_batch_into(&mut exact, std::slice::from_ref(&command), 42)?;
        let mut oversized = vec![0; encoded_len + 1];
        assert!(
            encode_warm_batch_into(&mut oversized, std::slice::from_ref(&command), 42).is_err()
        );
        let mut undersized = vec![0; encoded_len - 1];
        assert!(
            encode_warm_batch_into(&mut undersized, std::slice::from_ref(&command), 42).is_err()
        );

        let unbounded = BitcaskOptions {
            max_key_bytes: usize::MAX,
            max_value_bytes: usize::MAX,
            ..BitcaskOptions::default()
        };
        assert!(validate_record_lengths(&unbounded, usize::MAX, 1).is_err());
        Ok(())
    }

    #[test]
    fn entry_encoders_propagate_failure_from_every_physical_write() {
        let record = ValueRecord {
            value: Bytes::from_static(b"value"),
            class: StorageClass::Warm,
            expires_at_ms: Some(42),
        };
        for fail_at in 1..=9 {
            let mut writer = FailOnWrite { call: 0, fail_at };
            assert!(
                write_set_entry(&mut writer, b"key", &record, 7).is_err(),
                "SET physical write {fail_at} must propagate"
            );
        }
        for fail_at in 1..=8 {
            let mut writer = FailOnWrite { call: 0, fail_at };
            assert!(
                write_delete_entry(&mut writer, b"key", 7).is_err(),
                "DELETE physical write {fail_at} must propagate"
            );
        }
    }

    #[tokio::test]
    async fn durable_posix_mutations_count_only_successful_syncs()
    -> Result<(), Box<dyn std::error::Error>> {
        let directory = tempdir()?;
        let repo = BitcaskDiskRepository::open(&directory.path().join("durable.data"))?;
        repo.set_with_durability(
            Bytes::from_static(b"durable"),
            ValueRecord {
                value: Bytes::from_static(b"value"),
                class: StorageClass::Persistent,
                expires_at_ms: None,
            },
            crate::domain::ports::disk_repository::WriteDurability::Durable,
        )
        .await?;
        repo.delete_with_durability(
            b"durable",
            crate::domain::ports::disk_repository::WriteDurability::Durable,
        )
        .await?;
        repo.delete_with_durability(
            b"durable",
            crate::domain::ports::disk_repository::WriteDurability::Eventual,
        )
        .await?;
        assert_eq!(repo.telemetry().durable_write_count, 2);
        Ok(())
    }

    #[tokio::test]
    async fn direct_batch_errors_leave_posix_writer_and_index_unchanged()
    -> Result<(), Box<dyn std::error::Error>> {
        let directory = tempdir()?;
        let path = directory.path().join("direct-errors.data");
        let config = DirectIoConfig {
            queue_depth: 8,
            alignment: 4_096,
            buffer_count: 1,
            buffer_bytes: 4_096,
            max_eagain_retries: 1,
            fallback: DirectIoFallbackPolicy::Deny,
        };
        let repo = BitcaskDiskRepository::open_with_options_and_backend(
            &path,
            BitcaskOptions::default(),
            BitcaskWriteBackend::IoUring(config),
        )?;
        let command = WarmWriteCommand::new(
            WarmWriteSequence::new(1)?,
            Bytes::from_static(b"short"),
            WarmWriteOperation::Upsert(ValueRecord {
                value: Bytes::from_static(b"value"),
                class: StorageClass::Warm,
                expires_at_ms: None,
            }),
        )?;
        {
            let mut writer = repo.writer.lock().expect("writer");
            let mut stats = repo.segment_stats.lock().expect("stats");
            let incorrect_len = warm_command_record_size(&command).saturating_add(1);
            assert!(
                repo.append_warm_chunk_direct(
                    std::slice::from_ref(&command),
                    incorrect_len,
                    &mut writer,
                    &mut stats,
                )
                .is_err()
            );

            let oversized = WarmWriteCommand::new(
                WarmWriteSequence::new(2)?,
                Bytes::from_static(b"oversized"),
                WarmWriteOperation::Upsert(ValueRecord {
                    value: Bytes::from(vec![7; 8_192]),
                    class: StorageClass::Warm,
                    expires_at_ms: None,
                }),
            )?;
            assert!(
                repo.append_warm_batch_direct(
                    std::slice::from_ref(&oversized),
                    &mut writer,
                    &mut stats,
                )
                .is_err()
            );
            assert_eq!(writer.size_bytes, 0);
        }
        assert!(repo.is_empty());
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn discovery_cleanup_and_removal_handle_non_utf8_and_os_errors()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::ffi::OsString;
        use std::os::unix::ffi::OsStringExt;

        let directory = tempdir()?;
        let non_utf8 = directory.path().join(OsString::from_vec(vec![0xff]));
        std::fs::write(&non_utf8, b"ignored")?;
        std::fs::write(
            directory.path().join("data.segment.00000000000000000042"),
            b"",
        )?;
        assert_eq!(
            BitcaskDiskRepository::discover_segment_ids(
                directory.path(),
                "data",
                &NoBitcaskFaults,
            )?,
            vec![42]
        );

        let stale_temp = directory
            .path()
            .join("data.segment.00000000000000000043.tmp");
        std::fs::write(&stale_temp, b"stale")?;
        let directory_sync = platform_directory_sync();
        BitcaskDiskRepository::cleanup_stale_temp_files(
            directory.path(),
            "data",
            &NoBitcaskFaults,
            directory_sync.as_ref(),
        )?;
        assert!(!stale_temp.exists());
        assert!(non_utf8.exists());

        let repo = BitcaskDiskRepository::open(&directory.path().join("remove.data"))?;
        repo.remove_segment_file(999)?;
        create_dir(repo.segment_path(1_000))?;
        assert!(matches!(
            repo.remove_segment_file(1_000),
            Err(KvError::Io(_))
        ));
        Ok(())
    }

    #[tokio::test]
    async fn compaction_handles_empty_stats_expiration_and_existing_target_stat()
    -> Result<(), Box<dyn std::error::Error>> {
        fn reject_compacted_writer(
            _path: &std::path::Path,
            _expected_size: u64,
        ) -> KvResult<std::fs::File> {
            Err(KvError::Io(std::io::Error::other(
                "injected activation failure",
            )))
        }

        let directory = tempdir()?;
        let subscriber = tracing_subscriber::fmt()
            .with_test_writer()
            .with_max_level(tracing::Level::TRACE)
            .finish();
        let size_fixture = directory.path().join("compacted-size.data");
        std::fs::write(&size_fixture, b"x")?;
        assert!(open_compacted_writer(&size_fixture, 0).is_err());
        drop(open_compacted_writer(&size_fixture, 1)?);

        let empty_repo = BitcaskDiskRepository::open(&directory.path().join("empty.data"))?;
        {
            let mut writer = empty_repo.writer.lock().expect("writer");
            let mut stats = empty_repo.segment_stats.lock().expect("stats");
            stats.clear();
            empty_repo.compact_if_needed_locked(&mut writer, &mut stats)?;
        }

        let ratio_options = BitcaskOptions {
            compaction_min_stale_ratio: 0.90,
            compaction_min_stale_bytes: 64,
            ..BitcaskOptions::default()
        };
        let ratio_repo = BitcaskDiskRepository::open_with_options(
            &directory.path().join("ratio.data"),
            ratio_options,
        )?;
        {
            let mut writer = ratio_repo.writer.lock().expect("writer");
            let mut stats = ratio_repo.segment_stats.lock().expect("stats");
            stats.clear();
            stats.insert(
                writer.file_id,
                SegmentStats {
                    size_bytes: 100,
                    stale_bytes: 64,
                },
            );
            ratio_repo.compact_if_needed_locked(&mut writer, &mut stats)?;
        }

        let activation_repo =
            BitcaskDiskRepository::open(&directory.path().join("activation.data"))?;
        activation_repo
            .set(
                Bytes::from_static(b"live"),
                ValueRecord {
                    value: Bytes::from_static(b"value"),
                    class: StorageClass::Warm,
                    expires_at_ms: None,
                },
            )
            .await?;
        {
            let mut writer = activation_repo.writer.lock().expect("writer");
            let mut stats = activation_repo.segment_stats.lock().expect("stats");
            assert!(
                activation_repo
                    .compact_runtime_with(&mut writer, &mut stats, reject_compacted_writer)
                    .is_err()
            );
            assert_eq!(writer.file_id, 1);
        }
        assert!(activation_repo.contains_key(b"live"));

        let repo = BitcaskDiskRepository::open(&directory.path().join("expired.data"))?;
        repo.set(
            Bytes::from_static(b"expired"),
            ValueRecord {
                value: Bytes::from_static(b"value"),
                class: StorageClass::Warm,
                expires_at_ms: Some(1),
            },
        )
        .await?;
        {
            let mut writer = repo.writer.lock().expect("writer");
            let mut stats = repo.segment_stats.lock().expect("stats");
            let next_file_id = writer.file_id + 1;
            stats.entry(next_file_id).or_default();
            tracing::subscriber::with_default(subscriber, || {
                repo.compact_runtime(&mut writer, &mut stats)
            })?;
            assert_eq!(writer.file_id, next_file_id);
        }
        assert!(repo.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn corrupt_index_pointers_and_empty_direct_batches_are_bounded()
    -> Result<(), Box<dyn std::error::Error>> {
        let directory = tempdir()?;
        let repo = BitcaskDiskRepository::open(&directory.path().join("corrupt-index.data"))?;
        {
            let mut writer = repo.writer.lock().expect("writer");
            let mut stats = repo.segment_stats.lock().expect("stats");
            assert!(!repo.should_sync_writer(&writer));
            writer.pending_writes_since_sync = repo.options.wal_sync_every_n_writes;
            assert!(repo.should_sync_writer(&writer));
            writer.pending_writes_since_sync = 1;
            writer.last_sync_at =
                Instant::now() - Duration::from_millis(repo.options.wal_sync_max_interval_ms);
            assert!(repo.should_sync_writer(&writer));
            writer.pending_writes_since_sync = 0;
            repo.append_warm_batch_direct(&[], &mut writer, &mut stats)?;
        }

        let active = repo.segment_path(1);
        std::fs::write(&active, vec![0; HEADER_V1_SIZE])?;
        repo.keydir.insert(
            Bytes::from_static(b"corrupt"),
            DiskPointer {
                file_id: 1,
                offset: 0,
                total_len: HEADER_V1_SIZE as u32,
                written_at_ms: 0,
                expires_at_ms: None,
            },
        );
        assert!(matches!(
            repo.get(b"corrupt", 0).await,
            Err(KvError::Message(_))
        ));

        repo.keydir.insert(
            Bytes::from_static(b"missing-segment"),
            DiskPointer {
                file_id: 999,
                offset: 0,
                total_len: HEADER_V1_SIZE as u32,
                written_at_ms: 0,
                expires_at_ms: None,
            },
        );
        assert!(repo.get(b"missing-segment", 0).await?.is_none());
        Ok(())
    }

    #[test]
    fn poisoned_repository_mutexes_take_explicit_best_effort_paths()
    -> Result<(), Box<dyn std::error::Error>> {
        let directory = tempdir()?;
        let ttl_repo = BitcaskDiskRepository::open(&directory.path().join("poison-stats.data"))?;
        ttl_repo.keydir.insert(
            Bytes::from_static(b"expired"),
            DiskPointer {
                file_id: 1,
                offset: 0,
                total_len: 1,
                written_at_ms: 0,
                expires_at_ms: Some(1),
            },
        );
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = ttl_repo.segment_stats.lock().expect("stats");
            panic!("intentional segment stats poison fixture");
        }));
        assert_eq!(ttl_repo.sweep_expired(1, 1), 1);

        let writer_repo =
            BitcaskDiskRepository::open(&directory.path().join("poison-writer.data"))?;
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = writer_repo.writer.lock().expect("writer");
            panic!("intentional writer poison fixture");
        }));
        drop(writer_repo);
        Ok(())
    }

    #[test]
    fn append_rollback_and_warm_encoding_enforce_physical_boundaries()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempdir()?;
        let path = dir.path().join("append.log");
        let mut file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(true)
            .open(&path)?;
        file.write_all(b"committed-uncommitted")?;
        rollback_append(&mut file, 9)?;
        assert_eq!(file.stream_position()?, 9);
        file.seek(SeekFrom::Start(0))?;
        let mut contents = Vec::new();
        file.read_to_end(&mut contents)?;
        assert_eq!(contents, b"committed");

        let command = WarmWriteCommand::new(
            WarmWriteSequence::new(1)?,
            Bytes::from_static(b"k"),
            WarmWriteOperation::Upsert(ValueRecord {
                value: Bytes::from_static(b"value"),
                class: StorageClass::Warm,
                expires_at_ms: None,
            }),
        )?;
        assert!(encode_warm_entry_into(&mut [0; 4], &command, 1).is_err());
        assert!(validate_record_lengths(&BitcaskOptions::default(), 0, 0).is_err());

        assert_eq!(parse_segment_id("data", "data.segment.42"), Some(42));
        assert_eq!(parse_segment_id("data", "other.segment.42"), None);
        assert_eq!(parse_segment_id("data", "data.segment.bad"), None);
        let mut stats = BTreeMap::<u64, SegmentStats>::new();
        mark_size(&mut stats, 7, 99);
        assert_eq!(stats.get(&7).map(|entry| entry.size_bytes), Some(99));
        Ok(())
    }

    #[tokio::test]
    async fn index_queries_and_ttl_sweep_remove_only_expired_entries()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempdir()?;
        let repo = BitcaskDiskRepository::open(&dir.path().join("ttl.log"))?;
        assert!(
            repo.delete(&vec![0; BitcaskOptions::default().max_key_bytes + 1])
                .await
                .is_err()
        );
        repo.set(
            Bytes::from_static(b"expired"),
            ValueRecord {
                value: Bytes::from_static(b"old"),
                class: StorageClass::Persistent,
                expires_at_ms: Some(10),
            },
        )
        .await?;
        repo.set(
            Bytes::from_static(b"live"),
            ValueRecord {
                value: Bytes::from_static(b"value"),
                class: StorageClass::Persistent,
                expires_at_ms: None,
            },
        )
        .await?;

        assert!(repo.contains_key(b"expired"));
        assert!(!repo.contains_key_at(b"expired", 10));
        assert_eq!(repo.len(), 2);
        assert_eq!(repo.live_len(10), 1);
        assert!(!repo.is_empty());
        assert_eq!(
            repo.expired_keys(10, 1),
            vec![Bytes::from_static(b"expired")]
        );
        assert_eq!(repo.sweep_expired(10, 0), 0);
        assert_eq!(repo.sweep_expired(10, 1), 1);
        assert_eq!(repo.sweep_expired(10, 1), 0);
        assert!(!repo.contains_key(b"expired"));
        assert!(repo.contains_key(b"live"));
        assert_eq!(repo.telemetry().segment_count, 1);

        let pointer = DiskPointer {
            file_id: 1,
            offset: 0,
            total_len: 1,
            written_at_ms: 1,
            expires_at_ms: Some(10),
        };
        assert!(pointer.is_expired(10));
        Ok(())
    }

    #[tokio::test]
    async fn bitcask_recovers_after_reopen() -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempdir()?;
        let path = dir.path().join("data.log");

        let repo = BitcaskDiskRepository::open_with_options(&path, test_options())?;
        repo.set(
            Bytes::from_static(b"k"),
            ValueRecord {
                value: Bytes::from_static(b"v"),
                class: StorageClass::Warm,
                expires_at_ms: None,
            },
        )
        .await?;

        drop(repo);

        let repo2 = BitcaskDiskRepository::open_with_options(&path, test_options())?;
        let value = repo2.get(b"k", super::now_ms()).await?;
        let value = match value {
            Some(value) => value,
            None => return Err("missing recovered value".into()),
        };

        assert_eq!(value.value, Bytes::from_static(b"v"));
        Ok(())
    }

    #[tokio::test]
    async fn replay_truncates_partial_tail() -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempdir()?;
        let path = dir.path().join("data.log");

        let repo = BitcaskDiskRepository::open_with_options(&path, test_options())?;
        repo.set(
            Bytes::from_static(b"a"),
            ValueRecord {
                value: Bytes::from_static(b"1"),
                class: StorageClass::Warm,
                expires_at_ms: None,
            },
        )
        .await?;
        repo.set(
            Bytes::from_static(b"b"),
            ValueRecord {
                value: Bytes::from_static(b"2"),
                class: StorageClass::Warm,
                expires_at_ms: None,
            },
        )
        .await?;
        drop(repo);

        let segment_path = dir.path().join("data.log.segment.00000000000000000001");
        let len_before = metadata(&segment_path)?.len();

        let mut tail = OpenOptions::new().append(true).open(&segment_path)?;
        tail.write_all(&[11, 1, 0, 0, 0, 2, 0])?;
        tail.flush()?;
        let len_with_tail = metadata(&segment_path)?.len();
        assert!(len_with_tail > len_before);

        let repo2 = BitcaskDiskRepository::open_with_options(&path, test_options())?;
        let len_after_reopen = metadata(&segment_path)?.len();
        assert_eq!(len_after_reopen, len_before);

        let value_a = repo2.get(b"a", super::now_ms()).await?;
        let value_b = repo2.get(b"b", super::now_ms()).await?;
        assert!(value_a.is_some());
        assert!(value_b.is_some());
        Ok(())
    }

    #[tokio::test]
    async fn runtime_compaction_merges_segments_and_keeps_latest_state()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempdir()?;
        let path = dir.path().join("data.log");
        let repo = BitcaskDiskRepository::open_with_options(&path, test_options())?;

        for idx in 0..40u64 {
            let key = Bytes::from(format!("k{}", idx % 6));
            let value = Bytes::from(format!("v{}", idx));
            repo.set(
                key,
                ValueRecord {
                    value,
                    class: StorageClass::Warm,
                    expires_at_ms: None,
                },
            )
            .await?;
        }

        repo.delete(b"k1").await?;
        repo.delete(b"k3").await?;
        repo.set(
            Bytes::from_static(b"k5"),
            ValueRecord {
                value: Bytes::from_static(b"latest"),
                class: StorageClass::Warm,
                expires_at_ms: None,
            },
        )
        .await?;
        assert!(count_segments(dir.path())? > 2);
        assert!(repo.compact_if_needed().await?);

        drop(repo);

        let repo2 = BitcaskDiskRepository::open_with_options(&path, test_options())?;
        let k1 = repo2.get(b"k1", super::now_ms()).await?;
        let k3 = repo2.get(b"k3", super::now_ms()).await?;
        let k5 = repo2.get(b"k5", super::now_ms()).await?;
        let k5 = match k5 {
            Some(record) => record,
            None => return Err("missing k5 after compaction".into()),
        };

        assert!(k1.is_none());
        assert!(k3.is_none());
        assert_eq!(k5.value, Bytes::from_static(b"latest"));

        let segment_count = count_segments(dir.path())?;
        assert!(segment_count <= 2);
        Ok(())
    }

    #[tokio::test]
    async fn persistent_reader_survives_unlink_and_returns_its_buffer()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempdir()?;
        let path = dir.path().join("reader.log");
        let repo = BitcaskDiskRepository::open_with_options(
            &path,
            BitcaskOptions {
                compaction_min_stale_ratio: 1.0,
                compaction_min_stale_bytes: u64::MAX / 2,
                ..BitcaskOptions::default()
            },
        )?;
        repo.set(
            Bytes::from_static(b"reader-key"),
            ValueRecord {
                value: Bytes::from_static(b"reader-value"),
                class: StorageClass::Cold,
                expires_at_ms: None,
            },
        )
        .await?;
        repo.sync().await?;

        remove_file(repo.segment_path(1))?;
        let record = repo
            .get(b"reader-key", super::now_ms())
            .await?
            .expect("open descriptor must remain readable after unlink");
        assert_eq!(record.value, Bytes::from_static(b"reader-value"));
        assert_eq!(
            repo.reader_pool.free_buffers()?,
            repo.options.read_buffer_count
        );
        Ok(())
    }

    #[tokio::test]
    async fn durable_posix_batch_defers_to_one_flush() -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempdir()?;
        let repo = BitcaskDiskRepository::open_with_options(
            &dir.path().join("posix-batch.log"),
            BitcaskOptions {
                wal_sync_every_n_writes: 1,
                ..BitcaskOptions::default()
            },
        )?;
        let upsert = |sequence, key, value| {
            WarmWriteCommand::new(
                WarmWriteSequence::new(sequence).expect("sequence"),
                Bytes::from_static(key),
                WarmWriteOperation::Upsert(ValueRecord {
                    value: Bytes::from_static(value),
                    class: StorageClass::Persistent,
                    expires_at_ms: None,
                }),
            )
            .expect("command")
        };
        let commands = [
            upsert(1, b"posix-a", b"a"),
            upsert(2, b"posix-b", b"b"),
            upsert(3, b"posix-c", b"c"),
        ];
        let before = repo.telemetry();
        repo.persist_batch_with_durability(0, &commands, WriteDurability::Durable)
            .await?;
        let after = repo.telemetry();
        assert_eq!(after.wal_flush_count - before.wal_flush_count, 1);
        assert_eq!(after.durable_write_count - before.durable_write_count, 3);
        Ok(())
    }
}
