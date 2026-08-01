use std::fs::OpenOptions;
use std::hint::black_box;
use std::io::Write;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use serde_json::json;
use tempfile::{Builder, TempDir};
use ultra_kv::domain::entities::record::ValueRecord;
use ultra_kv::domain::entities::storage::StorageClass;
use ultra_kv::domain::entities::warm_write::{
    WarmWriteCommand, WarmWriteOperation, WarmWriteSequence,
};
use ultra_kv::domain::ports::disk_repository::{DiskRepository, DiskTelemetry};
use ultra_kv::infrastructure::disk::{
    BitcaskDiskRepository, BitcaskOptions, BitcaskWriteBackend, DirectIoConfig,
    DirectIoFallbackPolicy,
};

const BATCH_OPS: usize = 16;
const VALUE_SIZES: [usize; 3] = [256, 4 * 1024, 64 * 1024];
const CONCURRENCY_LEVELS: [usize; 4] = [1, 2, 6, 12];

#[derive(Clone, Copy)]
enum Durability {
    Eventual,
    Sync,
}

impl Durability {
    const fn label(self) -> &'static str {
        match self {
            Self::Eventual => "eventual",
            Self::Sync => "sync",
        }
    }
}

fn bitcask_options() -> BitcaskOptions {
    BitcaskOptions {
        max_segment_bytes: 8 * 1024 * 1024 * 1024,
        compaction_min_stale_ratio: 1.0,
        compaction_min_stale_bytes: u64::MAX / 2,
        wal_sync_every_n_writes: u64::MAX / 2,
        wal_sync_max_interval_ms: 60_000,
        max_key_bytes: 1_024,
        max_value_bytes: 128 * 1024,
        ..BitcaskOptions::default()
    }
}

fn direct_config() -> DirectIoConfig {
    DirectIoConfig {
        queue_depth: 256,
        alignment: 4_096,
        buffer_count: 4,
        buffer_bytes: 2 * 1024 * 1024,
        max_eagain_retries: 8,
        fallback: DirectIoFallbackPolicy::Deny,
    }
}

fn batches(value_bytes: usize, concurrency: usize) -> Vec<Arc<[WarmWriteCommand]>> {
    (0..concurrency)
        .map(|client| {
            (0..BATCH_OPS)
                .map(|index| {
                    let sequence = client
                        .checked_mul(BATCH_OPS)
                        .and_then(|base| base.checked_add(index))
                        .and_then(|value| value.checked_add(1))
                        .expect("bounded benchmark sequence");
                    WarmWriteCommand::new(
                        WarmWriteSequence::new(sequence as u64).expect("sequence"),
                        Bytes::from(format!("criterion-c{client:02}-k{index:04}")),
                        WarmWriteOperation::Upsert(ValueRecord {
                            value: Bytes::from(vec![index as u8; value_bytes]),
                            class: StorageClass::Warm,
                            expires_at_ms: None,
                        }),
                    )
                    .expect("benchmark command")
                })
                .collect::<Vec<_>>()
                .into()
        })
        .collect()
}

fn benchmark_root() -> std::path::PathBuf {
    std::env::var_os("ULTRA_KV_BENCH_TMPDIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(std::env::temp_dir)
}

fn repository(
    root: &Path,
    label: &str,
    backend: BitcaskWriteBackend,
) -> (TempDir, Arc<BitcaskDiskRepository>) {
    let directory = Builder::new()
        .prefix(&format!("ultrakv-{label}-"))
        .tempdir_in(root)
        .expect("benchmark tempdir");
    let repository = BitcaskDiskRepository::open_with_options_and_backend(
        &directory.path().join("benchmark.log"),
        bitcask_options(),
        backend,
    )
    .expect("benchmark repository");
    (directory, Arc::new(repository))
}

async fn execute_clients(
    repository: Arc<BitcaskDiskRepository>,
    batches: &[Arc<[WarmWriteCommand]>],
    durability: Durability,
) {
    if let [commands] = batches {
        repository
            .persist_warm_batch(0, black_box(commands.as_ref()))
            .await
            .expect("benchmark batch");
        if matches!(durability, Durability::Sync) {
            repository.sync().await.expect("benchmark durable sync");
        }
        return;
    }

    let mut clients = tokio::task::JoinSet::new();
    for (partition, commands) in batches.iter().enumerate() {
        let repository = Arc::clone(&repository);
        let commands = Arc::clone(commands);
        clients.spawn(async move {
            repository
                .persist_warm_batch(partition, black_box(commands.as_ref()))
                .await
                .expect("benchmark batch");
            if matches!(durability, Durability::Sync) {
                repository.sync().await.expect("benchmark durable sync");
            }
        });
    }
    while let Some(result) = clients.join_next().await {
        result.expect("benchmark client task");
    }
}

fn write_telemetry(
    durability: Durability,
    value_bytes: usize,
    concurrency: usize,
    backend: &str,
    telemetry: DiskTelemetry,
) {
    let Some(path) = std::env::var_os("ULTRA_KV_WARM_BENCH_TELEMETRY") else {
        return;
    };
    let repetition = std::env::var("ULTRA_KV_WARM_BENCH_REPETITION")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(0);
    let row = json!({
        "repetition": repetition,
        "durability": durability.label(),
        "value_bytes": value_bytes,
        "concurrency": concurrency,
        "backend": backend,
        "telemetry": {
            "bytes_written": telemetry.bytes_written,
            "disk_queue_depth_max": telemetry.disk_queue_depth_max,
            "wal_flush_count": telemetry.wal_flush_count,
            "wal_sync_failures": telemetry.wal_sync_failure_count,
            "wal_flush_p99_ns": telemetry.wal_flush_latency_ns.p99,
            "direct_io_submissions": telemetry.direct_io_submissions,
            "direct_io_completions": telemetry.direct_io_completions,
            "direct_io_submitted_bytes": telemetry.direct_io_submitted_bytes,
            "direct_io_logical_bytes": telemetry.direct_io_logical_bytes,
            "direct_io_queue_full": telemetry.direct_io_queue_full,
            "direct_io_cqe_errors": telemetry.direct_io_cqe_errors,
            "direct_io_cancellations": telemetry.direct_io_cancellations,
            "direct_io_in_flight_max": telemetry.direct_io_in_flight_max,
            "direct_io_buffers_in_use_max": telemetry.direct_io_buffers_in_use_max,
            "direct_io_submit_p99_ns": telemetry.direct_io_submit_latency_ns.p99,
            "direct_io_completion_p99_ns": telemetry.direct_io_completion_latency_ns.p99,
            "fallback_activations": telemetry.direct_io_fallback_activations
        }
    });
    let mut output = OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .expect("benchmark telemetry file");
    serde_json::to_writer(&mut output, &row).expect("serialize benchmark telemetry");
    output.write_all(b"\n").expect("terminate telemetry row");
}

fn warm_io_backend_benchmark(criterion: &mut Criterion) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(6)
        .enable_all()
        .build()
        .expect("benchmark runtime");
    let root = benchmark_root();
    std::fs::create_dir_all(&root).expect("benchmark root");

    for durability in [Durability::Eventual, Durability::Sync] {
        for value_bytes in VALUE_SIZES {
            for concurrency in CONCURRENCY_LEVELS {
                let commands = batches(value_bytes, concurrency);
                let group_name = format!(
                    "warm_io_{}_v{}_c{}",
                    durability.label(),
                    value_bytes,
                    concurrency
                );
                let mut group = criterion.benchmark_group(group_name);
                group.throughput(Throughput::Elements((BATCH_OPS * concurrency) as u64));

                for (label, backend) in [
                    ("posix", BitcaskWriteBackend::Posix),
                    (
                        "io_uring_odirect",
                        BitcaskWriteBackend::IoUring(direct_config()),
                    ),
                ] {
                    let (_directory, repository) = repository(&root, label, backend);
                    group.bench_with_input(
                        BenchmarkId::new("backend", label),
                        &label,
                        |bencher, _| {
                            bencher.iter(|| {
                                runtime.block_on(execute_clients(
                                    Arc::clone(&repository),
                                    black_box(&commands),
                                    durability,
                                ));
                            });
                        },
                    );
                    runtime.block_on(repository.sync()).expect("final sync");
                    write_telemetry(
                        durability,
                        value_bytes,
                        concurrency,
                        label,
                        repository.telemetry(),
                    );
                }
                group.finish();
            }
        }
    }
}

criterion_group! {
    name = benches;
    config = Criterion::default()
        .sample_size(50)
        .warm_up_time(Duration::from_secs(1))
        .measurement_time(Duration::from_secs(1));
    targets = warm_io_backend_benchmark
}
criterion_main!(benches);
