use std::env;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use bytes::Bytes;
use hdrhistogram::Histogram;
use serde::Serialize;
use tokio::sync::Barrier;

use crate::application::use_cases::{HybridCacheConfig, KvLimits, KvUseCase};
use crate::benchmark_framework::environment::load_repository_dotenv;
use crate::benchmark_framework::metrics::build_system_stats;
use crate::benchmark_framework::metrics::process::{
    DiskStats, cpu_affinity, snapshot_process, start_process_sampling,
};
use crate::benchmark_framework::model::{LatencyStats, SystemStats};
use crate::domain::entities::record::ValueRecord;
use crate::domain::entities::storage::StorageClass;
use crate::domain::ports::cache_repository::{CacheLookup, CacheRepository};
use crate::domain::ports::disk_repository::{DiskRepository, WriteDurability};
use crate::domain::services::{DefaultStoragePolicy, StoragePolicy};
use crate::infrastructure::memory::DashMapCacheRepository;
use crate::shared::capacity::parse_byte_size;
use crate::shared::error::KvResult;

const MAX_DIAGNOSTIC_CONCURRENCY: usize = 4_096;

#[derive(Debug, Clone, Serialize)]
struct DiagnosticConfig {
    dataset: usize,
    value_size: usize,
    concurrency: Vec<usize>,
    warmup_secs: u64,
    duration_secs: u64,
    repeats: usize,
    output_dir: String,
}

#[derive(Debug, Clone, Copy)]
enum DiagnosticTargetKind {
    CacheLookup,
    KvUseCaseGet,
}

impl DiagnosticTargetKind {
    fn id(self) -> &'static str {
        match self {
            Self::CacheLookup => "cache_lookup",
            Self::KvUseCaseGet => "kv_use_case_get",
        }
    }
}

#[derive(Clone)]
enum DiagnosticTarget {
    Cache(Arc<DashMapCacheRepository>),
    UseCase(Arc<KvUseCase>),
}

impl DiagnosticTarget {
    async fn get(&self, key: &[u8]) -> Result<()> {
        match self {
            Self::Cache(cache) => match cache.lookup(key, 0) {
                CacheLookup::Hit(_) => Ok(()),
                CacheLookup::Expired(_) => bail!("diagnostic cache record expired unexpectedly"),
                CacheLookup::Miss => bail!("diagnostic cache record is missing"),
            },
            Self::UseCase(use_case) => match use_case.get(key).await? {
                Some(_) => Ok(()),
                None => bail!("diagnostic KvUseCase record is missing"),
            },
        }
    }
}

#[derive(Debug, Clone, Serialize)]
struct DiagnosticRun {
    target: String,
    concurrency: usize,
    repeat_index: usize,
    sequence: usize,
    elapsed_ms: u128,
    successful_ops: u64,
    throughput_ops_per_sec: f64,
    latency_us: LatencyStats,
    process: SystemStats,
}

#[derive(Debug, Serialize)]
struct DiagnosticReport {
    schema_version: u32,
    generated_at_unix_ms: u64,
    process_id: u32,
    cpu_affinity: String,
    logical_cpus: usize,
    methodology: String,
    config: DiagnosticConfig,
    runs: Vec<DiagnosticRun>,
}

struct WorkerResult {
    operations: u64,
    histogram: Histogram<u64>,
}

pub async fn run(args: &[String]) -> Result<()> {
    let config = parse_config(args)?;
    let generated_at_unix_ms = unix_time_ms();
    let output_dir = Path::new(&config.output_dir).join(generated_at_unix_ms.to_string());
    tokio::fs::create_dir_all(&output_dir)
        .await
        .with_context(|| format!("create diagnostic output {}", output_dir.display()))?;

    let keys = Arc::new(build_keys(config.dataset));
    let value = Bytes::from(vec![0xA5; config.value_size]);
    let (cache_target, use_case_target) = build_targets(&keys, &value);
    let targets = [
        (DiagnosticTargetKind::CacheLookup, cache_target),
        (DiagnosticTargetKind::KvUseCaseGet, use_case_target),
    ];

    let mut runs = Vec::new();
    let mut sequence = 0usize;
    for (concurrency_index, concurrency) in config.concurrency.iter().enumerate() {
        for repeat in 0..config.repeats {
            let offset = (repeat + concurrency_index) % targets.len();
            for target_index in 0..targets.len() {
                let (kind, target) = &targets[(target_index + offset) % targets.len()];
                if config.warmup_secs > 0 {
                    execute_target(
                        target.clone(),
                        Arc::clone(&keys),
                        *concurrency,
                        Duration::from_secs(config.warmup_secs),
                    )
                    .await?;
                }
                let run = measure_target(
                    *kind,
                    target.clone(),
                    Arc::clone(&keys),
                    *concurrency,
                    repeat,
                    sequence,
                    Duration::from_secs(config.duration_secs),
                )
                .await?;
                runs.push(run);
                sequence = sequence.saturating_add(1);
            }
        }
    }

    let process_id = std::process::id();
    let report = DiagnosticReport {
        schema_version: 1,
        generated_at_unix_ms,
        process_id,
        cpu_affinity: cpu_affinity(process_id)?,
        logical_cpus: std::thread::available_parallelism()
            .map(|count| count.get())
            .unwrap_or(1),
        methodology: String::from(
            "in-process read-path diagnostic with no TCP, codec, SDK, or server dispatch; \
             cache_lookup measures DashMap plus access metadata, while kv_use_case_get adds \
             application validation and dispatch; results are not Redis comparisons",
        ),
        config,
        runs,
    };
    write_report(&report, &output_dir)?;
    println!("cache path diagnostic generated:");
    println!("  json: {}", output_dir.join("report.json").display());
    println!("  md: {}", output_dir.join("report.md").display());
    Ok(())
}

fn parse_config(args: &[String]) -> Result<DiagnosticConfig> {
    load_repository_dotenv()?;
    let mut config = DiagnosticConfig {
        dataset: env_usize("ULTRA_KV_BENCH_CACHE_DIAG_DATASET", 16_384)?,
        value_size: env_byte_usize("ULTRA_KV_BENCH_CACHE_DIAG_VALUE_SIZE", 256)?,
        concurrency: env_usize_list("ULTRA_KV_BENCH_CACHE_DIAG_CONCURRENCY", "1,2,4,8")?,
        warmup_secs: env_u64("ULTRA_KV_BENCH_CACHE_DIAG_WARMUP_SECS", 2)?,
        duration_secs: env_u64("ULTRA_KV_BENCH_CACHE_DIAG_DURATION_SECS", 5)?,
        repeats: env_usize("ULTRA_KV_BENCH_CACHE_DIAG_REPEATS", 3)?,
        output_dir: env::var("ULTRA_KV_BENCH_CACHE_DIAG_OUTPUT")
            .unwrap_or_else(|_| String::from("reports/cache_path_diagnostic")),
    };

    let mut index = 0usize;
    while index < args.len() {
        let value = args.get(index + 1);
        match args[index].as_str() {
            "--dataset" => config.dataset = parse_usize(value, "--dataset")?,
            "--value-size" => config.value_size = parse_byte_usize(value, "--value-size")?,
            "--concurrency" => {
                config.concurrency = parse_usize_csv(
                    value.context("--concurrency requires a value")?,
                    "--concurrency",
                )?
            }
            "--warmup-secs" => config.warmup_secs = parse_u64(value, "--warmup-secs")?,
            "--duration-secs" => config.duration_secs = parse_u64(value, "--duration-secs")?,
            "--repeats" => config.repeats = parse_usize(value, "--repeats")?,
            "--output" => {
                config.output_dir = value.context("--output requires a value")?.clone();
            }
            "--help" | "-h" => {
                print_help();
                std::process::exit(0);
            }
            unknown => bail!("unknown cache diagnostic arg: {unknown}"),
        }
        index += 2;
    }
    validate_config(&config)?;
    Ok(config)
}

fn validate_config(config: &DiagnosticConfig) -> Result<()> {
    if config.dataset == 0
        || config.value_size == 0
        || config.duration_secs == 0
        || config.repeats == 0
        || config.output_dir.trim().is_empty()
    {
        bail!("dataset, value-size, duration, repeats, and output must be non-zero/non-empty");
    }
    if config.concurrency.is_empty()
        || config
            .concurrency
            .iter()
            .any(|value| *value == 0 || *value > MAX_DIAGNOSTIC_CONCURRENCY)
    {
        bail!("concurrency values must be within 1..={MAX_DIAGNOSTIC_CONCURRENCY}");
    }
    Ok(())
}

fn build_targets(keys: &[Bytes], value: &Bytes) -> (DiagnosticTarget, DiagnosticTarget) {
    let cache = Arc::new(DashMapCacheRepository::new());
    let use_case_cache = Arc::new(DashMapCacheRepository::new());
    for key in keys {
        let record = ValueRecord {
            value: value.clone(),
            class: StorageClass::Hot,
            expires_at_ms: None,
        };
        cache.set(key.clone(), record.clone());
        use_case_cache.set(key.clone(), record);
    }

    let cache_port: Arc<dyn CacheRepository> = use_case_cache;
    let disk: Arc<dyn DiskRepository> = Arc::new(EmptyDisk);
    let policy: Arc<dyn StoragePolicy> = Arc::new(DefaultStoragePolicy);
    // These repository defaults are validated invariants used throughout production wiring.
    let use_case = KvUseCase::from_validated_config_with_metrics(
        cache_port,
        disk,
        policy,
        HybridCacheConfig::default(),
        KvLimits::default(),
        None,
        false,
    );
    (
        DiagnosticTarget::Cache(cache),
        DiagnosticTarget::UseCase(Arc::new(use_case)),
    )
}

async fn measure_target(
    kind: DiagnosticTargetKind,
    target: DiagnosticTarget,
    keys: Arc<Vec<Bytes>>,
    concurrency: usize,
    repeat_index: usize,
    sequence: usize,
    duration: Duration,
) -> Result<DiagnosticRun> {
    let pid = std::process::id();
    let before = snapshot_process(pid)?;
    let (stop_sampler, sampler) = start_process_sampling(pid);
    let started = Instant::now();
    let workers = execute_target(target, keys, concurrency, duration).await?;
    let elapsed = started.elapsed();
    let _ = stop_sampler.send(true);
    let samples = sampler.await.unwrap_or_default();
    let after = snapshot_process(pid)?;

    let mut histogram =
        Histogram::<u64>::new_with_bounds(1, 180_000_000, 3).context("create histogram")?;
    let mut operations = 0u64;
    for worker in workers {
        operations = operations.saturating_add(worker.operations);
        histogram
            .add(&worker.histogram)
            .context("merge diagnostic histogram")?;
    }
    let elapsed_secs = elapsed.as_secs_f64().max(1e-6);
    Ok(DiagnosticRun {
        target: kind.id().to_string(),
        concurrency,
        repeat_index,
        sequence,
        elapsed_ms: elapsed.as_millis(),
        successful_ops: operations,
        throughput_ops_per_sec: operations as f64 / elapsed_secs,
        latency_us: latency_stats(&histogram),
        process: build_system_stats(
            before,
            after,
            samples,
            DiskStats::default(),
            DiskStats::default(),
            elapsed_secs,
        ),
    })
}

async fn execute_target(
    target: DiagnosticTarget,
    keys: Arc<Vec<Bytes>>,
    concurrency: usize,
    duration: Duration,
) -> Result<Vec<WorkerResult>> {
    let barrier = Arc::new(Barrier::new(concurrency.saturating_add(1)));
    let mut handles = Vec::with_capacity(concurrency);
    for worker_id in 0..concurrency {
        let target = target.clone();
        let keys = Arc::clone(&keys);
        let barrier = Arc::clone(&barrier);
        handles.push(tokio::spawn(async move {
            let mut histogram = Histogram::<u64>::new_with_bounds(1, 180_000_000, 3)
                .context("create worker histogram")?;
            barrier.wait().await;
            let deadline = Instant::now() + duration;
            let mut operations = 0u64;
            while Instant::now() < deadline {
                let index = (worker_id
                    .wrapping_mul(1_009)
                    .wrapping_add(operations as usize))
                    % keys.len();
                let started = Instant::now();
                target.get(&keys[index]).await?;
                histogram
                    .record((started.elapsed().as_micros() as u64).max(1))
                    .context("record diagnostic latency")?;
                operations = operations.saturating_add(1);
                if operations.is_multiple_of(1_024) {
                    tokio::task::yield_now().await;
                }
            }
            Ok::<_, anyhow::Error>(WorkerResult {
                operations,
                histogram,
            })
        }));
    }
    barrier.wait().await;

    let mut workers = Vec::with_capacity(handles.len());
    for handle in handles {
        workers.push(handle.await.context("join diagnostic worker")??);
    }
    Ok(workers)
}

fn latency_stats(histogram: &Histogram<u64>) -> LatencyStats {
    if histogram.is_empty() {
        return LatencyStats {
            p50: 0,
            p90: 0,
            p95: 0,
            p99: 0,
            p99_9: 0,
            p99_99: 0,
            max: 0,
        };
    }
    LatencyStats {
        p50: histogram.value_at_quantile(0.50),
        p90: histogram.value_at_quantile(0.90),
        p95: histogram.value_at_quantile(0.95),
        p99: histogram.value_at_quantile(0.99),
        p99_9: histogram.value_at_quantile(0.999),
        p99_99: histogram.value_at_quantile(0.9999),
        max: histogram.max(),
    }
}

fn write_report(report: &DiagnosticReport, output_dir: &Path) -> Result<()> {
    let json = serde_json::to_vec_pretty(report).context("serialize cache diagnostic JSON")?;
    std::fs::write(output_dir.join("report.json"), json).context("write diagnostic JSON")?;

    let mut markdown = String::from(
        "# Cache Path Diagnostic\n\n\
         This is an in-process diagnostic, not a Redis comparison.\n\n\
         | Seq | Target | Concurrency | Repeat | Ops/s | p50 us | p99 us | Host CPU % | CPU cores | Threads | Migrations | Context switches |\n\
         |---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|\n",
    );
    for run in &report.runs {
        markdown.push_str(
            format!(
                "| {} | {} | {} | {} | {:.0} | {} | {} | {:.2} | {:.2} | {} | {} | {} |\n",
                run.sequence,
                run.target,
                run.concurrency,
                run.repeat_index,
                run.throughput_ops_per_sec,
                run.latency_us.p50,
                run.latency_us.p99,
                run.process.cpu_percent,
                run.process.cpu_core_equivalents,
                run.process.thread_count_end,
                run.process.cpu_migrations,
                run.process.context_switches,
            )
            .as_str(),
        );
    }
    std::fs::write(output_dir.join("report.md"), markdown).context("write diagnostic Markdown")?;
    Ok(())
}

fn build_keys(dataset: usize) -> Vec<Bytes> {
    (0..dataset)
        .map(|index| Bytes::from(format!("diag:{index:08}")))
        .collect()
}

fn env_usize(name: &str, default: usize) -> Result<usize> {
    env::var(name)
        .ok()
        .filter(|value| !value.trim().is_empty())
        .map(|value| {
            value
                .parse::<usize>()
                .with_context(|| format!("{name} must be usize"))
        })
        .unwrap_or(Ok(default))
}

fn env_byte_usize(name: &str, default: usize) -> Result<usize> {
    env::var(name)
        .ok()
        .filter(|value| !value.trim().is_empty())
        .map(|value| {
            usize::try_from(parse_byte_size(&value)?)
                .with_context(|| format!("{name} exceeds platform usize"))
        })
        .unwrap_or(Ok(default))
}

fn env_u64(name: &str, default: u64) -> Result<u64> {
    env::var(name)
        .ok()
        .filter(|value| !value.trim().is_empty())
        .map(|value| {
            value
                .parse::<u64>()
                .with_context(|| format!("{name} must be u64"))
        })
        .unwrap_or(Ok(default))
}

fn env_usize_list(name: &str, default: &str) -> Result<Vec<usize>> {
    let raw = env::var(name)
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| default.to_string());
    parse_usize_csv(&raw, name)
}

fn parse_usize(value: Option<&String>, flag: &str) -> Result<usize> {
    value
        .with_context(|| format!("{flag} requires a value"))?
        .parse::<usize>()
        .with_context(|| format!("{flag} must be usize"))
}

fn parse_byte_usize(value: Option<&String>, flag: &str) -> Result<usize> {
    let bytes = parse_byte_size(value.with_context(|| format!("{flag} requires a value"))?)?;
    usize::try_from(bytes).with_context(|| format!("{flag} exceeds platform usize"))
}

fn parse_u64(value: Option<&String>, flag: &str) -> Result<u64> {
    value
        .with_context(|| format!("{flag} requires a value"))?
        .parse::<u64>()
        .with_context(|| format!("{flag} must be u64"))
}

fn parse_usize_csv(raw: &str, name: &str) -> Result<Vec<usize>> {
    let mut values = Vec::new();
    for part in raw.split(',') {
        let value = part
            .trim()
            .parse::<usize>()
            .with_context(|| format!("{name} must be a comma-separated usize list"))?;
        if !values.contains(&value) {
            values.push(value);
        }
    }
    Ok(values)
}

fn unix_time_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}

fn print_help() {
    println!(
        "cache path diagnostic\n\
--dataset <usize>\n\
--value-size <bytes>          e.g. 256 or 4KiB\n\
--concurrency <list>\n\
--warmup-secs <u64>\n\
--duration-secs <u64>\n\
--repeats <usize>\n\
--output <dir>"
    );
}

struct EmptyDisk;

#[async_trait]
impl DiskRepository for EmptyDisk {
    async fn get(&self, _key: &[u8], _now_ms: u64) -> KvResult<Option<ValueRecord>> {
        Ok(None)
    }

    async fn set_with_durability(
        &self,
        _key: Bytes,
        _record: ValueRecord,
        _durability: WriteDurability,
    ) -> KvResult<()> {
        Ok(())
    }

    async fn delete_with_durability(
        &self,
        _key: &[u8],
        _durability: WriteDurability,
    ) -> KvResult<()> {
        Ok(())
    }

    async fn sync(&self) -> KvResult<()> {
        Ok(())
    }

    fn len(&self) -> usize {
        0
    }

    fn is_empty(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]

    use std::sync::Arc;
    use std::time::Duration;

    use bytes::Bytes;

    use super::{
        DiagnosticConfig, MAX_DIAGNOSTIC_CONCURRENCY, build_keys, build_targets, execute_target,
        parse_usize_csv, validate_config,
    };

    #[test]
    fn diagnostic_configuration_and_key_generation_enforce_boundaries() {
        let valid = DiagnosticConfig {
            dataset: 2,
            value_size: 4,
            concurrency: vec![1, 2],
            warmup_secs: 0,
            duration_secs: 1,
            repeats: 1,
            output_dir: String::from("reports"),
        };
        assert!(validate_config(&valid).is_ok());
        assert_eq!(build_keys(2).len(), 2);
        assert_eq!(
            parse_usize_csv("1,2,2", "fixture").expect("list"),
            vec![1, 2]
        );

        for invalid in [
            DiagnosticConfig {
                dataset: 0,
                ..valid.clone()
            },
            DiagnosticConfig {
                concurrency: vec![0],
                ..valid.clone()
            },
            DiagnosticConfig {
                concurrency: vec![MAX_DIAGNOSTIC_CONCURRENCY + 1],
                ..valid
            },
        ] {
            assert!(validate_config(&invalid).is_err());
        }
        assert!(parse_usize_csv("invalid", "fixture").is_err());
    }

    #[tokio::test]
    async fn direct_targets_read_the_same_seeded_dataset() {
        let keys = build_keys(4);
        let (cache, use_case) = build_targets(&keys, &Bytes::from_static(b"value"));
        for target in [cache, use_case] {
            let results =
                execute_target(target, Arc::new(keys.clone()), 1, Duration::from_millis(5))
                    .await
                    .expect("direct diagnostic");
            assert_eq!(results.len(), 1);
            assert!(results[0].operations > 0);
        }
    }
}
