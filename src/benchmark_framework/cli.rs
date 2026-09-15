use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use hdrhistogram::Histogram;
use serde::Serialize;
use tokio::sync::{Barrier, watch};
use tokio::task::{JoinHandle, JoinSet};

use crate::benchmark_framework::config::parse_config;
use crate::benchmark_framework::engines::{
    EngineBatchOperation, EngineBatchResponse, EngineConnection, ExternalEngineOptions,
    StartedEngine, start_engine_with_external_data_dir,
};
use crate::benchmark_framework::graphs::svg::write_line_chart;
use crate::benchmark_framework::metrics::affinity::{ProcessAffinityGuard, parse_cpu_set};
use crate::benchmark_framework::metrics::build_system_stats;
use crate::benchmark_framework::metrics::perf::PerfStatMonitor;
use crate::benchmark_framework::metrics::process::{
    DiskStats, ProcSamples, cpu_affinity, read_diskstats, snapshot, snapshot_process,
    start_process_sampling, start_sampling,
};
use crate::benchmark_framework::metrics::remote_agent::{RemoteMetricsClient, RemotePerfPlan};
use crate::benchmark_framework::model::{
    AnalysisReport, ArtifactPaths, BenchmarkCaseOrder, BenchmarkConfig, BenchmarkMethodology,
    BenchmarkReport, EngineCounters, EngineKind, HardwareCounterMode, LatencyStats, MachineProfile,
    MemoryFootprint, RunResult, ScenarioKind, SlowOperationSample, StorageMetrics, SummaryEntry,
    SummaryReport, WinnerEntry, WorkloadMetrics,
};
use crate::benchmark_framework::reports::{csv, html, json, markdown};
use crate::benchmark_framework::scenarios::{
    OperationKind, ScenarioProfile, choose_operation, select_read_index, select_write_index,
};
use crate::shared::cpu::{
    allowed_logical_cpu_ids, parse_logical_cpu_count, parse_physical_core_count,
    parse_physical_cpu_ids,
};

#[derive(Debug)]
struct WorkerResult {
    histogram: Histogram<u64>,
    operation_count: u64,
    successful_ops: u64,
    failed_ops: u64,
    get_ops: u64,
    put_ops: u64,
    delete_ops: u64,
    logical_write_bytes: u64,
    slow_ops: Vec<SlowOperationSample>,
}

#[derive(Clone)]
struct PreparedDataset {
    profile: ScenarioProfile,
    read_keys: Arc<Vec<Vec<u8>>>,
    write_keys: Arc<Vec<Vec<u8>>>,
    values: Arc<Vec<Vec<u8>>>,
}

#[derive(Debug, Clone, Default)]
struct HardwareCounterPlan {
    mode: HardwareCounterMode,
    l2_references_event: Option<String>,
    l2_misses_event: Option<String>,
}

impl From<&BenchmarkConfig> for HardwareCounterPlan {
    fn from(config: &BenchmarkConfig) -> Self {
        Self {
            mode: config.hardware_counter_mode,
            l2_references_event: config.perf_l2_references_event.clone(),
            l2_misses_event: config.perf_l2_misses_event.clone(),
        }
    }
}

struct PreparedEngineSession {
    engine: StartedEngine,
    _affinity_guard: Option<ProcessAffinityGuard>,
    data_dir: PathBuf,
    memory_footprint: MemoryFootprint,
}

const MEMORY_RSS_SETTLE_MS: u64 = 100;
const MEMORY_RSS_SAMPLE_INTERVAL_MS: u64 = 50;
const MEMORY_RSS_SAMPLE_COUNT: usize = 5;

#[derive(Serialize)]
struct BenchmarkCheckpoint<'a> {
    schema_version: u32,
    status: &'static str,
    generated_at_unix_ms: u64,
    completed_cases: usize,
    total_cases: usize,
    elapsed_ms: u128,
    config: &'a BenchmarkConfig,
    machine: &'a MachineProfile,
    runs: &'a [RunResult],
}

type IndexedConnection = (usize, Box<dyn EngineConnection>);
type ConnectionTasks = JoinSet<Result<IndexedConnection>>;

#[derive(Debug, Clone, Copy)]
struct CaseProgress {
    current: usize,
    total: usize,
    engine: EngineKind,
    scenario: ScenarioKind,
    concurrency: usize,
    repeat: usize,
    repeats: usize,
    started_at: Instant,
}

impl CaseProgress {
    fn emit(&self, phase: &str, detail: &str) {
        let mut stdout = io::stdout().lock();
        if let Err(error) = write_case_progress(&mut stdout, self, phase, detail) {
            tracing::warn!(%error, "benchmark progress output failed");
        }
    }
}

fn write_case_progress(
    writer: &mut impl Write,
    progress: &CaseProgress,
    phase: &str,
    detail: &str,
) -> io::Result<()> {
    writeln!(
        writer,
        "benchmark case {}/{} engine={} scenario={} concurrency={} repeat={}/{} \
         phase={} elapsed_ms={} {}",
        progress.current,
        progress.total,
        progress.engine.id(),
        progress.scenario.as_str(),
        progress.concurrency,
        progress.repeat,
        progress.repeats,
        phase,
        progress.started_at.elapsed().as_millis(),
        detail
    )?;
    writer.flush()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BenchmarkStage {
    OutputDirectory,
    DataDirectory,
    DistinctRoots,
    MachineProfile,
    CaseDirectory,
    CaseResult,
    CaseCleanup,
    Checkpoint,
    DataCleanup,
    Graphs,
    JsonReport,
    CsvReport,
    MarkdownReport,
    HtmlReport,
    CaseReset,
    Prefill,
    WarmupWorkers,
    CountersBefore,
    ProcessBefore,
    MeasureWorkers,
    ProcessAfter,
    CountersAfter,
    PostWriteVerify,
    ScenarioHistogram,
    MergeHistogram,
    WorkerConnect,
    WorkerHistogram,
    WorkerRecord,
    PrefillValidate,
    PrefillConnect,
    PrefillSet,
    PrefillVerify,
}

trait BenchmarkFaults {
    fn check(&self, _stage: BenchmarkStage) -> Result<()> {
        Ok(())
    }

    fn resolve<T>(&self, stage: BenchmarkStage, result: Result<T>) -> Result<T> {
        let value = result?;
        self.check(stage)?;
        Ok(value)
    }
}

struct NoBenchmarkFaults;

impl BenchmarkFaults for NoBenchmarkFaults {}

pub async fn run(args: &[String]) -> Result<()> {
    run_with_faults(args, &NoBenchmarkFaults).await
}

async fn run_with_faults(args: &[String], faults: &impl BenchmarkFaults) -> Result<()> {
    let config = parse_config(args)?;
    let generated_at_unix_ms = now_unix_ms();
    let run_tag = format!("{generated_at_unix_ms}");
    let output_root = Path::new(config.output_dir.as_str()).join(run_tag.as_str());
    let data_run_root = Path::new(config.data_root.as_str()).join(run_tag.as_str());
    let graph_dir = output_root.join("graphs");
    let output_result = create_benchmark_directory(&graph_dir, "output").await;
    faults.resolve(BenchmarkStage::OutputDirectory, output_result)?;
    let data_result = create_benchmark_directory(&data_run_root, "working data").await;
    faults.resolve(BenchmarkStage::DataDirectory, data_result)?;
    let roots_result = ensure_distinct_roots(&output_root, &data_run_root);
    faults.resolve(BenchmarkStage::DistinctRoots, roots_result)?;

    println!("benchmark working data: {}", data_run_root.display());

    let _generator_affinity_guard = config
        .generator_cpuset
        .as_deref()
        .map(|cpuset| {
            ProcessAffinityGuard::apply(std::process::id(), cpuset)
                .context("apply load-generator CPU affinity")
        })
        .transpose()?;
    let machine_result = detect_machine_profile();
    let machine = faults.resolve(BenchmarkStage::MachineProfile, machine_result)?;
    let total_cases = benchmark_case_count(&config)?;
    let mut runs = Vec::<RunResult>::new();
    let campaign_started = Instant::now();
    if reusable_preparation_active(&config) {
        run_reused_campaign(
            &config,
            &machine,
            &output_root,
            &data_run_root,
            total_cases,
            campaign_started,
            &mut runs,
            faults,
        )
        .await?;
    } else {
        run_isolated_campaign(
            &config,
            &machine,
            &output_root,
            &data_run_root,
            total_cases,
            campaign_started,
            &mut runs,
            faults,
        )
        .await?;
    }
    let data_cleanup =
        remove_benchmark_directory(&data_run_root, false, "empty benchmark data").await;
    faults.resolve(BenchmarkStage::DataCleanup, data_cleanup)?;

    let summary = build_summary(&runs);
    let analysis = build_analysis(&summary);
    let graph_result = generate_graphs(
        &summary,
        &config.scenarios,
        &config.datasets,
        &config.value_sizes,
        &graph_dir,
    );
    let graphs = faults.resolve(BenchmarkStage::Graphs, graph_result)?;
    let methodology = benchmark_methodology(&config, &machine);

    let json_path = output_root.join("report.json");
    let csv_path = output_root.join("report.csv");
    let markdown_path = output_root.join("report.md");
    let html_path = output_root.join("report.html");

    let mut report = BenchmarkReport {
        schema_version: 13,
        generated_at_unix_ms,
        config,
        machine,
        methodology,
        runs,
        summary,
        analysis,
        artifacts: ArtifactPaths {
            json: json_path.to_string_lossy().to_string(),
            csv: csv_path.to_string_lossy().to_string(),
            markdown: markdown_path.to_string_lossy().to_string(),
            html: html_path.to_string_lossy().to_string(),
            graphs,
        },
    };

    let json_result = json::write_json(&report, &json_path);
    faults.resolve(BenchmarkStage::JsonReport, json_result)?;
    let csv_result = csv::write_csv(&report, &csv_path);
    faults.resolve(BenchmarkStage::CsvReport, csv_result)?;
    let markdown_result = markdown::write_markdown(&report, &markdown_path);
    faults.resolve(BenchmarkStage::MarkdownReport, markdown_result)?;
    let html_result = html::write_html(&report, &html_path);
    faults.resolve(BenchmarkStage::HtmlReport, html_result)?;
    let checkpoint_path = output_root.join("checkpoint.json");
    let checkpoint_cleanup = std::fs::remove_file(&checkpoint_path)
        .with_context(|| format!("remove completed checkpoint {}", checkpoint_path.display()));
    faults.resolve(BenchmarkStage::Checkpoint, checkpoint_cleanup)?;

    report.artifacts = ArtifactPaths {
        json: json_path.to_string_lossy().to_string(),
        csv: csv_path.to_string_lossy().to_string(),
        markdown: markdown_path.to_string_lossy().to_string(),
        html: html_path.to_string_lossy().to_string(),
        graphs: report.artifacts.graphs,
    };

    println!("benchmark report generated:");
    println!("  json: {}", report.artifacts.json);
    println!("  csv: {}", report.artifacts.csv);
    println!("  md: {}", report.artifacts.markdown);
    println!("  html: {}", report.artifacts.html);
    for graph in &report.artifacts.graphs {
        println!("  graph: {graph}");
    }

    Ok(())
}

fn reusable_preparation_active(config: &BenchmarkConfig) -> bool {
    config.reuse_prepared_dataset
        && config
            .scenarios
            .iter()
            .copied()
            .all(scenario_supports_prepared_reuse)
}

fn scenario_supports_prepared_reuse(scenario: ScenarioKind) -> bool {
    matches!(
        scenario,
        ScenarioKind::Get
            | ScenarioKind::Put
            | ScenarioKind::Mixed70_30
            | ScenarioKind::Mixed50_50
            | ScenarioKind::Mixed90_10
            | ScenarioKind::BulkLoad
            | ScenarioKind::RandomReads
            | ScenarioKind::SequentialReads
            | ScenarioKind::RandomWrites
            | ScenarioKind::Updates
    )
}

#[allow(clippy::too_many_arguments)]
async fn run_isolated_campaign(
    config: &BenchmarkConfig,
    machine: &MachineProfile,
    output_root: &Path,
    data_run_root: &Path,
    total_cases: usize,
    campaign_started: Instant,
    runs: &mut Vec<RunResult>,
    faults: &impl BenchmarkFaults,
) -> Result<()> {
    let hardware_counters = HardwareCounterPlan::from(config);
    let mut order_round = 0usize;
    for dataset_size in &config.datasets {
        for value_size in &config.value_sizes {
            for scenario in &config.scenarios {
                for concurrency in &config.concurrency_levels {
                    for repeat in 0..config.repeats {
                        for engine_kind in
                            ordered_engines(&config.engines, config.case_order, order_round)
                        {
                            let case_sequence = runs.len();
                            let progress = CaseProgress {
                                current: case_sequence.saturating_add(1),
                                total: total_cases,
                                engine: engine_kind,
                                scenario: *scenario,
                                concurrency: *concurrency,
                                repeat: repeat.saturating_add(1),
                                repeats: config.repeats,
                                started_at: Instant::now(),
                            };
                            progress.emit(
                                "starting",
                                &format!("dataset={} value_bytes={}", dataset_size, value_size),
                            );
                            let case_dir = data_run_root.join(format!(
                                "case_{}_{}_{}_{}_{}_r{}",
                                engine_kind.id(),
                                scenario.as_str(),
                                dataset_size,
                                value_size,
                                concurrency,
                                repeat
                            ));
                            let case_directory_result = tokio::fs::create_dir_all(&case_dir)
                                .await
                                .map_err(Into::into);
                            faults.resolve(BenchmarkStage::CaseDirectory, case_directory_result)?;

                            let started = benchmark_case_context(
                                start_engine_with_external_data_dir(
                                    engine_kind,
                                    &case_dir,
                                    external_engine_options(config, engine_kind)?,
                                    *scenario,
                                    *dataset_size,
                                )
                                .await,
                                engine_kind,
                                *scenario,
                            )?;
                            let engine_affinity_guard = match apply_engine_affinity(
                                &started,
                                config.engine_cpuset.as_deref(),
                            ) {
                                Ok(guard) => guard,
                                Err(error) => {
                                    report_engine_stop(started.stop().await);
                                    return Err(error);
                                }
                            };
                            let result = run_single_case(
                                &started,
                                *scenario,
                                *dataset_size,
                                *value_size,
                                *concurrency,
                                repeat,
                                case_sequence,
                                config.warmup_secs,
                                config.duration_secs,
                                config.slow_op_threshold_ms,
                                config.slow_op_max_samples,
                                config.prefill_concurrency,
                                config.pipeline_depth,
                                &hardware_counters,
                                &progress,
                            )
                            .await;

                            drop(engine_affinity_guard);
                            report_engine_stop(started.stop().await);

                            if let Err(error) = &result {
                                progress.emit("failed", &format!("error={error:#}"));
                            }
                            let run_result = faults.resolve(BenchmarkStage::CaseResult, result)?;
                            progress.emit(
                                "completed",
                                &format!(
                                    "ops_per_sec={:.0} p99_us={}",
                                    run_result.throughput_ops_per_sec, run_result.latency_us.p99
                                ),
                            );
                            let cleanup_result = remove_benchmark_directory(
                                &case_dir,
                                true,
                                "successful benchmark case data",
                            )
                            .await;
                            faults.resolve(BenchmarkStage::CaseCleanup, cleanup_result)?;
                            runs.push(run_result);
                            record_campaign_progress(
                                output_root,
                                config,
                                machine,
                                runs,
                                total_cases,
                                campaign_started,
                                faults,
                            )?;
                        }
                        order_round = order_round.saturating_add(1);
                    }
                }
            }
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn run_reused_campaign(
    config: &BenchmarkConfig,
    machine: &MachineProfile,
    output_root: &Path,
    data_run_root: &Path,
    total_cases: usize,
    campaign_started: Instant,
    runs: &mut Vec<RunResult>,
    faults: &impl BenchmarkFaults,
) -> Result<()> {
    let mut order_round = 0usize;
    for dataset_size in &config.datasets {
        for value_size in &config.value_sizes {
            for scenario in &config.scenarios {
                let dataset = build_prepared_dataset(*scenario, *dataset_size, *value_size)?;
                let group_dir = data_run_root.join(format!(
                    "prepared_{}_{}_{}",
                    scenario.as_str(),
                    dataset_size,
                    value_size
                ));
                let sessions_result = prepare_engine_sessions(
                    config,
                    *scenario,
                    *dataset_size,
                    *value_size,
                    &dataset,
                    &group_dir,
                    total_cases,
                    runs.len(),
                    faults,
                )
                .await;
                let sessions = match sessions_result {
                    Ok(sessions) => sessions,
                    Err(error) => {
                        let _ = tokio::fs::remove_dir_all(&group_dir).await;
                        return Err(error);
                    }
                };

                let group_result = run_prepared_group(
                    config,
                    machine,
                    output_root,
                    total_cases,
                    campaign_started,
                    *scenario,
                    *dataset_size,
                    *value_size,
                    &dataset,
                    &sessions,
                    &mut order_round,
                    runs,
                    faults,
                )
                .await;
                let cleanup_result = stop_prepared_sessions(sessions, &group_dir, faults).await;
                match (group_result, cleanup_result) {
                    (Err(error), Err(cleanup_error)) => {
                        eprintln!(
                            "warning: prepared-session cleanup also failed: {cleanup_error:#}"
                        );
                        return Err(error);
                    }
                    (Err(error), Ok(())) => return Err(error),
                    (Ok(()), Err(error)) => return Err(error),
                    (Ok(()), Ok(())) => {}
                }
            }
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn prepare_engine_sessions(
    config: &BenchmarkConfig,
    scenario: ScenarioKind,
    dataset_size: usize,
    value_size: usize,
    dataset: &PreparedDataset,
    group_dir: &Path,
    total_cases: usize,
    completed_cases: usize,
    faults: &impl BenchmarkFaults,
) -> Result<Vec<PreparedEngineSession>> {
    let mut sessions = Vec::with_capacity(config.engines.len());
    for engine_kind in &config.engines {
        let progress = CaseProgress {
            current: completed_cases.saturating_add(1),
            total: total_cases,
            engine: *engine_kind,
            scenario,
            concurrency: config.concurrency_levels[0],
            repeat: 1,
            repeats: config.repeats,
            started_at: Instant::now(),
        };
        progress.emit(
            "session-start",
            &format!("dataset={dataset_size} value_bytes={value_size} reuse=true"),
        );
        let case_dir = group_dir.join(format!("session_{}", engine_kind.id()));
        let case_directory_result = tokio::fs::create_dir_all(&case_dir)
            .await
            .map_err(Into::into);
        if let Err(error) = faults.resolve(BenchmarkStage::CaseDirectory, case_directory_result) {
            stop_prepared_sessions_best_effort(sessions).await;
            return Err(error);
        }

        let started_result = benchmark_case_context(
            start_engine_with_external_data_dir(
                *engine_kind,
                &case_dir,
                external_engine_options(config, *engine_kind)?,
                scenario,
                dataset_size,
            )
            .await,
            *engine_kind,
            scenario,
        );
        let started = match started_result {
            Ok(started) => started,
            Err(error) => {
                stop_prepared_sessions_best_effort(sessions).await;
                return Err(error);
            }
        };
        let affinity_guard = match apply_engine_affinity(&started, config.engine_cpuset.as_deref())
        {
            Ok(guard) => guard,
            Err(error) => {
                report_engine_stop(started.stop().await);
                stop_prepared_sessions_best_effort(sessions).await;
                return Err(error);
            }
        };

        progress.emit("session-reset", "clearing previous engine state once");
        let reset_result = faults.resolve(BenchmarkStage::CaseReset, started.reset_state().await);
        if let Err(error) = reset_result {
            drop(affinity_guard);
            report_engine_stop(started.stop().await);
            stop_prepared_sessions_best_effort(sessions).await;
            return Err(error);
        }
        let empty_rss_bytes = sample_stable_engine_rss(&started).await?;
        if dataset.profile.read_ratio_percent > 0 {
            let prefill_result = prefill_dataset_parallel(
                &started,
                Arc::clone(&dataset.read_keys),
                Arc::clone(&dataset.values),
                config.prefill_concurrency,
                &progress,
            )
            .await;
            if let Err(error) = faults.resolve(BenchmarkStage::Prefill, prefill_result) {
                drop(affinity_guard);
                report_engine_stop(started.stop().await);
                stop_prepared_sessions_best_effort(sessions).await;
                return Err(error);
            }
        } else {
            progress.emit("prefill-skip", "reason=write-only-scenario");
        }
        let loaded_keys = if dataset.profile.read_ratio_percent > 0 {
            dataset.read_keys.len()
        } else {
            0
        };
        let loaded_rss_bytes = sample_stable_engine_rss(&started).await?;
        let memory_footprint =
            build_memory_footprint(empty_rss_bytes, loaded_rss_bytes, loaded_keys);
        progress.emit(
            "session-ready",
            &format!(
                "dataset_verified=true empty_rss_mib={:.2} loaded_rss_mib={:.2} incremental_bytes_per_key={:.2}",
                memory_footprint.empty_rss_bytes as f64 / (1024.0 * 1024.0),
                memory_footprint.loaded_rss_bytes as f64 / (1024.0 * 1024.0),
                memory_footprint.incremental_bytes_per_key,
            ),
        );
        sessions.push(PreparedEngineSession {
            engine: started,
            _affinity_guard: affinity_guard,
            data_dir: case_dir,
            memory_footprint,
        });
    }
    Ok(sessions)
}

#[allow(clippy::too_many_arguments)]
async fn run_prepared_group(
    config: &BenchmarkConfig,
    machine: &MachineProfile,
    output_root: &Path,
    total_cases: usize,
    campaign_started: Instant,
    scenario: ScenarioKind,
    dataset_size: usize,
    value_size: usize,
    dataset: &PreparedDataset,
    sessions: &[PreparedEngineSession],
    order_round: &mut usize,
    runs: &mut Vec<RunResult>,
    faults: &impl BenchmarkFaults,
) -> Result<()> {
    let hardware_counters = HardwareCounterPlan::from(config);
    for concurrency in &config.concurrency_levels {
        for engine_kind in &config.engines {
            let session = prepared_session(sessions, *engine_kind)?;
            let progress = CaseProgress {
                current: runs.len().saturating_add(1),
                total: total_cases,
                engine: *engine_kind,
                scenario,
                concurrency: *concurrency,
                repeat: 1,
                repeats: config.repeats,
                started_at: Instant::now(),
            };
            warm_prepared_engine(
                &session.engine,
                dataset,
                PreparedWarmupPlan {
                    concurrency: *concurrency,
                    warmup_secs: config.warmup_secs,
                    slow_op_threshold_ms: config.slow_op_threshold_ms,
                    prefill_concurrency: config.prefill_concurrency,
                    pipeline_depth: config.pipeline_depth,
                },
                &progress,
            )
            .await?;
        }

        for repeat in 0..config.repeats {
            for engine_kind in ordered_engines(&config.engines, config.case_order, *order_round) {
                let case_sequence = runs.len();
                let progress = CaseProgress {
                    current: case_sequence.saturating_add(1),
                    total: total_cases,
                    engine: engine_kind,
                    scenario,
                    concurrency: *concurrency,
                    repeat: repeat.saturating_add(1),
                    repeats: config.repeats,
                    started_at: Instant::now(),
                };
                progress.emit(
                    "starting",
                    &format!("dataset={dataset_size} value_bytes={value_size} prepared=true"),
                );
                let session = prepared_session(sessions, engine_kind)?;
                let result = run_prepared_case(
                    &session.engine,
                    scenario,
                    dataset_size,
                    value_size,
                    *concurrency,
                    repeat,
                    case_sequence,
                    config.duration_secs,
                    config.slow_op_threshold_ms,
                    config.slow_op_max_samples,
                    config.prefill_concurrency,
                    config.pipeline_depth,
                    &hardware_counters,
                    &progress,
                    dataset,
                    session.memory_footprint,
                )
                .await;
                if let Err(error) = &result {
                    progress.emit("failed", &format!("error={error:#}"));
                }
                let run_result = faults.resolve(BenchmarkStage::CaseResult, result)?;
                progress.emit(
                    "completed",
                    &format!(
                        "ops_per_sec={:.0} p99_us={}",
                        run_result.throughput_ops_per_sec, run_result.latency_us.p99
                    ),
                );
                runs.push(run_result);
                record_campaign_progress(
                    output_root,
                    config,
                    machine,
                    runs,
                    total_cases,
                    campaign_started,
                    faults,
                )?;
            }
            *order_round = order_round.saturating_add(1);
        }
    }
    Ok(())
}

fn prepared_session(
    sessions: &[PreparedEngineSession],
    engine: EngineKind,
) -> Result<&PreparedEngineSession> {
    sessions
        .iter()
        .find(|session| session.engine.kind == engine)
        .with_context(|| format!("prepared benchmark session missing for {}", engine.id()))
}

struct PreparedWarmupPlan {
    concurrency: usize,
    warmup_secs: u64,
    slow_op_threshold_ms: u64,
    prefill_concurrency: usize,
    pipeline_depth: usize,
}

async fn warm_prepared_engine(
    engine: &StartedEngine,
    dataset: &PreparedDataset,
    plan: PreparedWarmupPlan,
    progress: &CaseProgress,
) -> Result<()> {
    if plan.warmup_secs == 0 {
        progress.emit("warmup-skip", "duration_secs=0");
        return Ok(());
    }
    progress.emit(
        "warmup-once",
        &format!(
            "duration_secs={} scope=engine-concurrency",
            plan.warmup_secs
        ),
    );
    let workers = execute_workers(
        engine,
        dataset.profile,
        plan.concurrency,
        Duration::from_secs(plan.warmup_secs),
        Arc::clone(&dataset.read_keys),
        Arc::clone(&dataset.write_keys),
        Arc::clone(&dataset.values),
        plan.slow_op_threshold_ms.saturating_mul(1000),
        1,
        plan.pipeline_depth,
    )
    .await?;
    ensure_workers_succeeded(&workers, "warmup")?;
    let touched = touched_write_indices(dataset.profile, &workers, dataset.write_keys.len());
    restore_write_keyspace(
        engine,
        Arc::clone(&dataset.write_keys),
        Arc::new(touched),
        plan.prefill_concurrency,
        Some(progress),
    )
    .await
}

fn apply_engine_affinity(
    started: &StartedEngine,
    cpuset: Option<&str>,
) -> Result<Option<ProcessAffinityGuard>> {
    match (started.pid(), cpuset) {
        (Some(pid), Some(cpuset)) if started.owns_process() => {
            ProcessAffinityGuard::apply(pid, cpuset)
                .context("apply benchmark-engine CPU affinity")
                .map(Some)
        }
        (Some(pid), Some(cpuset)) => {
            validate_external_cpu_affinity(pid, cpuset)?;
            Ok(None)
        }
        (None, Some(cpuset)) if started.monitored_cpu_affinity().is_some() => {
            let observed = started.monitored_cpu_affinity().unwrap_or_default();
            if !cpu_sets_match(observed, cpuset)? {
                bail!(
                    "remote engine CPU affinity `{observed}` does not match requested `{cpuset}`; configure affinity on the server VM"
                );
            }
            Ok(None)
        }
        _ => Ok(None),
    }
}

async fn stop_prepared_sessions(
    sessions: Vec<PreparedEngineSession>,
    group_dir: &Path,
    faults: &impl BenchmarkFaults,
) -> Result<()> {
    let mut first_error = None;
    for session in sessions {
        let PreparedEngineSession {
            engine,
            _affinity_guard,
            data_dir,
            memory_footprint: _,
        } = session;
        drop(_affinity_guard);
        if let Err(error) = engine.stop().await {
            first_error.get_or_insert(error);
        }
        let cleanup_result =
            remove_benchmark_directory(&data_dir, true, "prepared benchmark session").await;
        if let Err(error) = faults.resolve(BenchmarkStage::CaseCleanup, cleanup_result) {
            first_error.get_or_insert(error);
        }
    }
    if let Err(error) = tokio::fs::remove_dir(group_dir).await {
        first_error.get_or_insert_with(|| {
            anyhow::anyhow!(
                "remove prepared benchmark group {}: {error}",
                group_dir.display()
            )
        });
    }
    first_error.map_or(Ok(()), Err)
}

async fn stop_prepared_sessions_best_effort(sessions: Vec<PreparedEngineSession>) {
    for session in sessions {
        let PreparedEngineSession {
            engine,
            _affinity_guard,
            data_dir,
            memory_footprint: _,
        } = session;
        drop(_affinity_guard);
        report_engine_stop(engine.stop().await);
        let _ = tokio::fs::remove_dir_all(data_dir).await;
    }
}

fn record_campaign_progress(
    output_root: &Path,
    config: &BenchmarkConfig,
    machine: &MachineProfile,
    runs: &[RunResult],
    total_cases: usize,
    campaign_started: Instant,
    faults: &impl BenchmarkFaults,
) -> Result<()> {
    let elapsed = campaign_started.elapsed();
    let checkpoint_path = output_root.join("checkpoint.json");
    let checkpoint_result = write_benchmark_checkpoint(
        &checkpoint_path,
        config,
        machine,
        runs,
        total_cases,
        elapsed,
    );
    faults.resolve(BenchmarkStage::Checkpoint, checkpoint_result)?;
    let eta = estimate_remaining(elapsed, runs.len(), total_cases)
        .map(|duration| duration.as_secs().to_string())
        .unwrap_or_else(|| String::from("unknown"));
    println!(
        "benchmark campaign progress completed={}/{} elapsed_secs={} eta_secs={} checkpoint={}",
        runs.len(),
        total_cases,
        elapsed.as_secs(),
        eta,
        checkpoint_path.display()
    );
    Ok(())
}

fn write_benchmark_checkpoint(
    checkpoint_path: &Path,
    config: &BenchmarkConfig,
    machine: &MachineProfile,
    runs: &[RunResult],
    total_cases: usize,
    elapsed: Duration,
) -> Result<()> {
    let temporary_path = checkpoint_path.with_extension("json.tmp");
    let checkpoint = BenchmarkCheckpoint {
        schema_version: 1,
        status: "running",
        generated_at_unix_ms: now_unix_ms(),
        completed_cases: runs.len(),
        total_cases,
        elapsed_ms: elapsed.as_millis(),
        config,
        machine,
        runs,
    };
    let file = std::fs::File::create(&temporary_path)
        .with_context(|| format!("create checkpoint {}", temporary_path.display()))?;
    let mut writer = io::BufWriter::new(file);
    serde_json::to_writer_pretty(&mut writer, &checkpoint)
        .context("serialize benchmark checkpoint")?;
    writer.write_all(b"\n").context("terminate checkpoint")?;
    writer.flush().context("flush benchmark checkpoint")?;
    writer
        .get_ref()
        .sync_all()
        .context("sync benchmark checkpoint")?;
    std::fs::rename(&temporary_path, checkpoint_path)
        .with_context(|| format!("publish benchmark checkpoint {}", checkpoint_path.display()))
}

fn estimate_remaining(
    elapsed: Duration,
    completed_cases: usize,
    total_cases: usize,
) -> Option<Duration> {
    if completed_cases == 0 || completed_cases >= total_cases {
        return (completed_cases >= total_cases).then_some(Duration::ZERO);
    }
    let remaining_cases = total_cases.checked_sub(completed_cases)?;
    let elapsed_nanos = elapsed.as_nanos();
    let remaining_nanos = elapsed_nanos
        .checked_mul(remaining_cases as u128)?
        .checked_div(completed_cases as u128)?;
    Some(Duration::from_nanos(
        u64::try_from(remaining_nanos).unwrap_or(u64::MAX),
    ))
}

fn benchmark_case_count(config: &BenchmarkConfig) -> Result<usize> {
    checked_case_count([
        config.datasets.len(),
        config.value_sizes.len(),
        config.scenarios.len(),
        config.concurrency_levels.len(),
        config.repeats,
        config.engines.len(),
    ])
}

fn checked_case_count(factors: [usize; 6]) -> Result<usize> {
    factors.into_iter().try_fold(1usize, |total, factor| {
        total
            .checked_mul(factor)
            .context("benchmark case count overflow")
    })
}

async fn create_benchmark_directory(path: &Path, purpose: &str) -> Result<()> {
    match tokio::fs::create_dir_all(path).await {
        Ok(()) => Ok(()),
        Err(error) => Err(anyhow::anyhow!(
            "create {purpose} dir {}: {error}",
            path.display()
        )),
    }
}

async fn remove_benchmark_directory(path: &Path, recursive: bool, purpose: &str) -> Result<()> {
    let result = if recursive {
        tokio::fs::remove_dir_all(path).await
    } else {
        tokio::fs::remove_dir(path).await
    };
    match result {
        Ok(()) => Ok(()),
        Err(error) => Err(anyhow::anyhow!(
            "remove {purpose} directory {}: {error}",
            path.display()
        )),
    }
}

fn benchmark_case_context<T>(
    result: Result<T>,
    engine: EngineKind,
    scenario: ScenarioKind,
) -> Result<T> {
    match result {
        Ok(value) => Ok(value),
        Err(error) => Err(anyhow::anyhow!(
            "start engine {} for scenario {}: {error}",
            engine.display(),
            scenario.as_str()
        )),
    }
}

fn report_engine_stop(result: Result<()>) {
    if let Err(error) = result {
        eprintln!("warning: failed to stop engine process cleanly: {error}");
    }
}

fn ordered_engines(
    engines: &[EngineKind],
    order: BenchmarkCaseOrder,
    round: usize,
) -> Vec<EngineKind> {
    if engines.is_empty() || order == BenchmarkCaseOrder::Fixed {
        return engines.to_vec();
    }
    let offset = round % engines.len();
    engines[offset..]
        .iter()
        .chain(engines[..offset].iter())
        .copied()
        .collect()
}

fn validate_external_cpu_affinity(pid: u32, requested: &str) -> Result<()> {
    let observed = cpu_affinity(pid)?;
    if !cpu_sets_match(observed.as_str(), requested)? {
        bail!(
            "external engine PID {pid} CPU affinity `{observed}` does not match requested \
             `{requested}`; recreate the benchmark container with BENCH_ENGINE_CPUSET={requested}"
        );
    }
    Ok(())
}

fn cpu_sets_match(observed: &str, requested: &str) -> Result<bool> {
    Ok(parse_cpu_set(observed)? == parse_cpu_set(requested)?)
}

fn benchmark_methodology(
    config: &BenchmarkConfig,
    machine: &MachineProfile,
) -> BenchmarkMethodology {
    let prepared_reuse = reusable_preparation_active(config);
    let shared_nothing_enabled = config
        .engines
        .contains(&EngineKind::UltraKvRamSharedNothing);
    let resp_enabled = config.engines.iter().any(|engine| {
        matches!(
            engine,
            EngineKind::RedisMemory
                | EngineKind::RedisAof
                | EngineKind::Dragonfly
                | EngineKind::Keydb
                | EngineKind::Valkey
        )
    });
    let remote_metrics_enabled = [
        config.metrics_agents.ultrakv_ram_endpoint.as_ref(),
        config.metrics_agents.redis_memory_endpoint.as_ref(),
        config.metrics_agents.redis_aof_endpoint.as_ref(),
        config.metrics_agents.valkey_endpoint.as_ref(),
        config.metrics_agents.dragonfly_endpoint.as_ref(),
    ]
    .into_iter()
    .any(|endpoint| endpoint.is_some());
    let max_raw_value_bytes = config
        .datasets
        .iter()
        .copied()
        .max()
        .unwrap_or(0)
        .saturating_mul(config.value_sizes.iter().copied().max().unwrap_or(0));
    let oversubscribed_levels = config
        .concurrency_levels
        .iter()
        .copied()
        .filter(|level| *level > machine.available_logical_cpus)
        .map(|level| level.to_string())
        .collect::<Vec<String>>();
    let oversubscription_scope = match (oversubscribed_levels.is_empty(), remote_metrics_enabled) {
        (true, true) => format!(
            "all configured client concurrency levels are <= {} logical CPUs available to the \
             load generator; engines measured through remote metrics endpoints run on separate hosts and do \
             not share this client CPU budget; any local engines in the same campaign still share \
             it",
            machine.available_logical_cpus
        ),
        (false, true) => format!(
            "client levels [{}] exceed {} logical CPUs available to the load generator and measure \
             client-side scheduler, queue, and context-switch behavior under oversubscription; \
             engines measured through remote metrics endpoints run on separate hosts and do not share this \
             client CPU budget; any local engines still share it",
            oversubscribed_levels.join(","),
            machine.available_logical_cpus
        ),
        (true, false) => format!(
            "all configured client concurrency levels are <= {} logical CPUs available to the \
             load generator; local load-generator and engine processes still share host CPU \
             resources",
            machine.available_logical_cpus
        ),
        (false, false) => format!(
            "client levels [{}] exceed {} logical CPUs available to the load generator and measure \
             scheduler, queue, and context-switch behavior under oversubscription; local \
             load-generator and engine processes share host CPU resources and these levels do not \
             represent equal physical parallelism",
            oversubscribed_levels.join(","),
            machine.available_logical_cpus
        ),
    };
    let raw_values_fit_host_ram = (max_raw_value_bytes as u128) < machine.ram_total_bytes as u128;
    let mut generalization_limits = vec![
        String::from(
            "results apply only to the configured dataset, value-size, scenario, and concurrency \
             matrix",
        ),
        String::from(
            "payload conclusions must not be extrapolated beyond the configured value sizes",
        ),
    ];
    if resp_enabled {
        generalization_limits.push(String::from(
            "end-to-end Native v2/Direct Binary versus RESP results do not certify storage-engine \
             superiority",
        ));
    }
    if raw_values_fit_host_ram {
        generalization_limits.push(String::from(
            "raw values fit in host RAM; this run does not establish out-of-core, swap, or \
             eviction behavior unless those conditions are separately evidenced",
        ));
    }
    if config.engines.contains(&EngineKind::RedisAof) {
        generalization_limits.push(String::from(
            "Redis AOF results require appendonly=yes and appendfsync=always; the runner rejects \
             weaker external persistence settings",
        ));
    }
    if shared_nothing_enabled {
        generalization_limits.push(String::from(
            "ultrakv_ram_shared_nothing is an official opt-in RAM/HOT engine with client-side \
             key routing; it does not provide the WARM, COLD, PERSISTENT, or Bitcask \
             capabilities of the DashMap/KvUseCase runtime",
        ));
    }
    if remote_metrics_enabled {
        generalization_limits.push(String::from(
            "remote engine measurement starts on its authenticated metrics endpoint before acknowledgement reaches the load generator and stops when that endpoint receives the stop command; keep control RTT negligible relative to case duration",
        ));
    }
    let preparation_lifecycle = if prepared_reuse {
        String::from(
            "one engine session and one byte-verified read baseline are prepared per \
             engine/dataset/value-size/scenario; warm-up runs once per engine and concurrency \
             level; every warm-up and measured write is verified, deleted, and verified \
             missing outside the measured window before the next case; write-only scenarios \
             start empty and skip read prefill",
        )
    } else {
        String::from(
            "each case owns a fresh engine session, resets state, prefills and byte-verifies \
             its read baseline, executes warm-up, measures, verifies writes, and then removes \
             its working directory",
        )
    };

    BenchmarkMethodology {
        load_generator: if shared_nothing_enabled {
            String::from(
                "Tokio load generator; each shared-nothing worker keeps one persistent Native \
                 TCP connection per shard and routes every key by stable FNV-1a hash; RESP \
                 engines use redis-rs 0.32.7",
            )
        } else {
            String::from(
                "Tokio load generator; one persistent connection per worker; RESP engines use \
                 redis-rs 0.32.7",
            )
        },
        concurrency_semantics: if shared_nothing_enabled {
            String::from(
                "N Tokio load tasks; shared-nothing opens N*S persistent connections for S \
                 shards; pipeline depth greater than one is rejected because the sharded v2 \
                 client does not yet expose a cross-shard ordered pipeline",
            )
        } else {
            format!(
                "N Tokio tasks and N persistent TCP connections; pipeline depth {}; at most \
                 N*{} operations in flight; latency is the complete batch round-trip recorded \
                 once for every operation in that batch",
                config.pipeline_depth, config.pipeline_depth
            )
        },
        workload_scope: format!(
            "datasets={:?}, value_sizes_bytes={:?}; maximum raw value footprint={} bytes before \
             keys, indexes, allocator, and protocol overhead",
            config.datasets, config.value_sizes, max_raw_value_bytes
        ),
        oversubscription_scope,
        pipelining_enabled: config.pipeline_depth > 1,
        max_in_flight_per_connection: config.pipeline_depth,
        throughput_variance: String::from(
            "population coefficient of variation: stddev(ops/s) / mean(ops/s)",
        ),
        correctness_validation: format!(
            "every prefilled key is compared byte-for-byte using up to {} persistent connections \
             outside the measured window; every measured GET must return the expected value; \
             missing, corrupt, or transport-failed reads abort the benchmark; every acknowledged \
             non-expiring PUT uses a deterministic per-key payload and is verified in parallel \
             outside measurement; any failed measured operation aborts the case; internal hit \
             counters may remain zero when engine metrics are disabled; pipeline depth {} is \
             identical for native HOT v2 and all compared RESP engines",
            config.prefill_concurrency, config.pipeline_depth
        ),
        preparation_lifecycle: format!(
            "{preparation_lifecycle}; memory footprint uses the median of \
             {MEMORY_RSS_SAMPLE_COUNT} process-tree RSS samples at \
             {MEMORY_RSS_SAMPLE_INTERVAL_MS} ms intervals after a \
             {MEMORY_RSS_SETTLE_MS} ms settle, both post-reset and post-verification outside \
             the measured window"
        ),
        observability_mode: benchmark_observability_mode(),
        storage_profile: format!(
            "backend={}; buffered_storage_allowed={}; direct_io_fallback={}; \
             adaptive_batch_min_ms={}; adaptive_batch_max_ms={}; batch_max_ops={}; \
             batch_max_bytes={}",
            environment_value("ULTRA_KV_WARM_STORAGE_BACKEND", "unspecified"),
            environment_value("ULTRA_KV_ALLOW_BUFFERED_STORAGE", "unspecified"),
            environment_value("ULTRA_KV_DIRECT_IO_FALLBACK", "unspecified"),
            environment_value("ULTRA_KV_WAL_BATCH_MIN_MS", "unspecified"),
            environment_value("ULTRA_KV_WAL_BATCH_MAX_MS", "unspecified"),
            environment_value("ULTRA_KV_WAL_BATCH_MAX_OPS", "unspecified"),
            environment_value("ULTRA_KV_WAL_BATCH_MAX_BYTES", "unspecified"),
        ),
        case_order: match config.case_order {
            BenchmarkCaseOrder::Fixed => String::from(
                "fixed engine order as provided on the command line; susceptible to thermal and \
                 temporal ordering bias",
            ),
            BenchmarkCaseOrder::Balanced => String::from(
                "deterministic cyclic engine rotation per repetition/concurrency point; report \
                 case_sequence preserves the exact execution order",
            ),
        },
        process_measurement: if remote_metrics_enabled {
            String::from(
                "remote engine CPU/RAM/scheduler and optional PMU counters are sampled by an authenticated endpoint on the engine VM and cover its fixed process tree; UltraKV serves this endpoint inside the backend while external engines use an agent; load-generator counters cover only the benchmark parent process on the client VM",
            )
        } else {
            String::from(
                "engine CPU/RAM/scheduler counters cover its process tree; load-generator counters cover only the benchmark parent process, excluding locally spawned engine children",
            )
        },
        cpu_affinity: if remote_metrics_enabled {
            format!(
                "generator cpuset requested={}; engine cpuset requested={}; observed per-run \
                 Cpus_allowed_list is recorded for both processes and is authoritative; generator \
                 runtime workers={}; generator worker affinity={}; generator global queue \
                 interval={}; generator event interval={}; the authenticated metrics endpoint reports \
                 UltraKV workers requested, workers observed, worker affinity, worker CPU set, \
                 allowed CPU set, and available physical/logical CPUs; remote scheduler intervals \
                 and TCP busy poll remain deployment configuration",
                config.generator_cpuset.as_deref().unwrap_or("unrestricted"),
                config.engine_cpuset.as_deref().unwrap_or("unrestricted"),
                environment_value("ULTRA_KV_RUNTIME_WORKER_THREADS", "missing-required"),
                environment_value("ULTRA_KV_BENCH_GENERATOR_WORKER_AFFINITY", "none"),
                environment_value("ULTRA_KV_BENCH_GENERATOR_GLOBAL_QUEUE_INTERVAL", "auto"),
                environment_value("ULTRA_KV_BENCH_GENERATOR_EVENT_INTERVAL", "auto"),
            )
        } else {
            format!(
                "generator requested={}; engine requested={}; observed per-run Cpus_allowed_list is \
                 recorded for both processes; Docker benchmark quota BENCH_CPU_LIMIT={}; Docker \
                 cpuset BENCH_ENGINE_CPUSET={}; Tokio runtime workers={}; engine worker affinity={}; \
                 generator worker affinity={}; engine global queue interval={}; engine event \
                 interval={}; generator global queue interval={}; generator event interval={}; \
                 UltraKV TCP busy poll us={}",
                config.generator_cpuset.as_deref().unwrap_or("unrestricted"),
                config.engine_cpuset.as_deref().unwrap_or("unrestricted"),
                environment_value("BENCH_CPU_LIMIT", "unspecified"),
                environment_value("BENCH_ENGINE_CPUSET", "unrestricted"),
                environment_value("ULTRA_KV_RUNTIME_WORKER_THREADS", "missing-required"),
                environment_value("ULTRA_KV_RUNTIME_WORKER_AFFINITY", "missing-required"),
                environment_value("ULTRA_KV_BENCH_GENERATOR_WORKER_AFFINITY", "none"),
                environment_value("ULTRA_KV_RUNTIME_GLOBAL_QUEUE_INTERVAL", "auto"),
                environment_value("ULTRA_KV_RUNTIME_EVENT_INTERVAL", "auto"),
                environment_value("ULTRA_KV_BENCH_GENERATOR_GLOBAL_QUEUE_INTERVAL", "auto"),
                environment_value("ULTRA_KV_BENCH_GENERATOR_EVENT_INTERVAL", "auto"),
                environment_value("ULTRA_KV_TCP_BUSY_POLL_MICROS", "0"),
            )
        },
        hardware_counters: format!(
            "mode={}; perf stat events are enabled and disabled through an acknowledged control \
             channel exactly around measured workers; engine and load-generator PIDs are \
             independent; L1 means L1 data cache, L3 means LLC; L2 references_event={} and \
             misses_event={}; unsupported or multiplexed counters remain explicit in each run",
            config.hardware_counter_mode.as_str(),
            config
                .perf_l2_references_event
                .as_deref()
                .unwrap_or("not configured"),
            config
                .perf_l2_misses_event
                .as_deref()
                .unwrap_or("not configured"),
        ),
        comparison_scope: if resp_enabled {
            String::from(
                "end-to-end UltraKV Native v2/Direct Binary versus Redis-compatible RESP; \
                 this does not isolate storage-engine performance",
            )
        } else if shared_nothing_enabled {
            String::from(
                "end-to-end comparison of the official UltraKV DashMap/hybrid and \
                 shared-nothing RAM execution modes over Native v2/Direct Binary; this compares complete \
                 server architectures rather than isolated map implementations",
            )
        } else {
            String::from(
                "end-to-end comparison among configured UltraKV engines over Native v2/Direct Binary",
            )
        },
        generalization_limits,
    }
}

fn benchmark_observability_mode() -> String {
    format!(
        "metrics={}; logging={}; OTEL={}; profiling={}; RUST_LOG={}",
        environment_value("ULTRA_KV_METRICS_ENABLED", "false"),
        environment_value("ULTRA_KV_LOGGING_ENABLED", "false"),
        environment_value("ULTRA_KV_OTEL_ENABLED", "false"),
        environment_value("ULTRA_KV_PROFILING_ENABLED", "false"),
        environment_value("RUST_LOG", "info"),
    )
}

fn environment_value(name: &str, default: &str) -> String {
    environment_value_from(std::env::var(name), default)
}

fn environment_value_from(value: Result<String, std::env::VarError>, default: &str) -> String {
    value
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| default.to_string())
}

fn ensure_distinct_roots(output_root: &Path, data_root: &Path) -> Result<()> {
    let output = canonicalize_benchmark_root(output_root, "output")?;
    let data = canonicalize_benchmark_root(data_root, "data")?;
    if output == data {
        bail!("benchmark output and working data directories must be different");
    }
    Ok(())
}

fn canonicalize_benchmark_root(path: &Path, kind: &str) -> Result<std::path::PathBuf> {
    match std::fs::canonicalize(path) {
        Ok(path) => Ok(path),
        Err(error) => Err(anyhow::anyhow!(
            "canonicalize {kind} root {}: {error}",
            path.display()
        )),
    }
}

fn external_endpoint_for(config: &BenchmarkConfig, engine: EngineKind) -> Option<&str> {
    match engine {
        EngineKind::UltraKvRam => config.ultrakv_ram_endpoint.as_deref(),
        EngineKind::RedisMemory => config.redis_endpoint.as_deref(),
        EngineKind::RedisAof => config.redis_aof_endpoint.as_deref(),
        EngineKind::Valkey => config.valkey_endpoint.as_deref(),
        EngineKind::Dragonfly => config.dragonfly_endpoint.as_deref(),
        _ => None,
    }
}

fn remote_metrics_for(
    config: &BenchmarkConfig,
    engine: EngineKind,
) -> Result<Option<RemoteMetricsClient>> {
    let endpoint = match engine {
        EngineKind::UltraKvRam => config.metrics_agents.ultrakv_ram_endpoint.as_deref(),
        EngineKind::RedisMemory => config.metrics_agents.redis_memory_endpoint.as_deref(),
        EngineKind::RedisAof => config.metrics_agents.redis_aof_endpoint.as_deref(),
        EngineKind::Valkey => config.metrics_agents.valkey_endpoint.as_deref(),
        EngineKind::Dragonfly => config.metrics_agents.dragonfly_endpoint.as_deref(),
        _ => None,
    };
    endpoint
        .map(|endpoint| {
            let token = match engine {
                EngineKind::UltraKvRam => config
                    .metrics_agents
                    .ultrakv_token
                    .as_deref()
                    .context("embedded UltraKV metrics token is unavailable")?,
                _ => config
                    .metrics_agents
                    .external_agent_token
                    .as_deref()
                    .context("metrics-agent token is unavailable")?,
            };
            RemoteMetricsClient::new(endpoint, token, config.metrics_agents.request_timeout_ms)
        })
        .transpose()
}

fn external_engine_options(
    config: &BenchmarkConfig,
    engine: EngineKind,
) -> Result<ExternalEngineOptions<'_>> {
    Ok(ExternalEngineOptions {
        endpoint: external_endpoint_for(config, engine),
        monitored_pid: external_pid_for(config, engine),
        remote_metrics: remote_metrics_for(config, engine)?,
        data_dir: external_data_dir_for(config, engine),
    })
}

fn external_pid_for(config: &BenchmarkConfig, engine: EngineKind) -> Option<u32> {
    match engine {
        EngineKind::RedisMemory => config.redis_pid,
        EngineKind::RedisAof => config.redis_aof_pid,
        EngineKind::Valkey => config.valkey_pid,
        EngineKind::Dragonfly => config.dragonfly_pid,
        _ => None,
    }
}

fn external_data_dir_for(config: &BenchmarkConfig, engine: EngineKind) -> Option<&Path> {
    match engine {
        EngineKind::RedisAof => config.redis_aof_data_dir.as_deref().map(Path::new),
        _ => None,
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_single_case(
    engine: &StartedEngine,
    scenario: ScenarioKind,
    dataset_size: usize,
    value_size: usize,
    concurrency: usize,
    repeat_index: usize,
    case_sequence: usize,
    warmup_secs: u64,
    duration_secs: u64,
    slow_op_threshold_ms: u64,
    slow_op_max_samples: usize,
    prefill_concurrency: usize,
    pipeline_depth: usize,
    hardware_counters: &HardwareCounterPlan,
    progress: &CaseProgress,
) -> Result<RunResult> {
    run_single_case_internal(
        engine,
        scenario,
        dataset_size,
        value_size,
        concurrency,
        repeat_index,
        case_sequence,
        warmup_secs,
        duration_secs,
        slow_op_threshold_ms,
        slow_op_max_samples,
        prefill_concurrency,
        pipeline_depth,
        hardware_counters,
        Some(progress),
        None,
        None,
        false,
        &NoBenchmarkFaults,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn run_prepared_case(
    engine: &StartedEngine,
    scenario: ScenarioKind,
    dataset_size: usize,
    value_size: usize,
    concurrency: usize,
    repeat_index: usize,
    case_sequence: usize,
    duration_secs: u64,
    slow_op_threshold_ms: u64,
    slow_op_max_samples: usize,
    prefill_concurrency: usize,
    pipeline_depth: usize,
    hardware_counters: &HardwareCounterPlan,
    progress: &CaseProgress,
    dataset: &PreparedDataset,
    memory_footprint: MemoryFootprint,
) -> Result<RunResult> {
    run_single_case_internal(
        engine,
        scenario,
        dataset_size,
        value_size,
        concurrency,
        repeat_index,
        case_sequence,
        0,
        duration_secs,
        slow_op_threshold_ms,
        slow_op_max_samples,
        prefill_concurrency,
        pipeline_depth,
        hardware_counters,
        Some(progress),
        Some(dataset),
        Some(memory_footprint),
        true,
        &NoBenchmarkFaults,
    )
    .await
}

fn build_prepared_dataset(
    scenario: ScenarioKind,
    dataset_size: usize,
    value_size: usize,
) -> Result<PreparedDataset> {
    if dataset_size == 0 || value_size == 0 {
        bail!("prepared benchmark dataset and value size must be greater than zero");
    }
    let profile = ScenarioProfile::for_kind(scenario);
    let write_key_count = dataset_size
        .checked_mul(profile.keyspace_multiplier)
        .context("benchmark write keyspace size overflow")?
        .max(dataset_size);
    Ok(PreparedDataset {
        profile,
        read_keys: Arc::new(build_keys("read", dataset_size)),
        write_keys: Arc::new(build_keys("write", write_key_count)),
        values: Arc::new(build_values(value_size, 1024)),
    })
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
async fn run_single_case_with_faults(
    engine: &StartedEngine,
    scenario: ScenarioKind,
    dataset_size: usize,
    value_size: usize,
    concurrency: usize,
    repeat_index: usize,
    case_sequence: usize,
    warmup_secs: u64,
    duration_secs: u64,
    slow_op_threshold_ms: u64,
    slow_op_max_samples: usize,
    faults: &impl BenchmarkFaults,
) -> Result<RunResult> {
    run_single_case_internal(
        engine,
        scenario,
        dataset_size,
        value_size,
        concurrency,
        repeat_index,
        case_sequence,
        warmup_secs,
        duration_secs,
        slow_op_threshold_ms,
        slow_op_max_samples,
        1,
        1,
        &HardwareCounterPlan::default(),
        None,
        None,
        None,
        false,
        faults,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn run_single_case_internal(
    engine: &StartedEngine,
    scenario: ScenarioKind,
    dataset_size: usize,
    value_size: usize,
    concurrency: usize,
    repeat_index: usize,
    case_sequence: usize,
    warmup_secs: u64,
    duration_secs: u64,
    slow_op_threshold_ms: u64,
    slow_op_max_samples: usize,
    prefill_concurrency: usize,
    pipeline_depth: usize,
    hardware_counters: &HardwareCounterPlan,
    progress: Option<&CaseProgress>,
    prepared: Option<&PreparedDataset>,
    prepared_memory_footprint: Option<MemoryFootprint>,
    restore_writes: bool,
    faults: &impl BenchmarkFaults,
) -> Result<RunResult> {
    let owned_dataset;
    let memory_footprint;
    let dataset = if let Some(prepared) = prepared {
        memory_footprint = prepared_memory_footprint.unwrap_or_default();
        prepared
    } else {
        owned_dataset = build_prepared_dataset(scenario, dataset_size, value_size)?;
        if let Some(progress) = progress {
            progress.emit("reset", "clearing previous case state");
        }
        let reset_result = engine.reset_state().await;
        faults.resolve(BenchmarkStage::CaseReset, reset_result)?;
        let empty_rss_bytes = sample_stable_engine_rss(engine).await?;
        let prefill_result = if let Some(progress) = progress {
            prefill_dataset_parallel(
                engine,
                Arc::clone(&owned_dataset.read_keys),
                Arc::clone(&owned_dataset.values),
                prefill_concurrency,
                progress,
            )
            .await
        } else {
            prefill_dataset_with_faults(
                engine,
                owned_dataset.read_keys.as_slice(),
                owned_dataset.values.as_slice(),
                &NoBenchmarkFaults,
            )
            .await
        };
        faults.resolve(BenchmarkStage::Prefill, prefill_result)?;
        let loaded_rss_bytes = sample_stable_engine_rss(engine).await?;
        memory_footprint = build_memory_footprint(
            empty_rss_bytes,
            loaded_rss_bytes,
            owned_dataset.read_keys.len(),
        );
        &owned_dataset
    };
    let profile = dataset.profile;
    let read_keys = Arc::clone(&dataset.read_keys);
    let write_keys = Arc::clone(&dataset.write_keys);
    let values = Arc::clone(&dataset.values);

    if warmup_secs > 0 {
        if let Some(progress) = progress {
            progress.emit("warmup", &format!("duration_secs={warmup_secs}"));
        }
        let warmup = Duration::from_secs(warmup_secs);
        let warmup_result = execute_workers(
            engine,
            profile,
            concurrency,
            warmup,
            read_keys.clone(),
            write_keys.clone(),
            values.clone(),
            slow_op_threshold_ms.saturating_mul(1000),
            1,
            pipeline_depth,
        )
        .await;
        let warmup_result = faults.resolve(BenchmarkStage::WarmupWorkers, warmup_result)?;
        ensure_workers_succeeded(&warmup_result, "warmup")?;
    }

    let counter_result = engine.fetch_engine_counters().await;
    let counter_before = faults.resolve(BenchmarkStage::CountersBefore, counter_result)?;
    let pid = engine.pid();
    let remote_metrics = engine.remote_metrics().cloned();
    let load_generator_pid = std::process::id();
    let process_result = pid
        .map(snapshot)
        .transpose()
        .map(|value| value.unwrap_or_default())
        .and_then(|engine_snapshot| {
            snapshot_process(load_generator_pid)
                .map(|generator_snapshot| (engine_snapshot, generator_snapshot))
        });
    let (proc_before, generator_before) =
        faults.resolve(BenchmarkStage::ProcessBefore, process_result)?;
    let monitored_cpu_affinity = match engine.monitored_cpu_affinity() {
        Some(affinity) => affinity.to_string(),
        None => pid.map(cpu_affinity).transpose()?.unwrap_or_default(),
    };
    let engine_runtime = engine.runtime_topology().cloned();
    let load_generator_cpu_affinity = cpu_affinity(load_generator_pid)?;
    let disk_before = sample_diskstats(engine.disk_device.as_str());
    let mut engine_perf = if remote_metrics.is_none() {
        Some(PerfStatMonitor::start(
            hardware_counters.mode,
            pid,
            hardware_counters.l2_references_event.as_deref(),
            hardware_counters.l2_misses_event.as_deref(),
        )?)
    } else {
        None
    };
    let mut generator_perf = PerfStatMonitor::start(
        hardware_counters.mode,
        Some(load_generator_pid),
        hardware_counters.l2_references_event.as_deref(),
        hardware_counters.l2_misses_event.as_deref(),
    )?;
    let remote_session = match remote_metrics.as_ref() {
        Some(client) => Some(
            client
                .start(RemotePerfPlan {
                    mode: hardware_counters.mode,
                    l2_references_event: hardware_counters.l2_references_event.clone(),
                    l2_misses_event: hardware_counters.l2_misses_event.clone(),
                })
                .await
                .context("start remote engine measurement")?,
        ),
        None => None,
    };
    let (stop_sampler, sampler_handle) = start_optional_sampling(pid);
    let (stop_generator_sampler, generator_sampler_handle) =
        start_process_sampling(load_generator_pid);

    if let Some(progress) = progress {
        progress.emit("measure", &format!("duration_secs={duration_secs}"));
    }
    let measure = Duration::from_secs(duration_secs);
    let (engine_perf_enable, generator_perf_enable) = tokio::join!(
        async {
            match engine_perf.as_mut() {
                Some(perf) => perf.enable().await,
                None => Ok(()),
            }
        },
        generator_perf.enable()
    );
    if let Err(error) = engine_perf_enable
        .context("enable engine hardware counters")
        .and(generator_perf_enable.context("enable load-generator hardware counters"))
    {
        if let (Some(client), Some(session_id)) = (remote_metrics.as_ref(), remote_session.clone())
        {
            let _ = client.abort(session_id).await;
        }
        if let Some(perf) = engine_perf.as_mut() {
            let _ = perf.disable().await;
        }
        let _ = generator_perf.disable().await;
        let _ = stop_generator_sampler.send(true);
        let _ = finish_optional_sampling(stop_sampler, sampler_handle).await;
        let _ = generator_sampler_handle.await;
        return Err(error);
    }
    let started_at = Instant::now();
    let workers = execute_workers(
        engine,
        profile,
        concurrency,
        measure,
        Arc::clone(&read_keys),
        Arc::clone(&write_keys),
        Arc::clone(&values),
        slow_op_threshold_ms.saturating_mul(1000),
        slow_op_max_samples,
        pipeline_depth,
    )
    .await;
    let workers = match faults.resolve(BenchmarkStage::MeasureWorkers, workers) {
        Ok(workers) => workers,
        Err(error) => {
            if let (Some(client), Some(session_id)) =
                (remote_metrics.as_ref(), remote_session.clone())
            {
                let _ = client.abort(session_id).await;
            }
            if let Some(perf) = engine_perf.as_mut() {
                let _ = perf.disable().await;
            }
            let _ = generator_perf.disable().await;
            let _ = stop_generator_sampler.send(true);
            let _ = finish_optional_sampling(stop_sampler, sampler_handle).await;
            let _ = generator_sampler_handle.await;
            return Err(error);
        }
    };
    let elapsed = started_at.elapsed();
    let (engine_perf_disable, generator_perf_disable) = tokio::join!(
        async {
            match engine_perf.as_mut() {
                Some(perf) => perf.disable().await,
                None => Ok(()),
            }
        },
        generator_perf.disable()
    );
    if let Err(error) = engine_perf_disable
        .context("disable engine hardware counters")
        .and(generator_perf_disable.context("disable load-generator hardware counters"))
    {
        if let (Some(client), Some(session_id)) = (remote_metrics.as_ref(), remote_session.clone())
        {
            let _ = client.abort(session_id).await;
        }
        let _ = stop_generator_sampler.send(true);
        let _ = finish_optional_sampling(stop_sampler, sampler_handle).await;
        let _ = generator_sampler_handle.await;
        return Err(error);
    }

    let _ = stop_generator_sampler.send(true);
    let sampled = finish_optional_sampling(stop_sampler, sampler_handle).await;
    let generator_sampled = generator_sampler_handle.await.unwrap_or_default();

    let measured_successful_ops = workers.iter().fold(0u64, |total, worker| {
        total.saturating_add(worker.successful_ops)
    });
    let remote_measurement = match (remote_metrics.as_ref(), remote_session) {
        (Some(client), Some(session_id)) => Some(
            client
                .stop(session_id, measured_successful_ops)
                .await
                .context("finish remote engine measurement")?,
        ),
        _ => None,
    };

    let process_result = pid
        .map(snapshot)
        .transpose()
        .map(|value| value.unwrap_or_default())
        .and_then(|engine_snapshot| {
            snapshot_process(load_generator_pid)
                .map(|generator_snapshot| (engine_snapshot, generator_snapshot))
        });
    let (proc_after, generator_after) =
        faults.resolve(BenchmarkStage::ProcessAfter, process_result)?;
    let disk_after = sample_diskstats(engine.disk_device.as_str());
    let counter_result = engine.fetch_engine_counters().await;
    let counter_after = faults.resolve(BenchmarkStage::CountersAfter, counter_result)?;
    let verification_result = verify_measured_writes(
        engine,
        profile,
        Arc::clone(&write_keys),
        Arc::clone(&values),
        workers.as_slice(),
        prefill_concurrency,
        progress,
    )
    .await;
    let touched_indices = faults.resolve(BenchmarkStage::PostWriteVerify, verification_result)?;
    if restore_writes {
        restore_write_keyspace(
            engine,
            Arc::clone(&write_keys),
            Arc::new(touched_indices),
            prefill_concurrency,
            progress,
        )
        .await?;
    }

    let histogram_result = Histogram::<u64>::new_with_bounds(1, 180_000_000, 3)
        .context("create scenario histogram failed");
    let mut histogram = faults.resolve(BenchmarkStage::ScenarioHistogram, histogram_result)?;
    let mut successful_ops = 0u64;
    let mut failed_ops = 0u64;
    let mut get_ops = 0u64;
    let mut put_ops = 0u64;
    let mut delete_ops = 0u64;
    let mut logical_write_bytes = 0u64;
    let mut slow_ops = Vec::<SlowOperationSample>::new();
    for worker in workers {
        successful_ops = successful_ops.saturating_add(worker.successful_ops);
        failed_ops = failed_ops.saturating_add(worker.failed_ops);
        get_ops = get_ops.saturating_add(worker.get_ops);
        put_ops = put_ops.saturating_add(worker.put_ops);
        delete_ops = delete_ops.saturating_add(worker.delete_ops);
        logical_write_bytes = logical_write_bytes.saturating_add(worker.logical_write_bytes);
        slow_ops.extend(worker.slow_ops);
        let merge_result = histogram
            .add(&worker.histogram)
            .context("merge worker histogram failed");
        faults.resolve(BenchmarkStage::MergeHistogram, merge_result)?;
    }
    slow_ops.sort_by_key(|sample| std::cmp::Reverse(sample.elapsed_us));
    if slow_ops.len() > slow_op_max_samples {
        slow_ops.truncate(slow_op_max_samples);
    }

    let latency_us = latency_stats(&histogram);

    let elapsed_ms = elapsed.as_millis();
    let elapsed_secs = elapsed.as_secs_f64().max(1e-6);
    let throughput_ops_per_sec = (successful_ops as f64) / elapsed_secs;
    let system = remote_measurement.as_ref().map_or_else(
        || {
            build_system_stats(
                proc_before,
                proc_after,
                sampled,
                disk_before,
                disk_after,
                elapsed_secs,
            )
        },
        |measurement| measurement.system.clone(),
    );
    let load_generator_system = build_system_stats(
        generator_before,
        generator_after,
        generator_sampled,
        DiskStats::default(),
        DiskStats::default(),
        elapsed_secs,
    );
    let load_generator_cpu_efficiency = generator_perf
        .finish(successful_ops, &load_generator_system)
        .await
        .context("collect load-generator hardware counters")?;
    let engine_cpu_efficiency = match remote_measurement {
        Some(measurement) => measurement.cpu_efficiency,
        None => engine_perf
            .context("local engine performance monitor is unavailable")?
            .finish(successful_ops, &system)
            .await
            .context("collect engine hardware counters")?,
    };
    let engine_counters = subtract_counters(counter_before, counter_after);
    let workload = WorkloadMetrics {
        get_ops,
        put_ops,
        delete_ops,
        logical_write_bytes,
        get_per_sec: (get_ops as f64) / elapsed_secs,
        put_per_sec: (put_ops as f64) / elapsed_secs,
        delete_per_sec: (delete_ops as f64) / elapsed_secs,
    };
    let storage = build_storage_metrics(&engine_counters, &workload);

    Ok(RunResult {
        engine: engine.name.clone(),
        engine_kind: engine.kind,
        engine_version: engine.version.clone(),
        protocol: engine.protocol.clone(),
        scenario,
        dataset_size,
        value_size_bytes: value_size,
        concurrency,
        repeat_index,
        case_sequence,
        elapsed_ms,
        successful_ops,
        failed_ops,
        throughput_ops_per_sec,
        latency_us,
        monitored_pid: engine.monitored_pid(),
        monitored_cpu_affinity,
        engine_runtime,
        load_generator_pid: Some(load_generator_pid),
        load_generator_cpu_affinity,
        disk_device: engine.disk_device.clone(),
        memory_footprint,
        system,
        load_generator_system,
        engine_cpu_efficiency,
        load_generator_cpu_efficiency,
        engine_counters,
        workload,
        storage,
        slow_operations: slow_ops,
    })
}

fn start_optional_sampling(
    pid: Option<u32>,
) -> (Option<watch::Sender<bool>>, Option<JoinHandle<ProcSamples>>) {
    match pid {
        Some(pid) => {
            let (stop, handle) = start_sampling(pid);
            (Some(stop), Some(handle))
        }
        None => (None, None),
    }
}

async fn sample_stable_engine_rss(engine: &StartedEngine) -> Result<u64> {
    let pid = engine.pid();
    let remote_metrics = engine.remote_metrics();
    if pid.is_none() && remote_metrics.is_none() {
        return Ok(0);
    }
    tokio::time::sleep(Duration::from_millis(MEMORY_RSS_SETTLE_MS)).await;
    let mut samples = Vec::with_capacity(MEMORY_RSS_SAMPLE_COUNT);
    for sample_index in 0..MEMORY_RSS_SAMPLE_COUNT {
        let rss_bytes = match (pid, remote_metrics) {
            (Some(pid), _) => snapshot(pid)?.rss_bytes,
            (None, Some(client)) => {
                client
                    .snapshot()
                    .await
                    .context("sample remote engine RSS")?
                    .rss_bytes
            }
            (None, None) => 0,
        };
        samples.push(rss_bytes);
        if sample_index + 1 < MEMORY_RSS_SAMPLE_COUNT {
            tokio::time::sleep(Duration::from_millis(MEMORY_RSS_SAMPLE_INTERVAL_MS)).await;
        }
    }
    samples.sort_unstable();
    Ok(samples[samples.len() / 2])
}

fn build_memory_footprint(
    empty_rss_bytes: u64,
    loaded_rss_bytes: u64,
    loaded_keys: usize,
) -> MemoryFootprint {
    let incremental_rss_bytes = loaded_rss_bytes.saturating_sub(empty_rss_bytes);
    let incremental_bytes_per_key = if loaded_keys == 0 {
        0.0
    } else {
        incremental_rss_bytes as f64 / loaded_keys as f64
    };
    MemoryFootprint {
        empty_rss_bytes,
        loaded_rss_bytes,
        incremental_rss_bytes,
        loaded_keys,
        incremental_bytes_per_key,
    }
}

async fn finish_optional_sampling(
    stop: Option<watch::Sender<bool>>,
    handle: Option<JoinHandle<ProcSamples>>,
) -> ProcSamples {
    if let Some(stop) = stop {
        let _ = stop.send(true);
    }
    match handle {
        Some(handle) => handle.await.unwrap_or_default(),
        None => ProcSamples::default(),
    }
}

fn latency_stats(histogram: &Histogram<u64>) -> LatencyStats {
    if histogram.is_empty() {
        LatencyStats {
            p50: 0,
            p90: 0,
            p95: 0,
            p99: 0,
            p99_9: 0,
            p99_99: 0,
            max: 0,
        }
    } else {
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
}

#[allow(clippy::too_many_arguments)]
async fn execute_workers(
    engine: &StartedEngine,
    profile: ScenarioProfile,
    concurrency: usize,
    duration: Duration,
    read_keys: Arc<Vec<Vec<u8>>>,
    write_keys: Arc<Vec<Vec<u8>>>,
    values: Arc<Vec<Vec<u8>>>,
    slow_op_threshold_us: u64,
    slow_op_max_samples: usize,
    pipeline_depth: usize,
) -> Result<Vec<WorkerResult>> {
    execute_workers_with_faults(
        engine,
        profile,
        concurrency,
        duration,
        read_keys,
        write_keys,
        values,
        slow_op_threshold_us,
        slow_op_max_samples,
        pipeline_depth,
        &NoBenchmarkFaults,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn execute_workers_with_faults(
    engine: &StartedEngine,
    profile: ScenarioProfile,
    concurrency: usize,
    duration: Duration,
    read_keys: Arc<Vec<Vec<u8>>>,
    write_keys: Arc<Vec<Vec<u8>>>,
    values: Arc<Vec<Vec<u8>>>,
    slow_op_threshold_us: u64,
    slow_op_max_samples: usize,
    pipeline_depth: usize,
    faults: &impl BenchmarkFaults,
) -> Result<Vec<WorkerResult>> {
    let per_worker_slow_limit = slow_op_max_samples
        .checked_div(concurrency.max(1))
        .unwrap_or(0)
        .saturating_add(2)
        .max(1);

    let mut handles = Vec::<JoinHandle<Result<WorkerResult>>>::new();
    for worker_id in 0..concurrency {
        let connect_result = engine.connect().await;
        let mut conn = faults.resolve(BenchmarkStage::WorkerConnect, connect_result)?;
        let worker_read_keys = read_keys.clone();
        let worker_write_keys = write_keys.clone();
        let worker_values = values.clone();
        handles.push(tokio::spawn(async move {
            if pipeline_depth == 1 {
                run_worker(
                    &mut *conn,
                    worker_id,
                    profile,
                    duration,
                    worker_read_keys.as_slice(),
                    worker_write_keys.as_slice(),
                    worker_values.as_slice(),
                    slow_op_threshold_us,
                    per_worker_slow_limit,
                )
                .await
            } else {
                run_pipelined_worker(
                    &mut *conn,
                    worker_id,
                    PipelineWorkerInput {
                        profile,
                        duration,
                        read_keys: worker_read_keys.as_slice(),
                        write_keys: worker_write_keys.as_slice(),
                        values: worker_values.as_slice(),
                        slow_op_threshold_us,
                        slow_op_max_samples: per_worker_slow_limit,
                    },
                    pipeline_depth,
                )
                .await
            }
        }));
    }

    collect_worker_results(handles).await
}

async fn collect_worker_results(
    handles: Vec<JoinHandle<Result<WorkerResult>>>,
) -> Result<Vec<WorkerResult>> {
    let mut results = Vec::<WorkerResult>::with_capacity(handles.len());
    for handle in handles {
        let joined = handle
            .await
            .map_err(|err| anyhow::anyhow!("worker join failed: {err}"))?;
        let worker = joined?;
        results.push(worker);
    }
    Ok(results)
}

#[allow(clippy::too_many_arguments)]
async fn run_worker(
    conn: &mut dyn EngineConnection,
    worker_id: usize,
    profile: ScenarioProfile,
    duration: Duration,
    read_keys: &[Vec<u8>],
    write_keys: &[Vec<u8>],
    values: &[Vec<u8>],
    slow_op_threshold_us: u64,
    slow_op_max_samples: usize,
) -> Result<WorkerResult> {
    run_worker_with_faults(
        conn,
        worker_id,
        profile,
        duration,
        read_keys,
        write_keys,
        values,
        slow_op_threshold_us,
        slow_op_max_samples,
        &NoBenchmarkFaults,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn run_worker_with_faults(
    conn: &mut dyn EngineConnection,
    worker_id: usize,
    profile: ScenarioProfile,
    duration: Duration,
    read_keys: &[Vec<u8>],
    write_keys: &[Vec<u8>],
    values: &[Vec<u8>],
    slow_op_threshold_us: u64,
    slow_op_max_samples: usize,
    faults: &impl BenchmarkFaults,
) -> Result<WorkerResult> {
    let histogram_result = Histogram::<u64>::new_with_bounds(1, 180_000_000, 3)
        .context("worker histogram create failed");
    let mut histogram = faults.resolve(BenchmarkStage::WorkerHistogram, histogram_result)?;
    let deadline = Instant::now() + duration;
    let mut successful_ops = 0u64;
    let mut failed_ops = 0u64;
    let mut get_ops = 0u64;
    let mut put_ops = 0u64;
    let mut delete_ops = 0u64;
    let mut logical_write_bytes = 0u64;
    let mut slow_ops = Vec::<SlowOperationSample>::new();
    let mut op_index = 0u64;

    while Instant::now() < deadline {
        let op = choose_operation(profile, op_index);
        let op_name: String;
        let mut logical_write_bytes_this_op = 0u64;
        let started = Instant::now();

        let result = match op {
            OperationKind::Get => {
                op_name = String::from("get");
                let idx = select_read_index(profile, worker_id, op_index, read_keys.len());
                validate_get_result(
                    conn.get(read_keys[idx].as_slice()).await,
                    values[idx % values.len()].as_slice(),
                )?;
                Ok(())
            }
            OperationKind::Put => {
                op_name = String::from("set");
                let idx = select_write_index(profile, worker_id, op_index, write_keys.len());
                let vidx = idx % values.len();
                let ttl = profile.ttl_ms;
                logical_write_bytes_this_op = values[vidx].len() as u64;
                conn.set(write_keys[idx].as_slice(), values[vidx].as_slice(), ttl)
                    .await
            }
            OperationKind::Delete => {
                op_name = String::from("del");
                let idx = select_write_index(profile, worker_id, op_index, write_keys.len());
                conn.del(write_keys[idx].as_slice()).await.map(|_| ())
            }
        };

        let elapsed_us = started.elapsed().as_micros() as u64;
        let record_result = histogram
            .record(elapsed_us.max(1))
            .context("worker histogram record failed");
        faults.resolve(BenchmarkStage::WorkerRecord, record_result)?;

        match result {
            Ok(()) => {
                successful_ops = successful_ops.saturating_add(1);
                match op {
                    OperationKind::Get => get_ops = get_ops.saturating_add(1),
                    OperationKind::Put => {
                        put_ops = put_ops.saturating_add(1);
                        logical_write_bytes =
                            logical_write_bytes.saturating_add(logical_write_bytes_this_op);
                    }
                    OperationKind::Delete => delete_ops = delete_ops.saturating_add(1),
                }
                if elapsed_us >= slow_op_threshold_us && slow_ops.len() < slow_op_max_samples {
                    slow_ops.push(SlowOperationSample {
                        worker_id,
                        op_index,
                        operation: op_name,
                        elapsed_us,
                        success: true,
                        error: None,
                    });
                }
            }
            Err(err) => {
                failed_ops = failed_ops.saturating_add(1);
                if elapsed_us >= slow_op_threshold_us && slow_ops.len() < slow_op_max_samples {
                    slow_ops.push(SlowOperationSample {
                        worker_id,
                        op_index,
                        operation: op_name,
                        elapsed_us,
                        success: false,
                        error: Some(err.to_string()),
                    });
                }
            }
        }

        op_index = op_index.saturating_add(1);
    }

    Ok(WorkerResult {
        histogram,
        operation_count: op_index,
        successful_ops,
        failed_ops,
        get_ops,
        put_ops,
        delete_ops,
        logical_write_bytes,
        slow_ops,
    })
}

struct PipelineWorkerInput<'input> {
    profile: ScenarioProfile,
    duration: Duration,
    read_keys: &'input [Vec<u8>],
    write_keys: &'input [Vec<u8>],
    values: &'input [Vec<u8>],
    slow_op_threshold_us: u64,
    slow_op_max_samples: usize,
}

struct PendingPipelineOperation<'operation> {
    kind: OperationKind,
    op_index: u64,
    expected_value: Option<&'operation [u8]>,
    logical_write_bytes: u64,
}

async fn run_pipelined_worker(
    conn: &mut dyn EngineConnection,
    worker_id: usize,
    input: PipelineWorkerInput<'_>,
    pipeline_depth: usize,
) -> Result<WorkerResult> {
    if !conn.supports_pipeline() {
        bail!("pipeline depth {pipeline_depth} requires native HOT v2 or a RESP engine connection");
    }
    let mut histogram = Histogram::<u64>::new_with_bounds(1, 180_000_000, 3)
        .context("pipeline worker histogram create failed")?;
    let deadline = Instant::now() + input.duration;
    let mut successful_ops = 0u64;
    let mut get_ops = 0u64;
    let mut put_ops = 0u64;
    let mut delete_ops = 0u64;
    let mut logical_write_bytes = 0u64;
    let mut slow_ops = Vec::<SlowOperationSample>::new();
    let mut op_index = 0u64;
    let mut operations = Vec::<EngineBatchOperation<'_>>::with_capacity(pipeline_depth);
    let mut pending = Vec::<PendingPipelineOperation<'_>>::with_capacity(pipeline_depth);
    let mut responses = Vec::<EngineBatchResponse>::with_capacity(pipeline_depth);

    while Instant::now() < deadline {
        operations.clear();
        pending.clear();
        for offset in 0..pipeline_depth {
            if Instant::now() >= deadline {
                break;
            }
            let current_op_index = op_index.saturating_add(offset as u64);
            let kind = choose_operation(input.profile, current_op_index);
            match kind {
                OperationKind::Get => {
                    let index = select_read_index(
                        input.profile,
                        worker_id,
                        current_op_index,
                        input.read_keys.len(),
                    );
                    let expected_value = input.values[index % input.values.len()].as_slice();
                    operations.push(EngineBatchOperation::Get {
                        key: input.read_keys[index].as_slice(),
                    });
                    pending.push(PendingPipelineOperation {
                        kind,
                        op_index: current_op_index,
                        expected_value: Some(expected_value),
                        logical_write_bytes: 0,
                    });
                }
                OperationKind::Put => {
                    let index = select_write_index(
                        input.profile,
                        worker_id,
                        current_op_index,
                        input.write_keys.len(),
                    );
                    let value = input.values[index % input.values.len()].as_slice();
                    operations.push(EngineBatchOperation::Set {
                        key: input.write_keys[index].as_slice(),
                        value,
                        ttl_ms: input.profile.ttl_ms,
                    });
                    pending.push(PendingPipelineOperation {
                        kind,
                        op_index: current_op_index,
                        expected_value: None,
                        logical_write_bytes: value.len() as u64,
                    });
                }
                OperationKind::Delete => {
                    let index = select_write_index(
                        input.profile,
                        worker_id,
                        current_op_index,
                        input.write_keys.len(),
                    );
                    operations.push(EngineBatchOperation::Del {
                        key: input.write_keys[index].as_slice(),
                    });
                    pending.push(PendingPipelineOperation {
                        kind,
                        op_index: current_op_index,
                        expected_value: None,
                        logical_write_bytes: 0,
                    });
                }
            }
        }
        if operations.is_empty() {
            break;
        }

        let started = Instant::now();
        conn.execute_pipeline(&operations, &mut responses)
            .await
            .with_context(|| {
                format!(
                    "worker {worker_id} pipeline failed at operation {op_index} with depth {}",
                    operations.len()
                )
            })?;
        let elapsed_us = started.elapsed().as_micros() as u64;
        if responses.len() != pending.len() {
            bail!(
                "worker {worker_id} received {} responses for {} pipelined operations",
                responses.len(),
                pending.len()
            );
        }

        for (pending_operation, response) in pending.iter().zip(responses.iter()) {
            validate_pipeline_operation_response(pending_operation, response)?;
            histogram
                .record(elapsed_us.max(1))
                .context("pipeline worker histogram record failed")?;
            successful_ops = successful_ops.saturating_add(1);
            match pending_operation.kind {
                OperationKind::Get => get_ops = get_ops.saturating_add(1),
                OperationKind::Put => {
                    put_ops = put_ops.saturating_add(1);
                    logical_write_bytes =
                        logical_write_bytes.saturating_add(pending_operation.logical_write_bytes);
                }
                OperationKind::Delete => delete_ops = delete_ops.saturating_add(1),
            }
            if elapsed_us >= input.slow_op_threshold_us
                && slow_ops.len() < input.slow_op_max_samples
            {
                slow_ops.push(SlowOperationSample {
                    worker_id,
                    op_index: pending_operation.op_index,
                    operation: operation_name(pending_operation.kind).to_string(),
                    elapsed_us,
                    success: true,
                    error: None,
                });
            }
        }
        op_index = op_index.saturating_add(operations.len() as u64);
    }

    Ok(WorkerResult {
        histogram,
        operation_count: op_index,
        successful_ops,
        failed_ops: 0,
        get_ops,
        put_ops,
        delete_ops,
        logical_write_bytes,
        slow_ops,
    })
}

fn validate_pipeline_operation_response(
    pending: &PendingPipelineOperation<'_>,
    response: &EngineBatchResponse,
) -> Result<()> {
    match (pending.kind, response) {
        (OperationKind::Get, EngineBatchResponse::Value(Some(actual))) => {
            let expected = pending
                .expected_value
                .context("GET pipeline expectation is missing")?;
            if actual.as_slice() != expected {
                bail!(
                    "GET pipeline returned corrupt value at operation {}: expected {} bytes, got {} bytes",
                    pending.op_index,
                    expected.len(),
                    actual.len()
                );
            }
            Ok(())
        }
        (OperationKind::Get, EngineBatchResponse::Value(None)) => {
            bail!("GET pipeline missed key at operation {}", pending.op_index)
        }
        (OperationKind::Put, EngineBatchResponse::Ack)
        | (OperationKind::Delete, EngineBatchResponse::Deleted(_)) => Ok(()),
        (kind, response) => bail!(
            "pipeline response {response:?} does not match {} at operation {}",
            operation_name(kind),
            pending.op_index
        ),
    }
}

const fn operation_name(operation: OperationKind) -> &'static str {
    match operation {
        OperationKind::Get => "get",
        OperationKind::Put => "set",
        OperationKind::Delete => "del",
    }
}

async fn verify_measured_writes(
    engine: &StartedEngine,
    profile: ScenarioProfile,
    write_keys: Arc<Vec<Vec<u8>>>,
    values: Arc<Vec<Vec<u8>>>,
    workers: &[WorkerResult],
    requested_concurrency: usize,
    progress: Option<&CaseProgress>,
) -> Result<Vec<usize>> {
    ensure_workers_succeeded(workers, "measured")?;
    if profile.ttl_ms.is_some() || write_keys.is_empty() || values.is_empty() {
        if let Some(progress) = progress {
            progress.emit("post-write-verify", "skipped=ttl-or-empty-workload");
        }
        return Ok(touched_write_indices(profile, workers, write_keys.len()));
    }

    let touched_indices = touched_write_indices(profile, workers, write_keys.len());
    if touched_indices.is_empty() {
        if let Some(progress) = progress {
            progress.emit("post-write-verify", "skipped=no-acknowledged-writes");
        }
        return Ok(touched_indices);
    }

    let worker_count = effective_parallelism(requested_concurrency, touched_indices.len())?;
    if let Some(progress) = progress {
        progress.emit(
            "post-write-verify",
            &format!("keys={} connections={worker_count}", touched_indices.len()),
        );
    }
    let connections =
        open_parallel_connections(engine, worker_count, "post-measurement verification").await?;
    run_parallel_verification(
        connections,
        write_keys,
        values,
        Arc::new(touched_indices.clone()),
        "post-measurement",
    )
    .await?;
    Ok(touched_indices)
}

fn ensure_workers_succeeded(workers: &[WorkerResult], phase: &str) -> Result<()> {
    let failed_ops = workers
        .iter()
        .map(|worker| worker.failed_ops)
        .fold(0u64, u64::saturating_add);
    if failed_ops > 0 {
        bail!("benchmark recorded {failed_ops} failed {phase} operations");
    }
    Ok(())
}

fn touched_write_indices(
    profile: ScenarioProfile,
    workers: &[WorkerResult],
    write_key_count: usize,
) -> Vec<usize> {
    if write_key_count == 0 {
        return Vec::new();
    }
    let mut touched = vec![false; write_key_count];
    for (worker_id, worker) in workers.iter().enumerate() {
        for op_index in 0..worker.operation_count {
            if choose_operation(profile, op_index) == OperationKind::Put {
                let index = select_write_index(profile, worker_id, op_index, write_key_count);
                touched[index] = true;
            }
        }
    }
    touched
        .into_iter()
        .enumerate()
        .filter_map(|(index, was_touched)| was_touched.then_some(index))
        .collect()
}

async fn restore_write_keyspace(
    engine: &StartedEngine,
    keys: Arc<Vec<Vec<u8>>>,
    indices: Arc<Vec<usize>>,
    requested_concurrency: usize,
    progress: Option<&CaseProgress>,
) -> Result<()> {
    if indices.is_empty() {
        return Ok(());
    }
    let worker_count = effective_parallelism(requested_concurrency, indices.len())?;
    if let Some(progress) = progress {
        progress.emit(
            "post-write-restore",
            &format!("keys={} connections={worker_count}", indices.len()),
        );
    }
    let connections =
        open_parallel_connections(engine, worker_count, "post-measurement restore").await?;
    run_parallel_delete_and_verify_missing(connections, keys, indices).await
}

async fn run_parallel_delete_and_verify_missing(
    connections: Vec<IndexedConnection>,
    keys: Arc<Vec<Vec<u8>>>,
    indices: Arc<Vec<usize>>,
) -> Result<()> {
    let worker_count = connections.len();
    let start = Arc::new(Barrier::new(worker_count));
    let mut tasks = ConnectionTasks::new();
    for (worker_id, mut connection) in connections {
        let worker_keys = Arc::clone(&keys);
        let worker_indices = Arc::clone(&indices);
        let worker_start = Arc::clone(&start);
        tasks.spawn(async move {
            worker_start.wait().await;
            for position in (worker_id..worker_indices.len()).step_by(worker_count) {
                let index = worker_indices[position];
                connection
                    .del(worker_keys[index].as_slice())
                    .await
                    .with_context(|| format!("restore DELETE failed at index {index}"))?;
                let remaining = connection
                    .get(worker_keys[index].as_slice())
                    .await
                    .with_context(|| format!("restore GET failed at index {index}"))?;
                if remaining.is_some() {
                    bail!("restore left acknowledged write index {index} observable");
                }
            }
            Ok((worker_id, connection))
        });
    }
    collect_connection_tasks(tasks, "post-measurement restore")
        .await
        .map(drop)
}

async fn prefill_dataset_parallel(
    engine: &StartedEngine,
    keys: Arc<Vec<Vec<u8>>>,
    values: Arc<Vec<Vec<u8>>>,
    requested_concurrency: usize,
    progress: &CaseProgress,
) -> Result<()> {
    validate_prefill_inputs(keys.as_slice(), values.as_slice())?;
    let worker_count = effective_parallelism(requested_concurrency, keys.len())?;
    progress.emit(
        "prefill-write",
        &format!("keys={} connections={worker_count}", keys.len()),
    );
    let write_connections =
        open_parallel_connections(engine, worker_count, "prefill write").await?;
    run_parallel_prefill_set(write_connections, Arc::clone(&keys), Arc::clone(&values)).await?;
    progress.emit(
        "prefill-verify",
        &format!("keys={} connections={worker_count}", keys.len()),
    );
    // A worker that finishes a large prefill early can exceed the server idle timeout while
    // waiting for slower workers. Verification therefore starts with fresh connections.
    let verification_connections =
        open_parallel_connections(engine, worker_count, "prefill verification").await?;
    let indices = Arc::new((0..keys.len()).collect::<Vec<usize>>());
    run_parallel_verification(verification_connections, keys, values, indices, "prefill").await
}

fn effective_parallelism(requested: usize, work_items: usize) -> Result<usize> {
    if requested == 0 {
        bail!("parallel preparation concurrency must be > 0");
    }
    if work_items == 0 {
        bail!("parallel preparation requires at least one work item");
    }
    Ok(requested.min(work_items))
}

async fn open_parallel_connections(
    engine: &StartedEngine,
    worker_count: usize,
    phase: &'static str,
) -> Result<Vec<IndexedConnection>> {
    let mut connections = Vec::<IndexedConnection>::with_capacity(worker_count);
    for worker_id in 0..worker_count {
        let connection = engine.connect().await.with_context(|| {
            format!("{phase} connection {worker_id}/{worker_count} could not be established")
        })?;
        connections.push((worker_id, connection));
    }
    Ok(connections)
}

async fn run_parallel_prefill_set(
    connections: Vec<IndexedConnection>,
    keys: Arc<Vec<Vec<u8>>>,
    values: Arc<Vec<Vec<u8>>>,
) -> Result<()> {
    let worker_count = connections.len();
    let start = Arc::new(Barrier::new(worker_count));
    let mut tasks = ConnectionTasks::new();
    for (worker_id, mut connection) in connections {
        let worker_keys = Arc::clone(&keys);
        let worker_values = Arc::clone(&values);
        let worker_start = Arc::clone(&start);
        tasks.spawn(async move {
            worker_start.wait().await;
            for index in (worker_id..worker_keys.len()).step_by(worker_count) {
                let value = &worker_values[index % worker_values.len()];
                connection
                    .set(worker_keys[index].as_slice(), value.as_slice(), None)
                    .await
                    .with_context(|| format!("parallel prefill SET failed at index {index}"))?;
            }
            Ok((worker_id, connection))
        });
    }
    collect_connection_tasks(tasks, "parallel prefill SET")
        .await
        .map(drop)
}

async fn run_parallel_verification(
    connections: Vec<IndexedConnection>,
    keys: Arc<Vec<Vec<u8>>>,
    values: Arc<Vec<Vec<u8>>>,
    indices: Arc<Vec<usize>>,
    phase: &'static str,
) -> Result<()> {
    let worker_count = connections.len();
    let start = Arc::new(Barrier::new(worker_count));
    let mut tasks = ConnectionTasks::new();
    for (worker_id, mut connection) in connections {
        let worker_keys = Arc::clone(&keys);
        let worker_values = Arc::clone(&values);
        let worker_indices = Arc::clone(&indices);
        let worker_start = Arc::clone(&start);
        tasks.spawn(async move {
            worker_start.wait().await;
            for position in (worker_id..worker_indices.len()).step_by(worker_count) {
                let index = worker_indices[position];
                let expected = worker_values[index % worker_values.len()].as_slice();
                validate_get_result(
                    connection.get(worker_keys[index].as_slice()).await,
                    expected,
                )
                .with_context(|| {
                    format!("{phase} verification failed for acknowledged index {index}")
                })?;
            }
            Ok((worker_id, connection))
        });
    }
    collect_connection_tasks(tasks, phase).await.map(drop)
}

async fn collect_connection_tasks(
    mut tasks: ConnectionTasks,
    phase: &'static str,
) -> Result<Vec<IndexedConnection>> {
    let mut connections = Vec::<IndexedConnection>::with_capacity(tasks.len());
    while let Some(joined) = tasks.join_next().await {
        match joined {
            Ok(Ok(connection)) => connections.push(connection),
            Ok(Err(error)) => {
                cancel_connection_tasks(&mut tasks).await;
                let cause = format!("{error:#}");
                return Err(error).with_context(|| format!("{phase} worker failed: {cause}"));
            }
            Err(error) => {
                cancel_connection_tasks(&mut tasks).await;
                bail!("{phase} worker join failed: {error}");
            }
        }
    }
    connections.sort_unstable_by_key(|(worker_id, _)| *worker_id);
    Ok(connections)
}

async fn cancel_connection_tasks(tasks: &mut ConnectionTasks) {
    tasks.abort_all();
    while tasks.join_next().await.is_some() {}
}

async fn prefill_dataset_with_faults(
    engine: &StartedEngine,
    keys: &[Vec<u8>],
    values: &[Vec<u8>],
    faults: &impl BenchmarkFaults,
) -> Result<()> {
    let validation_result = validate_prefill_inputs(keys, values);
    faults.resolve(BenchmarkStage::PrefillValidate, validation_result)?;
    let connect_result = engine.connect().await;
    let mut conn = faults.resolve(BenchmarkStage::PrefillConnect, connect_result)?;
    for idx in 0..keys.len() {
        let v = &values[idx % values.len()];
        let set_result = conn.set(keys[idx].as_slice(), v.as_slice(), None).await;
        faults.resolve(BenchmarkStage::PrefillSet, set_result)?;
    }
    for idx in 0..keys.len() {
        let expected = &values[idx % values.len()];
        let get_result = conn.get(keys[idx].as_slice()).await;
        let validation_result = validate_get_result(get_result, expected.as_slice());
        faults.resolve(BenchmarkStage::PrefillVerify, validation_result)?;
    }
    Ok(())
}

fn validate_get_result(result: Result<Option<Vec<u8>>>, expected: &[u8]) -> Result<()> {
    let actual = result
        .context("benchmark GET transport failed")?
        .context("benchmark GET returned no value for a key that was successfully prefilled")?;
    if actual.as_slice() != expected {
        bail!(
            "benchmark GET returned content different from the successfully prefilled value: \
             expected {} bytes, received {} bytes",
            expected.len(),
            actual.len()
        );
    }
    Ok(())
}

fn validate_prefill_inputs(keys: &[Vec<u8>], values: &[Vec<u8>]) -> Result<()> {
    if keys.is_empty() || values.is_empty() {
        bail!("prefill dataset requires non-empty keys and values");
    }
    Ok(())
}

fn build_keys(prefix: &str, size: usize) -> Vec<Vec<u8>> {
    let mut keys = Vec::with_capacity(size);
    for idx in 0..size {
        keys.push(format!("bench:{prefix}:{idx:08}").into_bytes());
    }
    keys
}

fn build_values(value_size: usize, count: usize) -> Vec<Vec<u8>> {
    let mut values = Vec::<Vec<u8>>::with_capacity(count);
    for seed in 0..count {
        let mut bytes = Vec::<u8>::with_capacity(value_size);
        for offset in 0..value_size {
            let byte = ((seed.wrapping_mul(31) + offset.wrapping_mul(17)) & 0xFF) as u8;
            bytes.push(byte);
        }
        values.push(bytes);
    }
    values
}

fn sample_diskstats(device: &str) -> DiskStats {
    if device.is_empty() {
        DiskStats::default()
    } else {
        read_diskstats(device).unwrap_or_default()
    }
}

fn subtract_counters(before: EngineCounters, after: EngineCounters) -> EngineCounters {
    EngineCounters {
        cache_hits: after.cache_hits.saturating_sub(before.cache_hits),
        cache_misses: after.cache_misses.saturating_sub(before.cache_misses),
        evictions: after.evictions.saturating_sub(before.evictions),
        promotions: after.promotions.saturating_sub(before.promotions),
        eviction_failures: after
            .eviction_failures
            .saturating_sub(before.eviction_failures),
        promotion_failures: after
            .promotion_failures
            .saturating_sub(before.promotion_failures),
        ttl_sweep_removals: after
            .ttl_sweep_removals
            .saturating_sub(before.ttl_sweep_removals),
        disk_reads: after.disk_reads.saturating_sub(before.disk_reads),
        disk_writes: after.disk_writes.saturating_sub(before.disk_writes),
        bytes_read: after.bytes_read.saturating_sub(before.bytes_read),
        bytes_written: after.bytes_written.saturating_sub(before.bytes_written),
        disk_queue_depth_max: after.disk_queue_depth_max,
        wal_flush_count: after.wal_flush_count.saturating_sub(before.wal_flush_count),
        wal_flush_time_total_us: after
            .wal_flush_time_total_us
            .saturating_sub(before.wal_flush_time_total_us),
        wal_flush_time_max_us: after.wal_flush_time_max_us,
        wal_pending_writes: after.wal_pending_writes,
        durable_write_count: after
            .durable_write_count
            .saturating_sub(before.durable_write_count),
        wal_sync_failure_count: after
            .wal_sync_failure_count
            .saturating_sub(before.wal_sync_failure_count),
        recovery_truncation_count: after
            .recovery_truncation_count
            .saturating_sub(before.recovery_truncation_count),
        compaction_count: after
            .compaction_count
            .saturating_sub(before.compaction_count),
        compaction_failure_count: after
            .compaction_failure_count
            .saturating_sub(before.compaction_failure_count),
        segment_count: after.segment_count,
        segment_total_bytes: after.segment_total_bytes,
        promotion_latency_count: after
            .promotion_latency_count
            .saturating_sub(before.promotion_latency_count),
        promotion_latency_total_us: after
            .promotion_latency_total_us
            .saturating_sub(before.promotion_latency_total_us),
        promotion_latency_max_us: after.promotion_latency_max_us,
        eviction_latency_count: after
            .eviction_latency_count
            .saturating_sub(before.eviction_latency_count),
        eviction_latency_total_us: after
            .eviction_latency_total_us
            .saturating_sub(before.eviction_latency_total_us),
        eviction_latency_max_us: after.eviction_latency_max_us,
        cache_items: after.cache_items,
        disk_items: after.disk_items,
        items: after.items,
    }
}

fn ratio_or_zero(numerator: u64, denominator: u64) -> f64 {
    if denominator == 0 {
        0.0
    } else {
        (numerator as f64) / (denominator as f64)
    }
}

fn build_storage_metrics(counters: &EngineCounters, workload: &WorkloadMetrics) -> StorageMetrics {
    StorageMetrics {
        cache_hit_ratio: ratio_or_zero(
            counters.cache_hits,
            counters.cache_hits.saturating_add(counters.cache_misses),
        ),
        promotion_ratio: ratio_or_zero(counters.promotions, counters.disk_reads),
        eviction_ratio: ratio_or_zero(counters.evictions, workload.put_ops),
        disk_queue_depth: counters.disk_queue_depth_max,
        wal_flush_time_us: ratio_or_zero(
            counters.wal_flush_time_total_us,
            counters.wal_flush_count,
        ),
        bytes_written: counters.bytes_written,
        bytes_read: counters.bytes_read,
        average_segment_size_bytes: counters
            .segment_total_bytes
            .checked_div(counters.segment_count)
            .unwrap_or(0),
        promotion_latency_us: ratio_or_zero(
            counters.promotion_latency_total_us,
            counters.promotion_latency_count,
        ),
        eviction_latency_us: ratio_or_zero(
            counters.eviction_latency_total_us,
            counters.eviction_latency_count,
        ),
        write_amplification: ratio_or_zero(counters.bytes_written, workload.logical_write_bytes),
    }
}

fn build_summary(runs: &[RunResult]) -> SummaryReport {
    type GroupKey = (String, ScenarioKind, usize, usize, usize);
    let mut grouped = HashMap::<GroupKey, Vec<&RunResult>>::new();
    for run in runs {
        let key = (
            run.engine.clone(),
            run.scenario,
            run.dataset_size,
            run.value_size_bytes,
            run.concurrency,
        );
        grouped.entry(key).or_default().push(run);
    }

    let mut entries = Vec::<SummaryEntry>::new();
    for (key, values) in grouped {
        let runs_count = values.len().max(1) as f64;
        let avg_ops = values.iter().map(|v| v.throughput_ops_per_sec).sum::<f64>() / runs_count;
        let avg_ops_per_engine_core = values
            .iter()
            .map(|value| {
                if value.system.cpu_core_equivalents <= f64::EPSILON {
                    0.0
                } else {
                    value.throughput_ops_per_sec / value.system.cpu_core_equivalents
                }
            })
            .sum::<f64>()
            / runs_count;
        let avg_ops_per_total_core = values
            .iter()
            .map(|value| {
                let total_cores = value.system.cpu_core_equivalents
                    + value.load_generator_system.cpu_core_equivalents;
                if total_cores <= f64::EPSILON {
                    0.0
                } else {
                    value.throughput_ops_per_sec / total_cores
                }
            })
            .sum::<f64>()
            / runs_count;
        let avg_cycles_per_operation = average_present(
            values
                .iter()
                .map(|value| value.engine_cpu_efficiency.cycles_per_operation),
        );
        let avg_instructions_per_operation = average_present(
            values
                .iter()
                .map(|value| value.engine_cpu_efficiency.instructions_per_operation),
        );
        let avg_instructions_per_cycle = average_present(
            values
                .iter()
                .map(|value| value.engine_cpu_efficiency.instructions_per_cycle),
        );
        let avg_context_switches_per_million_operations = values
            .iter()
            .map(|value| {
                value
                    .engine_cpu_efficiency
                    .context_switches_per_million_operations
            })
            .sum::<f64>()
            / runs_count;
        let avg_user_cpu_time_percent = values
            .iter()
            .map(|value| value.engine_cpu_efficiency.user_cpu_time_percent)
            .sum::<f64>()
            / runs_count;
        let avg_kernel_cpu_time_percent = values
            .iter()
            .map(|value| value.engine_cpu_efficiency.kernel_cpu_time_percent)
            .sum::<f64>()
            / runs_count;
        let avg_branch_miss_percent = average_present(
            values
                .iter()
                .map(|value| value.engine_cpu_efficiency.branch_miss_percent),
        );
        let avg_l1d_miss_percent = average_present(
            values
                .iter()
                .map(|value| value.engine_cpu_efficiency.l1d_miss_percent),
        );
        let avg_l2_miss_percent = average_present(
            values
                .iter()
                .map(|value| value.engine_cpu_efficiency.l2_miss_percent),
        );
        let avg_llc_miss_percent = average_present(
            values
                .iter()
                .map(|value| value.engine_cpu_efficiency.llc_miss_percent),
        );
        let avg_p99 = values.iter().map(|v| v.latency_us.p99 as f64).sum::<f64>() / runs_count;
        let avg_cpu = values.iter().map(|v| v.system.cpu_percent).sum::<f64>() / runs_count;
        let avg_ram = values
            .iter()
            .map(|v| v.system.ram_max_bytes as f64)
            .sum::<f64>()
            / runs_count;
        let avg_iops = values.iter().map(|v| v.system.iops).sum::<f64>() / runs_count;

        let variance = values
            .iter()
            .map(|v| {
                let diff = v.throughput_ops_per_sec - avg_ops;
                diff * diff
            })
            .sum::<f64>()
            / runs_count;
        let stdev = variance.sqrt();
        let cv = if avg_ops.abs() < f64::EPSILON {
            0.0
        } else {
            stdev / avg_ops
        };

        entries.push(SummaryEntry {
            engine: key.0,
            scenario: key.1,
            dataset_size: key.2,
            value_size_bytes: key.3,
            concurrency: key.4,
            runs: values.len(),
            avg_ops_per_sec: avg_ops,
            avg_ops_per_engine_core,
            avg_ops_per_total_core,
            avg_cycles_per_operation,
            avg_instructions_per_operation,
            avg_instructions_per_cycle,
            avg_context_switches_per_million_operations,
            avg_user_cpu_time_percent,
            avg_kernel_cpu_time_percent,
            avg_branch_miss_percent,
            avg_l1d_miss_percent,
            avg_l2_miss_percent,
            avg_llc_miss_percent,
            avg_p99_us: avg_p99,
            avg_cpu_percent: avg_cpu,
            avg_ram_bytes: avg_ram,
            avg_iops,
            stability_cv_ops: cv,
        });
    }

    entries.sort_by(|a, b| {
        (
            a.scenario.as_str(),
            a.dataset_size,
            a.value_size_bytes,
            a.concurrency,
            a.engine.as_str(),
        )
            .cmp(&(
                b.scenario.as_str(),
                b.dataset_size,
                b.value_size_bytes,
                b.concurrency,
                b.engine.as_str(),
            ))
    });

    let winners = build_winners(entries.as_slice());
    SummaryReport { entries, winners }
}

fn average_present(values: impl Iterator<Item = Option<f64>>) -> Option<f64> {
    let (sum, count) = values.flatten().fold((0.0, 0usize), |(sum, count), value| {
        (sum + value, count.saturating_add(1))
    });
    if count == 0 {
        None
    } else {
        Some(sum / count as f64)
    }
}

fn build_winners(entries: &[SummaryEntry]) -> Vec<WinnerEntry> {
    type GroupKey = (ScenarioKind, usize, usize, usize);
    let mut grouped = HashMap::<GroupKey, Vec<&SummaryEntry>>::new();
    for entry in entries {
        let key = (
            entry.scenario,
            entry.dataset_size,
            entry.value_size_bytes,
            entry.concurrency,
        );
        grouped.entry(key).or_default().push(entry);
    }

    let mut winners = Vec::<WinnerEntry>::new();
    for (key, mut contenders) in grouped {
        contenders.sort_by(|a, b| {
            b.avg_ops_per_sec
                .partial_cmp(&a.avg_ops_per_sec)
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        if contenders.len() < 2 {
            continue;
        }
        let first = contenders[0];
        let second = contenders[1];
        let diff_percent = if second.avg_ops_per_sec <= 0.0 {
            0.0
        } else {
            ((first.avg_ops_per_sec - second.avg_ops_per_sec) / second.avg_ops_per_sec) * 100.0
        };
        winners.push(WinnerEntry {
            scenario: key.0,
            dataset_size: key.1,
            value_size_bytes: key.2,
            concurrency: key.3,
            winner_engine: first.engine.clone(),
            winner_ops_per_sec: first.avg_ops_per_sec,
            second_engine: second.engine.clone(),
            second_ops_per_sec: second.avg_ops_per_sec,
            diff_percent,
        });
    }

    winners.sort_by(|a, b| {
        (
            a.scenario.as_str(),
            a.dataset_size,
            a.value_size_bytes,
            a.concurrency,
        )
            .cmp(&(
                b.scenario.as_str(),
                b.dataset_size,
                b.value_size_bytes,
                b.concurrency,
            ))
    });
    winners
}

fn build_analysis(summary: &SummaryReport) -> AnalysisReport {
    let mut winners_lines = Vec::<String>::new();
    for winner in &summary.winners {
        winners_lines.push(format!(
            "{} @ ds={} val={} thr={} winner={} (+{:.2}% vs {})",
            winner.scenario.as_str(),
            winner.dataset_size,
            winner.value_size_bytes,
            winner.concurrency,
            winner.winner_engine,
            winner.diff_percent,
            winner.second_engine
        ));
    }

    let mut by_engine = HashMap::<String, Vec<&SummaryEntry>>::new();
    for entry in &summary.entries {
        by_engine
            .entry(entry.engine.clone())
            .or_default()
            .push(entry);
    }

    let mut bottlenecks = Vec::<String>::new();
    let mut recommendations = Vec::<String>::new();
    for (engine, entries) in by_engine {
        let count = entries.len().max(1) as f64;
        let avg_cpu = entries.iter().map(|e| e.avg_cpu_percent).sum::<f64>() / count;
        let avg_ram = entries.iter().map(|e| e.avg_ram_bytes).sum::<f64>() / count;
        let avg_p99 = entries.iter().map(|e| e.avg_p99_us).sum::<f64>() / count;
        let avg_cv = entries.iter().map(|e| e.stability_cv_ops).sum::<f64>() / count;

        if avg_cpu > 85.0 {
            bottlenecks.push(format!(
                "{engine}: CPU saturation observed (avg {:.1}%)",
                avg_cpu
            ));
            recommendations.push(format!(
                "{engine}: reduce lock contention and optimize hot-path serialization."
            ));
        }
        if avg_cv > 0.15 {
            bottlenecks.push(format!(
                "{engine}: throughput instability detected (CV {:.2})",
                avg_cv
            ));
            recommendations.push(format!(
                "{engine}: increase benchmark duration/repeats and investigate background flush/compaction variance."
            ));
        }
        if avg_p99 > 50_000.0 {
            bottlenecks.push(format!(
                "{engine}: tail-latency high (avg p99 {:.0}us)",
                avg_p99
            ));
            recommendations.push(format!(
                "{engine}: inspect fsync/AOF policy, IO scheduler, and slow-operation traces."
            ));
        }
        if avg_ram > 0.0 {
            recommendations.push(format!(
                "{engine}: monitor RAM footprint trend ({:.2} GB avg max RSS) under larger datasets.",
                avg_ram / (1024.0 * 1024.0 * 1024.0)
            ));
        }
    }

    AnalysisReport {
        winners: winners_lines,
        bottlenecks,
        recommendations,
    }
}

fn generate_graphs(
    summary: &SummaryReport,
    scenarios: &[ScenarioKind],
    datasets: &[usize],
    value_sizes: &[usize],
    graph_dir: &Path,
) -> Result<Vec<String>> {
    if scenarios.is_empty() || datasets.is_empty() || value_sizes.is_empty() {
        bail!("cannot generate graphs without scenario, dataset, and value-size");
    }
    let mut artifacts = Vec::<String>::new();
    let mut generated_scenarios = HashSet::new();

    for scenario in scenarios.iter().copied() {
        if !generated_scenarios.insert(scenario) {
            continue;
        }
        for dataset in datasets {
            for value_size in value_sizes {
                let mut series_ops = BTreeMap::<String, Vec<(f64, f64)>>::new();
                let mut series_p99 = BTreeMap::<String, Vec<(f64, f64)>>::new();
                let mut series_cpu = BTreeMap::<String, Vec<(f64, f64)>>::new();
                let mut series_ram = BTreeMap::<String, Vec<(f64, f64)>>::new();
                let mut series_iops = BTreeMap::<String, Vec<(f64, f64)>>::new();
                let mut series_scaling = BTreeMap::<String, Vec<(f64, f64)>>::new();
                let mut baseline_ops = HashMap::<String, (usize, f64)>::new();

                for entry in &summary.entries {
                    if entry.scenario != scenario
                        || entry.dataset_size != *dataset
                        || entry.value_size_bytes != *value_size
                    {
                        continue;
                    }
                    let candidate = (entry.concurrency, entry.avg_ops_per_sec.max(1e-6));
                    baseline_ops
                        .entry(entry.engine.clone())
                        .and_modify(|current| {
                            if candidate.0 < current.0 {
                                *current = candidate;
                            }
                        })
                        .or_insert(candidate);
                }

                for entry in &summary.entries {
                    if entry.scenario != scenario
                        || entry.dataset_size != *dataset
                        || entry.value_size_bytes != *value_size
                    {
                        continue;
                    }
                    let x = entry.concurrency as f64;
                    series_ops
                        .entry(entry.engine.clone())
                        .or_default()
                        .push((x, entry.avg_ops_per_sec));
                    series_p99
                        .entry(entry.engine.clone())
                        .or_default()
                        .push((x, entry.avg_p99_us));
                    series_cpu
                        .entry(entry.engine.clone())
                        .or_default()
                        .push((x, entry.avg_cpu_percent));
                    series_ram
                        .entry(entry.engine.clone())
                        .or_default()
                        .push((x, entry.avg_ram_bytes / (1024.0 * 1024.0 * 1024.0)));
                    series_iops
                        .entry(entry.engine.clone())
                        .or_default()
                        .push((x, entry.avg_iops));

                    let base = baseline_ops
                        .get(entry.engine.as_str())
                        .map(|(_, ops)| *ops)
                        .unwrap_or(1.0);
                    series_scaling
                        .entry(entry.engine.clone())
                        .or_default()
                        .push((x, entry.avg_ops_per_sec / base));
                }

                if series_ops.is_empty() {
                    continue;
                }
                for series in [
                    &mut series_ops,
                    &mut series_p99,
                    &mut series_cpu,
                    &mut series_ram,
                    &mut series_iops,
                    &mut series_scaling,
                ] {
                    for points in series.values_mut() {
                        points.sort_by(|a, b| {
                            a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal)
                        });
                    }
                }

                let suffix = format!("{}_ds{dataset}_v{value_size}", scenario.as_str());
                let title_suffix = format!(
                    "scenario={}, dataset={dataset}, value={value_size} B",
                    scenario.as_str()
                );
                let ops_path = graph_dir.join(format!("throughput_{suffix}.svg"));
                let p99_path = graph_dir.join(format!("latency_p99_{suffix}.svg"));
                let cpu_path = graph_dir.join(format!("cpu_{suffix}.svg"));
                let ram_path = graph_dir.join(format!("ram_{suffix}.svg"));
                let iops_path = graph_dir.join(format!("iops_{suffix}.svg"));
                let scaling_path = graph_dir.join(format!("scalability_{suffix}.svg"));

                for (path, title, y_label, series) in [
                    (
                        &ops_path,
                        format!("Ops/s - {title_suffix}"),
                        "ops/s",
                        &series_ops,
                    ),
                    (
                        &p99_path,
                        format!("Tail Latency p99 - {title_suffix}"),
                        "p99 us",
                        &series_p99,
                    ),
                    (
                        &cpu_path,
                        format!("CPU Usage - {title_suffix}"),
                        "cpu %",
                        &series_cpu,
                    ),
                    (
                        &ram_path,
                        format!("RAM Max - {title_suffix}"),
                        "GB",
                        &series_ram,
                    ),
                    (
                        &iops_path,
                        format!("IOPS - {title_suffix}"),
                        "iops",
                        &series_iops,
                    ),
                    (
                        &scaling_path,
                        format!("Scalability vs lowest concurrency - {title_suffix}"),
                        "speedup",
                        &series_scaling,
                    ),
                ] {
                    write_line_chart(path, title.as_str(), "concurrent clients", y_label, series)?;
                    artifacts.push(path.to_string_lossy().to_string());
                }
            }
        }
    }

    if artifacts.is_empty() {
        bail!("no summary points available for graphs");
    }
    Ok(artifacts)
}

fn detect_machine_profile() -> Result<MachineProfile> {
    let allowed_cpu_ids = allowed_logical_cpu_ids().context("detect available CPU affinity")?;
    let available_parallelism = std::thread::available_parallelism()
        .context("detect available CPU parallelism")?
        .get();
    Ok(machine_profile_from_sources(
        &read_text_or("/etc/hostname", "unknown-host"),
        &read_text_or("/proc/cpuinfo", ""),
        &read_text_or("/proc/meminfo", ""),
        &read_text_or("/etc/os-release", ""),
        command_stdout_or("uname", &["-r"], "unknown-kernel"),
        &allowed_cpu_ids,
        available_parallelism,
    ))
}

fn machine_profile_from_sources(
    hostname: &str,
    cpu_info: &str,
    memory_info: &str,
    os_release: &str,
    kernel: String,
    allowed_cpu_ids: &[usize],
    available_parallelism: usize,
) -> MachineProfile {
    let cpu_model = match parse_cpu_model(cpu_info) {
        Some(value) => value,
        None => String::from("unknown-cpu"),
    };
    let host_logical_cpus = parse_logical_cpu_count(cpu_info);
    let host_physical_cores = parse_physical_core_count(cpu_info);
    let host_smt_enabled = host_logical_cpus
        .zip(host_physical_cores)
        .map(|(logical, physical)| physical < logical);
    let available_logical_cpus = available_parallelism.min(allowed_cpu_ids.len());
    let available_physical_cores = if available_logical_cpus == allowed_cpu_ids.len() {
        let physical_cpu_ids = parse_physical_cpu_ids(cpu_info, allowed_cpu_ids);
        (!physical_cpu_ids.is_empty()).then_some(physical_cpu_ids.len())
    } else {
        None
    };
    let available_smt_enabled =
        available_physical_cores.map(|physical| physical < available_logical_cpus);
    let ram_total_bytes = parse_ram_total_bytes(memory_info).unwrap_or(0);
    let os = match parse_os_name(os_release) {
        Some(value) => value,
        None => String::from("unknown-os"),
    };

    MachineProfile {
        hostname: hostname.trim().to_string(),
        cpu_model,
        host_logical_cpus,
        host_physical_cores,
        host_smt_enabled,
        available_logical_cpus,
        available_physical_cores,
        available_smt_enabled,
        ram_total_bytes,
        os,
        kernel,
        allocator: String::from("mimalloc"),
    }
}

fn read_text_or(path: &str, fallback: &str) -> String {
    match std::fs::read_to_string(path) {
        Ok(value) => value,
        Err(_) => fallback.to_string(),
    }
}

fn parse_cpu_model(raw: &str) -> Option<String> {
    for line in raw.lines() {
        if let Some((key, value)) = line.split_once(':')
            && key.trim() == "model name"
        {
            return Some(value.trim().to_string());
        }
    }
    None
}

fn parse_ram_total_bytes(raw: &str) -> Option<u64> {
    for line in raw.lines() {
        if line.starts_with("MemTotal:") {
            return line
                .split_whitespace()
                .nth(1)
                .and_then(|kb| kb.parse::<u64>().ok())
                .map(|kb| kb.saturating_mul(1024));
        }
    }
    None
}

fn parse_os_name(raw: &str) -> Option<String> {
    for line in raw.lines() {
        if let Some((key, value)) = line.split_once('=')
            && key == "PRETTY_NAME"
        {
            return Some(value.trim_matches('"').to_string());
        }
    }
    None
}

fn command_stdout_or(program: &str, args: &[&str], fallback: &str) -> String {
    match std::process::Command::new(program).args(args).output() {
        Ok(output) => match String::from_utf8(output.stdout) {
            Ok(value) => value.trim().to_string(),
            Err(_) => fallback.to_string(),
        },
        Err(_) => fallback.to_string(),
    }
}

fn now_unix_ms() -> u64 {
    unix_time_ms(SystemTime::now())
}

fn unix_time_ms(time: SystemTime) -> u64 {
    match time.duration_since(UNIX_EPOCH) {
        Ok(duration) => duration.as_millis() as u64,
        Err(_) => 0,
    }
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]
    use std::collections::{BTreeMap, BTreeSet};
    use std::io::{self, Write};
    use std::path::Path;
    use std::sync::Arc;
    use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

    use anyhow::{Result, bail};
    use async_trait::async_trait;
    use hdrhistogram::Histogram;
    use tempfile::tempdir;
    use tokio::sync::Mutex;

    use crate::shared::cpu::available_parallelism_or_one;

    use super::{
        BenchmarkFaults, BenchmarkStage, CaseProgress, IndexedConnection, NoBenchmarkFaults,
        PipelineWorkerInput, WorkerResult, benchmark_case_context, benchmark_methodology,
        build_analysis, build_keys, build_memory_footprint, build_prepared_dataset,
        build_storage_metrics, build_summary, build_values, checked_case_count,
        collect_worker_results, command_stdout_or, cpu_sets_match, create_benchmark_directory,
        detect_machine_profile, effective_parallelism, ensure_distinct_roots,
        environment_value_from, estimate_remaining, execute_workers_with_faults,
        external_data_dir_for, external_endpoint_for, external_pid_for, finish_optional_sampling,
        generate_graphs, latency_stats, machine_profile_from_sources, now_unix_ms, ordered_engines,
        parse_cpu_model, parse_os_name, parse_physical_core_count, parse_ram_total_bytes,
        prefill_dataset_with_faults, ratio_or_zero, read_text_or, remove_benchmark_directory,
        report_engine_stop, reusable_preparation_active, run,
        run_parallel_delete_and_verify_missing, run_parallel_prefill_set,
        run_parallel_verification, run_pipelined_worker, run_single_case_with_faults,
        run_with_faults, run_worker, run_worker_with_faults, sample_diskstats,
        scenario_supports_prepared_reuse, start_optional_sampling, subtract_counters, unix_time_ms,
        validate_get_result, validate_prefill_inputs, verify_measured_writes,
        write_benchmark_checkpoint, write_case_progress,
    };
    use crate::benchmark_framework::engines::{
        EngineBatchOperation, EngineBatchResponse, EngineConnection, start_engine,
    };
    use crate::benchmark_framework::model::{
        BenchmarkCaseOrder, BenchmarkConfig, CpuEfficiencyStats, EngineCounters, EngineKind,
        HardwareCounterMode, LatencyStats, MachineProfile, MemoryFootprint, RunResult,
        ScenarioKind, SummaryEntry, SummaryReport, SystemStats, WorkloadMetrics,
    };
    use crate::benchmark_framework::scenarios::ScenarioProfile;

    struct MockConnection {
        fail: bool,
        get_value: Option<Vec<u8>>,
    }

    struct ParallelMockConnection {
        worker_id: usize,
        fail_set: bool,
        corrupt_get: bool,
        used_workers: Arc<Mutex<BTreeSet<usize>>>,
        records: Arc<Mutex<BTreeMap<Vec<u8>, Vec<u8>>>>,
    }

    struct FailWriter;

    impl Write for FailWriter {
        fn write(&mut self, _buffer: &[u8]) -> io::Result<usize> {
            Err(io::Error::other("injected progress output failure"))
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    struct InjectedBenchmarkFault(BenchmarkStage);

    impl BenchmarkFaults for InjectedBenchmarkFault {
        fn check(&self, stage: BenchmarkStage) -> Result<()> {
            if self.0 == stage {
                bail!("injected {stage:?} failure");
            }
            Ok(())
        }
    }

    #[async_trait]
    impl EngineConnection for MockConnection {
        async fn set(&mut self, _key: &[u8], _value: &[u8], _ttl_ms: Option<u64>) -> Result<()> {
            if self.fail {
                bail!("injected set failure");
            }
            Ok(())
        }

        async fn get(&mut self, _key: &[u8]) -> Result<Option<Vec<u8>>> {
            if self.fail {
                bail!("injected get failure");
            }
            Ok(self.get_value.clone())
        }

        async fn del(&mut self, _key: &[u8]) -> Result<bool> {
            if self.fail {
                bail!("injected delete failure");
            }
            Ok(true)
        }

        fn supports_pipeline(&self) -> bool {
            true
        }

        async fn execute_pipeline(
            &mut self,
            operations: &[EngineBatchOperation<'_>],
            responses: &mut Vec<EngineBatchResponse>,
        ) -> Result<()> {
            if self.fail {
                bail!("injected pipeline failure");
            }
            responses.clear();
            for operation in operations {
                responses.push(match operation {
                    EngineBatchOperation::Set { .. } => EngineBatchResponse::Ack,
                    EngineBatchOperation::Get { .. } => {
                        EngineBatchResponse::Value(self.get_value.clone())
                    }
                    EngineBatchOperation::Del { .. } => EngineBatchResponse::Deleted(true),
                });
            }
            Ok(())
        }
    }

    #[async_trait]
    impl EngineConnection for ParallelMockConnection {
        async fn set(&mut self, key: &[u8], value: &[u8], _ttl_ms: Option<u64>) -> Result<()> {
            self.used_workers.lock().await.insert(self.worker_id);
            if self.fail_set {
                bail!("injected parallel set failure");
            }
            self.records
                .lock()
                .await
                .insert(key.to_vec(), value.to_vec());
            Ok(())
        }

        async fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>> {
            let mut value = self.records.lock().await.get(key).cloned();
            if self.corrupt_get {
                value = Some(b"corrupt".to_vec());
            }
            Ok(value)
        }

        async fn del(&mut self, key: &[u8]) -> Result<bool> {
            Ok(self.records.lock().await.remove(key).is_some())
        }
    }

    fn config() -> BenchmarkConfig {
        BenchmarkConfig {
            engines: vec![EngineKind::UltraKvRam],
            scenarios: vec![ScenarioKind::Mixed70_30],
            datasets: vec![16_384],
            value_sizes: vec![256],
            concurrency_levels: vec![1, 16],
            pipeline_depth: 1,
            prefill_concurrency: 4,
            reuse_prepared_dataset: true,
            duration_secs: 1,
            warmup_secs: 0,
            repeats: 1,
            slow_op_threshold_ms: 100,
            slow_op_max_samples: 8,
            case_order: BenchmarkCaseOrder::Balanced,
            generator_cpuset: None,
            engine_cpuset: None,
            hardware_counter_mode: HardwareCounterMode::Off,
            perf_l2_references_event: None,
            perf_l2_misses_event: None,
            data_root: String::from("/tmp/data"),
            ultrakv_ram_endpoint: None,
            redis_endpoint: Some(String::from("127.0.0.1:6379")),
            redis_pid: Some(101),
            redis_aof_endpoint: Some(String::from("127.0.0.1:6383")),
            redis_aof_pid: Some(104),
            redis_aof_data_dir: Some(String::from("/tmp/redis-aof")),
            valkey_endpoint: Some(String::from("127.0.0.1:6381")),
            valkey_pid: Some(102),
            dragonfly_endpoint: Some(String::from("127.0.0.1:6382")),
            dragonfly_pid: Some(103),
            metrics_agents: crate::benchmark_framework::model::BenchmarkMetricsAgents::default(),
            output_dir: String::from("/tmp/reports"),
        }
    }

    #[test]
    fn progress_case_count_and_parallelism_boundaries_are_explicit() {
        let progress = CaseProgress {
            current: 2,
            total: 12,
            engine: EngineKind::UltraKvBitcask,
            scenario: ScenarioKind::Put,
            concurrency: 8,
            repeat: 1,
            repeats: 3,
            started_at: Instant::now(),
        };
        let mut output = Vec::<u8>::new();
        write_case_progress(&mut output, &progress, "measure", "duration_secs=10")
            .expect("write progress");
        let rendered = String::from_utf8(output).expect("UTF-8 progress");
        assert!(rendered.contains("benchmark case 2/12"));
        assert!(rendered.contains("engine=ultrakv_bitcask"));
        assert!(rendered.contains("phase=measure"));
        assert!(rendered.contains("duration_secs=10"));
        assert!(write_case_progress(&mut FailWriter, &progress, "failed", "fixture").is_err());

        assert_eq!(checked_case_count([1, 2, 3, 4, 5, 6]).unwrap(), 720);
        assert!(checked_case_count([usize::MAX, 2, 1, 1, 1, 1]).is_err());
        assert_eq!(effective_parallelism(32, 4).unwrap(), 4);
        assert_eq!(effective_parallelism(4, 32).unwrap(), 4);
        assert!(effective_parallelism(0, 1).is_err());
        assert!(effective_parallelism(1, 0).is_err());
    }

    #[test]
    fn prepared_reuse_is_limited_to_restorable_scenarios_and_checkpoint_eta_is_exact() {
        for scenario in [
            ScenarioKind::Get,
            ScenarioKind::Put,
            ScenarioKind::Mixed70_30,
            ScenarioKind::Mixed50_50,
            ScenarioKind::Mixed90_10,
            ScenarioKind::BulkLoad,
            ScenarioKind::RandomReads,
            ScenarioKind::SequentialReads,
            ScenarioKind::RandomWrites,
            ScenarioKind::Updates,
        ] {
            assert!(scenario_supports_prepared_reuse(scenario));
        }
        for scenario in [
            ScenarioKind::Eviction,
            ScenarioKind::Promotion,
            ScenarioKind::Delete,
            ScenarioKind::Ttl,
        ] {
            assert!(!scenario_supports_prepared_reuse(scenario));
        }

        let mut benchmark = config();
        assert!(reusable_preparation_active(&benchmark));
        benchmark.scenarios = vec![ScenarioKind::Ttl];
        assert!(!reusable_preparation_active(&benchmark));
        benchmark.scenarios = vec![ScenarioKind::Get];
        benchmark.reuse_prepared_dataset = false;
        assert!(!reusable_preparation_active(&benchmark));

        assert_eq!(
            estimate_remaining(Duration::from_secs(30), 1, 3),
            Some(Duration::from_secs(60))
        );
        assert_eq!(
            estimate_remaining(Duration::from_secs(30), 3, 3),
            Some(Duration::ZERO)
        );
        assert_eq!(estimate_remaining(Duration::from_secs(30), 0, 3), None);
    }

    #[test]
    fn checkpoint_is_atomic_and_prepared_dataset_validates_boundaries() {
        let temp = tempdir().expect("checkpoint tempdir");
        let path = temp.path().join("checkpoint.json");
        let benchmark = config();
        let machine = MachineProfile {
            hostname: String::from("test"),
            cpu_model: String::from("test"),
            host_logical_cpus: Some(8),
            host_physical_cores: Some(4),
            host_smt_enabled: Some(true),
            available_logical_cpus: 8,
            available_physical_cores: Some(4),
            available_smt_enabled: Some(true),
            ram_total_bytes: 8 * 1024 * 1024 * 1024,
            os: String::from("test"),
            kernel: String::from("test"),
            allocator: String::from("mimalloc"),
        };
        let runs = vec![run_result("test", 100.0, 10, 5.0)];

        write_benchmark_checkpoint(
            &path,
            &benchmark,
            &machine,
            &runs,
            3,
            Duration::from_secs(7),
        )
        .expect("write checkpoint");
        let checkpoint: serde_json::Value =
            serde_json::from_slice(std::fs::read(&path).expect("read checkpoint").as_slice())
                .expect("parse checkpoint");
        assert_eq!(checkpoint["schema_version"], 1);
        assert_eq!(checkpoint["status"], "running");
        assert_eq!(checkpoint["completed_cases"], 1);
        assert_eq!(checkpoint["total_cases"], 3);
        assert_eq!(checkpoint["elapsed_ms"], 7_000);
        assert!(!path.with_extension("json.tmp").exists());

        assert!(build_prepared_dataset(ScenarioKind::Get, 0, 1).is_err());
        assert!(build_prepared_dataset(ScenarioKind::Get, 1, 0).is_err());
        assert!(build_prepared_dataset(ScenarioKind::Mixed70_30, usize::MAX, 1).is_err());
    }

    #[tokio::test]
    async fn parallel_prefill_uses_all_connections_and_propagates_worker_failures() {
        let keys = Arc::new(build_keys("parallel-prefill", 32));
        let values = Arc::new(build_values(16, 8));
        let records = Arc::new(Mutex::new(BTreeMap::<Vec<u8>, Vec<u8>>::new()));
        let used_workers = Arc::new(Mutex::new(BTreeSet::<usize>::new()));
        let connections = (0..4)
            .map(|worker_id| {
                (
                    worker_id,
                    Box::new(ParallelMockConnection {
                        worker_id,
                        fail_set: false,
                        corrupt_get: false,
                        used_workers: Arc::clone(&used_workers),
                        records: Arc::clone(&records),
                    }) as Box<dyn EngineConnection>,
                )
            })
            .collect::<Vec<IndexedConnection>>();

        run_parallel_prefill_set(connections, Arc::clone(&keys), Arc::clone(&values))
            .await
            .expect("parallel prefill");
        assert_eq!(used_workers.lock().await.len(), 4);
        assert_eq!(records.lock().await.len(), keys.len());
        let verification_connections = (0..4)
            .map(|worker_id| {
                (
                    worker_id,
                    Box::new(ParallelMockConnection {
                        worker_id,
                        fail_set: false,
                        corrupt_get: false,
                        used_workers: Arc::clone(&used_workers),
                        records: Arc::clone(&records),
                    }) as Box<dyn EngineConnection>,
                )
            })
            .collect::<Vec<IndexedConnection>>();
        run_parallel_verification(
            verification_connections,
            Arc::clone(&keys),
            Arc::clone(&values),
            Arc::new((0..keys.len()).collect()),
            "parallel fixture",
        )
        .await
        .expect("parallel verification");

        let cleanup_connections = (0..4)
            .map(|worker_id| {
                (
                    worker_id,
                    Box::new(ParallelMockConnection {
                        worker_id,
                        fail_set: false,
                        corrupt_get: false,
                        used_workers: Arc::clone(&used_workers),
                        records: Arc::clone(&records),
                    }) as Box<dyn EngineConnection>,
                )
            })
            .collect::<Vec<IndexedConnection>>();
        run_parallel_delete_and_verify_missing(
            cleanup_connections,
            Arc::clone(&keys),
            Arc::new((0..keys.len()).collect()),
        )
        .await
        .expect("parallel restore");
        assert!(records.lock().await.is_empty());

        let failing_connections = (0..2)
            .map(|worker_id| {
                (
                    worker_id,
                    Box::new(ParallelMockConnection {
                        worker_id,
                        fail_set: worker_id == 0,
                        corrupt_get: false,
                        used_workers: Arc::clone(&used_workers),
                        records: Arc::clone(&records),
                    }) as Box<dyn EngineConnection>,
                )
            })
            .collect::<Vec<IndexedConnection>>();
        let set_failure = match run_parallel_prefill_set(
            failing_connections,
            Arc::clone(&keys),
            Arc::clone(&values),
        )
        .await
        {
            Ok(_) => panic!("parallel SET failure must propagate"),
            Err(error) => error,
        };
        assert!(set_failure.to_string().contains("parallel prefill SET"));

        let corrupt_connections = vec![(
            0,
            Box::new(ParallelMockConnection {
                worker_id: 0,
                fail_set: false,
                corrupt_get: true,
                used_workers,
                records,
            }) as Box<dyn EngineConnection>,
        )];
        assert!(
            run_parallel_verification(
                corrupt_connections,
                keys,
                values,
                Arc::new(vec![0]),
                "corrupt fixture",
            )
            .await
            .expect_err("parallel verification corruption must propagate")
            .to_string()
            .contains("corrupt fixture verification failed")
        );
    }

    fn summary_entry(engine: &str, ops: f64) -> SummaryEntry {
        SummaryEntry {
            engine: engine.to_string(),
            scenario: ScenarioKind::Mixed70_30,
            dataset_size: 16_384,
            value_size_bytes: 256,
            concurrency: 8,
            runs: 1,
            avg_ops_per_sec: ops,
            avg_ops_per_engine_core: ops,
            avg_ops_per_total_core: ops,
            avg_cycles_per_operation: None,
            avg_instructions_per_operation: None,
            avg_instructions_per_cycle: None,
            avg_context_switches_per_million_operations: 0.0,
            avg_user_cpu_time_percent: 0.0,
            avg_kernel_cpu_time_percent: 0.0,
            avg_branch_miss_percent: None,
            avg_l1d_miss_percent: None,
            avg_l2_miss_percent: None,
            avg_llc_miss_percent: None,
            avg_p99_us: 100.0,
            avg_cpu_percent: 10.0,
            avg_ram_bytes: 1_024.0,
            avg_iops: 5.0,
            stability_cv_ops: 0.0,
        }
    }

    fn run_result(engine: &str, ops: f64, p99: u64, cpu: f64) -> RunResult {
        RunResult {
            engine: engine.to_string(),
            engine_kind: EngineKind::UltraKvRam,
            engine_version: String::from("test"),
            protocol: String::from("test"),
            scenario: ScenarioKind::Mixed70_30,
            dataset_size: 16_384,
            value_size_bytes: 256,
            concurrency: 8,
            repeat_index: 0,
            case_sequence: 0,
            elapsed_ms: 1_000,
            successful_ops: ops as u64,
            failed_ops: 0,
            throughput_ops_per_sec: ops,
            latency_us: LatencyStats {
                p50: 10,
                p90: 20,
                p95: 30,
                p99,
                p99_9: p99,
                p99_99: p99,
                max: p99,
            },
            monitored_pid: None,
            monitored_cpu_affinity: String::new(),
            engine_runtime: None,
            load_generator_pid: None,
            load_generator_cpu_affinity: String::new(),
            disk_device: String::new(),
            memory_footprint: MemoryFootprint::default(),
            system: SystemStats {
                cpu_percent: cpu,
                ram_max_bytes: 1_073_741_824,
                ram_avg_bytes: 536_870_912,
                iops: 5.0,
                ..SystemStats::default()
            },
            load_generator_system: SystemStats::default(),
            engine_cpu_efficiency: CpuEfficiencyStats::default(),
            load_generator_cpu_efficiency: CpuEfficiencyStats::default(),
            engine_counters: EngineCounters::default(),
            workload: WorkloadMetrics::default(),
            storage: Default::default(),
            slow_operations: Vec::new(),
        }
    }

    #[test]
    fn methodology_records_oversubscription_protocol_and_ram_scope() {
        let machine = MachineProfile {
            hostname: String::from("test"),
            cpu_model: String::from("test"),
            host_logical_cpus: Some(8),
            host_physical_cores: Some(4),
            host_smt_enabled: Some(true),
            available_logical_cpus: 8,
            available_physical_cores: Some(4),
            available_smt_enabled: Some(true),
            ram_total_bytes: 16 * 1024 * 1024,
            os: String::from("test"),
            kernel: String::from("test"),
            allocator: String::from("mimalloc"),
        };

        let methodology = benchmark_methodology(&config(), &machine);

        assert!(!methodology.pipelining_enabled);
        assert_eq!(methodology.max_in_flight_per_connection, 1);
        assert!(methodology.concurrency_semantics.contains("N Tokio tasks"));
        assert!(methodology.oversubscription_scope.contains("[16]"));
        assert!(
            methodology
                .oversubscription_scope
                .contains("available to the load generator")
        );
        assert!(
            methodology
                .correctness_validation
                .contains("compared byte-for-byte")
        );
        assert!(
            methodology
                .correctness_validation
                .contains("abort the benchmark")
        );
        assert!(
            methodology
                .preparation_lifecycle
                .contains("one engine session")
        );
        assert!(methodology.observability_mode.contains("OTEL="));
        assert!(methodology.observability_mode.contains("metrics="));
        assert!(methodology.observability_mode.contains("logging="));
        assert!(methodology.observability_mode.contains("profiling="));
        assert!(methodology.observability_mode.contains("RUST_LOG="));
        assert!(methodology.storage_profile.contains("backend="));
        assert!(
            methodology
                .storage_profile
                .contains("adaptive_batch_min_ms=")
        );
        assert!(
            methodology
                .storage_profile
                .contains("buffered_storage_allowed=")
        );
        assert!(methodology.case_order.contains("cyclic engine rotation"));
        assert!(
            methodology
                .process_measurement
                .contains("excluding locally spawned")
        );
        assert!(methodology.cpu_affinity.contains("observed per-run"));
        assert!(
            methodology
                .comparison_scope
                .contains("configured UltraKV engines")
        );
        assert!(
            methodology
                .generalization_limits
                .iter()
                .any(|limit| limit.contains("raw values fit in host RAM"))
        );

        let mut shared_config = config();
        shared_config
            .engines
            .push(EngineKind::UltraKvRamSharedNothing);
        let shared_methodology = benchmark_methodology(&shared_config, &machine);
        assert!(
            shared_methodology
                .concurrency_semantics
                .contains("N*S persistent connections")
        );
        assert!(
            shared_methodology
                .generalization_limits
                .iter()
                .any(|limit| limit.contains("official opt-in RAM/HOT engine"))
        );
        assert!(
            shared_methodology
                .comparison_scope
                .contains("official UltraKV DashMap/hybrid")
        );

        let mut resp_config = config();
        resp_config.engines.push(EngineKind::RedisMemory);
        let resp_methodology = benchmark_methodology(&resp_config, &machine);
        assert!(
            resp_methodology
                .comparison_scope
                .contains("Native v2/Direct Binary versus Redis-compatible RESP")
        );
        assert!(
            resp_methodology
                .generalization_limits
                .iter()
                .any(|limit| limit.contains("do not certify storage-engine superiority"))
        );

        let mut remote_config = config();
        remote_config.concurrency_levels = vec![1, 2];
        remote_config.metrics_agents.ultrakv_ram_endpoint = Some(String::from("10.0.0.212:6410"));
        let remote_methodology = benchmark_methodology(&remote_config, &machine);
        assert!(
            remote_methodology
                .oversubscription_scope
                .contains("remote metrics endpoints run on separate hosts")
        );
        assert!(
            remote_methodology
                .oversubscription_scope
                .contains("do not share this client CPU budget")
        );
        assert!(
            !remote_methodology
                .oversubscription_scope
                .contains("still share this host CPU budget")
        );
        assert!(
            remote_methodology
                .cpu_affinity
                .contains("Cpus_allowed_list is recorded for both processes and is authoritative")
        );
        assert!(
            remote_methodology
                .cpu_affinity
                .contains("metrics endpoint reports UltraKV workers requested")
        );
        assert!(remote_methodology.cpu_affinity.contains("workers observed"));
        assert!(
            !remote_methodology
                .cpu_affinity
                .contains("engine worker affinity=")
        );
        assert!(
            remote_methodology
                .process_measurement
                .contains("on the engine VM")
        );

        remote_config.concurrency_levels = vec![16];
        let remote_oversubscribed = benchmark_methodology(&remote_config, &machine);
        assert!(
            remote_oversubscribed
                .oversubscription_scope
                .contains("client-side scheduler")
        );
        assert!(
            remote_oversubscribed
                .oversubscription_scope
                .contains("do not share this client CPU budget")
        );

        let mut out_of_core = config();
        out_of_core.datasets = vec![usize::MAX];
        out_of_core.value_sizes = vec![usize::MAX];
        let constrained_machine = MachineProfile {
            available_logical_cpus: 32,
            ram_total_bytes: 1,
            ..machine
        };
        let methodology = benchmark_methodology(&out_of_core, &constrained_machine);
        assert!(
            methodology
                .oversubscription_scope
                .contains("all configured")
        );
        assert!(
            !methodology
                .generalization_limits
                .iter()
                .any(|limit| limit.contains("raw values fit in host RAM"))
        );
    }

    #[test]
    fn balanced_engine_order_rotates_deterministically_without_losing_engines() {
        let engines = vec![
            EngineKind::UltraKvRam,
            EngineKind::UltraKvRamSharedNothing,
            EngineKind::RedisMemory,
        ];
        assert_eq!(
            ordered_engines(&engines, BenchmarkCaseOrder::Fixed, 7),
            engines
        );
        assert_eq!(
            ordered_engines(&engines, BenchmarkCaseOrder::Balanced, 0),
            engines
        );
        assert_eq!(
            ordered_engines(&engines, BenchmarkCaseOrder::Balanced, 1),
            vec![
                EngineKind::UltraKvRamSharedNothing,
                EngineKind::RedisMemory,
                EngineKind::UltraKvRam,
            ]
        );
        assert!(ordered_engines(&[], BenchmarkCaseOrder::Balanced, 1).is_empty());
    }

    #[test]
    fn cpu_set_comparison_uses_normalized_kernel_semantics() {
        assert!(cpu_sets_match("0-3,6", "6,0,1,2,3").expect("equivalent sets"));
        assert!(!cpu_sets_match("0-3", "0-2").expect("different sets"));
        assert!(cpu_sets_match("invalid", "0").is_err());
    }

    #[test]
    fn physical_core_detection_distinguishes_smt_siblings() {
        let cpu_info = "\
processor : 0
physical id : 0
core id : 0

processor : 1
physical id : 0
core id : 1

processor : 2
physical id : 0
core id : 0
";
        assert_eq!(parse_physical_core_count(cpu_info), Some(2));
        assert_eq!(parse_physical_core_count("model name : fixture"), None);
    }

    #[test]
    fn methodology_environment_values_reject_missing_and_blank_settings() {
        assert_eq!(
            environment_value_from(Ok("enabled".to_string()), "fallback"),
            "enabled"
        );
        assert_eq!(
            environment_value_from(Ok(" \t".to_string()), "fallback"),
            "fallback"
        );
        assert_eq!(
            environment_value_from(Err(std::env::VarError::NotPresent), "fallback"),
            "fallback"
        );
    }

    #[test]
    fn roots_endpoints_and_pids_are_selected_without_aliasing() {
        let temp = tempdir().expect("tempdir");
        let output = temp.path().join("output");
        let data = temp.path().join("data");
        std::fs::create_dir_all(&output).expect("output dir");
        std::fs::create_dir_all(&data).expect("data dir");

        ensure_distinct_roots(&output, &data).expect("distinct roots");
        assert!(ensure_distinct_roots(&output, &output).is_err());
        assert!(ensure_distinct_roots(Path::new("/missing/root"), &data).is_err());
        assert!(ensure_distinct_roots(&output, Path::new("/missing/root")).is_err());

        let config = config();
        assert_eq!(
            external_endpoint_for(&config, EngineKind::RedisMemory),
            Some("127.0.0.1:6379")
        );
        assert_eq!(
            external_endpoint_for(&config, EngineKind::RedisAof),
            Some("127.0.0.1:6383")
        );
        assert_eq!(
            external_endpoint_for(&config, EngineKind::Valkey),
            Some("127.0.0.1:6381")
        );
        assert_eq!(
            external_endpoint_for(&config, EngineKind::Dragonfly),
            Some("127.0.0.1:6382")
        );
        assert_eq!(external_endpoint_for(&config, EngineKind::UltraKvRam), None);
        assert_eq!(external_pid_for(&config, EngineKind::RedisAof), Some(104));
        assert_eq!(
            external_data_dir_for(&config, EngineKind::RedisAof),
            Some(Path::new("/tmp/redis-aof"))
        );
        assert_eq!(
            external_data_dir_for(&config, EngineKind::RedisMemory),
            None
        );
        assert_eq!(
            external_pid_for(&config, EngineKind::RedisMemory),
            Some(101)
        );
        assert_eq!(external_pid_for(&config, EngineKind::Valkey), Some(102));
        assert_eq!(external_pid_for(&config, EngineKind::Dragonfly), Some(103));
        assert_eq!(external_pid_for(&config, EngineKind::UltraKvRam), None);
    }

    #[tokio::test]
    async fn filesystem_case_context_and_worker_joins_preserve_typed_failures() {
        let temp = tempdir().expect("tempdir");
        let recursive = temp.path().join("recursive").join("nested");
        create_benchmark_directory(&recursive, "test")
            .await
            .expect("create recursive directory");
        std::fs::write(recursive.join("data"), b"value").expect("non-empty fixture");
        remove_benchmark_directory(&temp.path().join("recursive"), true, "recursive")
            .await
            .expect("remove recursive directory");

        let empty = temp.path().join("empty");
        create_benchmark_directory(&empty, "test")
            .await
            .expect("create empty directory");
        remove_benchmark_directory(&empty, false, "empty")
            .await
            .expect("remove empty directory");

        let occupied = temp.path().join("occupied");
        std::fs::write(&occupied, b"file").expect("occupied fixture");
        assert!(
            create_benchmark_directory(&occupied.join("child"), "blocked")
                .await
                .is_err()
        );
        assert!(
            remove_benchmark_directory(&temp.path().join("missing"), true, "missing")
                .await
                .is_err()
        );

        assert_eq!(
            benchmark_case_context::<u8>(Ok(7), EngineKind::UltraKvRam, ScenarioKind::Get)
                .expect("case success"),
            7
        );
        assert!(
            benchmark_case_context::<u8>(
                Err(anyhow::anyhow!("start failed")),
                EngineKind::UltraKvRam,
                ScenarioKind::Get,
            )
            .expect_err("case failure")
            .to_string()
            .contains("start engine UltraKV (RAM) for scenario get")
        );

        let successful = tokio::spawn(async {
            Ok(WorkerResult {
                histogram: Histogram::new(3).expect("histogram"),
                operation_count: 1,
                successful_ops: 1,
                failed_ops: 0,
                get_ops: 1,
                put_ops: 0,
                delete_ops: 0,
                logical_write_bytes: 0,
                slow_ops: Vec::new(),
            })
        });
        assert_eq!(
            collect_worker_results(vec![successful])
                .await
                .expect("worker success")
                .len(),
            1
        );

        let failed = tokio::spawn(async { Err(anyhow::anyhow!("worker failed")) });
        assert!(
            collect_worker_results(vec![failed])
                .await
                .expect_err("worker error")
                .to_string()
                .contains("worker failed")
        );
        let panicked = tokio::spawn(async {
            panic!("worker panic fixture");
            #[allow(unreachable_code)]
            Ok(WorkerResult {
                histogram: Histogram::new(3).expect("histogram"),
                operation_count: 0,
                successful_ops: 0,
                failed_ops: 0,
                get_ops: 0,
                put_ops: 0,
                delete_ops: 0,
                logical_write_bytes: 0,
                slow_ops: Vec::new(),
            })
        });
        assert!(
            collect_worker_results(vec![panicked])
                .await
                .expect_err("worker join error")
                .to_string()
                .contains("worker join failed")
        );

        report_engine_stop(Ok(()));
        report_engine_stop(Err(anyhow::anyhow!("stop failure fixture")));
        let (stop, handle) = start_optional_sampling(None);
        assert!(stop.is_none());
        assert!(handle.is_none());
        let sample = finish_optional_sampling(stop, handle).await;
        assert_eq!(sample.samples, 0);
    }

    #[test]
    fn machine_detection_helpers_cover_present_missing_and_malformed_sources() {
        let temp = tempdir().expect("tempdir");
        let text = temp.path().join("text");
        std::fs::write(&text, "present\n").expect("text fixture");
        assert_eq!(
            read_text_or(text.to_str().expect("UTF-8 path"), "fallback"),
            "present\n"
        );
        assert_eq!(
            read_text_or("/missing/ultrakv-file", "fallback"),
            "fallback"
        );

        assert_eq!(
            parse_cpu_model("processor: 0\nmodel name: Test CPU\n").as_deref(),
            Some("Test CPU")
        );
        assert_eq!(parse_cpu_model("processor: 0\nvendor_id: Test\n"), None);
        assert_eq!(parse_cpu_model("processor\n"), None);
        assert_eq!(parse_cpu_model("processor: 0\n"), None);
        assert_eq!(
            parse_ram_total_bytes("MemTotal: 2048 kB\n"),
            Some(2_097_152)
        );
        assert_eq!(parse_ram_total_bytes("MemTotal: invalid kB\n"), None);
        assert_eq!(parse_ram_total_bytes("MemFree: 1 kB\n"), None);
        assert_eq!(
            parse_os_name("NAME=Test\nPRETTY_NAME=\"Test OS\"\n").as_deref(),
            Some("Test OS")
        );
        assert_eq!(parse_os_name("NAME=Test\nVERSION=1\n"), None);
        assert_eq!(parse_os_name("NAME\n"), None);
        assert_eq!(parse_os_name("NAME=Test\n"), None);

        assert_eq!(
            command_stdout_or("printf", &["kernel\n"], "fallback"),
            "kernel"
        );
        assert_eq!(
            command_stdout_or("ultrakv-command-that-does-not-exist", &[], "fallback"),
            "fallback"
        );
        assert_eq!(
            command_stdout_or("sh", &["-c", "printf '\\377'"], "fallback"),
            "fallback"
        );

        assert_eq!(
            available_parallelism_or_one(Ok(std::num::NonZeroUsize::new(6).expect("non-zero"))),
            6
        );
        assert_eq!(
            available_parallelism_or_one(Err(std::io::Error::other("unavailable"))),
            1
        );
        assert_eq!(
            unix_time_ms(UNIX_EPOCH + Duration::from_millis(1_234)),
            1_234
        );
        assert_eq!(unix_time_ms(UNIX_EPOCH - Duration::from_millis(1)), 0);
        assert!(unix_time_ms(SystemTime::now()) > 0);

        let missing =
            machine_profile_from_sources(" host \n", "", "", "", "kernel".to_string(), &[0], 1);
        assert_eq!(missing.hostname, "host");
        assert_eq!(missing.cpu_model, "unknown-cpu");
        assert_eq!(missing.ram_total_bytes, 0);
        assert_eq!(missing.os, "unknown-os");
        assert_eq!(missing.kernel, "kernel");
        assert_eq!(missing.host_logical_cpus, None);
        assert_eq!(missing.host_physical_cores, None);
        assert_eq!(missing.host_smt_enabled, None);
        assert_eq!(missing.available_logical_cpus, 1);
        assert_eq!(missing.available_physical_cores, None);
        assert_eq!(missing.available_smt_enabled, None);

        let cpu_info = (0..8)
            .map(|processor| {
                format!(
                    "processor : {processor}\nphysical id : 0\ncore id : {}\nmodel name : Test CPU\n",
                    processor % 4
                )
            })
            .collect::<Vec<_>>()
            .join("\n");
        let isolated = machine_profile_from_sources(
            "host",
            &cpu_info,
            "MemTotal: 2048 kB\n",
            "PRETTY_NAME=\"Test OS\"\n",
            "kernel".to_string(),
            &[2, 3, 6, 7],
            4,
        );
        assert_eq!(isolated.host_physical_cores, Some(4));
        assert_eq!(isolated.host_logical_cpus, Some(8));
        assert_eq!(isolated.host_smt_enabled, Some(true));
        assert_eq!(isolated.available_physical_cores, Some(2));
        assert_eq!(isolated.available_logical_cpus, 4);
        assert_eq!(isolated.available_smt_enabled, Some(true));

        let quota_limited = machine_profile_from_sources(
            "host",
            &cpu_info,
            "",
            "",
            "kernel".to_string(),
            &[0, 1, 2, 3, 4, 5, 6, 7],
            4,
        );
        assert_eq!(quota_limited.available_logical_cpus, 4);
        assert_eq!(quota_limited.available_physical_cores, None);
        assert_eq!(quota_limited.available_smt_enabled, None);
    }

    #[test]
    fn generated_keys_values_and_empty_disk_sample_are_deterministic() {
        let keys = build_keys("read", 2);
        assert_eq!(keys, vec![b"bench:read:00000000", b"bench:read:00000001"]);

        let values = build_values(4, 2);
        assert_eq!(values, vec![vec![0, 17, 34, 51], vec![31, 48, 65, 82]]);
        assert!(build_values(0, 1)[0].is_empty());

        let disk = sample_diskstats("");
        assert_eq!(disk.read_ios, 0);
        assert_eq!(disk.write_ios, 0);
        assert_eq!(disk.read_bytes, 0);
        assert_eq!(disk.write_bytes, 0);

        assert!(validate_prefill_inputs(&[], &[vec![1]]).is_err());
        assert!(validate_prefill_inputs(&[vec![1]], &[]).is_err());
        assert!(validate_prefill_inputs(&[vec![1]], &[vec![2]]).is_ok());
        validate_get_result(Ok(Some(vec![1, 2, 3])), &[1, 2, 3]).expect("matching GET value");
        assert!(
            validate_get_result(Ok(None), &[1])
                .expect_err("missing GET value")
                .to_string()
                .contains("returned no value")
        );
        assert!(
            validate_get_result(Ok(Some(vec![2])), &[1])
                .expect_err("corrupt GET value")
                .to_string()
                .contains("content different")
        );
        assert!(
            validate_get_result(Err(anyhow::anyhow!("transport fixture")), &[1])
                .expect_err("GET transport failure")
                .to_string()
                .contains("transport failed")
        );

        let empty = Histogram::<u64>::new(3).expect("empty histogram");
        let empty_latency = latency_stats(&empty);
        assert_eq!(empty_latency.p50, 0);
        assert_eq!(empty_latency.p99, 0);
        assert_eq!(empty_latency.max, 0);
        let mut populated = Histogram::<u64>::new(3).expect("populated histogram");
        populated.record(10).expect("record latency");
        populated.record(100).expect("record latency");
        let latency = latency_stats(&populated);
        assert_eq!(latency.p50, 10);
        assert_eq!(latency.max, 100);
    }

    #[tokio::test]
    async fn worker_accounts_success_failure_and_slow_samples_by_operation() {
        let keys = build_keys("worker", 4);
        let values = build_values(8, 1);
        for (scenario, expected_operation) in [
            (ScenarioKind::Get, "get"),
            (ScenarioKind::Put, "set"),
            (ScenarioKind::Delete, "del"),
        ] {
            let mut connection = MockConnection {
                fail: false,
                get_value: Some(values[0].clone()),
            };
            let result = run_worker(
                &mut connection,
                0,
                ScenarioProfile::for_kind(scenario),
                Duration::from_millis(2),
                &keys,
                &keys,
                &values,
                0,
                4,
            )
            .await
            .expect("worker success");
            assert!(result.successful_ops > 0);
            assert_eq!(result.failed_ops, 0);
            assert!(result.slow_ops.iter().all(|op| {
                op.success && op.operation == expected_operation && op.error.is_none()
            }));
            if scenario == ScenarioKind::Put {
                assert_eq!(result.put_ops, result.successful_ops);
                assert_eq!(result.logical_write_bytes, result.put_ops * 8);
            }
        }

        let mut connection = MockConnection {
            fail: true,
            get_value: Some(values[0].clone()),
        };
        let result = run_worker(
            &mut connection,
            1,
            ScenarioProfile::for_kind(ScenarioKind::Put),
            Duration::from_millis(2),
            &keys,
            &keys,
            &values,
            0,
            3,
        )
        .await
        .expect("worker captures operation failures");
        assert!(result.failed_ops > 0);
        assert_eq!(result.successful_ops, 0);
        assert_eq!(result.slow_ops.len(), 3);
        assert!(
            result
                .slow_ops
                .iter()
                .all(|op| !op.success && op.error.is_some())
        );

        let mut connection = MockConnection {
            fail: true,
            get_value: Some(values[0].clone()),
        };
        let result = run_worker(
            &mut connection,
            2,
            ScenarioProfile::for_kind(ScenarioKind::Put),
            Duration::from_millis(1),
            &keys,
            &keys,
            &values,
            u64::MAX,
            1,
        )
        .await
        .expect("fast failures remain outside the slow sample set");
        assert!(result.failed_ops > 0);
        assert!(result.slow_ops.is_empty());
    }

    #[tokio::test]
    async fn pipelined_worker_counts_exact_responses_and_rejects_missing_get_values() {
        let keys = build_keys("pipeline-worker", 8);
        let values = build_values(8, 1);
        let input = PipelineWorkerInput {
            profile: ScenarioProfile::for_kind(ScenarioKind::Get),
            duration: Duration::from_millis(2),
            read_keys: &keys,
            write_keys: &keys,
            values: &values,
            slow_op_threshold_us: 0,
            slow_op_max_samples: 4,
        };
        let mut connection = MockConnection {
            fail: false,
            get_value: Some(values[0].clone()),
        };
        let result = run_pipelined_worker(&mut connection, 0, input, 4)
            .await
            .expect("pipelined worker success");
        assert!(result.successful_ops > 0);
        assert_eq!(result.successful_ops, result.get_ops);
        assert_eq!(result.failed_ops, 0);
        assert!(
            result
                .slow_ops
                .iter()
                .all(|sample| sample.operation == "get")
        );

        let missing_input = PipelineWorkerInput {
            profile: ScenarioProfile::for_kind(ScenarioKind::Get),
            duration: Duration::from_millis(1),
            read_keys: &keys,
            write_keys: &keys,
            values: &values,
            slow_op_threshold_us: 0,
            slow_op_max_samples: 1,
        };
        let mut missing = MockConnection {
            fail: false,
            get_value: None,
        };
        assert!(
            run_pipelined_worker(&mut missing, 0, missing_input, 2)
                .await
                .expect_err("missing pipelined GET must fail")
                .to_string()
                .contains("GET pipeline missed key")
        );
    }

    #[tokio::test]
    async fn post_write_verification_reconstructs_acknowledged_deterministic_values()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp = tempdir()?;
        let engine = start_engine(
            EngineKind::UltraKvRam,
            temp.path(),
            None,
            None,
            ScenarioKind::Put,
            2,
        )
        .await?;
        let keys = Arc::new(build_keys("write", 2));
        let values = Arc::new(build_values(8, 2));
        let profile = ScenarioProfile::for_kind(ScenarioKind::Put);
        let worker = WorkerResult {
            histogram: Histogram::new(3)?,
            operation_count: 1,
            successful_ops: 1,
            failed_ops: 0,
            get_ops: 0,
            put_ops: 1,
            delete_ops: 0,
            logical_write_bytes: 8,
            slow_ops: Vec::new(),
        };

        let mut connection = engine.connect().await?;
        connection.set(&keys[0], &values[0], None).await?;
        verify_measured_writes(
            &engine,
            profile,
            Arc::clone(&keys),
            Arc::clone(&values),
            std::slice::from_ref(&worker),
            2,
            None,
        )
        .await?;

        connection.set(&keys[0], b"corrupt", None).await?;
        assert!(
            verify_measured_writes(
                &engine,
                profile,
                Arc::clone(&keys),
                Arc::clone(&values),
                std::slice::from_ref(&worker),
                2,
                None,
            )
            .await
            .expect_err("corrupt acknowledged write must fail verification")
            .to_string()
            .contains("post-measurement verification failed")
        );

        let failed_worker = WorkerResult {
            failed_ops: 1,
            ..worker
        };
        assert!(
            verify_measured_writes(
                &engine,
                profile,
                Arc::clone(&keys),
                Arc::clone(&values),
                std::slice::from_ref(&failed_worker),
                2,
                None,
            )
            .await
            .expect_err("failed measured operation must reject the case")
            .to_string()
            .contains("failed measured operations")
        );
        engine.stop().await?;
        Ok(())
    }

    #[tokio::test]
    async fn worker_aborts_get_on_missing_corrupt_and_transport_failed_values() {
        let keys = build_keys("worker", 1);
        let values = build_values(8, 1);
        for (mut connection, expected_error) in [
            (
                MockConnection {
                    fail: false,
                    get_value: None,
                },
                "returned no value",
            ),
            (
                MockConnection {
                    fail: false,
                    get_value: Some(vec![0; 7]),
                },
                "content different",
            ),
            (
                MockConnection {
                    fail: true,
                    get_value: Some(values[0].clone()),
                },
                "transport failed",
            ),
        ] {
            let error = run_worker(
                &mut connection,
                0,
                ScenarioProfile::for_kind(ScenarioKind::Get),
                Duration::from_millis(2),
                &keys,
                &keys,
                &values,
                u64::MAX,
                1,
            )
            .await
            .expect_err("invalid GET must abort the worker");
            assert!(
                error.to_string().contains(expected_error),
                "unexpected error: {error}"
            );
        }
    }

    #[test]
    fn counter_window_subtracts_monotonic_values_and_keeps_final_gauges() {
        let before = EngineCounters {
            cache_hits: 10,
            bytes_written: 100,
            wal_flush_count: 3,
            segment_count: 2,
            segment_total_bytes: 1_024,
            cache_items: 7,
            ..EngineCounters::default()
        };
        let after = EngineCounters {
            cache_hits: 16,
            bytes_written: 356,
            disk_queue_depth_max: 4,
            wal_flush_count: 5,
            wal_pending_writes: 1,
            segment_count: 3,
            segment_total_bytes: 2_048,
            cache_items: 9,
            disk_items: 4,
            items: 12,
            ..EngineCounters::default()
        };

        let window = subtract_counters(before, after);

        assert_eq!(window.cache_hits, 6);
        assert_eq!(window.bytes_written, 256);
        assert_eq!(window.wal_flush_count, 2);
        assert_eq!(window.disk_queue_depth_max, 4);
        assert_eq!(window.wal_pending_writes, 1);
        assert_eq!(window.segment_count, 3);
        assert_eq!(window.segment_total_bytes, 2_048);
        assert_eq!(window.cache_items, 9);
        assert_eq!(window.disk_items, 4);
        assert_eq!(window.items, 12);
    }

    #[test]
    fn storage_metrics_are_derived_from_the_measurement_window() {
        let counters = EngineCounters {
            cache_hits: 90,
            cache_misses: 10,
            evictions: 5,
            promotions: 4,
            disk_reads: 8,
            bytes_read: 2_048,
            bytes_written: 4_096,
            disk_queue_depth_max: 3,
            wal_flush_count: 4,
            wal_flush_time_total_us: 100,
            segment_count: 2,
            segment_total_bytes: 8_192,
            promotion_latency_count: 2,
            promotion_latency_total_us: 30,
            eviction_latency_count: 5,
            eviction_latency_total_us: 100,
            ..EngineCounters::default()
        };
        let workload = WorkloadMetrics {
            put_ops: 20,
            logical_write_bytes: 2_048,
            ..WorkloadMetrics::default()
        };

        let storage = build_storage_metrics(&counters, &workload);

        assert!((storage.cache_hit_ratio - 0.9).abs() < f64::EPSILON);
        assert!((storage.promotion_ratio - 0.5).abs() < f64::EPSILON);
        assert!((storage.eviction_ratio - 0.25).abs() < f64::EPSILON);
        assert!((storage.wal_flush_time_us - 25.0).abs() < f64::EPSILON);
        assert_eq!(storage.average_segment_size_bytes, 4_096);
        assert!((storage.promotion_latency_us - 15.0).abs() < f64::EPSILON);
        assert!((storage.eviction_latency_us - 20.0).abs() < f64::EPSILON);
        assert!((storage.write_amplification - 2.0).abs() < f64::EPSILON);
    }

    #[test]
    fn zero_denominators_and_counter_resets_are_safe() {
        assert_eq!(ratio_or_zero(1, 0), 0.0);
        assert_eq!(ratio_or_zero(3, 2), 1.5);

        let window = subtract_counters(
            EngineCounters {
                cache_hits: 9,
                bytes_written: 10,
                ..EngineCounters::default()
            },
            EngineCounters {
                cache_hits: 2,
                bytes_written: 3,
                ..EngineCounters::default()
            },
        );
        assert_eq!(window.cache_hits, 0);
        assert_eq!(window.bytes_written, 0);

        let storage =
            build_storage_metrics(&EngineCounters::default(), &WorkloadMetrics::default());
        assert_eq!(storage.cache_hit_ratio, 0.0);
        assert_eq!(storage.average_segment_size_bytes, 0);
        assert_eq!(storage.write_amplification, 0.0);
    }

    #[test]
    fn memory_footprint_and_cpu_efficiency_are_derived_without_underflow() {
        let footprint = build_memory_footprint(1_000, 1_256, 2);
        assert_eq!(footprint.incremental_rss_bytes, 256);
        assert_eq!(footprint.incremental_bytes_per_key, 128.0);
        assert_eq!(
            build_memory_footprint(2_000, 1_000, 0),
            MemoryFootprint {
                empty_rss_bytes: 2_000,
                loaded_rss_bytes: 1_000,
                incremental_rss_bytes: 0,
                loaded_keys: 0,
                incremental_bytes_per_key: 0.0,
            }
        );

        let mut run = run_result("engine", 50_000.0, 100, 25.0);
        run.system.cpu_core_equivalents = 2.0;
        run.load_generator_system.cpu_core_equivalents = 0.5;
        run.engine_cpu_efficiency.cycles_per_operation = Some(50.0);
        run.engine_cpu_efficiency.instructions_per_operation = Some(100.0);
        run.engine_cpu_efficiency.instructions_per_cycle = Some(2.0);
        run.engine_cpu_efficiency
            .context_switches_per_million_operations = 12.0;
        run.engine_cpu_efficiency.user_cpu_time_percent = 75.0;
        run.engine_cpu_efficiency.kernel_cpu_time_percent = 25.0;
        run.engine_cpu_efficiency.branch_miss_percent = Some(1.0);
        run.engine_cpu_efficiency.l1d_miss_percent = Some(2.0);
        run.engine_cpu_efficiency.l2_miss_percent = Some(3.0);
        run.engine_cpu_efficiency.llc_miss_percent = Some(4.0);
        let summary = build_summary(&[run]);
        assert_eq!(summary.entries[0].avg_ops_per_engine_core, 25_000.0);
        assert_eq!(summary.entries[0].avg_ops_per_total_core, 20_000.0);
        assert_eq!(summary.entries[0].avg_cycles_per_operation, Some(50.0));
        assert_eq!(summary.entries[0].avg_instructions_per_cycle, Some(2.0));
        assert_eq!(
            summary.entries[0].avg_context_switches_per_million_operations,
            12.0
        );
        assert_eq!(summary.entries[0].avg_llc_miss_percent, Some(4.0));
    }

    #[test]
    fn summary_winners_and_analysis_preserve_variance_and_bottlenecks() {
        let mut first = run_result("UltraKV", 100.0, 60_000, 90.0);
        let mut repeat = run_result("UltraKV", 200.0, 60_000, 90.0);
        repeat.repeat_index = 1;
        let redis = run_result("Redis", 50.0, 100, 10.0);

        let summary = build_summary(&[first.clone(), repeat, redis]);
        assert_eq!(summary.entries.len(), 2);
        assert_eq!(summary.winners.len(), 1);
        assert_eq!(summary.winners[0].winner_engine, "UltraKV");
        assert_eq!(summary.winners[0].second_engine, "Redis");
        assert!((summary.winners[0].diff_percent - 200.0).abs() < f64::EPSILON);

        let ultrakv = summary
            .entries
            .iter()
            .find(|entry| entry.engine == "UltraKV")
            .expect("UltraKV summary");
        assert_eq!(ultrakv.runs, 2);
        assert!((ultrakv.avg_ops_per_sec - 150.0).abs() < f64::EPSILON);
        assert!(ultrakv.stability_cv_ops > 0.3);

        let analysis = build_analysis(&summary);
        assert_eq!(analysis.winners.len(), 1);
        assert!(
            analysis
                .bottlenecks
                .iter()
                .any(|line| line.contains("CPU saturation"))
        );
        assert!(
            analysis
                .bottlenecks
                .iter()
                .any(|line| line.contains("throughput instability"))
        );
        assert!(
            analysis
                .bottlenecks
                .iter()
                .any(|line| line.contains("tail-latency high"))
        );
        assert!(
            analysis
                .recommendations
                .iter()
                .any(|line| line.contains("RAM footprint"))
        );

        first.throughput_ops_per_sec = 0.0;
        let zero_summary = build_summary(&[first]);
        assert_eq!(zero_summary.entries[0].stability_cv_ops, 0.0);
        assert!(zero_summary.winners.is_empty());
        let no_ram_analysis = build_analysis(&SummaryReport {
            entries: vec![SummaryEntry {
                avg_ram_bytes: 0.0,
                ..summary_entry("no-ram", 1.0)
            }],
            winners: Vec::new(),
        });
        assert!(
            no_ram_analysis
                .recommendations
                .iter()
                .all(|line| !line.contains("RAM footprint"))
        );

        let entries = vec![summary_entry("winner", 10.0), summary_entry("zero", 0.0)];
        let zero_second = super::build_winners(&entries);
        assert_eq!(zero_second[0].diff_percent, 0.0);

        let mut second_group_a = summary_entry("a", 5.0);
        second_group_a.dataset_size = 32_768;
        let mut second_group_b = summary_entry("b", 4.0);
        second_group_b.dataset_size = 32_768;
        let ordered = super::build_winners(&[
            second_group_b,
            summary_entry("first-b", 8.0),
            second_group_a,
            summary_entry("first-a", 9.0),
        ]);
        assert_eq!(ordered.len(), 2);
        assert!(ordered[0].dataset_size < ordered[1].dataset_size);
    }

    #[test]
    fn graph_generation_validates_inputs_and_writes_all_views() {
        let temp = tempdir().expect("tempdir");
        let graph_dir = temp.path().join("graphs");
        std::fs::create_dir_all(&graph_dir).expect("graph dir");
        let summary = SummaryReport {
            entries: vec![
                SummaryEntry {
                    concurrency: 8,
                    ..summary_entry("UltraKV", 100.0)
                },
                SummaryEntry {
                    concurrency: 1,
                    avg_ops_per_sec: 25.0,
                    ..summary_entry("UltraKV", 25.0)
                },
                SummaryEntry {
                    concurrency: 16,
                    avg_ops_per_sec: 125.0,
                    ..summary_entry("UltraKV", 125.0)
                },
                SummaryEntry {
                    scenario: ScenarioKind::Put,
                    concurrency: 1,
                    avg_ops_per_sec: 20.0,
                    ..summary_entry("UltraKV", 20.0)
                },
                SummaryEntry {
                    scenario: ScenarioKind::Put,
                    concurrency: 8,
                    avg_ops_per_sec: 80.0,
                    ..summary_entry("UltraKV", 80.0)
                },
                SummaryEntry {
                    dataset_size: 32_768,
                    ..summary_entry("ignored", 1.0)
                },
                SummaryEntry {
                    value_size_bytes: 512,
                    ..summary_entry("wrong-value-size", 1.0)
                },
            ],
            winners: Vec::new(),
        };

        let paths = generate_graphs(
            &summary,
            &[
                ScenarioKind::Mixed70_30,
                ScenarioKind::Put,
                ScenarioKind::Put,
            ],
            &[16_384],
            &[256],
            &graph_dir,
        )
        .expect("generate graph set");
        assert_eq!(paths.len(), 12);
        assert_eq!(paths.iter().collect::<BTreeSet<_>>().len(), 12);
        assert!(paths.iter().all(|path| Path::new(path).is_file()));
        assert!(
            paths
                .iter()
                .any(|path| path.ends_with("throughput_mixed_70_30_ds16384_v256.svg"))
        );
        assert!(
            paths
                .iter()
                .any(|path| path.ends_with("throughput_put_ds16384_v256.svg"))
        );
        assert!(generate_graphs(&summary, &[], &[16_384], &[256], &graph_dir).is_err());
        assert!(
            generate_graphs(
                &summary,
                &[ScenarioKind::Mixed70_30],
                &[],
                &[256],
                &graph_dir
            )
            .is_err()
        );
        assert!(
            generate_graphs(
                &summary,
                &[ScenarioKind::Mixed70_30],
                &[16_384],
                &[],
                &graph_dir
            )
            .is_err()
        );
        assert!(
            generate_graphs(
                &SummaryReport {
                    entries: Vec::new(),
                    winners: Vec::new(),
                },
                &[ScenarioKind::Mixed70_30],
                &[16_384],
                &[256],
                &graph_dir
            )
            .is_err()
        );
        assert!(
            generate_graphs(
                &summary,
                &[ScenarioKind::Mixed70_30],
                &[65_536],
                &[256],
                &graph_dir
            )
            .is_err()
        );

        let blocked = temp.path().join("blocked");
        std::fs::write(&blocked, b"not a directory").expect("blocked graph destination");
        assert!(
            generate_graphs(
                &summary,
                &[ScenarioKind::Mixed70_30],
                &[16_384],
                &[256],
                &blocked
            )
            .is_err()
        );
    }

    #[tokio::test]
    async fn benchmark_run_executes_the_complete_unit_target_lifecycle()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp = tempdir()?;
        let data_root = temp.path().join("data");
        let output_root = temp.path().join("reports");
        std::fs::create_dir_all(&data_root)?;
        std::fs::create_dir_all(&output_root)?;

        run(&[
            "--engines".into(),
            "ultrakv_ram".into(),
            "--ultrakv-ram-local".into(),
            "--scenarios".into(),
            "mixed".into(),
            "--dataset".into(),
            "2".into(),
            "--value-size".into(),
            "8".into(),
            "--concurrency".into(),
            "2".into(),
            "--warmup-secs".into(),
            "1".into(),
            "--duration-secs".into(),
            "1".into(),
            "--repeats".into(),
            "2".into(),
            "--slow-op-threshold-ms".into(),
            "1".into(),
            "--slow-op-max-samples".into(),
            "1".into(),
            "--data-root".into(),
            data_root.to_string_lossy().into_owned(),
            "--output".into(),
            output_root.to_string_lossy().into_owned(),
        ])
        .await?;

        let report_dir = std::fs::read_dir(&output_root)?
            .next()
            .transpose()?
            .expect("unit target report directory")
            .path();
        assert!(report_dir.join("report.json").is_file());
        assert!(!report_dir.join("checkpoint.json").exists());
        let report: serde_json::Value =
            serde_json::from_slice(std::fs::read(report_dir.join("report.json"))?.as_slice())?;
        assert_eq!(report["schema_version"], 13);
        assert_eq!(report["runs"].as_array().map(Vec::len), Some(2));
        assert!(
            report["methodology"]["preparation_lifecycle"]
                .as_str()
                .is_some_and(|value| value.contains("one engine session"))
        );
        assert_eq!(std::fs::read_dir(&data_root)?.count(), 0);

        let failing_data_root = temp.path().join("failing-data");
        let failing_output_root = temp.path().join("failing-reports");
        std::fs::create_dir_all(&failing_data_root)?;
        std::fs::create_dir_all(&failing_output_root)?;
        let failure = run(&[
            "--engines".into(),
            "redis_memory".into(),
            "--scenarios".into(),
            "get".into(),
            "--dataset".into(),
            "1".into(),
            "--value-size".into(),
            "1".into(),
            "--concurrency".into(),
            "1".into(),
            "--duration-secs".into(),
            "1".into(),
            "--warmup-secs".into(),
            "0".into(),
            "--repeats".into(),
            "1".into(),
            "--data-root".into(),
            failing_data_root.to_string_lossy().into_owned(),
            "--redis-endpoint".into(),
            "127.0.0.1:1".into(),
            "--redis-pid".into(),
            std::process::id().to_string(),
            "--output".into(),
            failing_output_root.to_string_lossy().into_owned(),
        ])
        .await
        .expect_err("unavailable external Redis");
        assert!(failure.to_string().contains("start engine Redis (Memory)"));
        Ok(())
    }

    #[tokio::test]
    async fn benchmark_run_propagates_every_orchestration_stage_failure()
    -> Result<(), Box<dyn std::error::Error>> {
        for stage in [
            BenchmarkStage::OutputDirectory,
            BenchmarkStage::DataDirectory,
            BenchmarkStage::DistinctRoots,
            BenchmarkStage::MachineProfile,
            BenchmarkStage::CaseDirectory,
            BenchmarkStage::CaseResult,
            BenchmarkStage::CaseCleanup,
            BenchmarkStage::Checkpoint,
            BenchmarkStage::DataCleanup,
            BenchmarkStage::Graphs,
            BenchmarkStage::JsonReport,
            BenchmarkStage::CsvReport,
            BenchmarkStage::MarkdownReport,
            BenchmarkStage::HtmlReport,
        ] {
            let temp = tempdir()?;
            let error = run_with_faults(
                &[
                    "--engines".into(),
                    "ultrakv_ram".into(),
                    "--ultrakv-ram-local".into(),
                    "--scenarios".into(),
                    "get".into(),
                    "--dataset".into(),
                    "1".into(),
                    "--value-size".into(),
                    "1".into(),
                    "--concurrency".into(),
                    "1".into(),
                    "--warmup-secs".into(),
                    "0".into(),
                    "--duration-secs".into(),
                    "1".into(),
                    "--repeats".into(),
                    "1".into(),
                    "--data-root".into(),
                    temp.path().join("data").to_string_lossy().into_owned(),
                    "--output".into(),
                    temp.path().join("reports").to_string_lossy().into_owned(),
                ],
                &InjectedBenchmarkFault(stage),
            )
            .await
            .expect_err("injected benchmark stage must propagate");
            assert!(
                error.to_string().contains(&format!("{stage:?}")),
                "unexpected {stage:?} error: {error}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn benchmark_case_and_worker_boundaries_propagate_every_stage_failure()
    -> Result<(), Box<dyn std::error::Error>> {
        assert!(
            NoBenchmarkFaults
                .resolve::<()>(
                    BenchmarkStage::CaseReset,
                    Err(anyhow::anyhow!("underlying benchmark failure")),
                )
                .is_err()
        );
        let temp = tempdir()?;
        let case_root = temp.path().join("case");
        std::fs::create_dir_all(&case_root)?;
        let started = start_engine(
            EngineKind::UltraKvRam,
            &case_root,
            None,
            None,
            ScenarioKind::Get,
            1,
        )
        .await?;

        for stage in [
            BenchmarkStage::CaseReset,
            BenchmarkStage::Prefill,
            BenchmarkStage::WarmupWorkers,
            BenchmarkStage::CountersBefore,
            BenchmarkStage::ProcessBefore,
            BenchmarkStage::MeasureWorkers,
            BenchmarkStage::ProcessAfter,
            BenchmarkStage::CountersAfter,
            BenchmarkStage::PostWriteVerify,
            BenchmarkStage::ScenarioHistogram,
            BenchmarkStage::MergeHistogram,
        ] {
            let result = run_single_case_with_faults(
                &started,
                ScenarioKind::Get,
                1,
                1,
                1,
                0,
                0,
                u64::from(stage == BenchmarkStage::WarmupWorkers),
                0,
                1,
                1,
                &InjectedBenchmarkFault(stage),
            )
            .await;
            assert!(
                result
                    .expect_err("injected case stage must propagate")
                    .to_string()
                    .contains(&format!("{stage:?}"))
            );
        }

        let keys = Arc::new(build_keys("fault", 1));
        let values = Arc::new(build_values(1, 1));
        let connect_error = execute_workers_with_faults(
            &started,
            ScenarioProfile::for_kind(ScenarioKind::Get),
            1,
            Duration::ZERO,
            Arc::clone(&keys),
            Arc::clone(&keys),
            Arc::clone(&values),
            1,
            1,
            1,
            &InjectedBenchmarkFault(BenchmarkStage::WorkerConnect),
        )
        .await
        .expect_err("worker connect stage must propagate");
        assert!(connect_error.to_string().contains("WorkerConnect"));

        for stage in [
            BenchmarkStage::PrefillValidate,
            BenchmarkStage::PrefillConnect,
            BenchmarkStage::PrefillSet,
            BenchmarkStage::PrefillVerify,
        ] {
            let error = prefill_dataset_with_faults(
                &started,
                keys.as_slice(),
                values.as_slice(),
                &InjectedBenchmarkFault(stage),
            )
            .await
            .expect_err("prefill stage must propagate");
            assert!(error.to_string().contains(&format!("{stage:?}")));
        }

        for stage in [
            BenchmarkStage::WorkerHistogram,
            BenchmarkStage::WorkerRecord,
        ] {
            let mut connection = MockConnection {
                fail: false,
                get_value: Some(values[0].clone()),
            };
            let error = run_worker_with_faults(
                &mut connection,
                0,
                ScenarioProfile::for_kind(ScenarioKind::Get),
                if stage == BenchmarkStage::WorkerRecord {
                    Duration::from_millis(1)
                } else {
                    Duration::ZERO
                },
                keys.as_slice(),
                keys.as_slice(),
                values.as_slice(),
                1,
                1,
                &InjectedBenchmarkFault(stage),
            )
            .await
            .expect_err("worker stage must propagate");
            assert!(error.to_string().contains(&format!("{stage:?}")));
        }

        started.stop().await?;
        Ok(())
    }

    #[test]
    fn machine_profile_and_clock_are_available_for_reproducibility() {
        let profile = detect_machine_profile().expect("machine profile");
        assert!(!profile.hostname.is_empty());
        assert!(!profile.cpu_model.is_empty());
        assert!(profile.available_logical_cpus > 0);
        if let (Some(physical), Some(logical), Some(smt)) = (
            profile.host_physical_cores,
            profile.host_logical_cpus,
            profile.host_smt_enabled,
        ) {
            assert!(physical <= logical);
            assert_eq!(smt, physical < logical);
        }
        if let Some(physical) = profile.available_physical_cores {
            assert!(physical <= profile.available_logical_cpus);
            assert_eq!(
                profile.available_smt_enabled,
                Some(physical < profile.available_logical_cpus)
            );
        } else {
            assert_eq!(profile.available_smt_enabled, None);
        }
        assert!(profile.ram_total_bytes > 0);
        assert!(!profile.os.is_empty());
        assert!(!profile.kernel.is_empty());
        assert_eq!(profile.allocator, "mimalloc");
        assert!(now_unix_ms() > 1_500_000_000_000);
    }
}
