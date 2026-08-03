pub mod csv;
pub mod html;
pub mod json;
pub mod markdown;

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]
    use std::fs;
    use std::io::{self, Write};

    use crate::benchmark_framework::model::{
        AnalysisReport, ArtifactPaths, BenchmarkCaseOrder, BenchmarkConfig, BenchmarkMethodology,
        BenchmarkReport, CpuEfficiencyStats, EngineCounters, EngineKind, HardwareCounterMode,
        HardwareCounterStatus, LatencyStats, MachineProfile, MemoryFootprint, RunResult,
        ScenarioKind, StorageMetrics, SummaryEntry, SummaryReport, SystemStats, WinnerEntry,
        WorkloadMetrics,
    };
    use crate::shared::cpu::{RuntimeCpuTopologyMode, RuntimeTopology};

    use super::{csv, html, json, markdown};

    #[test]
    fn every_report_format_contains_the_detailed_measurement() {
        let temp = tempfile::tempdir().expect("temporary report directory");
        let report = sample_report();
        let csv_path = temp.path().join("report.csv");
        let html_path = temp.path().join("report.html");
        let json_path = temp.path().join("report.json");
        let markdown_path = temp.path().join("report.md");

        csv::write_csv(&report, &csv_path).expect("CSV report");
        html::write_html(&report, &html_path).expect("HTML report");
        json::write_json(&report, &json_path).expect("JSON report");
        markdown::write_markdown(&report, &markdown_path).expect("Markdown report");

        let csv = fs::read_to_string(csv_path).expect("read CSV");
        assert!(csv.contains("logical_write_bytes"));
        assert!(csv.contains("write_amplification"));
        assert!(csv.contains("incremental_bytes_per_key"));
        assert!(csv.contains("ops_per_engine_core"));
        assert!(csv.contains("engine_cycles_per_operation"));
        assert!(csv.contains("generator_llc_miss_percent"));
        assert!(csv.contains("runtime_workers_created"));
        assert!(csv.contains("engine_total_process_thread_count_start"));
        assert!(csv.contains("machine_host_logical_cpus"));
        assert!(csv.contains("generator_available_logical_cpus"));
        assert!(csv.contains(",4,8,true,2,4,true,"));

        let html = fs::read_to_string(html_path).expect("read HTML");
        assert!(html.contains("<tbody><tr><td>get</td><td>16</td>"));
        assert!(html.contains("UltraKV (Hybrid) 0.1.0 (Native v2/Direct Binary)"));
        assert!(html.contains("Engine And Storage Metrics"));
        assert!(html.contains("Runtime And Scheduler Diagnostics"));
        assert!(html.contains("Engine Runtime Configuration"));
        assert!(html.contains("Tokio workers created"));
        assert!(html.contains("Memory Footprint"));
        assert!(html.contains("CPU Efficiency Summary"));
        assert!(html.contains("Per-Run Hardware Counters"));
        assert!(html.contains("0-3"));
        assert!(html.contains(
            "Machine host: test-host / CPU test-cpu / 4 physical cores / 8 logical CPUs / SMT true"
        ));
        assert!(html.contains(
            "Load-generator CPU availability: 2 physical cores / 4 logical CPUs / SMT true"
        ));
        assert!(
            html.contains(
                "metrics=false; logging=false; OTEL=false; profiling=false; RUST_LOG=info"
            )
        );

        let json = fs::read_to_string(json_path).expect("read JSON");
        assert!(json.contains("\"schema_version\": 13"));
        assert!(json.contains("\"host_logical_cpus\": 8"));
        assert!(json.contains("\"available_logical_cpus\": 4"));
        assert!(json.contains("\"workers_created\": 3"));
        assert!(json.contains("\"cycles_per_operation\": 100.0"));
        assert!(json.contains("\"write_amplification\": 2.0"));
        assert!(json.contains("\"load_generator_system\""));
        assert!(json.contains("\"incremental_bytes_per_key\": 64.0"));

        let markdown = fs::read_to_string(markdown_path).expect("read Markdown");
        assert!(markdown.contains("## Engine And Storage Metrics"));
        assert!(markdown.contains("| 0 | UltraKV (Hybrid) | get | 2 | 0 |"));
        assert!(markdown.contains("## Runtime And Scheduler Diagnostics"));
        assert!(markdown.contains("## Engine Runtime Configuration"));
        assert!(markdown.contains("Engine total process threads"));
        assert!(markdown.contains("## Memory Footprint"));
        assert!(markdown.contains("## CPU Efficiency Summary"));
        assert!(markdown.contains("## Per-Run Hardware Counters"));
        assert!(markdown.contains("Machine host: `test-host`; CPU: `test-cpu`; physical cores: `4`; logical CPUs: `8`; SMT: `true`"));
        assert!(markdown.contains(
            "Load-generator CPU availability: physical cores: `2`; logical CPUs: `4`; SMT: `true`"
        ));
        assert!(markdown.contains("- constrained disk"));
        assert!(markdown.contains("- inspect tail latency"));
        assert!(
            markdown.contains(
                "metrics=false; logging=false; OTEL=false; profiling=false; RUST_LOG=info"
            )
        );
        assert!(markdown.contains("graph.svg"));
        assert!(markdown.contains("(graphs/graph.svg)"));
        assert!(html.contains("<h3>graph.svg</h3>"));
        assert!(html.contains("<img src=\"graphs/graph.svg\""));
    }

    #[test]
    fn every_report_format_propagates_an_unwritable_destination() {
        let temp = tempfile::tempdir().expect("temporary report directory");
        let missing = temp.path().join("missing");
        let report = sample_report();

        assert!(csv::write_csv(&report, &missing.join("report.csv")).is_err());
        assert!(html::write_html(&report, &missing.join("report.html")).is_err());
        assert!(json::write_json(&report, &missing.join("report.json")).is_err());
        assert!(markdown::write_markdown(&report, &missing.join("report.md")).is_err());

        #[cfg(unix)]
        assert!(csv::write_csv(&report, std::path::Path::new("/dev/full")).is_err());

        let mut header_only = report.clone();
        header_only.runs.clear();
        let mut header = Vec::new();
        csv::write_csv_to_writer(&header_only, &mut header).expect("header fixture");
        let mut fail_during_row = FailAfter {
            remaining: header.len() + 1,
        };
        assert!(csv::write_csv_to_writer(&report, &mut fail_during_row).is_err());

        for fail_on_flush in [1, 2] {
            let mut destination = FailOnFlush {
                flushes: 0,
                fail_on: fail_on_flush,
            };
            assert!(csv::write_csv_to_writer(&report, &mut destination).is_err());
        }

        let mut fail_json_write = FailAfter { remaining: 0 };
        assert!(json::write_json_to_writer(&report, &mut fail_json_write).is_err());
    }

    struct FailAfter {
        remaining: usize,
    }

    impl Write for FailAfter {
        fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
            if self.remaining == 0 {
                return Err(io::Error::other("injected CSV write failure"));
            }
            let accepted = buffer.len().min(self.remaining);
            self.remaining -= accepted;
            Ok(accepted)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    struct FailOnFlush {
        flushes: usize,
        fail_on: usize,
    }

    impl Write for FailOnFlush {
        fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
            Ok(buffer.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            self.flushes += 1;
            if self.flushes == self.fail_on {
                Err(io::Error::other("injected CSV flush failure"))
            } else {
                Ok(())
            }
        }
    }

    fn sample_report() -> BenchmarkReport {
        let engine = EngineKind::UltraKvHybrid;
        let scenario = ScenarioKind::Get;
        let mut report = BenchmarkReport {
            schema_version: 13,
            generated_at_unix_ms: 1,
            config: BenchmarkConfig {
                engines: vec![engine],
                scenarios: vec![scenario],
                datasets: vec![16],
                value_sizes: vec![256],
                concurrency_levels: vec![2],
                pipeline_depth: 1,
                prefill_concurrency: 4,
                reuse_prepared_dataset: true,
                duration_secs: 1,
                warmup_secs: 0,
                repeats: 1,
                slow_op_threshold_ms: 100,
                slow_op_max_samples: 4,
                case_order: BenchmarkCaseOrder::Balanced,
                generator_cpuset: None,
                engine_cpuset: None,
                hardware_counter_mode: HardwareCounterMode::Required,
                perf_l2_references_event: Some("l2_rqsts.references".to_string()),
                perf_l2_misses_event: Some("l2_rqsts.miss".to_string()),
                data_root: "/tmp/data".to_string(),
                ultrakv_ram_endpoint: None,
                redis_endpoint: None,
                redis_pid: None,
                redis_aof_endpoint: None,
                redis_aof_pid: None,
                redis_aof_data_dir: None,
                valkey_endpoint: None,
                valkey_pid: None,
                dragonfly_endpoint: None,
                dragonfly_pid: None,
                metrics_agents: crate::benchmark_framework::model::BenchmarkMetricsAgents::default(
                ),
                output_dir: "/tmp/reports".to_string(),
            },
            machine: MachineProfile {
                hostname: "test-host".to_string(),
                cpu_model: "test-cpu".to_string(),
                host_logical_cpus: Some(8),
                host_physical_cores: Some(4),
                host_smt_enabled: Some(true),
                available_logical_cpus: 4,
                available_physical_cores: Some(2),
                available_smt_enabled: Some(true),
                ram_total_bytes: 8 * 1_024 * 1_024 * 1_024,
                os: "test-os".to_string(),
                kernel: "test-kernel".to_string(),
                allocator: "mimalloc".to_string(),
            },
            methodology: BenchmarkMethodology {
                observability_mode:
                    "metrics=false; logging=false; OTEL=false; profiling=false; RUST_LOG=info"
                        .to_string(),
                ..BenchmarkMethodology::default()
            },
            runs: vec![RunResult {
                engine: engine.display().to_string(),
                engine_kind: engine,
                engine_version: "0.1.0".to_string(),
                protocol: "Native v2/Direct Binary".to_string(),
                scenario,
                dataset_size: 16,
                value_size_bytes: 256,
                concurrency: 2,
                repeat_index: 0,
                case_sequence: 0,
                elapsed_ms: 1_000,
                successful_ops: 100,
                failed_ops: 0,
                throughput_ops_per_sec: 100.0,
                latency_us: LatencyStats {
                    p50: 10,
                    p90: 20,
                    p95: 25,
                    p99: 30,
                    p99_9: 35,
                    p99_99: 40,
                    max: 50,
                },
                monitored_pid: Some(42),
                monitored_cpu_affinity: "0-3".to_string(),
                engine_runtime: Some(RuntimeTopology {
                    workers_requested: "auto".to_string(),
                    workers_created: 3,
                    affinity_requested: "physical".to_string(),
                    worker_cpu_ids: vec![1, 2, 3],
                    allowed_cpu_ids: vec![1, 2, 3, 5, 6, 7],
                    cpu_topology_mode: RuntimeCpuTopologyMode::PhysicalCoreSmt,
                    available_physical_cores: Some(3),
                    available_logical_cpus: 6,
                    host_physical_cores: Some(4),
                    host_logical_cpus: Some(8),
                }),
                load_generator_pid: Some(24),
                load_generator_cpu_affinity: "4-7".to_string(),
                disk_device: "nvme0n1".to_string(),
                memory_footprint: MemoryFootprint {
                    empty_rss_bytes: 1_024,
                    loaded_rss_bytes: 2_048,
                    incremental_rss_bytes: 1_024,
                    loaded_keys: 16,
                    incremental_bytes_per_key: 64.0,
                },
                system: SystemStats {
                    cpu_percent: 20.0,
                    user_cpu_percent: 15.0,
                    system_cpu_percent: 5.0,
                    cpu_core_equivalents: 1.6,
                    user_cpu_core_equivalents: 1.2,
                    system_cpu_core_equivalents: 0.4,
                    ram_max_bytes: 1_024,
                    ram_avg_bytes: 512,
                    iops: 10.0,
                    bytes_read: 2_048,
                    bytes_written: 4_096,
                    disk_read_mb_s: 1.0,
                    disk_write_mb_s: 2.0,
                    context_switches: 3,
                    voluntary_context_switches: 2,
                    involuntary_context_switches: 1,
                    cpu_migrations: 4,
                    thread_count_start: 8,
                    thread_count_end: 8,
                },
                load_generator_system: SystemStats {
                    cpu_percent: 10.0,
                    cpu_core_equivalents: 0.8,
                    ram_max_bytes: 2_048,
                    thread_count_start: 9,
                    thread_count_end: 9,
                    ..SystemStats::default()
                },
                engine_cpu_efficiency: CpuEfficiencyStats {
                    hardware_counter_status: HardwareCounterStatus::Available,
                    cycles: Some(10_000),
                    instructions: Some(20_000),
                    branches: Some(1_000),
                    branch_misses: Some(10),
                    l1d_references: Some(500),
                    l1d_misses: Some(5),
                    l2_references: Some(200),
                    l2_misses: Some(4),
                    llc_references: Some(100),
                    llc_misses: Some(1),
                    minimum_running_percent: Some(95.0),
                    cycles_per_operation: Some(100.0),
                    instructions_per_operation: Some(200.0),
                    instructions_per_cycle: Some(2.0),
                    branch_miss_percent: Some(1.0),
                    l1d_miss_percent: Some(1.0),
                    l2_miss_percent: Some(2.0),
                    llc_miss_percent: Some(1.0),
                    context_switches_per_million_operations: 30_000.0,
                    user_cpu_time_percent: 75.0,
                    kernel_cpu_time_percent: 25.0,
                    ..CpuEfficiencyStats::default()
                },
                load_generator_cpu_efficiency: CpuEfficiencyStats {
                    hardware_counter_status: HardwareCounterStatus::Partial,
                    hardware_counter_reason: "L2 unavailable".to_string(),
                    context_switches_per_million_operations: 10_000.0,
                    user_cpu_time_percent: 80.0,
                    kernel_cpu_time_percent: 20.0,
                    ..CpuEfficiencyStats::default()
                },
                engine_counters: EngineCounters {
                    cache_hits: 90,
                    cache_misses: 10,
                    bytes_read: 2_048,
                    bytes_written: 4_096,
                    ..EngineCounters::default()
                },
                workload: WorkloadMetrics {
                    get_ops: 80,
                    put_ops: 20,
                    logical_write_bytes: 2_048,
                    get_per_sec: 80.0,
                    put_per_sec: 20.0,
                    ..WorkloadMetrics::default()
                },
                storage: StorageMetrics {
                    cache_hit_ratio: 0.9,
                    bytes_read: 2_048,
                    bytes_written: 4_096,
                    write_amplification: 2.0,
                    ..StorageMetrics::default()
                },
                slow_operations: Vec::new(),
            }],
            summary: SummaryReport {
                entries: vec![SummaryEntry {
                    engine: engine.display().to_string(),
                    scenario,
                    dataset_size: 16,
                    value_size_bytes: 256,
                    concurrency: 2,
                    runs: 1,
                    avg_ops_per_sec: 100.0,
                    avg_ops_per_engine_core: 62.5,
                    avg_ops_per_total_core: 100.0 / 2.4,
                    avg_cycles_per_operation: Some(100.0),
                    avg_instructions_per_operation: Some(200.0),
                    avg_instructions_per_cycle: Some(2.0),
                    avg_context_switches_per_million_operations: 30_000.0,
                    avg_user_cpu_time_percent: 75.0,
                    avg_kernel_cpu_time_percent: 25.0,
                    avg_branch_miss_percent: Some(1.0),
                    avg_l1d_miss_percent: Some(1.0),
                    avg_l2_miss_percent: Some(2.0),
                    avg_llc_miss_percent: Some(1.0),
                    avg_p99_us: 30.0,
                    avg_cpu_percent: 20.0,
                    avg_ram_bytes: 1_024.0,
                    avg_iops: 10.0,
                    stability_cv_ops: 0.0,
                }],
                winners: vec![WinnerEntry {
                    scenario,
                    dataset_size: 16,
                    value_size_bytes: 256,
                    concurrency: 2,
                    winner_engine: engine.display().to_string(),
                    winner_ops_per_sec: 100.0,
                    second_engine: "Redis".to_string(),
                    second_ops_per_sec: 50.0,
                    diff_percent: 100.0,
                }],
            },
            analysis: AnalysisReport {
                winners: vec!["UltraKV".to_string()],
                bottlenecks: vec!["constrained disk".to_string()],
                recommendations: vec!["inspect tail latency".to_string()],
            },
            artifacts: ArtifactPaths {
                json: "report.json".to_string(),
                csv: "report.csv".to_string(),
                markdown: "report.md".to_string(),
                html: "report.html".to_string(),
                graphs: vec!["/".to_string()],
            },
        };
        let mut unmonitored_run = report.runs[0].clone();
        unmonitored_run.repeat_index = 1;
        unmonitored_run.monitored_pid = None;
        unmonitored_run.disk_device.clear();
        report.runs.push(unmonitored_run);
        report
    }
}
