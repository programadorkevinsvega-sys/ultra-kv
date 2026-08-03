use std::fs;
use std::path::Path;

use anyhow::{Context, Result};

use crate::benchmark_framework::model::BenchmarkReport;
use crate::shared::cpu::format_cpu_set;

pub fn write_markdown(report: &BenchmarkReport, path: &Path) -> Result<()> {
    let mut out = String::new();
    out.push_str("# UltraKV Benchmark Report\n\n");
    out.push_str("## Config\n\n");
    out.push_str(format!("- Engines: `{}`\n", report.config.engines.len()).as_str());
    out.push_str(
        format!(
            "- Case order: `{}`; generator CPU set: `{}`; engine CPU set: `{}`\n",
            report.config.case_order.as_str(),
            report
                .config
                .generator_cpuset
                .as_deref()
                .unwrap_or("unrestricted"),
            report
                .config
                .engine_cpuset
                .as_deref()
                .unwrap_or("unrestricted")
        )
        .as_str(),
    );
    out.push_str(format!("- Working data root: `{}`\n", report.config.data_root).as_str());
    let disk_devices = report
        .runs
        .iter()
        .filter_map(|run| {
            if run.disk_device.is_empty() {
                None
            } else {
                Some(run.disk_device.as_str())
            }
        })
        .collect::<std::collections::BTreeSet<&str>>()
        .into_iter()
        .collect::<Vec<&str>>()
        .join(",");
    out.push_str(format!("- Measured data devices: `{disk_devices}`\n").as_str());
    out.push_str(
        format!(
            "- External PIDs: Redis memory `{:?}`, Redis AOF `{:?}`, Valkey `{:?}`, Dragonfly `{:?}`\n",
            report.config.redis_pid,
            report.config.redis_aof_pid,
            report.config.valkey_pid,
            report.config.dragonfly_pid
        )
        .as_str(),
    );
    out.push_str(
        format!(
            "- Remote metrics endpoints: UltraKV embedded `{:?}`, Redis agent `{:?}`, Redis AOF agent `{:?}`, Valkey agent `{:?}`, Dragonfly agent `{:?}`; timeout `{}` ms\n",
            report.config.metrics_agents.ultrakv_ram_endpoint,
            report.config.metrics_agents.redis_memory_endpoint,
            report.config.metrics_agents.redis_aof_endpoint,
            report.config.metrics_agents.valkey_endpoint,
            report.config.metrics_agents.dragonfly_endpoint,
            report.config.metrics_agents.request_timeout_ms,
        )
        .as_str(),
    );
    out.push_str(
        format!(
            "- Datasets: `{}`\n",
            report
                .config
                .datasets
                .iter()
                .map(|v| v.to_string())
                .collect::<Vec<String>>()
                .join(",")
        )
        .as_str(),
    );
    out.push_str(
        format!(
            "- Value sizes: `{}`\n",
            report
                .config
                .value_sizes
                .iter()
                .map(|v| v.to_string())
                .collect::<Vec<String>>()
                .join(",")
        )
        .as_str(),
    );
    out.push_str(
        format!(
            "- Concurrent clients: `{}`\n",
            report
                .config
                .concurrency_levels
                .iter()
                .map(|v| v.to_string())
                .collect::<Vec<String>>()
                .join(",")
        )
        .as_str(),
    );
    out.push_str(
        format!(
            "- Preparation/verification connections: `{}`; hardware counters: `{}`\n\n",
            report.config.prefill_concurrency,
            report.config.hardware_counter_mode.as_str(),
        )
        .as_str(),
    );

    out.push_str("## Reproducibility\n\n");
    out.push_str(
        format!(
            "- Machine host: `{}`; CPU: `{}`; physical cores: `{}`; logical CPUs: `{}`; SMT: `{}`; RAM: `{:.2} GiB`\n",
            report.machine.hostname,
            report.machine.cpu_model,
            optional_usize(report.machine.host_physical_cores),
            optional_usize(report.machine.host_logical_cpus),
            optional_bool(report.machine.host_smt_enabled),
            report.machine.ram_total_bytes as f64 / (1024.0 * 1024.0 * 1024.0)
        )
        .as_str(),
    );
    out.push_str(
        format!(
            "- Load-generator CPU availability: physical cores: `{}`; logical CPUs: `{}`; SMT: `{}`\n",
            optional_usize(report.machine.available_physical_cores),
            report.machine.available_logical_cpus,
            optional_bool(report.machine.available_smt_enabled),
        )
        .as_str(),
    );
    out.push_str(
        format!(
            "- OS: `{}`; kernel: `{}`; allocator: `{}`\n",
            report.machine.os, report.machine.kernel, report.machine.allocator
        )
        .as_str(),
    );
    let engines = report
        .runs
        .iter()
        .map(|run| format!("{} {} ({})", run.engine, run.engine_version, run.protocol))
        .collect::<std::collections::BTreeSet<String>>();
    for engine in engines {
        out.push_str(format!("- Engine: `{engine}`\n").as_str());
    }
    out.push_str(format!("- Load generator: {}\n", report.methodology.load_generator).as_str());
    out.push_str(
        format!(
            "- Concurrency: {}\n",
            report.methodology.concurrency_semantics
        )
        .as_str(),
    );
    out.push_str(format!("- Workload scope: {}\n", report.methodology.workload_scope).as_str());
    out.push_str(
        format!(
            "- Oversubscription: {}\n",
            report.methodology.oversubscription_scope
        )
        .as_str(),
    );
    out.push_str(
        format!(
            "- Pipelining: `{}`; max in-flight per connection: `{}`\n",
            report.methodology.pipelining_enabled, report.methodology.max_in_flight_per_connection
        )
        .as_str(),
    );
    out.push_str(
        format!(
            "- Throughput variance: {}\n",
            report.methodology.throughput_variance
        )
        .as_str(),
    );
    out.push_str(
        format!(
            "- Correctness validation: {}\n",
            report.methodology.correctness_validation
        )
        .as_str(),
    );
    out.push_str(
        format!(
            "- Preparation and memory sampling: {}\n",
            report.methodology.preparation_lifecycle
        )
        .as_str(),
    );
    out.push_str(
        format!(
            "- Observability mode: {}\n",
            report.methodology.observability_mode
        )
        .as_str(),
    );
    out.push_str(
        format!(
            "- Storage profile: {}\n",
            report.methodology.storage_profile
        )
        .as_str(),
    );
    out.push_str(format!("- Case ordering: {}\n", report.methodology.case_order).as_str());
    out.push_str(
        format!(
            "- Process measurement: {}\n",
            report.methodology.process_measurement
        )
        .as_str(),
    );
    out.push_str(format!("- CPU affinity: {}\n", report.methodology.cpu_affinity).as_str());
    out.push_str(
        format!(
            "- Hardware counters: {}\n",
            report.methodology.hardware_counters
        )
        .as_str(),
    );
    out.push_str(
        format!(
            "- Scope limitation: {}\n\n",
            report.methodology.comparison_scope
        )
        .as_str(),
    );
    out.push_str("### Generalization Limits\n\n");
    for limit in &report.methodology.generalization_limits {
        out.push_str(format!("- {limit}\n").as_str());
    }

    out.push_str("\n## Complete Summary\n\n");
    out.push_str(
        "| Engine | Scenario | Dataset | Value B | Concurrency | Runs | Ops/s | Ops/s/engine core | Ops/s/total core | p99 us | Engine host CPU % | RAM MiB | CV % |\n",
    );
    out.push_str("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|\n");
    for entry in &report.summary.entries {
        out.push_str(
            format!(
                "| {} | {} | {} | {} | {} | {} | {:.0} | {:.0} | {:.0} | {:.0} | {:.2} | {:.2} | {:.2} |\n",
                entry.engine,
                entry.scenario.as_str(),
                entry.dataset_size,
                entry.value_size_bytes,
                entry.concurrency,
                entry.runs,
                entry.avg_ops_per_sec,
                entry.avg_ops_per_engine_core,
                entry.avg_ops_per_total_core,
                entry.avg_p99_us,
                entry.avg_cpu_percent,
                entry.avg_ram_bytes / (1024.0 * 1024.0),
                entry.stability_cv_ops * 100.0
            )
            .as_str(),
        );
    }

    out.push_str("\n## CPU Efficiency Summary\n\n");
    out.push_str(
        "Values derived from unavailable counters are rendered as `n/a`; cache rates are misses divided by references at each level.\n\n",
    );
    out.push_str(
        "| Engine | Scenario | C | Runs | Ops/s/engine core | Cycles/op | Instructions/op | IPC | Ctx/M ops | User/kernel % | Branch miss % | L1D miss % | L2 miss % | LLC miss % |\n",
    );
    out.push_str("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|\n");
    for entry in &report.summary.entries {
        out.push_str(
            format!(
                "| {} | {} | {} | {} | {:.0} | {} | {} | {} | {:.2} | {:.2}/{:.2} | {} | {} | {} | {} |\n",
                entry.engine,
                entry.scenario.as_str(),
                entry.concurrency,
                entry.runs,
                entry.avg_ops_per_engine_core,
                optional_number(entry.avg_cycles_per_operation, 2),
                optional_number(entry.avg_instructions_per_operation, 2),
                optional_number(entry.avg_instructions_per_cycle, 3),
                entry.avg_context_switches_per_million_operations,
                entry.avg_user_cpu_time_percent,
                entry.avg_kernel_cpu_time_percent,
                optional_number(entry.avg_branch_miss_percent, 3),
                optional_number(entry.avg_l1d_miss_percent, 3),
                optional_number(entry.avg_l2_miss_percent, 3),
                optional_number(entry.avg_llc_miss_percent, 3),
            )
            .as_str(),
        );
    }

    out.push_str("\n## Per-Run Hardware Counters\n\n");
    out.push_str(
        "| Seq | Engine | C | R | Target | Status | Cycles | Instructions | Branches/misses | L1D refs/misses | L2 refs/misses | LLC refs/misses | Min running % | Reason |\n",
    );
    out.push_str("|---:|---|---:|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---|\n");
    for run in &report.runs {
        for (target, efficiency) in [
            ("engine", &run.engine_cpu_efficiency),
            ("generator", &run.load_generator_cpu_efficiency),
        ] {
            out.push_str(
                format!(
                    "| {} | {} | {} | {} | {} | {} | {} | {} | {}/{} | {}/{} | {}/{} | {}/{} | {} | {} |\n",
                    run.case_sequence,
                    run.engine,
                    run.concurrency,
                    run.repeat_index,
                    target,
                    efficiency.hardware_counter_status.as_str(),
                    optional_integer(efficiency.cycles),
                    optional_integer(efficiency.instructions),
                    optional_integer(efficiency.branches),
                    optional_integer(efficiency.branch_misses),
                    optional_integer(efficiency.l1d_references),
                    optional_integer(efficiency.l1d_misses),
                    optional_integer(efficiency.l2_references),
                    optional_integer(efficiency.l2_misses),
                    optional_integer(efficiency.llc_references),
                    optional_integer(efficiency.llc_misses),
                    optional_number(efficiency.minimum_running_percent, 2),
                    markdown_cell(efficiency.hardware_counter_reason.as_str()),
                )
                .as_str(),
            );
        }
    }

    out.push_str("\n## Memory Footprint\n\n");
    out.push_str(
        "RSS is the median process-tree value after reset and after verified prefill; sampling occurs outside the measured window. External long-lived engines may retain allocator pages after reset.\n\n",
    );
    out.push_str(
        "| Engine | Scenario | Dataset | Value B | Empty MiB | Loaded MiB | Incremental MiB | Loaded keys | Incremental B/key |\n",
    );
    out.push_str("|---|---|---:|---:|---:|---:|---:|---:|---:|\n");
    let mut emitted_memory = std::collections::BTreeSet::new();
    for run in &report.runs {
        let key = (
            run.engine.clone(),
            run.scenario.as_str(),
            run.dataset_size,
            run.value_size_bytes,
        );
        if !emitted_memory.insert(key) {
            continue;
        }
        let memory = run.memory_footprint;
        out.push_str(
            format!(
                "| {} | {} | {} | {} | {:.2} | {:.2} | {:.2} | {} | {:.2} |\n",
                run.engine,
                run.scenario.as_str(),
                run.dataset_size,
                run.value_size_bytes,
                memory.empty_rss_bytes as f64 / (1024.0 * 1024.0),
                memory.loaded_rss_bytes as f64 / (1024.0 * 1024.0),
                memory.incremental_rss_bytes as f64 / (1024.0 * 1024.0),
                memory.loaded_keys,
                memory.incremental_bytes_per_key,
            )
            .as_str(),
        );
    }

    out.push_str("\n## Engine And Storage Metrics\n\n");
    out.push_str(
        "| Seq | Engine | Scenario | Concurrency | Repeat | Get/s | Put/s | Hit % | Disk R/W | Engine MiB R/W | Queue | WAL avg us | Write amp | Failures |\n",
    );
    out.push_str("|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|\n");
    for run in &report.runs {
        out.push_str(
            format!(
                "| {} | {} | {} | {} | {} | {:.0} | {:.0} | {:.2} | {}/{} | {:.2}/{:.2} | {} | {:.2} | {:.3} | {} |\n",
                run.case_sequence,
                run.engine,
                run.scenario.as_str(),
                run.concurrency,
                run.repeat_index,
                run.workload.get_per_sec,
                run.workload.put_per_sec,
                run.storage.cache_hit_ratio * 100.0,
                run.engine_counters.disk_reads,
                run.engine_counters.disk_writes,
                run.storage.bytes_read as f64 / (1024.0 * 1024.0),
                run.storage.bytes_written as f64 / (1024.0 * 1024.0),
                run.storage.disk_queue_depth,
                run.storage.wal_flush_time_us,
                run.storage.write_amplification,
                run.engine_counters
                    .eviction_failures
                    .saturating_add(run.engine_counters.promotion_failures)
                    .saturating_add(run.engine_counters.wal_sync_failure_count)
                    .saturating_add(run.engine_counters.compaction_failure_count)
            )
            .as_str(),
        );
    }

    out.push_str("\n## Engine Runtime Configuration\n\n");
    out.push_str(
        "| Engine | Workers requested | Tokio workers created | Affinity requested | Worker CPU set | Allowed CPU set | Topology mode | Available physical cores | Available logical CPUs | Host physical cores | Host logical CPUs |\n",
    );
    out.push_str("|---|---:|---:|---|---|---|---|---:|---:|---:|---:|\n");
    let mut reported_engines = std::collections::BTreeSet::new();
    for run in &report.runs {
        if !reported_engines.insert(run.engine.clone()) {
            continue;
        }
        if let Some(runtime) = run.engine_runtime.as_ref() {
            out.push_str(
                format!(
                    "| {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} |\n",
                    run.engine,
                    runtime.workers_requested,
                    runtime.workers_created,
                    runtime.affinity_requested,
                    format_cpu_set(&runtime.worker_cpu_ids),
                    format_cpu_set(&runtime.allowed_cpu_ids),
                    runtime.cpu_topology_mode.as_str(),
                    runtime
                        .available_physical_cores
                        .map_or_else(|| String::from("n/a"), |value| value.to_string()),
                    runtime.available_logical_cpus,
                    runtime
                        .host_physical_cores
                        .map_or_else(|| String::from("n/a"), |value| value.to_string()),
                    runtime
                        .host_logical_cpus
                        .map_or_else(|| String::from("n/a"), |value| value.to_string()),
                )
                .as_str(),
            );
        } else {
            out.push_str(
                format!(
                    "| {} | n/a | n/a | n/a | n/a | n/a | n/a | n/a | n/a | n/a | n/a |\n",
                    run.engine
                )
                .as_str(),
            );
        }
    }

    out.push_str("\n## Runtime And Scheduler Diagnostics\n\n");
    out.push_str(
        "| Seq | Engine | C | R | Engine PID/CPU set | Engine host % / cores | Engine user/sys cores | Engine total process threads | Engine migrations | Engine ctx V/I | Generator PID/CPU set | Generator host % / cores | Generator total process threads | Generator migrations | Generator ctx V/I |\n",
    );
    out.push_str("|---:|---|---:|---:|---|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|\n");
    for run in &report.runs {
        out.push_str(
            format!(
                "| {} | {} | {} | {} | {}/{} | {:.2}/{:.2} | {:.2}/{:.2} | {}->{} | {} | {}/{} | {}/{} | {:.2}/{:.2} | {}->{} | {} | {}/{} |\n",
                run.case_sequence,
                run.engine,
                run.concurrency,
                run.repeat_index,
                run.monitored_pid
                    .map(|pid| pid.to_string())
                    .unwrap_or_else(|| String::from("n/a")),
                run.monitored_cpu_affinity,
                run.system.cpu_percent,
                run.system.cpu_core_equivalents,
                run.system.user_cpu_core_equivalents,
                run.system.system_cpu_core_equivalents,
                run.system.thread_count_start,
                run.system.thread_count_end,
                run.system.cpu_migrations,
                run.system.voluntary_context_switches,
                run.system.involuntary_context_switches,
                run.load_generator_pid
                    .map(|pid| pid.to_string())
                    .unwrap_or_else(|| String::from("n/a")),
                run.load_generator_cpu_affinity,
                run.load_generator_system.cpu_percent,
                run.load_generator_system.cpu_core_equivalents,
                run.load_generator_system.thread_count_start,
                run.load_generator_system.thread_count_end,
                run.load_generator_system.cpu_migrations,
                run.load_generator_system.voluntary_context_switches,
                run.load_generator_system.involuntary_context_switches,
            )
            .as_str(),
        );
    }

    out.push_str("\n## Winners\n\n");
    out.push_str("| Scenario | Dataset | Value | Concurrency | Winner | Diff % |\n");
    out.push_str("|---|---:|---:|---:|---|---:|\n");
    for winner in &report.summary.winners {
        out.push_str(
            format!(
                "| {} | {} | {} | {} | {} | {:.2} |\n",
                winner.scenario.as_str(),
                winner.dataset_size,
                winner.value_size_bytes,
                winner.concurrency,
                winner.winner_engine,
                winner.diff_percent
            )
            .as_str(),
        );
    }

    out.push_str("\n## Analysis\n\n");
    for line in &report.analysis.winners {
        out.push_str(format!("- {}\n", line).as_str());
    }
    for line in &report.analysis.bottlenecks {
        out.push_str(format!("- {}\n", line).as_str());
    }
    for line in &report.analysis.recommendations {
        out.push_str(format!("- {}\n", line).as_str());
    }

    out.push_str("\n## Graphs\n\n");
    for graph in &report.artifacts.graphs {
        let file = Path::new(graph);
        let name = file
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("graph.svg");
        out.push_str(format!("- ![{name}](graphs/{name})\n").as_str());
    }

    fs::write(path, out).with_context(|| format!("write markdown report {}", path.display()))?;
    Ok(())
}

fn optional_integer(value: Option<u64>) -> String {
    value
        .map(|value| value.to_string())
        .unwrap_or_else(|| String::from("n/a"))
}

fn optional_usize(value: Option<usize>) -> String {
    value.map_or_else(|| String::from("n/a"), |value| value.to_string())
}

fn optional_bool(value: Option<bool>) -> String {
    value.map_or_else(|| String::from("n/a"), |value| value.to_string())
}

fn optional_number(value: Option<f64>, precision: usize) -> String {
    value
        .map(|value| format!("{value:.precision$}"))
        .unwrap_or_else(|| String::from("n/a"))
}

fn markdown_cell(value: &str) -> String {
    if value.is_empty() {
        String::new()
    } else {
        value.replace('|', "\\|").replace('\n', " ")
    }
}
