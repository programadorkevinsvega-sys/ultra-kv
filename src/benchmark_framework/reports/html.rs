use std::fs;
use std::path::Path;

use anyhow::{Context, Result};

use crate::benchmark_framework::model::BenchmarkReport;
use crate::shared::cpu::format_cpu_set;

pub fn write_html(report: &BenchmarkReport, path: &Path) -> Result<()> {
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
        .join(", ");
    let engine_versions = report
        .runs
        .iter()
        .map(|run| format!("{} {} ({})", run.engine, run.engine_version, run.protocol))
        .collect::<std::collections::BTreeSet<String>>()
        .into_iter()
        .collect::<Vec<String>>()
        .join(" | ");
    let mut rows = String::new();
    for winner in &report.summary.winners {
        rows.push_str(
            format!(
                "<tr><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{:.2}%</td></tr>",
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
    let mut summary_rows = String::new();
    for entry in &report.summary.entries {
        summary_rows.push_str(
            format!(
                "<tr><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td>\
                 <td>{:.0}</td><td>{:.0}</td><td>{:.0}</td><td>{:.0}</td><td>{:.2}</td><td>{:.2}</td><td>{:.2}</td></tr>",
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
    let mut memory_rows = String::new();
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
        memory_rows.push_str(
            format!(
                "<tr><td>{}</td><td>{}</td><td>{}</td><td>{}</td>\
                 <td>{:.2}</td><td>{:.2}</td><td>{:.2}</td><td>{}</td><td>{:.2}</td></tr>",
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
    let mut efficiency_summary_rows = String::new();
    for entry in &report.summary.entries {
        efficiency_summary_rows.push_str(
            format!(
                "<tr><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{:.0}</td>\
                 <td>{}</td><td>{}</td><td>{}</td><td>{:.2}</td><td>{:.2}/{:.2}</td>\
                 <td>{}</td><td>{}</td><td>{}</td><td>{}</td></tr>",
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
    let mut hardware_rows = String::new();
    for run in &report.runs {
        for (target, efficiency) in [
            ("engine", &run.engine_cpu_efficiency),
            ("generator", &run.load_generator_cpu_efficiency),
        ] {
            hardware_rows.push_str(
                format!(
                    "<tr><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td>\
                     <td>{}</td><td>{}</td><td>{}/{}</td><td>{}/{}</td><td>{}/{}</td>\
                     <td>{}/{}</td><td>{}</td><td>{}</td></tr>",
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
                    escape_html(efficiency.hardware_counter_reason.as_str()),
                )
                .as_str(),
            );
        }
    }
    let mut storage_rows = String::new();
    for run in &report.runs {
        let failures = run
            .engine_counters
            .eviction_failures
            .saturating_add(run.engine_counters.promotion_failures)
            .saturating_add(run.engine_counters.wal_sync_failure_count)
            .saturating_add(run.engine_counters.compaction_failure_count);
        storage_rows.push_str(
            format!(
                "<tr><td>{}</td><td>{}</td><td>{}</td><td>{}</td>\
                 <td>{:.0}</td><td>{:.0}</td><td>{:.2}</td><td>{}/{}</td>\
                 <td>{:.2}/{:.2}</td><td>{}</td><td>{:.2}</td><td>{:.3}</td><td>{}</td></tr>",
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
                failures
            )
            .as_str(),
        );
    }
    let mut runtime_rows = String::new();
    let mut reported_runtime_engines = std::collections::BTreeSet::new();
    for run in &report.runs {
        if !reported_runtime_engines.insert(run.engine.clone()) {
            continue;
        }
        let row = match run.engine_runtime.as_ref() {
            Some(runtime) => format!(
                "<tr><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td>\
                 <td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td></tr>",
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
            ),
            None => format!(
                "<tr><td>{}</td><td>n/a</td><td>n/a</td><td>n/a</td><td>n/a</td>\
                 <td>n/a</td><td>n/a</td><td>n/a</td><td>n/a</td><td>n/a</td><td>n/a</td></tr>",
                run.engine
            ),
        };
        runtime_rows.push_str(row.as_str());
    }
    let mut scheduler_rows = String::new();
    for run in &report.runs {
        scheduler_rows.push_str(
            format!(
                "<tr><td>{}</td><td>{}</td><td>{}</td><td>{}</td>\
                 <td>{:?} / {}</td><td>{:.2} / {:.2}</td><td>{:.2} / {:.2}</td>\
                 <td>{} to {}</td><td>{}</td><td>{} / {}</td>\
                 <td>{:?} / {}</td><td>{:.2} / {:.2}</td>\
                 <td>{} to {}</td><td>{}</td><td>{} / {}</td></tr>",
                run.case_sequence,
                run.engine,
                run.concurrency,
                run.repeat_index,
                run.monitored_pid,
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
                run.load_generator_pid,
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

    let mut graphs = String::new();
    for graph in &report.artifacts.graphs {
        let file_name = Path::new(graph)
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("graph.svg");
        let source = format!("graphs/{file_name}");
        graphs.push_str(
            format!(
                "<div class=\"graph\"><h3>{}</h3><img src=\"{}\" alt=\"{}\"/></div>",
                file_name, source, file_name
            )
            .as_str(),
        );
    }

    let html = format!(
        "<!doctype html>
<html lang=\"en\">
<head>
  <meta charset=\"utf-8\"/>
  <meta name=\"viewport\" content=\"width=device-width, initial-scale=1\"/>
  <title>UltraKV vs Redis Benchmark</title>
  <style>
    body {{ font-family: ui-monospace, SFMono-Regular, Menlo, monospace; margin: 24px; background: #f8fafc; color: #0f172a; }}
    h1,h2,h3 {{ margin: 0 0 12px 0; }}
    .card {{ background: white; border: 1px solid #cbd5e1; border-radius: 8px; padding: 16px; margin-bottom: 16px; }}
    table {{ width: 100%; border-collapse: collapse; }}
    th,td {{ border: 1px solid #cbd5e1; padding: 8px; text-align: left; font-size: 13px; }}
    th {{ background: #e2e8f0; }}
    .grid {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(420px, 1fr)); gap: 12px; }}
    .graph img {{ width: 100%; border: 1px solid #cbd5e1; background: #fff; }}
    ul {{ margin-top: 0; }}
  </style>
</head>
<body>
  <h1>UltraKV Benchmark Report</h1>
  <div class=\"card\">
    <h2>Configuration</h2>
    <p>Engines: {} | Scenarios: {} | Repeats: {} | Duration: {}s | Warmup: {}s | Case order: {}</p>
    <p>Machine host: {} / CPU {} / {} physical cores / {} logical CPUs / SMT {} / {:.2} GB RAM / {}</p>
    <p>Load-generator CPU availability: {} physical cores / {} logical CPUs / SMT {}</p>
    <p>Working data root: {} | Measured devices: {}</p>
    <p>External PIDs: Redis {:?} | Valkey {:?} | Dragonfly {:?}</p>
    <p>Remote metrics endpoints: UltraKV embedded {:?} | Redis agent {:?} | Redis AOF agent {:?} | Valkey agent {:?} | Dragonfly agent {:?}</p>
  </div>

  <div class=\"card\">
    <h2>Winners</h2>
    <table>
      <thead>
        <tr><th>Scenario</th><th>Dataset</th><th>Value</th><th>Concurrency</th><th>Winner</th><th>Diff</th></tr>
      </thead>
      <tbody>{}</tbody>
    </table>
  </div>

  <div class=\"card\">
    <h2>Reproducibility</h2>
    <p>Engines: {}</p>
    <p>Load generator: {}</p>
    <p>Concurrency: {}</p>
    <p>Workload scope: {}</p>
    <p>Oversubscription: {}</p>
    <p>Pipelining: {} | Maximum in-flight per connection: {}</p>
    <p>Throughput variance: {}</p>
    <p>Correctness validation: {}</p>
    <p>Preparation and memory sampling: {}</p>
    <p>Observability mode: {}</p>
    <p>Storage profile: {}</p>
    <p>Case ordering: {}</p>
    <p>Process measurement: {}</p>
    <p>CPU affinity: {}</p>
    <p>Hardware counters: {}</p>
    <p>Scope limitation: {}</p>
    <h3>Generalization limits</h3>
    <ul>{}</ul>
  </div>

  <div class=\"card\">
    <h2>Complete Summary</h2>
    <table>
      <thead>
        <tr><th>Engine</th><th>Scenario</th><th>Dataset</th><th>Value B</th><th>Concurrency</th><th>Runs</th><th>Ops/s</th><th>Ops/s/engine core</th><th>Ops/s/total core</th><th>p99 us</th><th>CPU %</th><th>RAM MiB</th><th>CV %</th></tr>
      </thead>
      <tbody>{}</tbody>
    </table>
  </div>

  <div class=\"card\">
    <h2>Memory Footprint</h2>
    <p>Median process-tree RSS after reset and verified prefill, sampled outside the measured window. External long-lived engines may retain allocator pages after reset.</p>
    <table>
      <thead>
        <tr><th>Engine</th><th>Scenario</th><th>Dataset</th><th>Value B</th><th>Empty MiB</th><th>Loaded MiB</th><th>Incremental MiB</th><th>Loaded keys</th><th>Incremental B/key</th></tr>
      </thead>
      <tbody>{}</tbody>
    </table>
  </div>

  <div class=\"card\">
    <h2>CPU Efficiency Summary</h2>
    <p>Unavailable counter-derived values are shown as n/a. Cache rates use misses divided by references for that level.</p>
    <table>
      <thead>
        <tr><th>Engine</th><th>Scenario</th><th>C</th><th>Runs</th><th>Ops/s/engine core</th><th>Cycles/op</th><th>Instructions/op</th><th>IPC</th><th>Ctx/M ops</th><th>User/kernel %</th><th>Branch miss %</th><th>L1D miss %</th><th>L2 miss %</th><th>LLC miss %</th></tr>
      </thead>
      <tbody>{}</tbody>
    </table>
  </div>

  <div class=\"card\">
    <h2>Per-Run Hardware Counters</h2>
    <table>
      <thead>
        <tr><th>Seq</th><th>Engine</th><th>C</th><th>R</th><th>Target</th><th>Status</th><th>Cycles</th><th>Instructions</th><th>Branches/misses</th><th>L1D refs/misses</th><th>L2 refs/misses</th><th>LLC refs/misses</th><th>Min running %</th><th>Reason</th></tr>
      </thead>
      <tbody>{}</tbody>
    </table>
  </div>

  <div class=\"card\">
    <h2>Engine And Storage Metrics</h2>
    <table>
      <thead>
        <tr><th>Engine</th><th>Scenario</th><th>Concurrency</th><th>Repeat</th><th>Get/s</th><th>Put/s</th><th>Hit %</th><th>Disk R/W</th><th>Engine MiB R/W</th><th>Queue</th><th>WAL avg us</th><th>Write amp</th><th>Failures</th></tr>
      </thead>
      <tbody>{}</tbody>
    </table>
  </div>

  <div class=\"card\">
    <h2>Engine Runtime Configuration</h2>
    <table>
      <thead>
        <tr><th>Engine</th><th>Workers requested</th><th>Tokio workers created</th><th>Affinity requested</th><th>Worker CPU set</th><th>Allowed CPU set</th><th>Topology mode</th><th>Available physical cores</th><th>Available logical CPUs</th><th>Host physical cores</th><th>Host logical CPUs</th></tr>
      </thead>
      <tbody>{}</tbody>
    </table>
  </div>

  <div class=\"card\">
    <h2>Runtime And Scheduler Diagnostics</h2>
    <table>
      <thead>
        <tr><th>Seq</th><th>Engine</th><th>C</th><th>R</th><th>Engine PID / CPU set</th><th>Engine host % / cores</th><th>Engine user / sys cores</th><th>Engine total process threads</th><th>Engine migrations</th><th>Engine ctx V / I</th><th>Generator PID / CPU set</th><th>Generator host % / cores</th><th>Generator total process threads</th><th>Generator migrations</th><th>Generator ctx V / I</th></tr>
      </thead>
      <tbody>{}</tbody>
    </table>
  </div>

  <div class=\"card\">
    <h2>Analysis</h2>
    <h3>Winners</h3>
    <ul>{}</ul>
    <h3>Bottlenecks</h3>
    <ul>{}</ul>
    <h3>Recommendations</h3>
    <ul>{}</ul>
  </div>

  <div class=\"card\">
    <h2>Graphs</h2>
    <div class=\"grid\">{}</div>
  </div>
</body>
</html>",
        report
            .config
            .engines
            .iter()
            .map(|e| e.display().to_string())
            .collect::<Vec<String>>()
            .join(", "),
        report
            .config
            .scenarios
            .iter()
            .map(|s| s.as_str().to_string())
            .collect::<Vec<String>>()
            .join(", "),
        report.config.repeats,
        report.config.duration_secs,
        report.config.warmup_secs,
        report.config.case_order.as_str(),
        report.machine.hostname,
        report.machine.cpu_model,
        optional_usize(report.machine.host_physical_cores),
        optional_usize(report.machine.host_logical_cpus),
        optional_bool(report.machine.host_smt_enabled),
        report.machine.ram_total_bytes as f64 / (1024.0 * 1024.0 * 1024.0),
        report.machine.os,
        optional_usize(report.machine.available_physical_cores),
        report.machine.available_logical_cpus,
        optional_bool(report.machine.available_smt_enabled),
        report.config.data_root,
        disk_devices,
        report.config.redis_pid,
        report.config.valkey_pid,
        report.config.dragonfly_pid,
        report.config.metrics_agents.ultrakv_ram_endpoint,
        report.config.metrics_agents.redis_memory_endpoint,
        report.config.metrics_agents.redis_aof_endpoint,
        report.config.metrics_agents.valkey_endpoint,
        report.config.metrics_agents.dragonfly_endpoint,
        rows,
        engine_versions,
        report.methodology.load_generator,
        report.methodology.concurrency_semantics,
        report.methodology.workload_scope,
        report.methodology.oversubscription_scope,
        report.methodology.pipelining_enabled,
        report.methodology.max_in_flight_per_connection,
        report.methodology.throughput_variance,
        report.methodology.correctness_validation,
        report.methodology.preparation_lifecycle,
        report.methodology.observability_mode,
        report.methodology.storage_profile,
        report.methodology.case_order,
        report.methodology.process_measurement,
        report.methodology.cpu_affinity,
        report.methodology.hardware_counters,
        report.methodology.comparison_scope,
        to_list(&report.methodology.generalization_limits),
        summary_rows,
        memory_rows,
        efficiency_summary_rows,
        hardware_rows,
        storage_rows,
        runtime_rows,
        scheduler_rows,
        to_list(&report.analysis.winners),
        to_list(&report.analysis.bottlenecks),
        to_list(&report.analysis.recommendations),
        graphs
    );

    fs::write(path, html).with_context(|| format!("write html report {}", path.display()))?;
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

fn escape_html(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#39;")
}

fn to_list(lines: &[String]) -> String {
    let mut out = String::new();
    for line in lines {
        out.push_str(format!("<li>{}</li>", line).as_str());
    }
    out
}
