use std::io::Write;
use std::path::Path;

use anyhow::{Context, Result};

use crate::benchmark_framework::model::BenchmarkReport;
use crate::shared::cpu::format_cpu_set;

pub fn write_csv(report: &BenchmarkReport, path: &Path) -> Result<()> {
    let mut file = std::fs::File::create(path)
        .with_context(|| format!("open csv report {}", path.display()))?;
    write_csv_to_writer(report, &mut file)
}

pub(super) fn write_csv_to_writer(
    report: &BenchmarkReport,
    destination: &mut dyn Write,
) -> Result<()> {
    let mut writer = csv::WriterBuilder::new()
        .buffer_capacity(1)
        .from_writer(destination);
    writer.write_record([
        "engine",
        "engine_kind",
        "engine_version",
        "protocol",
        "scenario",
        "dataset_size",
        "value_size_bytes",
        "concurrency",
        "repeat_index",
        "case_sequence",
        "machine_host_physical_cores",
        "machine_host_logical_cpus",
        "machine_host_smt_enabled",
        "generator_available_physical_cores",
        "generator_available_logical_cpus",
        "generator_available_smt_enabled",
        "ops_per_sec",
        "get_per_sec",
        "put_per_sec",
        "delete_per_sec",
        "get_ops",
        "put_ops",
        "delete_ops",
        "logical_write_bytes",
        "p50_us",
        "p90_us",
        "p95_us",
        "p99_us",
        "p99_9_us",
        "p99_99_us",
        "max_us",
        "monitored_pid",
        "monitored_cpu_affinity",
        "runtime_workers_requested",
        "runtime_workers_created",
        "runtime_affinity_requested",
        "runtime_worker_cpu_set",
        "runtime_allowed_cpu_set",
        "runtime_cpu_topology_mode",
        "runtime_available_physical_cores",
        "runtime_available_logical_cpus",
        "runtime_host_physical_cores",
        "runtime_host_logical_cpus",
        "load_generator_pid",
        "load_generator_cpu_affinity",
        "disk_device",
        "empty_rss_bytes",
        "loaded_rss_bytes",
        "incremental_rss_bytes",
        "loaded_keys",
        "incremental_bytes_per_key",
        "engine_host_cpu_percent",
        "engine_user_cpu_percent",
        "engine_system_cpu_percent",
        "engine_cpu_core_equivalents",
        "ops_per_engine_core",
        "ops_per_total_core",
        "engine_user_cpu_core_equivalents",
        "engine_system_cpu_core_equivalents",
        "ram_max_bytes",
        "iops",
        "process_bytes_read",
        "process_bytes_written",
        "disk_read_mb_s",
        "disk_write_mb_s",
        "context_switches",
        "voluntary_context_switches",
        "involuntary_context_switches",
        "cpu_migrations",
        "engine_total_process_thread_count_start",
        "engine_total_process_thread_count_end",
        "engine_hardware_counter_status",
        "engine_hardware_counter_reason",
        "engine_cycles",
        "engine_instructions",
        "engine_cycles_per_operation",
        "engine_instructions_per_operation",
        "engine_instructions_per_cycle",
        "engine_branches",
        "engine_branch_misses",
        "engine_branch_miss_percent",
        "engine_l1d_references",
        "engine_l1d_misses",
        "engine_l1d_miss_percent",
        "engine_l2_references",
        "engine_l2_misses",
        "engine_l2_miss_percent",
        "engine_llc_references",
        "engine_llc_misses",
        "engine_llc_miss_percent",
        "engine_perf_minimum_running_percent",
        "engine_context_switches_per_million_operations",
        "engine_user_cpu_time_percent",
        "engine_kernel_cpu_time_percent",
        "generator_host_cpu_percent",
        "generator_user_cpu_percent",
        "generator_system_cpu_percent",
        "generator_cpu_core_equivalents",
        "generator_user_cpu_core_equivalents",
        "generator_system_cpu_core_equivalents",
        "generator_ram_max_bytes",
        "generator_ram_avg_bytes",
        "generator_context_switches",
        "generator_voluntary_context_switches",
        "generator_involuntary_context_switches",
        "generator_cpu_migrations",
        "generator_total_process_thread_count_start",
        "generator_total_process_thread_count_end",
        "generator_hardware_counter_status",
        "generator_hardware_counter_reason",
        "generator_cycles",
        "generator_instructions",
        "generator_cycles_per_operation",
        "generator_instructions_per_operation",
        "generator_instructions_per_cycle",
        "generator_branches",
        "generator_branch_misses",
        "generator_branch_miss_percent",
        "generator_l1d_references",
        "generator_l1d_misses",
        "generator_l1d_miss_percent",
        "generator_l2_references",
        "generator_l2_misses",
        "generator_l2_miss_percent",
        "generator_llc_references",
        "generator_llc_misses",
        "generator_llc_miss_percent",
        "generator_perf_minimum_running_percent",
        "generator_context_switches_per_million_operations",
        "generator_user_cpu_time_percent",
        "generator_kernel_cpu_time_percent",
        "cache_hits",
        "cache_misses",
        "evictions",
        "promotions",
        "eviction_failures",
        "promotion_failures",
        "ttl_sweep_removals",
        "disk_reads",
        "disk_writes",
        "engine_bytes_read",
        "engine_bytes_written",
        "disk_queue_depth_max",
        "wal_flush_count",
        "wal_flush_time_total_us",
        "wal_flush_time_max_us",
        "wal_pending_writes",
        "durable_write_count",
        "wal_sync_failure_count",
        "recovery_truncation_count",
        "compaction_count",
        "compaction_failure_count",
        "segment_count",
        "segment_total_bytes",
        "promotion_latency_count",
        "promotion_latency_total_us",
        "promotion_latency_max_us",
        "eviction_latency_count",
        "eviction_latency_total_us",
        "eviction_latency_max_us",
        "cache_items",
        "disk_items",
        "items",
        "cache_hit_ratio",
        "promotion_ratio",
        "eviction_ratio",
        "disk_queue_depth",
        "wal_flush_time_us",
        "average_segment_size_bytes",
        "promotion_latency_us",
        "eviction_latency_us",
        "write_amplification",
        "failed_ops",
    ])?;
    writer.flush()?;

    for run in &report.runs {
        let runtime = run.engine_runtime.as_ref();
        writer.write_record([
            run.engine.clone(),
            format!("{:?}", run.engine_kind),
            run.engine_version.clone(),
            run.protocol.clone(),
            run.scenario.as_str().to_string(),
            run.dataset_size.to_string(),
            run.value_size_bytes.to_string(),
            run.concurrency.to_string(),
            run.repeat_index.to_string(),
            run.case_sequence.to_string(),
            report
                .machine
                .host_physical_cores
                .map(|value| value.to_string())
                .unwrap_or_default(),
            report
                .machine
                .host_logical_cpus
                .map(|value| value.to_string())
                .unwrap_or_default(),
            report
                .machine
                .host_smt_enabled
                .map(|value| value.to_string())
                .unwrap_or_default(),
            report
                .machine
                .available_physical_cores
                .map(|value| value.to_string())
                .unwrap_or_default(),
            report.machine.available_logical_cpus.to_string(),
            report
                .machine
                .available_smt_enabled
                .map(|value| value.to_string())
                .unwrap_or_default(),
            format!("{:.4}", run.throughput_ops_per_sec),
            format!("{:.4}", run.workload.get_per_sec),
            format!("{:.4}", run.workload.put_per_sec),
            format!("{:.4}", run.workload.delete_per_sec),
            run.workload.get_ops.to_string(),
            run.workload.put_ops.to_string(),
            run.workload.delete_ops.to_string(),
            run.workload.logical_write_bytes.to_string(),
            run.latency_us.p50.to_string(),
            run.latency_us.p90.to_string(),
            run.latency_us.p95.to_string(),
            run.latency_us.p99.to_string(),
            run.latency_us.p99_9.to_string(),
            run.latency_us.p99_99.to_string(),
            run.latency_us.max.to_string(),
            run.monitored_pid
                .map(|pid| pid.to_string())
                .unwrap_or_default(),
            run.monitored_cpu_affinity.clone(),
            runtime
                .map(|topology| topology.workers_requested.clone())
                .unwrap_or_default(),
            runtime
                .map(|topology| topology.workers_created.to_string())
                .unwrap_or_default(),
            runtime
                .map(|topology| topology.affinity_requested.clone())
                .unwrap_or_default(),
            runtime
                .map(|topology| format_cpu_set(&topology.worker_cpu_ids))
                .unwrap_or_default(),
            runtime
                .map(|topology| format_cpu_set(&topology.allowed_cpu_ids))
                .unwrap_or_default(),
            runtime
                .map(|topology| topology.cpu_topology_mode.as_str().to_string())
                .unwrap_or_default(),
            runtime
                .and_then(|topology| topology.available_physical_cores)
                .map(|value| value.to_string())
                .unwrap_or_default(),
            runtime
                .map(|topology| topology.available_logical_cpus.to_string())
                .unwrap_or_default(),
            runtime
                .and_then(|topology| topology.host_physical_cores)
                .map(|value| value.to_string())
                .unwrap_or_default(),
            runtime
                .and_then(|topology| topology.host_logical_cpus)
                .map(|value| value.to_string())
                .unwrap_or_default(),
            run.load_generator_pid
                .map(|pid| pid.to_string())
                .unwrap_or_default(),
            run.load_generator_cpu_affinity.clone(),
            run.disk_device.clone(),
            run.memory_footprint.empty_rss_bytes.to_string(),
            run.memory_footprint.loaded_rss_bytes.to_string(),
            run.memory_footprint.incremental_rss_bytes.to_string(),
            run.memory_footprint.loaded_keys.to_string(),
            format!("{:.4}", run.memory_footprint.incremental_bytes_per_key),
            format!("{:.4}", run.system.cpu_percent),
            format!("{:.4}", run.system.user_cpu_percent),
            format!("{:.4}", run.system.system_cpu_percent),
            format!("{:.6}", run.system.cpu_core_equivalents),
            format!(
                "{:.4}",
                if run.system.cpu_core_equivalents <= f64::EPSILON {
                    0.0
                } else {
                    run.throughput_ops_per_sec / run.system.cpu_core_equivalents
                }
            ),
            format!(
                "{:.4}",
                if run.system.cpu_core_equivalents + run.load_generator_system.cpu_core_equivalents
                    <= f64::EPSILON
                {
                    0.0
                } else {
                    run.throughput_ops_per_sec
                        / (run.system.cpu_core_equivalents
                            + run.load_generator_system.cpu_core_equivalents)
                }
            ),
            format!("{:.6}", run.system.user_cpu_core_equivalents),
            format!("{:.6}", run.system.system_cpu_core_equivalents),
            run.system.ram_max_bytes.to_string(),
            format!("{:.4}", run.system.iops),
            run.system.bytes_read.to_string(),
            run.system.bytes_written.to_string(),
            format!("{:.4}", run.system.disk_read_mb_s),
            format!("{:.4}", run.system.disk_write_mb_s),
            run.system.context_switches.to_string(),
            run.system.voluntary_context_switches.to_string(),
            run.system.involuntary_context_switches.to_string(),
            run.system.cpu_migrations.to_string(),
            run.system.thread_count_start.to_string(),
            run.system.thread_count_end.to_string(),
            run.engine_cpu_efficiency
                .hardware_counter_status
                .as_str()
                .to_string(),
            run.engine_cpu_efficiency.hardware_counter_reason.clone(),
            optional_u64(run.engine_cpu_efficiency.cycles),
            optional_u64(run.engine_cpu_efficiency.instructions),
            optional_f64(run.engine_cpu_efficiency.cycles_per_operation),
            optional_f64(run.engine_cpu_efficiency.instructions_per_operation),
            optional_f64(run.engine_cpu_efficiency.instructions_per_cycle),
            optional_u64(run.engine_cpu_efficiency.branches),
            optional_u64(run.engine_cpu_efficiency.branch_misses),
            optional_f64(run.engine_cpu_efficiency.branch_miss_percent),
            optional_u64(run.engine_cpu_efficiency.l1d_references),
            optional_u64(run.engine_cpu_efficiency.l1d_misses),
            optional_f64(run.engine_cpu_efficiency.l1d_miss_percent),
            optional_u64(run.engine_cpu_efficiency.l2_references),
            optional_u64(run.engine_cpu_efficiency.l2_misses),
            optional_f64(run.engine_cpu_efficiency.l2_miss_percent),
            optional_u64(run.engine_cpu_efficiency.llc_references),
            optional_u64(run.engine_cpu_efficiency.llc_misses),
            optional_f64(run.engine_cpu_efficiency.llc_miss_percent),
            optional_f64(run.engine_cpu_efficiency.minimum_running_percent),
            format!(
                "{:.4}",
                run.engine_cpu_efficiency
                    .context_switches_per_million_operations
            ),
            format!("{:.4}", run.engine_cpu_efficiency.user_cpu_time_percent),
            format!("{:.4}", run.engine_cpu_efficiency.kernel_cpu_time_percent),
            format!("{:.4}", run.load_generator_system.cpu_percent),
            format!("{:.4}", run.load_generator_system.user_cpu_percent),
            format!("{:.4}", run.load_generator_system.system_cpu_percent),
            format!("{:.6}", run.load_generator_system.cpu_core_equivalents),
            format!("{:.6}", run.load_generator_system.user_cpu_core_equivalents),
            format!(
                "{:.6}",
                run.load_generator_system.system_cpu_core_equivalents
            ),
            run.load_generator_system.ram_max_bytes.to_string(),
            run.load_generator_system.ram_avg_bytes.to_string(),
            run.load_generator_system.context_switches.to_string(),
            run.load_generator_system
                .voluntary_context_switches
                .to_string(),
            run.load_generator_system
                .involuntary_context_switches
                .to_string(),
            run.load_generator_system.cpu_migrations.to_string(),
            run.load_generator_system.thread_count_start.to_string(),
            run.load_generator_system.thread_count_end.to_string(),
            run.load_generator_cpu_efficiency
                .hardware_counter_status
                .as_str()
                .to_string(),
            run.load_generator_cpu_efficiency
                .hardware_counter_reason
                .clone(),
            optional_u64(run.load_generator_cpu_efficiency.cycles),
            optional_u64(run.load_generator_cpu_efficiency.instructions),
            optional_f64(run.load_generator_cpu_efficiency.cycles_per_operation),
            optional_f64(run.load_generator_cpu_efficiency.instructions_per_operation),
            optional_f64(run.load_generator_cpu_efficiency.instructions_per_cycle),
            optional_u64(run.load_generator_cpu_efficiency.branches),
            optional_u64(run.load_generator_cpu_efficiency.branch_misses),
            optional_f64(run.load_generator_cpu_efficiency.branch_miss_percent),
            optional_u64(run.load_generator_cpu_efficiency.l1d_references),
            optional_u64(run.load_generator_cpu_efficiency.l1d_misses),
            optional_f64(run.load_generator_cpu_efficiency.l1d_miss_percent),
            optional_u64(run.load_generator_cpu_efficiency.l2_references),
            optional_u64(run.load_generator_cpu_efficiency.l2_misses),
            optional_f64(run.load_generator_cpu_efficiency.l2_miss_percent),
            optional_u64(run.load_generator_cpu_efficiency.llc_references),
            optional_u64(run.load_generator_cpu_efficiency.llc_misses),
            optional_f64(run.load_generator_cpu_efficiency.llc_miss_percent),
            optional_f64(run.load_generator_cpu_efficiency.minimum_running_percent),
            format!(
                "{:.4}",
                run.load_generator_cpu_efficiency
                    .context_switches_per_million_operations
            ),
            format!(
                "{:.4}",
                run.load_generator_cpu_efficiency.user_cpu_time_percent
            ),
            format!(
                "{:.4}",
                run.load_generator_cpu_efficiency.kernel_cpu_time_percent
            ),
            run.engine_counters.cache_hits.to_string(),
            run.engine_counters.cache_misses.to_string(),
            run.engine_counters.evictions.to_string(),
            run.engine_counters.promotions.to_string(),
            run.engine_counters.eviction_failures.to_string(),
            run.engine_counters.promotion_failures.to_string(),
            run.engine_counters.ttl_sweep_removals.to_string(),
            run.engine_counters.disk_reads.to_string(),
            run.engine_counters.disk_writes.to_string(),
            run.engine_counters.bytes_read.to_string(),
            run.engine_counters.bytes_written.to_string(),
            run.engine_counters.disk_queue_depth_max.to_string(),
            run.engine_counters.wal_flush_count.to_string(),
            run.engine_counters.wal_flush_time_total_us.to_string(),
            run.engine_counters.wal_flush_time_max_us.to_string(),
            run.engine_counters.wal_pending_writes.to_string(),
            run.engine_counters.durable_write_count.to_string(),
            run.engine_counters.wal_sync_failure_count.to_string(),
            run.engine_counters.recovery_truncation_count.to_string(),
            run.engine_counters.compaction_count.to_string(),
            run.engine_counters.compaction_failure_count.to_string(),
            run.engine_counters.segment_count.to_string(),
            run.engine_counters.segment_total_bytes.to_string(),
            run.engine_counters.promotion_latency_count.to_string(),
            run.engine_counters.promotion_latency_total_us.to_string(),
            run.engine_counters.promotion_latency_max_us.to_string(),
            run.engine_counters.eviction_latency_count.to_string(),
            run.engine_counters.eviction_latency_total_us.to_string(),
            run.engine_counters.eviction_latency_max_us.to_string(),
            run.engine_counters.cache_items.to_string(),
            run.engine_counters.disk_items.to_string(),
            run.engine_counters.items.to_string(),
            format!("{:.6}", run.storage.cache_hit_ratio),
            format!("{:.6}", run.storage.promotion_ratio),
            format!("{:.6}", run.storage.eviction_ratio),
            run.storage.disk_queue_depth.to_string(),
            format!("{:.4}", run.storage.wal_flush_time_us),
            run.storage.average_segment_size_bytes.to_string(),
            format!("{:.4}", run.storage.promotion_latency_us),
            format!("{:.4}", run.storage.eviction_latency_us),
            format!("{:.6}", run.storage.write_amplification),
            run.failed_ops.to_string(),
        ])?;
    }

    writer.flush()?;
    Ok(())
}

fn optional_u64(value: Option<u64>) -> String {
    value.map(|value| value.to_string()).unwrap_or_default()
}

fn optional_f64(value: Option<f64>) -> String {
    value.map(|value| format!("{value:.6}")).unwrap_or_default()
}
