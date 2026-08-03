pub mod affinity;
pub mod embedded;
pub mod perf;
pub mod process;
pub mod remote_agent;

use crate::benchmark_framework::metrics::process::{DiskStats, ProcSamples, ProcSnapshot};
use crate::benchmark_framework::model::SystemStats;

pub fn build_system_stats(
    start: ProcSnapshot,
    end: ProcSnapshot,
    sampled: ProcSamples,
    disk_start: DiskStats,
    disk_end: DiskStats,
    elapsed_secs: f64,
) -> SystemStats {
    let safe_elapsed = if elapsed_secs > 0.0 {
        elapsed_secs
    } else {
        1.0
    };

    let proc_cpu_delta = end.proc_cpu_jiffies.saturating_sub(start.proc_cpu_jiffies) as f64;
    let user_cpu_delta = end.user_cpu_jiffies.saturating_sub(start.user_cpu_jiffies) as f64;
    let system_cpu_delta = end
        .system_cpu_jiffies
        .saturating_sub(start.system_cpu_jiffies) as f64;
    let total_cpu_delta = end
        .total_cpu_jiffies
        .saturating_sub(start.total_cpu_jiffies) as f64;
    let cpu_share = if total_cpu_delta > 0.0 {
        proc_cpu_delta / total_cpu_delta
    } else {
        0.0
    };
    let user_cpu_share = if total_cpu_delta > 0.0 {
        user_cpu_delta / total_cpu_delta
    } else {
        0.0
    };
    let system_cpu_share = if total_cpu_delta > 0.0 {
        system_cpu_delta / total_cpu_delta
    } else {
        0.0
    };
    let logical_cpu_count = end.logical_cpu_count.max(start.logical_cpu_count) as f64;

    let read_ios = disk_end.read_ios.saturating_sub(disk_start.read_ios);
    let write_ios = disk_end.write_ios.saturating_sub(disk_start.write_ios);
    let iops = (read_ios.saturating_add(write_ios) as f64) / safe_elapsed;

    let disk_read_bytes = disk_end.read_bytes.saturating_sub(disk_start.read_bytes);
    let disk_write_bytes = disk_end.write_bytes.saturating_sub(disk_start.write_bytes);

    let process_read_bytes = end.read_bytes.saturating_sub(start.read_bytes);
    let process_write_bytes = end.write_bytes.saturating_sub(start.write_bytes);

    let voluntary_context_switches = end.voluntary_ctx.saturating_sub(start.voluntary_ctx);
    let involuntary_context_switches = end.nonvoluntary_ctx.saturating_sub(start.nonvoluntary_ctx);
    let context_switches = voluntary_context_switches.saturating_add(involuntary_context_switches);

    let ram_avg_bytes = if sampled.samples == 0 {
        0
    } else {
        (sampled.rss_sum / (sampled.samples as u128)) as u64
    };

    SystemStats {
        cpu_percent: cpu_share * 100.0,
        user_cpu_percent: user_cpu_share * 100.0,
        system_cpu_percent: system_cpu_share * 100.0,
        cpu_core_equivalents: cpu_share * logical_cpu_count,
        user_cpu_core_equivalents: user_cpu_share * logical_cpu_count,
        system_cpu_core_equivalents: system_cpu_share * logical_cpu_count,
        ram_max_bytes: sampled.rss_max,
        ram_avg_bytes,
        iops,
        bytes_read: process_read_bytes,
        bytes_written: process_write_bytes,
        disk_read_mb_s: (disk_read_bytes as f64) / (1024.0 * 1024.0) / safe_elapsed,
        disk_write_mb_s: (disk_write_bytes as f64) / (1024.0 * 1024.0) / safe_elapsed,
        context_switches,
        voluntary_context_switches,
        involuntary_context_switches,
        cpu_migrations: end.cpu_migrations.saturating_sub(start.cpu_migrations),
        thread_count_start: start.thread_count,
        thread_count_end: end.thread_count,
    }
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]
    use super::build_system_stats;
    use crate::benchmark_framework::metrics::process::{DiskStats, ProcSamples, ProcSnapshot};

    #[test]
    fn system_stats_use_process_tree_disk_and_sample_deltas() {
        let start = ProcSnapshot {
            proc_cpu_jiffies: 100,
            user_cpu_jiffies: 60,
            system_cpu_jiffies: 40,
            total_cpu_jiffies: 1_000,
            logical_cpu_count: 8,
            voluntary_ctx: 10,
            nonvoluntary_ctx: 5,
            cpu_migrations: 4,
            thread_count: 7,
            read_bytes: 1_000,
            write_bytes: 2_000,
            ..ProcSnapshot::default()
        };
        let end = ProcSnapshot {
            proc_cpu_jiffies: 150,
            user_cpu_jiffies: 90,
            system_cpu_jiffies: 60,
            total_cpu_jiffies: 1_500,
            logical_cpu_count: 8,
            voluntary_ctx: 14,
            nonvoluntary_ctx: 8,
            cpu_migrations: 10,
            thread_count: 8,
            read_bytes: 5_000,
            write_bytes: 10_000,
            ..ProcSnapshot::default()
        };
        let sampled = ProcSamples {
            samples: 4,
            rss_max: 8_192,
            rss_sum: 24_576,
        };
        let disk_start = DiskStats {
            read_ios: 10,
            write_ios: 20,
            read_bytes: 1_048_576,
            write_bytes: 2_097_152,
        };
        let disk_end = DiskStats {
            read_ios: 20,
            write_ios: 30,
            read_bytes: 3_145_728,
            write_bytes: 6_291_456,
        };

        let stats = build_system_stats(start, end, sampled, disk_start, disk_end, 2.0);

        assert!((stats.cpu_percent - 10.0).abs() < f64::EPSILON);
        assert!((stats.user_cpu_percent - 6.0).abs() < f64::EPSILON);
        assert!((stats.system_cpu_percent - 4.0).abs() < f64::EPSILON);
        assert!((stats.cpu_core_equivalents - 0.8).abs() < f64::EPSILON);
        assert!((stats.user_cpu_core_equivalents - 0.48).abs() < f64::EPSILON);
        assert!((stats.system_cpu_core_equivalents - 0.32).abs() < f64::EPSILON);
        assert!((stats.iops - 10.0).abs() < f64::EPSILON);
        assert_eq!(stats.bytes_read, 4_000);
        assert_eq!(stats.bytes_written, 8_000);
        assert!((stats.disk_read_mb_s - 1.0).abs() < f64::EPSILON);
        assert!((stats.disk_write_mb_s - 2.0).abs() < f64::EPSILON);
        assert_eq!(stats.context_switches, 7);
        assert_eq!(stats.voluntary_context_switches, 4);
        assert_eq!(stats.involuntary_context_switches, 3);
        assert_eq!(stats.cpu_migrations, 6);
        assert_eq!(stats.thread_count_start, 7);
        assert_eq!(stats.thread_count_end, 8);
        assert_eq!(stats.ram_max_bytes, 8_192);
        assert_eq!(stats.ram_avg_bytes, 6_144);
    }

    #[test]
    fn system_stats_are_safe_for_zero_elapsed_samples_and_regressed_counters() {
        let start = ProcSnapshot {
            proc_cpu_jiffies: 10,
            total_cpu_jiffies: 10,
            voluntary_ctx: 10,
            nonvoluntary_ctx: 10,
            read_bytes: 10,
            write_bytes: 10,
            ..ProcSnapshot::default()
        };

        let stats = build_system_stats(
            start,
            ProcSnapshot::default(),
            ProcSamples::default(),
            DiskStats {
                read_ios: 10,
                write_ios: 10,
                read_bytes: 10,
                write_bytes: 10,
            },
            DiskStats::default(),
            0.0,
        );

        assert_eq!(stats.cpu_percent, 0.0);
        assert_eq!(stats.iops, 0.0);
        assert_eq!(stats.bytes_read, 0);
        assert_eq!(stats.bytes_written, 0);
        assert_eq!(stats.disk_read_mb_s, 0.0);
        assert_eq!(stats.disk_write_mb_s, 0.0);
        assert_eq!(stats.context_switches, 0);
        assert_eq!(stats.ram_avg_bytes, 0);
    }
}
