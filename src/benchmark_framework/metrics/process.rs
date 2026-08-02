use std::collections::HashSet;
use std::fs;
use std::path::Path;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use tokio::task::JoinHandle;

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
pub struct ProcSnapshot {
    pub proc_cpu_jiffies: u64,
    pub user_cpu_jiffies: u64,
    pub system_cpu_jiffies: u64,
    pub total_cpu_jiffies: u64,
    pub logical_cpu_count: u64,
    pub rss_bytes: u64,
    pub voluntary_ctx: u64,
    pub nonvoluntary_ctx: u64,
    pub cpu_migrations: u64,
    pub thread_count: u64,
    pub read_bytes: u64,
    pub write_bytes: u64,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
pub struct ProcSamples {
    pub samples: u64,
    pub rss_max: u64,
    pub rss_sum: u128,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
pub struct DiskStats {
    pub read_ios: u64,
    pub write_ios: u64,
    pub read_bytes: u64,
    pub write_bytes: u64,
}

#[derive(Debug, Clone, Copy)]
enum SnapshotScope {
    ProcessTree,
    ProcessOnly,
}

pub fn snapshot(root_pid: u32) -> Result<ProcSnapshot> {
    snapshot_at(Path::new("/proc"), root_pid)
}

pub fn snapshot_process(pid: u32) -> Result<ProcSnapshot> {
    snapshot_process_with_host_at(Path::new("/proc"), pid)
}

pub fn process_start_time_ticks(pid: u32) -> Result<u64> {
    let stat = fs::read_to_string(Path::new("/proc").join(pid.to_string()).join("stat"))
        .with_context(|| format!("read /proc/{pid}/stat failed"))?;
    parse_process_start_time_ticks(stat.as_str())
}

fn snapshot_at(proc_root: &Path, root_pid: u32) -> Result<ProcSnapshot> {
    let (total_cpu_jiffies, logical_cpu_count) = read_host_cpu_at(proc_root)?;
    let process_ids = process_tree_pids_at(proc_root, root_pid)?;
    let mut aggregate = ProcSnapshot {
        total_cpu_jiffies,
        logical_cpu_count,
        ..ProcSnapshot::default()
    };

    for pid in process_ids {
        match snapshot_process_at(proc_root, pid) {
            Ok(process) => {
                aggregate.proc_cpu_jiffies = aggregate
                    .proc_cpu_jiffies
                    .saturating_add(process.proc_cpu_jiffies);
                aggregate.user_cpu_jiffies = aggregate
                    .user_cpu_jiffies
                    .saturating_add(process.user_cpu_jiffies);
                aggregate.system_cpu_jiffies = aggregate
                    .system_cpu_jiffies
                    .saturating_add(process.system_cpu_jiffies);
                aggregate.rss_bytes = aggregate.rss_bytes.saturating_add(process.rss_bytes);
                aggregate.voluntary_ctx = aggregate
                    .voluntary_ctx
                    .saturating_add(process.voluntary_ctx);
                aggregate.nonvoluntary_ctx = aggregate
                    .nonvoluntary_ctx
                    .saturating_add(process.nonvoluntary_ctx);
                aggregate.cpu_migrations = aggregate
                    .cpu_migrations
                    .saturating_add(process.cpu_migrations);
                aggregate.thread_count =
                    aggregate.thread_count.saturating_add(process.thread_count);
                aggregate.read_bytes = aggregate.read_bytes.saturating_add(process.read_bytes);
                aggregate.write_bytes = aggregate.write_bytes.saturating_add(process.write_bytes);
            }
            Err(err) if pid == root_pid => return Err(err),
            Err(_) => {}
        }
    }

    Ok(aggregate)
}

fn snapshot_process_with_host_at(proc_root: &Path, pid: u32) -> Result<ProcSnapshot> {
    let (total_cpu_jiffies, logical_cpu_count) = read_host_cpu_at(proc_root)?;
    let mut process = snapshot_process_at(proc_root, pid)?;
    process.total_cpu_jiffies = total_cpu_jiffies;
    process.logical_cpu_count = logical_cpu_count;
    Ok(process)
}

fn read_host_cpu_at(proc_root: &Path) -> Result<(u64, u64)> {
    let raw = fs::read_to_string(proc_root.join("stat")).context("read /proc/stat failed")?;
    Ok((
        parse_total_cpu_jiffies(raw.as_str())?,
        parse_logical_cpu_count(raw.as_str()),
    ))
}

fn snapshot_process_at(proc_root: &Path, pid: u32) -> Result<ProcSnapshot> {
    let stat = fs::read_to_string(proc_root.join(pid.to_string()).join("stat"))
        .with_context(|| format!("read /proc/{pid}/stat failed"))?;
    let status = fs::read_to_string(proc_root.join(pid.to_string()).join("status"))
        .with_context(|| format!("read /proc/{pid}/status failed"))?;
    // Container processes owned by another UID commonly deny /proc/<pid>/io.
    // CPU and RSS remain observable, while unavailable I/O counters stay zero.
    let io = fs::read_to_string(proc_root.join(pid.to_string()).join("io")).unwrap_or_default();

    let (user_cpu_jiffies, system_cpu_jiffies) = parse_proc_cpu_times(stat.as_str())?;
    let proc_cpu_jiffies = user_cpu_jiffies.saturating_add(system_cpu_jiffies);
    let rss_bytes = parse_status_u64(status.as_str(), "VmRSS:").unwrap_or(0) * 1024;
    let status_voluntary =
        parse_status_u64(status.as_str(), "voluntary_ctxt_switches:").unwrap_or(0);
    let status_nonvoluntary =
        parse_status_u64(status.as_str(), "nonvoluntary_ctxt_switches:").unwrap_or(0);
    let status_threads = parse_status_u64(status.as_str(), "Threads:").unwrap_or(1);
    let scheduler = read_thread_scheduler_at(proc_root, pid).unwrap_or(ThreadSchedulerStats {
        voluntary_ctx: status_voluntary,
        nonvoluntary_ctx: status_nonvoluntary,
        cpu_migrations: 0,
        thread_count: status_threads,
    });
    let read_bytes = parse_io_u64(io.as_str(), "read_bytes:").unwrap_or(0);
    let write_bytes = parse_io_u64(io.as_str(), "write_bytes:").unwrap_or(0);

    Ok(ProcSnapshot {
        proc_cpu_jiffies,
        user_cpu_jiffies,
        system_cpu_jiffies,
        rss_bytes,
        voluntary_ctx: scheduler.voluntary_ctx,
        nonvoluntary_ctx: scheduler.nonvoluntary_ctx,
        cpu_migrations: scheduler.cpu_migrations,
        thread_count: scheduler.thread_count,
        read_bytes,
        write_bytes,
        ..ProcSnapshot::default()
    })
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct ThreadSchedulerStats {
    voluntary_ctx: u64,
    nonvoluntary_ctx: u64,
    cpu_migrations: u64,
    thread_count: u64,
}

fn read_thread_scheduler_at(proc_root: &Path, pid: u32) -> Result<ThreadSchedulerStats> {
    let tasks = fs::read_dir(proc_root.join(pid.to_string()).join("task"))
        .with_context(|| format!("read /proc/{pid}/task failed"))?;
    let mut aggregate = ThreadSchedulerStats::default();
    for task in tasks {
        let Ok(task) = task else {
            continue;
        };
        let Ok(sched) = fs::read_to_string(task.path().join("sched")) else {
            continue;
        };
        aggregate.voluntary_ctx = aggregate.voluntary_ctx.saturating_add(
            parse_scheduler_u64(sched.as_str(), "nr_voluntary_switches").unwrap_or(0),
        );
        aggregate.nonvoluntary_ctx = aggregate.nonvoluntary_ctx.saturating_add(
            parse_scheduler_u64(sched.as_str(), "nr_involuntary_switches").unwrap_or(0),
        );
        aggregate.cpu_migrations = aggregate
            .cpu_migrations
            .saturating_add(parse_scheduler_u64(sched.as_str(), "se.nr_migrations").unwrap_or(0));
        aggregate.thread_count = aggregate.thread_count.saturating_add(1);
    }
    if aggregate.thread_count == 0 {
        bail!("process {pid} has no observable threads");
    }
    Ok(aggregate)
}

fn process_tree_pids_at(proc_root: &Path, root_pid: u32) -> Result<Vec<u32>> {
    if !proc_root.join(root_pid.to_string()).join("stat").is_file() {
        bail!("process {root_pid} is not running");
    }

    let mut process_ids = vec![root_pid];
    let mut seen = HashSet::from([root_pid]);
    let mut cursor = 0usize;
    while cursor < process_ids.len() {
        let pid = process_ids[cursor];
        cursor += 1;
        let Ok(tasks) = fs::read_dir(proc_root.join(pid.to_string()).join("task")) else {
            continue;
        };
        for task in tasks.flatten() {
            let Ok(children) = fs::read_to_string(task.path().join("children")) else {
                continue;
            };
            for child in children.split_whitespace() {
                if let Ok(child_pid) = child.parse::<u32>()
                    && seen.insert(child_pid)
                {
                    process_ids.push(child_pid);
                }
            }
        }
    }
    Ok(process_ids)
}

pub fn read_diskstats(device: &str) -> Result<DiskStats> {
    read_diskstats_at(Path::new("/proc/diskstats"), device)
}

fn read_diskstats_at(path: &Path, device: &str) -> Result<DiskStats> {
    let raw = fs::read_to_string(path).context("read /proc/diskstats failed")?;
    parse_diskstats(raw.as_str(), device)
}

fn parse_diskstats(raw: &str, device: &str) -> Result<DiskStats> {
    for line in raw.lines() {
        let cols: Vec<&str> = line.split_whitespace().collect();
        if cols.len() < 14 {
            continue;
        }
        if cols[2] == device {
            let read_ios = cols[3].parse::<u64>().unwrap_or(0);
            let read_sectors = cols[5].parse::<u64>().unwrap_or(0);
            let write_ios = cols[7].parse::<u64>().unwrap_or(0);
            let write_sectors = cols[9].parse::<u64>().unwrap_or(0);
            return Ok(DiskStats {
                read_ios,
                write_ios,
                read_bytes: read_sectors.saturating_mul(512),
                write_bytes: write_sectors.saturating_mul(512),
            });
        }
    }
    bail!("disk device {device} not found in /proc/diskstats");
}

pub fn start_sampling(pid: u32) -> (watch::Sender<bool>, JoinHandle<ProcSamples>) {
    start_sampling_scope(pid, SnapshotScope::ProcessTree)
}

pub fn start_process_sampling(pid: u32) -> (watch::Sender<bool>, JoinHandle<ProcSamples>) {
    start_sampling_scope(pid, SnapshotScope::ProcessOnly)
}

fn start_sampling_scope(
    pid: u32,
    scope: SnapshotScope,
) -> (watch::Sender<bool>, JoinHandle<ProcSamples>) {
    let (tx, rx) = watch::channel(false);
    let handle = tokio::spawn(async move {
        let mut samples = ProcSamples::default();
        loop {
            if *rx.borrow() {
                break;
            }
            let rss_result = match scope {
                SnapshotScope::ProcessTree => process_tree_rss_at(Path::new("/proc"), pid),
                SnapshotScope::ProcessOnly => process_rss_at(Path::new("/proc"), pid),
            };
            if let Ok(rss_bytes) = rss_result {
                samples.samples = samples.samples.saturating_add(1);
                samples.rss_sum = samples.rss_sum.saturating_add(rss_bytes as u128);
                if rss_bytes > samples.rss_max {
                    samples.rss_max = rss_bytes;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        samples
    });
    (tx, handle)
}

fn process_tree_rss_at(proc_root: &Path, root_pid: u32) -> Result<u64> {
    let process_ids = process_tree_pids_at(proc_root, root_pid)?;
    let mut rss_bytes = 0u64;
    for pid in process_ids {
        match process_rss_at(proc_root, pid) {
            Ok(process_rss) => rss_bytes = rss_bytes.saturating_add(process_rss),
            Err(error) if pid == root_pid => return Err(error),
            Err(_) => {}
        }
    }
    Ok(rss_bytes)
}

fn process_rss_at(proc_root: &Path, pid: u32) -> Result<u64> {
    let status = fs::read_to_string(proc_root.join(pid.to_string()).join("status"))
        .with_context(|| format!("read /proc/{pid}/status failed"))?;
    Ok(parse_status_u64(status.as_str(), "VmRSS:").unwrap_or(0) * 1024)
}

#[cfg(test)]
fn parse_proc_cpu_jiffies(stat_line: &str) -> Result<u64> {
    let (user, system) = parse_proc_cpu_times(stat_line)?;
    Ok(user.saturating_add(system))
}

fn parse_proc_cpu_times(stat_line: &str) -> Result<(u64, u64)> {
    let right = stat_line
        .rsplit_once(") ")
        .context("unexpected /proc/<pid>/stat format")?
        .1;
    let fields: Vec<&str> = right.split_whitespace().collect();
    if fields.len() <= 12 {
        bail!("stat fields too short");
    }
    let utime = fields[11].parse::<u64>().unwrap_or(0);
    let stime = fields[12].parse::<u64>().unwrap_or(0);
    Ok((utime, stime))
}

fn parse_process_start_time_ticks(stat_line: &str) -> Result<u64> {
    let right = stat_line
        .rsplit_once(") ")
        .context("unexpected /proc/<pid>/stat format")?
        .1;
    let fields: Vec<&str> = right.split_whitespace().collect();
    if fields.len() <= 19 {
        bail!("stat fields too short for process start time");
    }
    fields[19]
        .parse::<u64>()
        .context("invalid process start time in /proc/<pid>/stat")
}

fn parse_total_cpu_jiffies(stat_raw: &str) -> Result<u64> {
    let first = stat_raw
        .lines()
        .next()
        .context("missing first /proc/stat line")?;
    let cols: Vec<&str> = first.split_whitespace().collect();
    if cols.len() < 8 {
        bail!("unexpected /proc/stat first line");
    }
    let mut sum = 0u64;
    for token in cols.iter().skip(1) {
        sum = sum.saturating_add(token.parse::<u64>().unwrap_or(0));
    }
    Ok(sum)
}

fn parse_logical_cpu_count(stat_raw: &str) -> u64 {
    stat_raw
        .lines()
        .filter(|line| {
            line.strip_prefix("cpu")
                .and_then(|suffix| suffix.as_bytes().first())
                .is_some_and(u8::is_ascii_digit)
        })
        .count() as u64
}

fn parse_status_u64(raw: &str, key: &str) -> Option<u64> {
    for line in raw.lines() {
        if line.starts_with(key) {
            let token = line.split_whitespace().nth(1)?;
            return token.parse::<u64>().ok();
        }
    }
    None
}

fn parse_io_u64(raw: &str, key: &str) -> Option<u64> {
    for line in raw.lines() {
        if line.starts_with(key) {
            let token = line.split_whitespace().nth(1)?;
            return token.parse::<u64>().ok();
        }
    }
    None
}

fn parse_scheduler_u64(raw: &str, key: &str) -> Option<u64> {
    for line in raw.lines() {
        if let Some((name, value)) = line.split_once(':')
            && name.trim() == key
        {
            return value.trim().parse::<u64>().ok();
        }
    }
    None
}

pub fn cpu_affinity(pid: u32) -> Result<String> {
    cpu_affinity_at(Path::new("/proc"), pid)
}

fn cpu_affinity_at(proc_root: &Path, pid: u32) -> Result<String> {
    let status = fs::read_to_string(proc_root.join(pid.to_string()).join("status"))
        .with_context(|| format!("read /proc/{pid}/status failed"))?;
    parse_status_value(status.as_str(), "Cpus_allowed_list:")
        .map(str::to_string)
        .with_context(|| format!("Cpus_allowed_list missing for PID {pid}"))
}

fn parse_status_value<'a>(raw: &'a str, key: &str) -> Option<&'a str> {
    raw.lines()
        .find_map(|line| line.strip_prefix(key).map(str::trim))
        .filter(|value| !value.is_empty())
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]
    use std::time::Duration;

    use super::{
        cpu_affinity, cpu_affinity_at, parse_diskstats, parse_io_u64, parse_logical_cpu_count,
        parse_proc_cpu_jiffies, parse_proc_cpu_times, parse_scheduler_u64, parse_status_u64,
        parse_status_value, parse_total_cpu_jiffies, process_tree_pids_at, read_diskstats_at,
        read_thread_scheduler_at, snapshot, snapshot_at, snapshot_process, start_process_sampling,
        start_sampling,
    };

    #[test]
    fn current_process_snapshot_reports_cpu_domain_and_memory() {
        let process_id = std::process::id();
        let process_ids = process_tree_pids_at(std::path::Path::new("/proc"), process_id)
            .expect("current process tree");
        let sample = snapshot(process_id).expect("current process snapshot");

        assert!(process_ids.contains(&process_id));
        assert!(sample.total_cpu_jiffies > 0);
        assert!(sample.logical_cpu_count > 0);
        assert_eq!(
            sample.proc_cpu_jiffies,
            sample
                .user_cpu_jiffies
                .saturating_add(sample.system_cpu_jiffies)
        );
        assert!(sample.rss_bytes > 0);
        assert!(sample.thread_count > 0);
        assert!(!cpu_affinity(process_id).expect("CPU affinity").is_empty());
        assert!(
            snapshot_process(process_id)
                .expect("process-only snapshot")
                .rss_bytes
                > 0
        );
    }

    #[test]
    fn process_tree_discovers_a_live_direct_child() {
        let mut child = std::process::Command::new("sleep")
            .arg("2")
            .spawn()
            .expect("spawn child fixture");
        let child_pid = child.id();
        let process_ids = process_tree_pids_at(std::path::Path::new("/proc"), std::process::id())
            .expect("current process tree with child");
        let _ = child.kill();
        let _ = child.wait();
        assert!(process_ids.contains(&child_pid));
    }

    #[test]
    fn synthetic_proc_tree_covers_root_failure_vanished_children_and_missing_task_directories() {
        let temp = tempfile::tempdir().expect("synthetic proc root");
        std::fs::write(temp.path().join("stat"), "cpu 1 2 3 4 5 6 7\n").expect("CPU stat");
        let root = temp.path().join("10");
        let task = root.join("task").join("10");
        std::fs::create_dir_all(&task).expect("root task");
        std::fs::write(root.join("stat"), "10 (root) R 1 2 3 4 5 6 7 8 9 10 11 12")
            .expect("root stat");
        std::fs::write(root.join("status"), "VmRSS:\t1 kB\n").expect("root status");
        std::fs::write(task.join("children"), "11 11 12 invalid\n").expect("children");
        std::fs::create_dir_all(root.join("task").join("missing-children"))
            .expect("task without children file");

        let child = temp.path().join("11");
        std::fs::create_dir_all(&child).expect("child without task directory");
        std::fs::write(
            child.join("stat"),
            "11 (child) R 1 2 3 4 5 6 7 8 9 10 11 12",
        )
        .expect("child stat");
        std::fs::write(child.join("status"), "VmRSS:\t2 kB\n").expect("child status");

        let pids = process_tree_pids_at(temp.path(), 10).expect("synthetic process tree");
        assert_eq!(pids, vec![10, 11, 12]);
        let sample = snapshot_at(temp.path(), 10).expect("vanished child is ignored");
        assert_eq!(sample.rss_bytes, 3 * 1024);

        std::fs::remove_file(root.join("status")).expect("remove root status");
        assert!(snapshot_at(temp.path(), 10).is_err());
        assert!(snapshot_at(&temp.path().join("missing"), 10).is_err());

        std::fs::write(temp.path().join("stat"), "malformed").expect("malformed CPU stat");
        assert!(snapshot_at(temp.path(), 10).is_err());

        std::fs::write(temp.path().join("stat"), "cpu 1 2 3 4 5 6 7\n").expect("CPU stat");
        std::fs::write(root.join("status"), "VmRSS:\t1 kB\n").expect("root status");
        std::fs::write(root.join("stat"), "malformed process stat")
            .expect("malformed process stat");
        assert!(snapshot_at(temp.path(), 10).is_err());
        assert!(read_diskstats_at(&temp.path().join("missing-diskstats"), "nvme0n1").is_err());
    }

    #[test]
    fn missing_process_is_rejected() {
        let error = snapshot(u32::MAX).expect_err("unknown PID must fail");

        assert!(error.to_string().contains("is not running"));
    }

    #[test]
    fn proc_stat_parsers_handle_names_boundaries_and_malformed_values() {
        let stat = "42 (worker name) R 1 2 3 4 5 6 7 8 9 10 11 12";
        assert_eq!(parse_proc_cpu_jiffies(stat).expect("process stat"), 23);
        assert_eq!(parse_proc_cpu_times(stat).expect("process times"), (11, 12));

        let invalid_times = "42 (worker) R 1 2 3 4 5 6 7 8 9 10 invalid invalid";
        assert_eq!(
            parse_proc_cpu_jiffies(invalid_times).expect("invalid times become zero"),
            0
        );
        assert!(parse_proc_cpu_jiffies("missing separator").is_err());
        assert!(parse_proc_cpu_jiffies("1 (short) R 1").is_err());

        assert_eq!(
            parse_total_cpu_jiffies("cpu 1 2 3 4 5 6 7\ncpu0 1").expect("aggregate CPU stat"),
            28
        );
        assert_eq!(
            parse_total_cpu_jiffies("cpu 1 invalid 3 4 5 6 7")
                .expect("invalid aggregate field becomes zero"),
            26
        );
        assert!(parse_total_cpu_jiffies("").is_err());
        assert!(parse_total_cpu_jiffies("cpu 1 2").is_err());
        assert_eq!(
            parse_logical_cpu_count("cpu 10 20\ncpu0 1 2\ncpu1 3 4\nintr 1\n"),
            2
        );
    }

    #[test]
    fn status_and_io_parsers_require_the_requested_numeric_field() {
        let status = "Name:\ttest\nVmRSS:\t123 kB\ninvalid:\tnan\nmissing:\n";
        assert_eq!(parse_status_u64(status, "VmRSS:"), Some(123));
        assert_eq!(parse_status_u64(status, "invalid:"), None);
        assert_eq!(parse_status_u64(status, "missing:"), None);
        assert_eq!(parse_status_u64(status, "unknown:"), None);

        let io = "read_bytes: 456\nwrite_bytes: invalid\nmissing:\n";
        assert_eq!(parse_io_u64(io, "read_bytes:"), Some(456));
        assert_eq!(parse_io_u64(io, "write_bytes:"), None);
        assert_eq!(parse_io_u64(io, "missing:"), None);
        assert_eq!(parse_io_u64(io, "unknown:"), None);

        let scheduler = "worker (1)\nse.nr_migrations : 7\nnr_voluntary_switches : 11\nbad : nan\n";
        assert_eq!(parse_scheduler_u64(scheduler, "se.nr_migrations"), Some(7));
        assert_eq!(
            parse_scheduler_u64(scheduler, "nr_voluntary_switches"),
            Some(11)
        );
        assert_eq!(parse_scheduler_u64(scheduler, "bad"), None);
        assert_eq!(parse_scheduler_u64(scheduler, "unknown"), None);

        assert_eq!(
            parse_status_value(
                "Name:\ttest\nCpus_allowed_list:\t0-3\n",
                "Cpus_allowed_list:"
            ),
            Some("0-3")
        );
    }

    #[test]
    fn synthetic_scheduler_and_affinity_aggregate_every_thread() {
        let temp = tempfile::tempdir().expect("synthetic proc");
        let process = temp.path().join("42");
        for thread in ["42", "43"] {
            let task = process.join("task").join(thread);
            std::fs::create_dir_all(&task).expect("task directory");
            std::fs::write(
                task.join("sched"),
                format!(
                    "thread ({thread})\n\
                     se.nr_migrations : {thread}\n\
                     nr_voluntary_switches : 2\n\
                     nr_involuntary_switches : 3\n"
                ),
            )
            .expect("scheduler fixture");
        }
        std::fs::write(
            process.join("status"),
            "Name:\tfixture\nCpus_allowed_list:\t1-2\n",
        )
        .expect("status fixture");

        let scheduler = read_thread_scheduler_at(temp.path(), 42).expect("scheduler aggregate");
        assert_eq!(scheduler.thread_count, 2);
        assert_eq!(scheduler.voluntary_ctx, 4);
        assert_eq!(scheduler.nonvoluntary_ctx, 6);
        assert_eq!(scheduler.cpu_migrations, 85);
        assert_eq!(cpu_affinity_at(temp.path(), 42).expect("affinity"), "1-2");

        std::fs::write(process.join("status"), "Name:\tfixture\n").expect("missing affinity");
        assert!(cpu_affinity_at(temp.path(), 42).is_err());
    }

    #[test]
    fn diskstats_parser_converts_sectors_and_rejects_unknown_devices() {
        let raw = "\
malformed
8 0 sda 10 0 3 0 20 0 5 0 0 0 0 0
8 1 invalid bad 0 bad 0 bad 0 bad 0 0 0 0 0
";
        let stats = parse_diskstats(raw, "sda").expect("known disk");
        assert_eq!(stats.read_ios, 10);
        assert_eq!(stats.write_ios, 20);
        assert_eq!(stats.read_bytes, 1_536);
        assert_eq!(stats.write_bytes, 2_560);

        let invalid = parse_diskstats(raw, "invalid").expect("invalid counters default to zero");
        assert_eq!(invalid.read_ios, 0);
        assert_eq!(invalid.write_ios, 0);
        assert_eq!(invalid.read_bytes, 0);
        assert_eq!(invalid.write_bytes, 0);
        assert!(parse_diskstats(raw, "nvme-missing").is_err());
    }

    #[tokio::test]
    async fn process_sampler_collects_and_stops_on_signal() {
        let (stop, handle) = start_sampling(std::process::id());
        tokio::time::sleep(Duration::from_millis(150)).await;
        stop.send(true).expect("stop sampler");

        let samples = handle.await.expect("join sampler");

        assert!(samples.samples >= 1);
        assert!(samples.rss_max > 0);
        assert!(samples.rss_sum >= samples.rss_max as u128);
    }

    #[tokio::test]
    async fn process_only_sampler_collects_without_descendant_aggregation() {
        let (stop, handle) = start_process_sampling(std::process::id());
        tokio::time::sleep(Duration::from_millis(5)).await;
        stop.send(true).expect("stop sampler");
        let samples = handle.await.expect("join sampler");
        assert!(samples.samples >= 1);
        assert!(samples.rss_max > 0);
    }

    #[tokio::test]
    async fn process_sampler_tolerates_a_process_that_is_already_absent() {
        let (stop, handle) = start_sampling(u32::MAX);
        tokio::time::sleep(Duration::from_millis(5)).await;
        stop.send(true).expect("stop absent-process sampler");
        let samples = handle.await.expect("join absent-process sampler");
        assert_eq!(samples.samples, 0);
        assert_eq!(samples.rss_max, 0);
    }
}
