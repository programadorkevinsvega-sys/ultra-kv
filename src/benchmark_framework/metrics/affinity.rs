use std::fs;
use std::io;

use anyhow::{Context, Result, bail};

pub struct ProcessAffinityGuard {
    original: Vec<(libc::pid_t, libc::cpu_set_t)>,
}

impl ProcessAffinityGuard {
    pub fn apply(pid: u32, specification: &str) -> Result<Self> {
        let cpus = parse_cpu_set(specification)?;
        let requested = cpu_mask(&cpus);
        let task_ids = process_task_ids(pid)?;
        let mut original = Vec::with_capacity(task_ids.len());

        for task_id in task_ids {
            let mut previous = empty_cpu_mask();
            // SAFETY: `previous` points to a valid cpu_set_t of the declared size.
            let read_result = unsafe {
                libc::sched_getaffinity(
                    task_id,
                    std::mem::size_of::<libc::cpu_set_t>(),
                    &mut previous,
                )
            };
            if read_result != 0 {
                let error = io::Error::last_os_error();
                if error.raw_os_error() == Some(libc::ESRCH) {
                    continue;
                }
                restore_affinity(&original);
                return Err(error)
                    .with_context(|| format!("read CPU affinity for task {task_id} failed"));
            }

            // SAFETY: `requested` points to a valid initialized cpu_set_t.
            let write_result = unsafe {
                libc::sched_setaffinity(task_id, std::mem::size_of::<libc::cpu_set_t>(), &requested)
            };
            if write_result != 0 {
                let error = io::Error::last_os_error();
                if error.raw_os_error() == Some(libc::ESRCH) {
                    continue;
                }
                restore_affinity(&original);
                return Err(error).with_context(|| {
                    format!(
                        "apply CPU set `{specification}` to task {task_id} failed; check cgroup \
                         limits and process ownership"
                    )
                });
            }
            original.push((task_id, previous));
        }

        if original.is_empty() {
            bail!("process {pid} has no live tasks to constrain");
        }
        Ok(Self { original })
    }
}

impl Drop for ProcessAffinityGuard {
    fn drop(&mut self) {
        restore_affinity(&self.original);
    }
}

fn restore_affinity(original: &[(libc::pid_t, libc::cpu_set_t)]) {
    for (task_id, mask) in original {
        // SAFETY: every mask was initialized by sched_getaffinity for this task.
        let _ = unsafe {
            libc::sched_setaffinity(*task_id, std::mem::size_of::<libc::cpu_set_t>(), mask)
        };
    }
}

fn process_task_ids(pid: u32) -> Result<Vec<libc::pid_t>> {
    let task_dir = format!("/proc/{pid}/task");
    let entries = fs::read_dir(&task_dir)
        .with_context(|| format!("read process task directory {task_dir}"))?;
    let mut task_ids = Vec::new();
    for entry in entries {
        let entry = entry.with_context(|| format!("read task entry under {task_dir}"))?;
        let Some(raw) = entry.file_name().to_str().map(str::to_string) else {
            continue;
        };
        if let Ok(task_id) = raw.parse::<libc::pid_t>() {
            task_ids.push(task_id);
        }
    }
    task_ids.sort_unstable();
    Ok(task_ids)
}

fn empty_cpu_mask() -> libc::cpu_set_t {
    // SAFETY: cpu_set_t is a plain C bitset and CPU_ZERO initializes all bits.
    let mut mask = unsafe { std::mem::zeroed::<libc::cpu_set_t>() };
    // SAFETY: `mask` is a valid cpu_set_t.
    unsafe { libc::CPU_ZERO(&mut mask) };
    mask
}

fn cpu_mask(cpus: &[usize]) -> libc::cpu_set_t {
    let mut mask = empty_cpu_mask();
    for cpu in cpus {
        // SAFETY: parse_cpu_set guarantees every CPU is below CPU_SETSIZE.
        unsafe { libc::CPU_SET(*cpu, &mut mask) };
    }
    mask
}

pub(crate) fn parse_cpu_set(specification: &str) -> Result<Vec<usize>> {
    let specification = specification.trim();
    if specification.is_empty() {
        bail!("CPU set must not be empty");
    }

    let mut cpus = Vec::new();
    for component in specification.split(',') {
        let component = component.trim();
        if component.is_empty() {
            bail!("CPU set contains an empty component");
        }
        if let Some((start, end)) = component.split_once('-') {
            let start = parse_cpu_index(start)?;
            let end = parse_cpu_index(end)?;
            if start > end {
                bail!("CPU range start {start} exceeds end {end}");
            }
            for cpu in start..=end {
                push_unique_cpu(&mut cpus, cpu);
            }
        } else {
            push_unique_cpu(&mut cpus, parse_cpu_index(component)?);
        }
    }
    cpus.sort_unstable();
    Ok(cpus)
}

fn parse_cpu_index(raw: &str) -> Result<usize> {
    let cpu = raw
        .trim()
        .parse::<usize>()
        .with_context(|| format!("invalid CPU index `{raw}`"))?;
    if cpu >= libc::CPU_SETSIZE as usize {
        bail!("CPU index {cpu} exceeds CPU_SETSIZE");
    }
    Ok(cpu)
}

fn push_unique_cpu(cpus: &mut Vec<usize>, cpu: usize) {
    if !cpus.contains(&cpu) {
        cpus.push(cpu);
    }
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]

    use super::{ProcessAffinityGuard, parse_cpu_set};
    use crate::benchmark_framework::metrics::process::cpu_affinity;

    #[test]
    fn cpu_set_parser_accepts_ranges_deduplicates_and_rejects_invalid_inputs() {
        assert_eq!(
            parse_cpu_set("3,1-2,2").expect("valid CPU set"),
            vec![1, 2, 3]
        );
        for invalid in ["", ",", "1,,2", "x", "3-1"] {
            assert!(parse_cpu_set(invalid).is_err(), "{invalid} must fail");
        }
    }

    #[test]
    fn affinity_guard_applies_and_restores_a_child_process() {
        let mut child = std::process::Command::new("sleep")
            .arg("2")
            .spawn()
            .expect("spawn affinity fixture");
        let pid = child.id();
        let before = cpu_affinity(pid).expect("initial affinity");
        let first_cpu = parse_cpu_set(&before)
            .expect("kernel CPU list")
            .into_iter()
            .next()
            .expect("at least one allowed CPU");
        {
            let _guard =
                ProcessAffinityGuard::apply(pid, first_cpu.to_string().as_str()).expect("pin self");
            assert_eq!(
                cpu_affinity(pid).expect("constrained affinity"),
                first_cpu.to_string()
            );
        }
        assert_eq!(cpu_affinity(pid).expect("restored affinity"), before);
        let _ = child.kill();
        let _ = child.wait();
    }
}
