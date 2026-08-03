use std::collections::{BTreeMap, HashSet};
use std::io;

use serde::{Deserialize, Serialize};

pub const TOKIO_WORKER_THREAD_PREFIX: &str = "ukv-worker-";
pub const TOKIO_BLOCKING_THREAD_PREFIX: &str = "ukv-block-";

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeCpuTopologyMode {
    #[default]
    PhysicalCoreSmt,
    LogicalVcpu,
}

impl RuntimeCpuTopologyMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::PhysicalCoreSmt => "physical_core_smt",
            Self::LogicalVcpu => "logical_vcpu",
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct RuntimeTopology {
    pub workers_requested: String,
    pub workers_created: usize,
    pub affinity_requested: String,
    pub worker_cpu_ids: Vec<usize>,
    pub allowed_cpu_ids: Vec<usize>,
    pub cpu_topology_mode: RuntimeCpuTopologyMode,
    pub available_physical_cores: Option<usize>,
    pub available_logical_cpus: usize,
    pub host_physical_cores: Option<usize>,
    pub host_logical_cpus: Option<usize>,
}

impl RuntimeTopology {
    pub fn capture(
        workers_requested: String,
        workers_created: usize,
        affinity_requested: String,
        worker_cpu_ids: Vec<usize>,
        allowed_cpu_ids: Vec<usize>,
    ) -> io::Result<Self> {
        if workers_requested.is_empty()
            || affinity_requested.is_empty()
            || workers_created == 0
            || allowed_cpu_ids.is_empty()
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "runtime topology requires workers and allowed CPUs",
            ));
        }
        if worker_cpu_ids
            .iter()
            .any(|cpu| !allowed_cpu_ids.contains(cpu))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "runtime worker CPU set exceeds allowed CPUs",
            ));
        }
        if affinity_requested != "none" && worker_cpu_ids.len() != workers_created {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "runtime worker CPU set must identify every pinned worker",
            ));
        }
        let cpu_info = std::fs::read_to_string("/proc/cpuinfo")?;
        let physical_cpu_ids = parse_physical_cpu_ids(&cpu_info, &allowed_cpu_ids);
        let (cpu_topology_mode, available_physical_cores) = if physical_cpu_ids.is_empty() {
            (RuntimeCpuTopologyMode::LogicalVcpu, None)
        } else {
            (
                RuntimeCpuTopologyMode::PhysicalCoreSmt,
                Some(physical_cpu_ids.len()),
            )
        };
        Ok(Self {
            workers_requested,
            workers_created,
            affinity_requested,
            worker_cpu_ids,
            cpu_topology_mode,
            available_physical_cores,
            available_logical_cpus: allowed_cpu_ids.len(),
            host_physical_cores: parse_physical_core_count(&cpu_info),
            host_logical_cpus: parse_logical_cpu_count(&cpu_info),
            allowed_cpu_ids,
        })
    }
}

pub fn available_parallelism_or_one(parallelism: std::io::Result<std::num::NonZeroUsize>) -> usize {
    parallelism.map_or(1, std::num::NonZeroUsize::get)
}

pub fn logical_cpu_count() -> usize {
    available_parallelism_or_one(std::thread::available_parallelism())
}

pub fn detected_physical_core_count() -> usize {
    let logical = logical_cpu_count();
    std::fs::read_to_string("/proc/cpuinfo")
        .ok()
        .as_deref()
        .and_then(parse_physical_core_count)
        .unwrap_or(logical)
        .clamp(1, logical)
}

pub fn allowed_logical_cpu_ids() -> io::Result<Vec<usize>> {
    // SAFETY: cpu_set_t is a C bitset initialized before sched_getaffinity writes it.
    let mut mask = unsafe { std::mem::zeroed::<libc::cpu_set_t>() };
    // SAFETY: `mask` points to writable storage of exactly cpu_set_t size for the current task.
    let result =
        unsafe { libc::sched_getaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &mut mask) };
    if result != 0 {
        return Err(io::Error::last_os_error());
    }

    let cpus = (0..libc::CPU_SETSIZE as usize)
        .filter(|cpu| {
            // SAFETY: every candidate is strictly below CPU_SETSIZE and `mask` is initialized.
            unsafe { libc::CPU_ISSET(*cpu, &mask) }
        })
        .collect::<Vec<_>>();
    if cpus.is_empty() {
        return Err(io::Error::other(
            "current process has an empty CPU affinity mask",
        ));
    }
    Ok(cpus)
}

pub fn detected_physical_cpu_ids() -> io::Result<Vec<usize>> {
    let allowed = allowed_logical_cpu_ids()?;
    let cpu_info = std::fs::read_to_string("/proc/cpuinfo")?;
    Ok(physical_cpu_ids_for_allowed_from(&cpu_info, &allowed))
}

pub fn physical_cpu_ids_for_allowed(allowed: &[usize]) -> io::Result<Vec<usize>> {
    if allowed.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "allowed CPU set must not be empty",
        ));
    }
    let cpu_info = std::fs::read_to_string("/proc/cpuinfo")?;
    Ok(physical_cpu_ids_for_allowed_from(&cpu_info, allowed))
}

fn physical_cpu_ids_for_allowed_from(raw: &str, allowed: &[usize]) -> Vec<usize> {
    let selected = parse_physical_cpu_ids(raw, allowed);
    if selected.is_empty() {
        allowed.to_vec()
    } else {
        selected
    }
}

pub fn parse_cpu_set(specification: &str) -> io::Result<Vec<usize>> {
    let specification = specification.trim();
    if specification.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "CPU set must not be empty",
        ));
    }

    let mut cpus = Vec::new();
    for component in specification.split(',') {
        let component = component.trim();
        if component.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "CPU set contains an empty component",
            ));
        }
        if let Some((start, end)) = component.split_once('-') {
            let start = parse_cpu_id(start)?;
            let end = parse_cpu_id(end)?;
            if start > end {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "CPU set range start exceeds its end",
                ));
            }
            cpus.extend(start..=end);
        } else {
            cpus.push(parse_cpu_id(component)?);
        }
    }
    cpus.sort_unstable();
    cpus.dedup();
    Ok(cpus)
}

pub fn pin_current_thread(cpu: usize) -> io::Result<()> {
    set_current_thread_affinity(&[cpu])
}

fn set_current_thread_affinity(cpus: &[usize]) -> io::Result<()> {
    if cpus.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "CPU affinity set must not be empty",
        ));
    }
    // SAFETY: cpu_set_t is a plain C bitset and CPU_ZERO initializes every bit.
    let mut mask = unsafe { std::mem::zeroed::<libc::cpu_set_t>() };
    // SAFETY: `mask` is valid and every CPU is checked before CPU_SET.
    unsafe {
        libc::CPU_ZERO(&mut mask);
        for cpu in cpus {
            if *cpu >= libc::CPU_SETSIZE as usize {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "CPU identifier exceeds CPU_SETSIZE",
                ));
            }
            libc::CPU_SET(*cpu, &mut mask);
        }
    }
    // SAFETY: `mask` is initialized and applies only to the calling task (pid 0).
    let result =
        unsafe { libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &mask) };
    if result == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

pub fn parse_physical_cpu_ids(raw: &str, allowed: &[usize]) -> Vec<usize> {
    let allowed = allowed.iter().copied().collect::<HashSet<_>>();
    let mut topology = BTreeMap::<(u32, u32), Vec<usize>>::new();
    for block in raw.split("\n\n") {
        let mut processor = None;
        let mut physical_id = None;
        let mut core_id = None;
        for line in block.lines() {
            let Some((key, value)) = line.split_once(':') else {
                continue;
            };
            match key.trim() {
                "processor" => processor = value.trim().parse::<usize>().ok(),
                "physical id" => physical_id = value.trim().parse::<u32>().ok(),
                "core id" => core_id = value.trim().parse::<u32>().ok(),
                _ => {}
            }
        }
        if let (Some(processor), Some(physical_id), Some(core_id)) =
            (processor, physical_id, core_id)
            && allowed.contains(&processor)
        {
            topology
                .entry((physical_id, core_id))
                .or_default()
                .push(processor);
        }
    }
    topology
        .into_values()
        .filter_map(|mut siblings| {
            siblings.sort_unstable();
            siblings.into_iter().next()
        })
        .collect()
}

fn parse_cpu_id(raw: &str) -> io::Result<usize> {
    let cpu = raw
        .trim()
        .parse::<usize>()
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "CPU identifier must be usize"))?;
    if cpu >= libc::CPU_SETSIZE as usize {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "CPU identifier exceeds CPU_SETSIZE",
        ));
    }
    Ok(cpu)
}

pub fn parse_physical_core_count(raw: &str) -> Option<usize> {
    let mut cores = HashSet::<(u32, u32)>::new();
    for block in raw.split("\n\n") {
        let mut physical_id = None;
        let mut core_id = None;
        for line in block.lines() {
            let Some((key, value)) = line.split_once(':') else {
                continue;
            };
            match key.trim() {
                "physical id" => physical_id = value.trim().parse::<u32>().ok(),
                "core id" => core_id = value.trim().parse::<u32>().ok(),
                _ => {}
            }
        }
        if let (Some(physical_id), Some(core_id)) = (physical_id, core_id) {
            cores.insert((physical_id, core_id));
        }
    }
    (!cores.is_empty()).then_some(cores.len())
}

pub fn parse_logical_cpu_count(raw: &str) -> Option<usize> {
    let processors = raw
        .lines()
        .filter_map(|line| line.split_once(':'))
        .filter(|(key, _)| key.trim() == "processor")
        .filter_map(|(_, value)| value.trim().parse::<usize>().ok())
        .collect::<HashSet<_>>();
    (!processors.is_empty()).then_some(processors.len())
}

pub fn format_cpu_set(cpus: &[usize]) -> String {
    if cpus.is_empty() {
        return String::from("none");
    }
    let mut cpus = cpus.to_vec();
    cpus.sort_unstable();
    cpus.dedup();
    let mut components = Vec::new();
    let mut start = cpus[0];
    let mut end = cpus[0];
    for cpu in cpus.into_iter().skip(1) {
        if cpu == end.saturating_add(1) {
            end = cpu;
            continue;
        }
        push_cpu_range(&mut components, start, end);
        start = cpu;
        end = cpu;
    }
    push_cpu_range(&mut components, start, end);
    components.join(",")
}

fn push_cpu_range(components: &mut Vec<String>, start: usize, end: usize) {
    if start == end {
        components.push(start.to_string());
    } else {
        components.push(format!("{start}-{end}"));
    }
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]

    use super::{
        RuntimeCpuTopologyMode, RuntimeTopology, allowed_logical_cpu_ids,
        available_parallelism_or_one, detected_physical_core_count, format_cpu_set,
        logical_cpu_count, parse_cpu_set, parse_logical_cpu_count, parse_physical_core_count,
        parse_physical_cpu_ids, physical_cpu_ids_for_allowed_from, pin_current_thread,
        set_current_thread_affinity,
    };

    #[test]
    fn physical_and_logical_cpu_detection_is_bounded() {
        let cpu_info = "physical id: 0\ncore id: 0\n\nphysical id: 0\ncore id: 1\n\n\
                        physical id: 0\ncore id: 0\n";
        assert_eq!(parse_physical_core_count(cpu_info), Some(2));
        assert_eq!(parse_physical_core_count("model name: test"), None);
        assert_eq!(
            available_parallelism_or_one(Ok(std::num::NonZeroUsize::new(6).expect("non-zero"))),
            6
        );
        assert_eq!(
            available_parallelism_or_one(Err(std::io::Error::other("unavailable"))),
            1
        );
        let logical = logical_cpu_count();
        assert!((1..=logical).contains(&detected_physical_core_count()));
    }

    #[test]
    fn cpu_sets_and_physical_representatives_are_stable_and_bounded() {
        assert_eq!(parse_cpu_set("0,2-4,3").expect("CPU set"), [0, 2, 3, 4]);
        for invalid in ["", "1,", "4-2", "x", "0-1-2"] {
            assert!(parse_cpu_set(invalid).is_err(), "{invalid}");
        }

        let topology = "processor: 0\nphysical id: 0\ncore id: 0\n\n\
                        processor: 4\nphysical id: 0\ncore id: 0\n\n\
                        processor: 1\nphysical id: 0\ncore id: 1\n\n\
                        processor: 5\nphysical id: 0\ncore id: 1\n";
        assert_eq!(parse_physical_cpu_ids(topology, &[0, 1, 4, 5]), [0, 1]);
        assert_eq!(parse_physical_cpu_ids(topology, &[4, 5]), [4, 5]);
        assert!(parse_physical_cpu_ids("model name: fixture", &[0]).is_empty());
        assert_eq!(
            physical_cpu_ids_for_allowed_from("model name: fixture", &[1, 3]),
            [1, 3]
        );
        assert_eq!(format_cpu_set(&[7, 1, 3, 2, 6, 5]), "1-3,5-7");
        assert_eq!(format_cpu_set(&[]), "none");
        assert_eq!(parse_logical_cpu_count(topology), Some(4));
        assert_eq!(parse_logical_cpu_count("model name: fixture"), None);

        let allowed = allowed_logical_cpu_ids().expect("current allowed CPUs");
        let runtime = RuntimeTopology::capture(
            String::from("auto"),
            1,
            String::from("none"),
            Vec::new(),
            allowed.clone(),
        )
        .expect("runtime topology");
        assert_eq!(runtime.available_logical_cpus, allowed.len());
        assert!(matches!(
            runtime.cpu_topology_mode,
            RuntimeCpuTopologyMode::PhysicalCoreSmt | RuntimeCpuTopologyMode::LogicalVcpu
        ));
        assert_eq!(RuntimeCpuTopologyMode::LogicalVcpu.as_str(), "logical_vcpu");
        assert!(
            RuntimeTopology::capture(
                String::new(),
                1,
                String::from("none"),
                Vec::new(),
                allowed.clone(),
            )
            .is_err()
        );
        assert!(
            RuntimeTopology::capture(
                String::from("1"),
                1,
                String::from("physical"),
                Vec::new(),
                allowed.clone(),
            )
            .is_err()
        );
        let outside = allowed.iter().copied().max().unwrap_or(0).saturating_add(1);
        assert!(
            RuntimeTopology::capture(
                String::from("1"),
                1,
                String::from("logical"),
                vec![outside],
                allowed,
            )
            .is_err()
        );

        let allowed = allowed_logical_cpu_ids().expect("current allowed CPUs");
        let cpu = allowed[0];
        pin_current_thread(cpu).expect("pin test thread to an allowed CPU");
        assert_eq!(allowed_logical_cpu_ids().expect("pinned CPUs"), [cpu]);
        set_current_thread_affinity(&allowed).expect("restore test thread affinity");
        assert_eq!(allowed_logical_cpu_ids().expect("restored CPUs"), allowed);
    }
}
