use std::collections::{BTreeMap, HashSet};
use std::io;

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
    let selected = parse_physical_cpu_ids(&cpu_info, &allowed);
    if selected.is_empty() {
        Ok(allowed
            .into_iter()
            .take(detected_physical_core_count())
            .collect())
    } else {
        Ok(selected)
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

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]

    use super::{
        allowed_logical_cpu_ids, available_parallelism_or_one, detected_physical_core_count,
        logical_cpu_count, parse_cpu_set, parse_physical_core_count, parse_physical_cpu_ids,
        pin_current_thread, set_current_thread_affinity,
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

        let allowed = allowed_logical_cpu_ids().expect("current allowed CPUs");
        let cpu = allowed[0];
        pin_current_thread(cpu).expect("pin test thread to an allowed CPU");
        assert_eq!(allowed_logical_cpu_ids().expect("pinned CPUs"), [cpu]);
        set_current_thread_affinity(&allowed).expect("restore test thread affinity");
        assert_eq!(allowed_logical_cpu_ids().expect("restored CPUs"), allowed);
    }
}
