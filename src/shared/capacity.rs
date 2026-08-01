use std::fs;
use std::path::Path;

use crate::shared::error::{KvError, KvResult};

const KIB: u64 = 1_024;
const MIB: u64 = KIB * 1_024;
const GIB: u64 = MIB * 1_024;
const TIB: u64 = GIB * 1_024;
const KB: u64 = 1_000;
const MB: u64 = KB * 1_000;
const GB: u64 = MB * 1_000;
const TB: u64 = GB * 1_000;
const CACHE_ENTRY_OVERHEAD_BYTES: u64 = 128;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoryLimitSpec {
    Auto,
    PercentBasisPoints(u16),
    Bytes(u64),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemoryCapacity {
    pub physical_bytes: u64,
    pub cgroup_limit_bytes: Option<u64>,
    pub effective_bytes: u64,
    pub reserved_bytes: u64,
    pub limit_bytes: u64,
}

pub fn estimated_cache_entry_bytes(key_bytes: usize, value_bytes: usize) -> u64 {
    u64::try_from(key_bytes)
        .unwrap_or(u64::MAX)
        .saturating_add(u64::try_from(value_bytes).unwrap_or(u64::MAX))
        .saturating_add(CACHE_ENTRY_OVERHEAD_BYTES)
}

pub fn parse_byte_size(value: &str) -> KvResult<u64> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(KvError::InvalidConfig("byte size must not be empty"));
    }
    let split = trimmed
        .find(|character: char| !character.is_ascii_digit() && character != '.')
        .unwrap_or(trimmed.len());
    let (number, unit) = trimmed.split_at(split);
    let multiplier = match unit.trim().to_ascii_lowercase().as_str() {
        "" | "b" => 1,
        "kb" => KB,
        "mb" => MB,
        "gb" => GB,
        "tb" => TB,
        "kib" => KIB,
        "mib" => MIB,
        "gib" => GIB,
        "tib" => TIB,
        _ => {
            return Err(KvError::InvalidConfig(
                "byte size unit must be B, KB, MB, GB, TB, KiB, MiB, GiB or TiB",
            ));
        }
    };
    parse_scaled_decimal(number, multiplier)
}

pub fn parse_memory_limit(value: &str) -> KvResult<MemoryLimitSpec> {
    let trimmed = value.trim();
    if trimmed.eq_ignore_ascii_case("auto") {
        return Ok(MemoryLimitSpec::Auto);
    }
    if let Some(percent) = trimmed.strip_suffix('%') {
        let basis_points = parse_scaled_decimal(percent, 100)?;
        if basis_points == 0 || basis_points > 10_000 {
            return Err(KvError::InvalidConfig(
                "memory percentage must be greater than 0% and at most 100%",
            ));
        }
        return Ok(MemoryLimitSpec::PercentBasisPoints(basis_points as u16));
    }
    Ok(MemoryLimitSpec::Bytes(parse_byte_size(trimmed)?))
}

pub fn detect_memory_capacity(
    limit: MemoryLimitSpec,
    reserved_bytes: u64,
) -> KvResult<MemoryCapacity> {
    detect_memory_capacity_from(
        limit,
        reserved_bytes,
        Path::new("/proc/meminfo"),
        &[
            Path::new("/sys/fs/cgroup/memory.max"),
            Path::new("/sys/fs/cgroup/memory/memory.limit_in_bytes"),
        ],
    )
}

fn detect_memory_capacity_from(
    limit: MemoryLimitSpec,
    reserved_bytes: u64,
    meminfo_path: &Path,
    cgroup_paths: &[&Path],
) -> KvResult<MemoryCapacity> {
    let physical_bytes = parse_meminfo_total(
        &fs::read_to_string(meminfo_path)
            .map_err(|_| KvError::InvalidConfig("physical RAM could not be detected"))?,
    )?;
    let cgroup_limit_bytes = cgroup_paths
        .iter()
        .find_map(|path| fs::read_to_string(path).ok())
        .and_then(|value| parse_cgroup_limit(&value));
    let effective_bytes =
        cgroup_limit_bytes.map_or(physical_bytes, |cgroup| physical_bytes.min(cgroup));
    if effective_bytes == 0 {
        return Err(KvError::InvalidConfig(
            "effective RAM capacity must be greater than zero",
        ));
    }
    let limit_bytes = match limit {
        MemoryLimitSpec::Auto => {
            effective_bytes
                .checked_sub(reserved_bytes)
                .ok_or(KvError::InvalidConfig(
                    "memory reserve leaves no capacity for UltraKV",
                ))?
        }
        MemoryLimitSpec::PercentBasisPoints(basis_points) => {
            scale_percent(effective_bytes, basis_points)?
        }
        MemoryLimitSpec::Bytes(bytes) if bytes <= effective_bytes => bytes,
        MemoryLimitSpec::Bytes(_) => {
            return Err(KvError::InvalidConfig(
                "explicit memory limit exceeds host or container capacity",
            ));
        }
    };
    if limit_bytes == 0 {
        return Err(KvError::InvalidConfig(
            "resolved memory limit must be greater than zero",
        ));
    }
    Ok(MemoryCapacity {
        physical_bytes,
        cgroup_limit_bytes,
        effective_bytes,
        reserved_bytes,
        limit_bytes,
    })
}

fn parse_scaled_decimal(value: &str, multiplier: u64) -> KvResult<u64> {
    let value = value.trim();
    if value.is_empty() {
        return Err(KvError::InvalidConfig("capacity number must not be empty"));
    }
    let (whole, fraction) = value.split_once('.').unwrap_or((value, ""));
    if whole.is_empty()
        || !whole.bytes().all(|byte| byte.is_ascii_digit())
        || !fraction.bytes().all(|byte| byte.is_ascii_digit())
        || value.matches('.').count() > 1
    {
        return Err(KvError::InvalidConfig(
            "capacity number must be a non-negative decimal",
        ));
    }
    let whole = whole
        .parse::<u64>()
        .map_err(|_| KvError::InvalidConfig("capacity number is too large"))?;
    let whole_bytes = whole
        .checked_mul(multiplier)
        .ok_or(KvError::InvalidConfig("capacity in bytes overflows u64"))?;
    if fraction.is_empty() {
        return Ok(whole_bytes);
    }
    let scale = 10u64
        .checked_pow(
            fraction
                .len()
                .try_into()
                .map_err(|_| KvError::InvalidConfig("capacity precision is too large"))?,
        )
        .ok_or(KvError::InvalidConfig("capacity precision is too large"))?;
    let fraction = fraction
        .parse::<u64>()
        .map_err(|_| KvError::InvalidConfig("capacity fraction is too large"))?;
    let scaled = fraction
        .checked_mul(multiplier)
        .ok_or(KvError::InvalidConfig("capacity in bytes overflows u64"))?;
    if scaled % scale != 0 {
        return Err(KvError::InvalidConfig(
            "capacity resolves to a fractional byte",
        ));
    }
    whole_bytes
        .checked_add(scaled / scale)
        .ok_or(KvError::InvalidConfig("capacity in bytes overflows u64"))
}

fn parse_meminfo_total(meminfo: &str) -> KvResult<u64> {
    let line = meminfo
        .lines()
        .find(|line| line.starts_with("MemTotal:"))
        .ok_or(KvError::InvalidConfig(
            "MemTotal is missing from /proc/meminfo",
        ))?;
    let kibibytes = line
        .split_whitespace()
        .nth(1)
        .ok_or(KvError::InvalidConfig("MemTotal has no numeric value"))?
        .parse::<u64>()
        .map_err(|_| KvError::InvalidConfig("MemTotal must be numeric"))?;
    kibibytes
        .checked_mul(KIB)
        .ok_or(KvError::InvalidConfig("physical RAM size overflows u64"))
}

fn parse_cgroup_limit(value: &str) -> Option<u64> {
    let trimmed = value.trim();
    if trimmed.eq_ignore_ascii_case("max") {
        return None;
    }
    trimmed.parse::<u64>().ok().filter(|bytes| *bytes > 0)
}

fn scale_percent(bytes: u64, basis_points: u16) -> KvResult<u64> {
    let quotient = bytes / 10_000;
    let remainder = bytes % 10_000;
    quotient
        .checked_mul(u64::from(basis_points))
        .and_then(|base| {
            remainder
                .checked_mul(u64::from(basis_points))
                .and_then(|tail| base.checked_add(tail / 10_000))
        })
        .ok_or(KvError::InvalidConfig("resolved percentage overflows u64"))
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]

    use std::fs;

    use tempfile::tempdir;

    use super::{
        GIB, KB, KIB, MB, MIB, MemoryLimitSpec, detect_memory_capacity_from,
        estimated_cache_entry_bytes, parse_byte_size, parse_cgroup_limit, parse_memory_limit,
    };

    #[test]
    fn byte_sizes_support_decimal_binary_fractional_and_legacy_bytes() {
        assert_eq!(parse_byte_size("42").unwrap(), 42);
        assert_eq!(parse_byte_size("1 KB").unwrap(), KB);
        assert_eq!(parse_byte_size("1.5MB").unwrap(), MB + (MB / 2));
        assert_eq!(parse_byte_size("1.9GB").unwrap(), 1_900_000_000);
        assert_eq!(parse_byte_size("1KiB").unwrap(), KIB);
        assert_eq!(parse_byte_size("2 MiB").unwrap(), 2 * MIB);
        assert_eq!(parse_byte_size("3GiB").unwrap(), 3 * GIB);
        assert_eq!(parse_byte_size("1.5KiB").unwrap(), 1_536);
        assert!(parse_byte_size("").is_err());
        assert!(parse_byte_size("1XB").is_err());
        assert!(parse_byte_size(".5GB").is_err());
        assert!(parse_byte_size("1.1B").is_err());
        assert!(parse_byte_size("18446744073709551615GiB").is_err());
    }

    #[test]
    fn memory_limits_distinguish_auto_percent_and_fixed_bytes() {
        assert_eq!(parse_memory_limit("auto").unwrap(), MemoryLimitSpec::Auto);
        assert_eq!(
            parse_memory_limit("87.5%").unwrap(),
            MemoryLimitSpec::PercentBasisPoints(8_750)
        );
        assert_eq!(
            parse_memory_limit("4GiB").unwrap(),
            MemoryLimitSpec::Bytes(4 * GIB)
        );
        for invalid in ["0%", "100.01%", "%", "auto%"] {
            assert!(parse_memory_limit(invalid).is_err(), "{invalid}");
        }
    }

    #[test]
    fn memory_detection_uses_the_lower_host_or_cgroup_limit() {
        let directory = tempdir().unwrap();
        let meminfo = directory.path().join("meminfo");
        let cgroup = directory.path().join("memory.max");
        fs::write(&meminfo, "MemTotal:       8388608 kB\n").unwrap();
        fs::write(&cgroup, (4 * GIB).to_string()).unwrap();

        let auto =
            detect_memory_capacity_from(MemoryLimitSpec::Auto, GIB, &meminfo, &[cgroup.as_path()])
                .unwrap();
        assert_eq!(auto.physical_bytes, 8 * GIB);
        assert_eq!(auto.cgroup_limit_bytes, Some(4 * GIB));
        assert_eq!(auto.effective_bytes, 4 * GIB);
        assert_eq!(auto.limit_bytes, 3 * GIB);

        let percent = detect_memory_capacity_from(
            MemoryLimitSpec::PercentBasisPoints(5_000),
            GIB,
            &meminfo,
            &[cgroup.as_path()],
        )
        .unwrap();
        assert_eq!(percent.limit_bytes, 2 * GIB);
        assert!(
            detect_memory_capacity_from(
                MemoryLimitSpec::Bytes(5 * GIB),
                GIB,
                &meminfo,
                &[cgroup.as_path()]
            )
            .is_err()
        );
    }

    #[test]
    fn cgroup_and_detection_failures_are_explicit() {
        assert_eq!(parse_cgroup_limit("max\n"), None);
        assert_eq!(parse_cgroup_limit("0"), None);
        assert_eq!(parse_cgroup_limit("invalid"), None);
        assert_eq!(parse_cgroup_limit("1024"), Some(1_024));

        let directory = tempdir().unwrap();
        let missing = directory.path().join("missing");
        assert!(
            detect_memory_capacity_from(MemoryLimitSpec::Auto, 0, &missing, &[missing.as_path()])
                .is_err()
        );
        let malformed = directory.path().join("meminfo");
        fs::write(&malformed, "MemFree: 1 kB\n").unwrap();
        assert!(
            detect_memory_capacity_from(MemoryLimitSpec::Auto, 0, &malformed, &[missing.as_path()])
                .is_err()
        );
        fs::write(&malformed, "MemTotal: invalid kB\n").unwrap();
        assert!(
            detect_memory_capacity_from(MemoryLimitSpec::Auto, 0, &malformed, &[missing.as_path()])
                .is_err()
        );
        fs::write(&malformed, "MemTotal: 1 kB\n").unwrap();
        assert!(
            detect_memory_capacity_from(
                MemoryLimitSpec::Auto,
                2 * KIB,
                &malformed,
                &[missing.as_path()]
            )
            .is_err()
        );
    }

    #[test]
    fn cache_entry_estimate_includes_key_value_and_fixed_metadata() {
        assert_eq!(estimated_cache_entry_bytes(16, 256), 400);
        assert_eq!(
            estimated_cache_entry_bytes(usize::MAX, usize::MAX),
            u64::MAX
        );
    }
}
