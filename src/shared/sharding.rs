const FNV_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

pub fn stable_key_hash(key: &[u8]) -> u64 {
    key.iter().fold(FNV_OFFSET_BASIS, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(FNV_PRIME)
    })
}

pub fn stable_shard_index(key: &[u8], shard_count: usize) -> Option<usize> {
    if shard_count == 0 {
        return None;
    }
    Some((stable_key_hash(key) % shard_count as u64) as usize)
}

pub fn shard_capacity(total: usize, shard_count: usize, index: usize) -> Option<usize> {
    if shard_count == 0 || index >= shard_count {
        return None;
    }
    let base = total / shard_count;
    let remainder = total % shard_count;
    Some(base.saturating_add(usize::from(index < remainder)))
}

pub fn shard_byte_capacity(total: u64, shard_count: usize, index: usize) -> Option<u64> {
    if shard_count == 0 || index >= shard_count {
        return None;
    }
    let shard_count = u64::try_from(shard_count).ok()?;
    let index = u64::try_from(index).ok()?;
    let base = total / shard_count;
    let remainder = total % shard_count;
    Some(base.saturating_add(u64::from(index < remainder)))
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]

    use super::{shard_byte_capacity, shard_capacity, stable_key_hash, stable_shard_index};

    #[test]
    fn stable_routing_is_deterministic_total_and_bounded() {
        assert_eq!(stable_key_hash(b""), 0xcbf2_9ce4_8422_2325);
        assert_eq!(stable_shard_index(b"key", 0), None);
        for key in [b"a".as_slice(), b"user:123", b"longer-key"] {
            let first = stable_shard_index(key, 4).expect("valid shard count");
            assert_eq!(Some(first), stable_shard_index(key, 4));
            assert!(first < 4);
        }
    }

    #[test]
    fn capacity_distribution_preserves_the_exact_total() {
        assert_eq!(shard_capacity(10, 0, 0), None);
        assert_eq!(shard_capacity(10, 4, 4), None);
        let capacities = (0..4)
            .map(|index| shard_capacity(10, 4, index).expect("valid shard"))
            .collect::<Vec<_>>();
        assert_eq!(capacities, vec![3, 3, 2, 2]);
        assert_eq!(capacities.iter().sum::<usize>(), 10);
        assert_eq!(shard_byte_capacity(10, 0, 0), None);
        assert_eq!(shard_byte_capacity(10, 4, 4), None);
        let byte_capacities = (0..4)
            .map(|index| shard_byte_capacity(10, 4, index).expect("valid shard"))
            .collect::<Vec<_>>();
        assert_eq!(byte_capacities, vec![3, 3, 2, 2]);
        assert_eq!(byte_capacities.iter().sum::<u64>(), 10);
    }
}
