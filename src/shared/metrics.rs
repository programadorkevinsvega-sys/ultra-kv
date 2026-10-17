use std::sync::atomic::{AtomicU64, Ordering};

const SUB_BUCKET_BITS: u32 = 4;
const SUB_BUCKETS: usize = 1 << SUB_BUCKET_BITS;
const HISTOGRAM_BUCKETS: usize = 1 + (u64::BITS as usize * SUB_BUCKETS);

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PercentileSnapshot {
    pub samples: u64,
    pub p50: u64,
    pub p90: u64,
    pub p99: u64,
    pub p99_9: u64,
    pub p99_99: u64,
    pub max: u64,
}

#[repr(align(64))]
pub(crate) struct AtomicHistogram {
    buckets: Box<[AtomicU64]>,
}

impl AtomicHistogram {
    pub(crate) fn new() -> Self {
        let buckets = std::iter::repeat_with(|| AtomicU64::new(0))
            .take(HISTOGRAM_BUCKETS)
            .collect();
        Self { buckets }
    }

    pub(crate) fn observe(&self, value: u64) {
        // ORDEN: cada bucket es un contador observacional independiente;
        // no publica datos ni participa en invariantes de la operacion medida.
        self.buckets[bucket_index(value)].fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn snapshot(&self) -> PercentileSnapshot {
        let counts: Vec<u64> = self
            .buckets
            .iter()
            .map(|bucket| bucket.load(Ordering::Relaxed))
            .collect();
        let samples = counts.iter().copied().fold(0_u64, u64::saturating_add);
        if samples == 0 {
            return PercentileSnapshot::default();
        }

        PercentileSnapshot {
            samples,
            p50: percentile(&counts, samples, 5_000),
            p90: percentile(&counts, samples, 9_000),
            p99: percentile(&counts, samples, 9_900),
            p99_9: percentile(&counts, samples, 9_990),
            p99_99: percentile(&counts, samples, 9_999),
            max: percentile(&counts, samples, 10_000),
        }
    }
}

impl Default for AtomicHistogram {
    fn default() -> Self {
        Self::new()
    }
}

fn bucket_index(value: u64) -> usize {
    if value == 0 {
        return 0;
    }

    let exponent = (u64::BITS - 1 - value.leading_zeros()) as usize;
    let base = 1_u128 << exponent;
    let offset = u128::from(value) - base;
    let sub_bucket = ((offset * SUB_BUCKETS as u128) / base) as usize;
    1 + exponent * SUB_BUCKETS + sub_bucket
}

fn bucket_upper_bound(index: usize) -> u64 {
    if index == 0 {
        return 0;
    }

    let bucket = index - 1;
    let exponent = bucket / SUB_BUCKETS;
    let sub_bucket = bucket % SUB_BUCKETS;
    let base = 1_u128 << exponent;
    let next_lower_bound = base + (base * (sub_bucket + 1) as u128).div_ceil(SUB_BUCKETS as u128);
    next_lower_bound.saturating_sub(1).min(u128::from(u64::MAX)) as u64
}

fn percentile(counts: &[u64], samples: u64, basis_points: u64) -> u64 {
    let rank = ((u128::from(samples) * u128::from(basis_points)).saturating_add(9_999) / 10_000)
        .max(1) as u64;
    let mut cumulative = 0_u64;
    for (index, count) in counts.iter().copied().enumerate() {
        cumulative = cumulative.saturating_add(count);
        if cumulative >= rank {
            return bucket_upper_bound(index);
        }
    }
    u64::MAX
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]
    use super::{AtomicHistogram, SUB_BUCKETS, bucket_index, bucket_upper_bound, percentile};

    #[test]
    fn bucket_mapping_matches_exact_logarithmic_boundaries() {
        let cases = [
            (0, 0, 0),
            (1, 1, 1),
            (2, 17, 2),
            (3, 25, 3),
            (4, 33, 4),
            (5, 37, 5),
            (15, 63, 15),
            (16, 65, 16),
            (17, 66, 17),
            (31, 80, 31),
            (32, 81, 33),
            (u64::MAX, 1_024, u64::MAX),
        ];
        let mut previous = 0;
        for (value, expected_index, expected_upper_bound) in cases {
            let index = bucket_index(value);
            assert_eq!(index, expected_index, "wrong bucket for {value}");
            assert_eq!(
                bucket_upper_bound(index),
                expected_upper_bound,
                "wrong upper bound for {value}"
            );
            assert!(index >= previous);
            assert!(bucket_upper_bound(index) >= value);
            previous = index;
        }
    }

    #[test]
    fn every_nonempty_bucket_maps_both_inclusive_boundaries_exactly() {
        for exponent in 0..u64::BITS {
            let base = 1_u128 << exponent;
            for sub_bucket in 0..SUB_BUCKETS {
                let lower = base + (base * sub_bucket as u128).div_ceil(SUB_BUCKETS as u128);
                let upper_exclusive =
                    base + (base * (sub_bucket + 1) as u128).div_ceil(SUB_BUCKETS as u128);
                let index = 1 + exponent as usize * SUB_BUCKETS + sub_bucket;
                let expected_upper =
                    upper_exclusive.saturating_sub(1).min(u128::from(u64::MAX)) as u64;

                assert_eq!(bucket_upper_bound(index), expected_upper);
                if lower < upper_exclusive {
                    let first = lower as u64;
                    let last = (upper_exclusive - 1).min(u128::from(u64::MAX)) as u64;
                    assert_eq!(bucket_index(first), index, "lower boundary {first}");
                    assert_eq!(bucket_index(last), index, "upper boundary {last}");
                    assert_eq!(bucket_upper_bound(bucket_index(first)), last);
                }
            }
        }
    }

    #[test]
    fn percentile_uses_nearest_rank_with_exact_boundaries() {
        let counts = [1, 1, 1, 1];
        assert_eq!(percentile(&counts, 4, 2_500), 0);
        assert_eq!(percentile(&counts, 4, 5_000), 1);
        assert_eq!(percentile(&counts, 4, 7_500), 1);
        assert_eq!(percentile(&counts, 4, 10_000), 1);
    }

    #[test]
    fn snapshot_reports_every_required_tail_percentile() {
        let histogram = AtomicHistogram::new();
        for value in 1..=10_000 {
            histogram.observe(value);
        }

        let snapshot = histogram.snapshot();
        assert_eq!(snapshot.samples, 10_000);
        assert!(snapshot.p50 >= 5_000);
        assert!(snapshot.p50 <= snapshot.p90);
        assert!(snapshot.p90 <= snapshot.p99);
        assert!(snapshot.p99 <= snapshot.p99_9);
        assert!(snapshot.p99_9 <= snapshot.p99_99);
        assert!(snapshot.p99_99 <= snapshot.max);
        assert!(snapshot.max >= 10_000);
    }

    #[test]
    fn default_histogram_is_empty_and_percentile_fails_closed() {
        let histogram = AtomicHistogram::default();
        assert_eq!(histogram.snapshot(), Default::default());
        assert_eq!(percentile(&[0], 1, 10_000), u64::MAX);
    }
}
