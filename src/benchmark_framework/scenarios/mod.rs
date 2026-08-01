use crate::benchmark_framework::model::ScenarioKind;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OperationKind {
    Get,
    Put,
    Delete,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScenarioProfile {
    pub read_ratio_percent: u8,
    pub delete_ratio_percent: u8,
    pub ttl_ms: Option<u64>,
    pub keyspace_multiplier: usize,
    pub sequential_reads: bool,
    pub updates_only: bool,
}

impl ScenarioProfile {
    pub fn for_kind(kind: ScenarioKind) -> Self {
        match kind {
            ScenarioKind::Get => Self {
                read_ratio_percent: 100,
                delete_ratio_percent: 0,
                ttl_ms: None,
                keyspace_multiplier: 1,
                sequential_reads: false,
                updates_only: false,
            },
            ScenarioKind::Put => Self {
                read_ratio_percent: 0,
                delete_ratio_percent: 0,
                ttl_ms: None,
                keyspace_multiplier: 1,
                sequential_reads: false,
                updates_only: false,
            },
            ScenarioKind::Mixed70_30 => Self {
                read_ratio_percent: 70,
                delete_ratio_percent: 0,
                ttl_ms: None,
                keyspace_multiplier: 2,
                sequential_reads: false,
                updates_only: false,
            },
            ScenarioKind::Mixed50_50 => Self {
                read_ratio_percent: 50,
                delete_ratio_percent: 0,
                ttl_ms: None,
                keyspace_multiplier: 2,
                sequential_reads: false,
                updates_only: false,
            },
            ScenarioKind::Mixed90_10 => Self {
                read_ratio_percent: 90,
                delete_ratio_percent: 0,
                ttl_ms: None,
                keyspace_multiplier: 2,
                sequential_reads: false,
                updates_only: false,
            },
            ScenarioKind::Eviction => Self {
                read_ratio_percent: 15,
                delete_ratio_percent: 0,
                ttl_ms: None,
                keyspace_multiplier: 16,
                sequential_reads: false,
                updates_only: false,
            },
            ScenarioKind::Promotion => Self {
                read_ratio_percent: 95,
                delete_ratio_percent: 0,
                ttl_ms: None,
                keyspace_multiplier: 4,
                sequential_reads: false,
                updates_only: true,
            },
            ScenarioKind::BulkLoad => Self {
                read_ratio_percent: 0,
                delete_ratio_percent: 0,
                ttl_ms: None,
                keyspace_multiplier: 24,
                sequential_reads: false,
                updates_only: false,
            },
            ScenarioKind::RandomReads => Self {
                read_ratio_percent: 100,
                delete_ratio_percent: 0,
                ttl_ms: None,
                keyspace_multiplier: 1,
                sequential_reads: false,
                updates_only: false,
            },
            ScenarioKind::SequentialReads => Self {
                read_ratio_percent: 100,
                delete_ratio_percent: 0,
                ttl_ms: None,
                keyspace_multiplier: 1,
                sequential_reads: true,
                updates_only: false,
            },
            ScenarioKind::RandomWrites => Self {
                read_ratio_percent: 0,
                delete_ratio_percent: 0,
                ttl_ms: None,
                keyspace_multiplier: 8,
                sequential_reads: false,
                updates_only: false,
            },
            ScenarioKind::Updates => Self {
                read_ratio_percent: 0,
                delete_ratio_percent: 0,
                ttl_ms: None,
                keyspace_multiplier: 1,
                sequential_reads: false,
                updates_only: true,
            },
            ScenarioKind::Delete => Self {
                read_ratio_percent: 0,
                delete_ratio_percent: 100,
                ttl_ms: None,
                keyspace_multiplier: 1,
                sequential_reads: false,
                updates_only: true,
            },
            ScenarioKind::Ttl => Self {
                read_ratio_percent: 30,
                delete_ratio_percent: 0,
                ttl_ms: Some(1_000),
                keyspace_multiplier: 2,
                sequential_reads: false,
                updates_only: false,
            },
        }
    }
}

pub fn choose_operation(profile: ScenarioProfile, op_index: u64) -> OperationKind {
    let bucket = (op_index % 100) as u8;
    if bucket < profile.delete_ratio_percent {
        return OperationKind::Delete;
    }
    if bucket
        < profile
            .delete_ratio_percent
            .saturating_add(profile.read_ratio_percent)
    {
        OperationKind::Get
    } else {
        OperationKind::Put
    }
}

pub fn select_read_index(
    profile: ScenarioProfile,
    worker_id: usize,
    op_index: u64,
    len: usize,
) -> usize {
    if len == 0 {
        return 0;
    }
    if profile.sequential_reads {
        ((worker_id as u64)
            .wrapping_mul(1_003)
            .wrapping_add(op_index)
            % (len as u64)) as usize
    } else {
        let mixed = (worker_id as u64)
            .wrapping_mul(1_315_423_911)
            .wrapping_add(op_index.wrapping_mul(2_654_435_761));
        (mixed % (len as u64)) as usize
    }
}

pub fn select_write_index(
    profile: ScenarioProfile,
    worker_id: usize,
    op_index: u64,
    len: usize,
) -> usize {
    if len == 0 {
        return 0;
    }
    let mixed = if profile.updates_only {
        (worker_id as u64)
            .wrapping_mul(2_246_822_519)
            .wrapping_add(op_index.wrapping_mul(1_103_515_245))
    } else {
        (worker_id as u64)
            .wrapping_mul(3_621_278_823)
            .wrapping_add(op_index.wrapping_mul(1_013_904_223))
    };
    (mixed % (len as u64)) as usize
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]
    use super::{
        OperationKind, ScenarioProfile, choose_operation, select_read_index, select_write_index,
    };
    use crate::benchmark_framework::model::ScenarioKind;

    #[test]
    fn every_scenario_has_the_declared_workload_profile() {
        let cases = [
            (ScenarioKind::Get, 100, 0, None, 1, false, false),
            (ScenarioKind::Put, 0, 0, None, 1, false, false),
            (ScenarioKind::Mixed70_30, 70, 0, None, 2, false, false),
            (ScenarioKind::Mixed50_50, 50, 0, None, 2, false, false),
            (ScenarioKind::Mixed90_10, 90, 0, None, 2, false, false),
            (ScenarioKind::Eviction, 15, 0, None, 16, false, false),
            (ScenarioKind::Promotion, 95, 0, None, 4, false, true),
            (ScenarioKind::BulkLoad, 0, 0, None, 24, false, false),
            (ScenarioKind::RandomReads, 100, 0, None, 1, false, false),
            (ScenarioKind::SequentialReads, 100, 0, None, 1, true, false),
            (ScenarioKind::RandomWrites, 0, 0, None, 8, false, false),
            (ScenarioKind::Updates, 0, 0, None, 1, false, true),
            (ScenarioKind::Delete, 0, 100, None, 1, false, true),
            (ScenarioKind::Ttl, 30, 0, Some(1_000), 2, false, false),
        ];

        for (kind, reads, deletes, ttl, multiplier, sequential, updates_only) in cases {
            assert_eq!(
                ScenarioProfile::for_kind(kind),
                ScenarioProfile {
                    read_ratio_percent: reads,
                    delete_ratio_percent: deletes,
                    ttl_ms: ttl,
                    keyspace_multiplier: multiplier,
                    sequential_reads: sequential,
                    updates_only,
                }
            );
        }
    }

    #[test]
    fn operation_selection_obeys_delete_then_read_boundaries() {
        let profile = ScenarioProfile {
            read_ratio_percent: 70,
            delete_ratio_percent: 10,
            ttl_ms: None,
            keyspace_multiplier: 1,
            sequential_reads: false,
            updates_only: false,
        };

        assert_eq!(choose_operation(profile, 0), OperationKind::Delete);
        assert_eq!(choose_operation(profile, 9), OperationKind::Delete);
        assert_eq!(choose_operation(profile, 10), OperationKind::Get);
        assert_eq!(choose_operation(profile, 79), OperationKind::Get);
        assert_eq!(choose_operation(profile, 80), OperationKind::Put);
        assert_eq!(choose_operation(profile, 180), OperationKind::Put);
    }

    #[test]
    fn index_selection_is_bounded_deterministic_and_handles_empty_pools() {
        let random = ScenarioProfile::for_kind(ScenarioKind::RandomReads);
        let sequential = ScenarioProfile::for_kind(ScenarioKind::SequentialReads);
        let insert = ScenarioProfile::for_kind(ScenarioKind::RandomWrites);
        let update = ScenarioProfile::for_kind(ScenarioKind::Updates);

        assert_eq!(select_read_index(random, 1, 2, 0), 0);
        assert_eq!(select_write_index(insert, 1, 2, 0), 0);
        assert_eq!(select_read_index(sequential, 1, 2, 10), 5);

        let random_read = select_read_index(random, usize::MAX, u64::MAX, 17);
        assert!(random_read < 17);
        assert_eq!(
            random_read,
            select_read_index(random, usize::MAX, u64::MAX, 17)
        );

        let inserted = select_write_index(insert, usize::MAX, u64::MAX, 19);
        let updated = select_write_index(update, usize::MAX, u64::MAX, 19);
        assert!(inserted < 19);
        assert!(updated < 19);
        assert_eq!(
            inserted,
            select_write_index(insert, usize::MAX, u64::MAX, 19)
        );
        assert_eq!(
            updated,
            select_write_index(update, usize::MAX, u64::MAX, 19)
        );
    }
}
