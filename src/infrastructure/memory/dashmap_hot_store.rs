use dashmap::DashMap;
use dashmap::mapref::entry::Entry;
use foldhash::fast::RandomState;

use crate::shared::atomic::AlignedAtomicU64;
use crate::shared::capacity::estimated_cache_entry_bytes;
use crate::shared::packed_hot_value::{PackedHotKey, PackedHotValue};

pub(super) enum HotLookup<T = PackedHotValue> {
    Hit(T),
    Expired(PackedHotValue),
    Miss,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum HotAdmissionLimit {
    Entries,
    Memory,
}

#[repr(align(64))]
struct AlignedDashMap(DashMap<PackedHotKey, (), RandomState>);

pub(super) struct DashMapHotStore {
    records: AlignedDashMap,
    resident_entries: AlignedAtomicU64,
    resident_bytes: AlignedAtomicU64,
    ttl_records: AlignedAtomicU64,
}

impl DashMapHotStore {
    pub(super) fn new() -> Self {
        // Four shards per available CPU reduces read-lock cache-line
        // contention while keeping the shard array bounded by the CPU budget.
        let shard_amount =
            hot_shard_amount(std::thread::available_parallelism().map_or(1, usize::from));
        Self {
            records: AlignedDashMap(DashMap::with_hasher_and_shard_amount(
                RandomState::default(),
                shard_amount,
            )),
            resident_entries: AlignedAtomicU64::new(0),
            resident_bytes: AlignedAtomicU64::new(0),
            ttl_records: AlignedAtomicU64::new(0),
        }
    }

    pub(super) fn lookup(&self, key: &[u8], now_ms: impl FnOnce() -> u64) -> HotLookup {
        self.lookup_with(key, now_ms, PackedHotValue::clone)
    }

    #[inline(always)]
    pub(super) fn lookup_with<R>(
        &self,
        key: &[u8],
        now_ms: impl FnOnce() -> u64,
        project: impl FnOnce(&PackedHotValue) -> R,
    ) -> HotLookup<R> {
        self.records
            .0
            .view(key, |stored, ()| {
                let record = &stored.0;
                if record.has_ttl() && record.is_expired(now_ms()) {
                    HotLookup::Expired(record.clone())
                } else {
                    HotLookup::Hit(project(record))
                }
            })
            .unwrap_or(HotLookup::Miss)
    }

    pub(super) fn try_set(
        &self,
        record: PackedHotValue,
        now_ms: u64,
        max_entries: usize,
        max_memory_bytes: u64,
    ) -> Result<bool, HotAdmissionLimit> {
        let replacement_bytes = entry_bytes(record.key(), record.value().len());
        let replacement_has_ttl = record.has_ttl();
        match self.records.0.entry(PackedHotKey(record)) {
            Entry::Occupied(entry) => {
                let previous = &entry.key().0;
                let previous_bytes = entry_bytes(previous.key(), previous.value().len());
                let previous_has_ttl = previous.has_ttl();
                let previous_was_expired = previous.is_expired(now_ms);
                if replacement_bytes > previous_bytes
                    && !self
                        .resident_bytes
                        .try_inc_by_up_to(replacement_bytes - previous_bytes, max_memory_bytes)
                {
                    return Err(HotAdmissionLimit::Memory);
                }
                let (_previous, ()) = entry.replace_entry(());
                self.replace_ttl_membership(previous_has_ttl, replacement_has_ttl);
                if replacement_bytes < previous_bytes {
                    self.resident_bytes
                        .dec_by_saturating(previous_bytes - replacement_bytes);
                }
                Ok(previous_was_expired)
            }
            Entry::Vacant(entry) => {
                let max_entries = u64::try_from(max_entries).map_or(u64::MAX, |value| value);
                if !self.resident_entries.try_inc_by_up_to(1, max_entries) {
                    return Err(HotAdmissionLimit::Entries);
                }
                if !self
                    .resident_bytes
                    .try_inc_by_up_to(replacement_bytes, max_memory_bytes)
                {
                    self.resident_entries.dec_saturating();
                    return Err(HotAdmissionLimit::Memory);
                }
                entry.insert(());
                if replacement_has_ttl {
                    self.ttl_records.inc();
                }
                Ok(false)
            }
        }
    }

    pub(super) fn delete(&self, key: &[u8]) -> bool {
        let Some((key, ())) = self.records.0.remove(key) else {
            return false;
        };
        let record = key.0;
        self.resident_bytes
            .dec_by_saturating(entry_bytes(record.key(), record.value().len()));
        self.resident_entries.dec_saturating();
        if record.has_ttl() {
            self.ttl_records.dec_saturating();
        }
        true
    }

    pub(super) fn remove_if_record(&self, key: &[u8], expected: &PackedHotValue) -> bool {
        let Some((key, ())) = self
            .records
            .0
            .remove_if(key, |current, ()| current.0.same_allocation(expected))
        else {
            return false;
        };
        let record = key.0;
        self.resident_bytes
            .dec_by_saturating(entry_bytes(record.key(), record.value().len()));
        self.resident_entries.dec_saturating();
        if record.has_ttl() {
            self.ttl_records.dec_saturating();
        }
        true
    }

    pub(super) fn sweep_expired(&self, now_ms: u64, limit: usize) -> usize {
        if limit == 0 || self.ttl_records.get() == 0 {
            return 0;
        }
        let expired = self
            .records
            .0
            .iter()
            .filter(|entry| entry.key().0.is_expired(now_ms))
            .take(limit)
            .map(|entry| entry.key().0.clone())
            .collect::<Vec<_>>();
        expired
            .into_iter()
            .filter(|record| self.remove_if_record(record.key(), record))
            .count()
    }

    pub(super) fn len(&self) -> usize {
        usize::try_from(self.resident_entries.get()).map_or(usize::MAX, |value| value)
    }

    pub(super) fn resident_bytes(&self) -> u64 {
        self.resident_bytes.get()
    }

    #[cfg(test)]
    fn ttl_record_count(&self) -> u64 {
        self.ttl_records.get()
    }

    fn replace_ttl_membership(&self, previous: bool, replacement: bool) {
        match (previous, replacement) {
            (false, true) => self.ttl_records.inc(),
            (true, false) => self.ttl_records.dec_saturating(),
            (false, false) | (true, true) => {}
        }
    }
}

fn hot_shard_amount(parallelism: usize) -> usize {
    parallelism
        .max(1)
        .saturating_mul(4)
        .checked_next_power_of_two()
        .unwrap_or(1usize << (usize::BITS - 1))
}

fn entry_bytes(key: &[u8], value_bytes: usize) -> u64 {
    estimated_cache_entry_bytes(key.len(), value_bytes)
}

pub(super) fn build_hot_entry(
    key: &[u8],
    value: &[u8],
    expires_at_ms: Option<u64>,
) -> PackedHotValue {
    PackedHotValue::new(key, value, expires_at_ms)
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]

    use std::cell::Cell;
    use std::mem::size_of;
    use std::sync::Arc;
    use std::thread;

    use super::{DashMapHotStore, HotAdmissionLimit, HotLookup, build_hot_entry, hot_shard_amount};
    use crate::shared::packed_hot_value::PackedHotValue;

    fn set_unbounded(
        store: &DashMapHotStore,
        key: &[u8],
        value: &[u8],
        expires_at_ms: Option<u64>,
    ) -> bool {
        store
            .try_set(
                build_hot_entry(key, value, expires_at_ms),
                0,
                usize::MAX,
                u64::MAX,
            )
            .expect("unbounded test insertion")
    }

    #[test]
    fn shard_amount_tracks_dashmap_read_concurrency_per_available_cpu() {
        assert_eq!(hot_shard_amount(0), 4);
        assert_eq!(hot_shard_amount(1), 4);
        assert_eq!(hot_shard_amount(2), 8);
        assert_eq!(hot_shard_amount(3), 16);
        assert_eq!(hot_shard_amount(8), 32);
        assert_eq!(hot_shard_amount(9), 64);
        assert_eq!(hot_shard_amount(usize::MAX), 1usize << (usize::BITS - 1));
    }

    #[test]
    fn lookup_replace_delete_and_memory_accounting_are_exact() {
        let store = DashMapHotStore::new();
        assert!(matches!(store.lookup(b"k", || 1), HotLookup::Miss));

        assert!(!set_unbounded(&store, b"k", b"v", None));
        assert!(matches!(store.lookup(b"k", || 1), HotLookup::Hit(_)));
        assert_eq!(store.len(), 1);
        assert_eq!(store.resident_bytes(), 130);

        assert!(!set_unbounded(&store, b"k", b"vv", None));
        assert_eq!(store.len(), 1);
        assert_eq!(store.resident_bytes(), 131);
        assert!(store.delete(b"k"));
        assert!(!store.delete(b"k"));
        assert_eq!(store.resident_bytes(), 0);
    }

    #[test]
    fn expiration_is_bounded_and_cannot_remove_a_replacement() {
        let store = DashMapHotStore::new();
        assert!(!set_unbounded(&store, b"k", b"old", Some(10)));
        assert_eq!(store.ttl_record_count(), 1);
        let HotLookup::Expired(expired) = store.lookup(b"k", || 10) else {
            panic!("record should be expired at the inclusive boundary");
        };
        assert!(
            store
                .try_set(
                    build_hot_entry(b"k", b"new", None),
                    10,
                    usize::MAX,
                    u64::MAX,
                )
                .expect("replace expired record")
        );
        assert_eq!(store.ttl_record_count(), 0);
        assert!(!store.remove_if_record(b"k", &expired));
        assert_eq!(store.sweep_expired(10, 0), 0);
        assert!(matches!(store.lookup(b"k", || 10), HotLookup::Hit(_)));

        assert!(!set_unbounded(&store, b"expired", b"value", Some(10)));
        assert_eq!(store.ttl_record_count(), 1);
        assert_eq!(store.sweep_expired(10, 1), 1);
        assert_eq!(store.ttl_record_count(), 0);
        assert_eq!(store.sweep_expired(10, usize::MAX), 0);
        assert!(matches!(store.lookup(b"expired", || 10), HotLookup::Miss));
        assert_eq!(store.len(), 1);
    }

    #[test]
    fn compact_record_and_non_ttl_lookup_avoid_clock_work() {
        assert_eq!(size_of::<PackedHotValue>(), size_of::<usize>());
        let store = DashMapHotStore::new();
        assert!(!set_unbounded(&store, b"no-ttl", b"value", None));
        let clock_calls = Cell::new(0usize);
        assert!(matches!(
            store.lookup(b"no-ttl", || {
                clock_calls.set(clock_calls.get() + 1);
                10
            }),
            HotLookup::Hit(_)
        ));
        assert_eq!(clock_calls.get(), 0);

        let HotLookup::Hit((value, references)) = store.lookup_with(
            b"no-ttl",
            || panic!("non-TTL borrowed lookup must not read the clock"),
            |record| (record.value().to_vec(), record.reference_count_for_test()),
        ) else {
            panic!("borrowed lookup must hit");
        };
        assert_eq!(value, b"value");
        assert_eq!(references, 1);

        assert!(!set_unbounded(&store, b"ttl", b"value", Some(20)));
        assert!(matches!(
            store.lookup(b"ttl", || {
                clock_calls.set(clock_calls.get() + 1);
                19
            }),
            HotLookup::Hit(_)
        ));
        assert_eq!(clock_calls.get(), 1);
    }

    #[test]
    fn initial_hot_entry_preserves_binary_data_in_compact_allocations() {
        let record = build_hot_entry(&[0, 255, 1], &[2, 3, 4, 5], None);
        assert_eq!(record.key(), &[0, 255, 1]);
        assert_eq!(record.value(), &[2, 3, 4, 5]);
        assert_eq!(record.requested_control_bytes(), 27);
    }

    #[test]
    fn ttl_membership_is_exact_under_concurrent_transitions() {
        const WORKERS: usize = 8;
        let store = Arc::new(DashMapHotStore::new());
        let mut workers = Vec::with_capacity(WORKERS);
        for worker in 0..WORKERS {
            let store = Arc::clone(&store);
            workers.push(thread::spawn(move || {
                let key = format!("ttl-{worker}").into_bytes();
                store
                    .try_set(
                        build_hot_entry(&key, b"expiring", Some(10)),
                        0,
                        usize::MAX,
                        u64::MAX,
                    )
                    .expect("initial TTL insertion");
                store
                    .try_set(
                        build_hot_entry(&key, b"permanent", None),
                        0,
                        usize::MAX,
                        u64::MAX,
                    )
                    .expect("permanent replacement");
                store
                    .try_set(
                        build_hot_entry(&key, b"expiring", Some(20)),
                        0,
                        usize::MAX,
                        u64::MAX,
                    )
                    .expect("TTL replacement");
                assert!(store.delete(&key));
            }));
        }
        for worker in workers {
            worker.join().expect("TTL transition worker");
        }
        assert_eq!(store.ttl_record_count(), 0);
        assert_eq!(store.len(), 0);
        assert_eq!(store.sweep_expired(u64::MAX, usize::MAX), 0);
    }

    #[test]
    fn exact_entry_and_memory_limits_reject_without_publishing_partial_state() {
        let store = DashMapHotStore::new();
        assert_eq!(
            store.try_set(build_hot_entry(b"k", b"v", None), 0, 1, 129,),
            Err(HotAdmissionLimit::Memory)
        );
        assert_eq!(store.len(), 0);
        assert_eq!(store.resident_bytes(), 0);

        assert_eq!(
            store.try_set(build_hot_entry(b"k", b"v", None), 0, 1, 130,),
            Ok(false)
        );
        assert_eq!(
            store.try_set(build_hot_entry(b"x", b"v", None), 0, 1, u64::MAX,),
            Err(HotAdmissionLimit::Entries)
        );
        assert_eq!(store.len(), 1);
        assert_eq!(store.resident_bytes(), 130);
    }
}
