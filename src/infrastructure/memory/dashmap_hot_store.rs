use bytes::{Bytes, BytesMut};
use dashmap::DashMap;
use dashmap::mapref::entry::Entry;

use crate::shared::atomic::AlignedAtomicU64;
use crate::shared::capacity::estimated_cache_entry_bytes;

#[repr(C)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct HotRecord {
    pub(super) value: Bytes,
    // Zero denotes no TTL; public deadlines are based on the Unix epoch.
    expires_at_ms: u64,
}

impl HotRecord {
    pub(super) fn new(value: Bytes, expires_at_ms: Option<u64>) -> Self {
        Self {
            value,
            expires_at_ms: expires_at_ms.unwrap_or(0),
        }
    }

    pub(super) fn is_expired(&self, now_ms: u64) -> bool {
        self.expires_at_ms != 0 && now_ms >= self.expires_at_ms
    }

    fn has_ttl(&self) -> bool {
        self.expires_at_ms != 0
    }
}

pub(super) enum HotLookup {
    Hit(Bytes),
    Expired(HotRecord),
    Miss,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum HotAdmissionLimit {
    Entries,
    Memory,
}

#[repr(align(64))]
struct AlignedDashMap(DashMap<Bytes, HotRecord>);

pub(super) struct DashMapHotStore {
    records: AlignedDashMap,
    resident_entries: AlignedAtomicU64,
    resident_bytes: AlignedAtomicU64,
    ttl_records: AlignedAtomicU64,
}

impl DashMapHotStore {
    pub(super) fn new() -> Self {
        Self {
            records: AlignedDashMap(DashMap::new()),
            resident_entries: AlignedAtomicU64::new(0),
            resident_bytes: AlignedAtomicU64::new(0),
            ttl_records: AlignedAtomicU64::new(0),
        }
    }

    pub(super) fn lookup(&self, key: &[u8], now_ms: impl FnOnce() -> u64) -> HotLookup {
        let Some(entry) = self.records.0.get(key) else {
            return HotLookup::Miss;
        };
        if entry.expires_at_ms != 0 && entry.is_expired(now_ms()) {
            HotLookup::Expired(entry.clone())
        } else {
            HotLookup::Hit(entry.value.clone())
        }
    }

    pub(super) fn try_set(
        &self,
        key: Bytes,
        record: HotRecord,
        now_ms: u64,
        max_entries: usize,
        max_memory_bytes: u64,
    ) -> Result<bool, HotAdmissionLimit> {
        match self.records.0.entry(key) {
            Entry::Occupied(mut entry) => {
                let previous_bytes = entry_bytes(entry.key().as_ref(), entry.get().value.len());
                let replacement_bytes = entry_bytes(entry.key().as_ref(), record.value.len());
                let previous_has_ttl = entry.get().has_ttl();
                let previous_was_expired = entry.get().is_expired(now_ms);
                let replacement_has_ttl = record.has_ttl();
                if replacement_bytes > previous_bytes
                    && !self
                        .resident_bytes
                        .try_inc_by_up_to(replacement_bytes - previous_bytes, max_memory_bytes)
                {
                    return Err(HotAdmissionLimit::Memory);
                }
                entry.insert(record);
                self.replace_ttl_membership(previous_has_ttl, replacement_has_ttl);
                if replacement_bytes < previous_bytes {
                    self.resident_bytes
                        .dec_by_saturating(previous_bytes - replacement_bytes);
                }
                Ok(previous_was_expired)
            }
            Entry::Vacant(entry) => {
                let bytes = entry_bytes(entry.key().as_ref(), record.value.len());
                let max_entries = u64::try_from(max_entries).map_or(u64::MAX, |value| value);
                if !self.resident_entries.try_inc_by_up_to(1, max_entries) {
                    return Err(HotAdmissionLimit::Entries);
                }
                if !self
                    .resident_bytes
                    .try_inc_by_up_to(bytes, max_memory_bytes)
                {
                    self.resident_entries.dec_saturating();
                    return Err(HotAdmissionLimit::Memory);
                }
                let has_ttl = record.has_ttl();
                entry.insert(record);
                if has_ttl {
                    self.ttl_records.inc();
                }
                Ok(false)
            }
        }
    }

    pub(super) fn delete(&self, key: &[u8]) -> bool {
        let Some((key, record)) = self.records.0.remove(key) else {
            return false;
        };
        self.resident_bytes
            .dec_by_saturating(entry_bytes(key.as_ref(), record.value.len()));
        self.resident_entries.dec_saturating();
        if record.has_ttl() {
            self.ttl_records.dec_saturating();
        }
        true
    }

    pub(super) fn remove_if_record(&self, key: &[u8], expected: &HotRecord) -> bool {
        let Some((key, record)) = self
            .records
            .0
            .remove_if(key, |_, current| current == expected)
        else {
            return false;
        };
        self.resident_bytes
            .dec_by_saturating(entry_bytes(key.as_ref(), record.value.len()));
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
            .filter(|entry| entry.is_expired(now_ms))
            .take(limit)
            .map(|entry| (entry.key().clone(), entry.clone()))
            .collect::<Vec<_>>();
        expired
            .into_iter()
            .filter(|(key, record)| self.remove_if_record(key, record))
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

fn entry_bytes(key: &[u8], value_bytes: usize) -> u64 {
    estimated_cache_entry_bytes(key.len(), value_bytes)
}

pub(super) fn build_hot_entry(
    key: &[u8],
    value: &[u8],
    expires_at_ms: Option<u64>,
) -> (Bytes, HotRecord) {
    let mut storage = BytesMut::with_capacity(key.len().saturating_add(value.len()));
    storage.extend_from_slice(key);
    storage.extend_from_slice(value);
    let value = storage.split_off(key.len()).freeze();
    let key = storage.freeze();
    (key, HotRecord::new(value, expires_at_ms))
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]

    use std::cell::Cell;
    use std::mem::size_of;
    use std::sync::Arc;
    use std::thread;

    use bytes::Bytes;

    use super::{DashMapHotStore, HotAdmissionLimit, HotLookup, HotRecord, build_hot_entry};

    fn set_unbounded(store: &DashMapHotStore, key: &'static [u8], record: HotRecord) -> bool {
        store
            .try_set(Bytes::from_static(key), record, 0, usize::MAX, u64::MAX)
            .expect("unbounded test insertion")
    }

    #[test]
    fn lookup_replace_delete_and_memory_accounting_are_exact() {
        let store = DashMapHotStore::new();
        assert!(matches!(store.lookup(b"k", || 1), HotLookup::Miss));

        assert!(!set_unbounded(
            &store,
            b"k",
            HotRecord::new(Bytes::from_static(b"v"), None),
        ));
        assert!(matches!(store.lookup(b"k", || 1), HotLookup::Hit(_)));
        assert_eq!(store.len(), 1);
        assert_eq!(store.resident_bytes(), 130);

        assert!(!set_unbounded(
            &store,
            b"k",
            HotRecord::new(Bytes::from_static(b"vv"), None),
        ));
        assert_eq!(store.len(), 1);
        assert_eq!(store.resident_bytes(), 131);
        assert!(store.delete(b"k"));
        assert!(!store.delete(b"k"));
        assert_eq!(store.resident_bytes(), 0);
    }

    #[test]
    fn expiration_is_bounded_and_cannot_remove_a_replacement() {
        let store = DashMapHotStore::new();
        assert!(!set_unbounded(
            &store,
            b"k",
            HotRecord::new(Bytes::from_static(b"old"), Some(10)),
        ));
        assert_eq!(store.ttl_record_count(), 1);
        let HotLookup::Expired(expired) = store.lookup(b"k", || 10) else {
            panic!("record should be expired at the inclusive boundary");
        };
        assert!(
            store
                .try_set(
                    Bytes::from_static(b"k"),
                    HotRecord::new(Bytes::from_static(b"new"), None),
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

        assert!(!set_unbounded(
            &store,
            b"expired",
            HotRecord::new(Bytes::from_static(b"value"), Some(10)),
        ));
        assert_eq!(store.ttl_record_count(), 1);
        assert_eq!(store.sweep_expired(10, 1), 1);
        assert_eq!(store.ttl_record_count(), 0);
        assert_eq!(store.sweep_expired(10, usize::MAX), 0);
        assert!(matches!(store.lookup(b"expired", || 10), HotLookup::Miss));
        assert_eq!(store.len(), 1);
    }

    #[test]
    fn compact_record_and_non_ttl_lookup_avoid_clock_work() {
        assert_eq!(
            size_of::<HotRecord>(),
            size_of::<Bytes>() + size_of::<u64>()
        );
        let store = DashMapHotStore::new();
        assert!(!set_unbounded(
            &store,
            b"no-ttl",
            HotRecord::new(Bytes::from_static(b"value"), None),
        ));
        let clock_calls = Cell::new(0usize);
        assert!(matches!(
            store.lookup(b"no-ttl", || {
                clock_calls.set(clock_calls.get() + 1);
                10
            }),
            HotLookup::Hit(_)
        ));
        assert_eq!(clock_calls.get(), 0);

        assert!(!set_unbounded(
            &store,
            b"ttl",
            HotRecord::new(Bytes::from_static(b"value"), Some(20)),
        ));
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
    fn initial_hot_entry_fuses_binary_key_and_value_into_one_contiguous_allocation() {
        let (key, record) = build_hot_entry(&[0, 255, 1], &[2, 3, 4, 5], None);
        assert_eq!(key.as_ref(), &[0, 255, 1]);
        assert_eq!(record.value.as_ref(), &[2, 3, 4, 5]);
        assert_eq!(
            key.as_ptr().wrapping_add(key.len()),
            record.value.as_ptr(),
            "key and value must remain adjacent slices of the same allocation"
        );
    }

    #[test]
    fn ttl_membership_is_exact_under_concurrent_transitions() {
        const WORKERS: usize = 8;
        let store = Arc::new(DashMapHotStore::new());
        let mut workers = Vec::with_capacity(WORKERS);
        for worker in 0..WORKERS {
            let store = Arc::clone(&store);
            workers.push(thread::spawn(move || {
                let key = Bytes::from(format!("ttl-{worker}"));
                store
                    .try_set(
                        key.clone(),
                        HotRecord::new(Bytes::from_static(b"expiring"), Some(10)),
                        0,
                        usize::MAX,
                        u64::MAX,
                    )
                    .expect("initial TTL insertion");
                store
                    .try_set(
                        key.clone(),
                        HotRecord::new(Bytes::from_static(b"permanent"), None),
                        0,
                        usize::MAX,
                        u64::MAX,
                    )
                    .expect("permanent replacement");
                store
                    .try_set(
                        key.clone(),
                        HotRecord::new(Bytes::from_static(b"expiring"), Some(20)),
                        0,
                        usize::MAX,
                        u64::MAX,
                    )
                    .expect("TTL replacement");
                assert!(store.delete(key.as_ref()));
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
            store.try_set(
                Bytes::from_static(b"k"),
                HotRecord::new(Bytes::from_static(b"v"), None),
                0,
                1,
                129,
            ),
            Err(HotAdmissionLimit::Memory)
        );
        assert_eq!(store.len(), 0);
        assert_eq!(store.resident_bytes(), 0);

        assert_eq!(
            store.try_set(
                Bytes::from_static(b"k"),
                HotRecord::new(Bytes::from_static(b"v"), None),
                0,
                1,
                130,
            ),
            Ok(false)
        );
        assert_eq!(
            store.try_set(
                Bytes::from_static(b"x"),
                HotRecord::new(Bytes::from_static(b"v"), None),
                0,
                1,
                u64::MAX,
            ),
            Err(HotAdmissionLimit::Entries)
        );
        assert_eq!(store.len(), 1);
        assert_eq!(store.resident_bytes(), 130);
    }
}
