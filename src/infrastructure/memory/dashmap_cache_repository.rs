use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use dashmap::DashMap;
use dashmap::mapref::entry::Entry;

use crate::domain::entities::record::ValueRecord;
use crate::domain::ports::cache_repository::{CacheLookup, CacheRepository};
use crate::shared::atomic::AlignedAtomicU64;
use crate::shared::capacity::estimated_cache_entry_bytes;

#[derive(Debug)]
#[repr(align(64))]
struct CacheValue {
    record: ValueRecord,
    access_count: AtomicU32,
    last_access_ms: AtomicU64,
}

impl CacheValue {
    fn new(record: ValueRecord, access_count: u32, last_access_ms: u64) -> Self {
        Self {
            record,
            access_count: AtomicU32::new(access_count),
            last_access_ms: AtomicU64::new(last_access_ms),
        }
    }

    fn touch(&self, now_ms: u64) {
        // ORDEN: estos metadatos solo orientan la expulsión aproximada y no
        // publican ni protegen el ValueRecord, por lo que Relaxed es suficiente.
        let _ = self
            .access_count
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                Some(current.saturating_add(1))
            });
        self.last_access_ms.store(now_ms, Ordering::Relaxed);
    }

    fn score(&self) -> u128 {
        // Approx-LFU/LRU: keep entries with higher frequency and newer touches.
        // ORDEN: una instantánea aproximada puede observar ambos contadores en
        // momentos distintos; la corrección de los datos no depende del score.
        let access_count = self.access_count.load(Ordering::Relaxed);
        let last_access_ms = self.last_access_ms.load(Ordering::Relaxed);
        (u128::from(access_count) << 64) | u128::from(last_access_ms)
    }
}

fn candidate_outranks(score: u128, current_score: u128) -> bool {
    score < current_score
}

#[repr(align(64))]
struct AlignedDashMap(DashMap<Bytes, CacheValue>);

pub struct DashMapCacheRepository {
    store: AlignedDashMap,
    resident_bytes: AlignedAtomicU64,
}

impl DashMapCacheRepository {
    pub fn new() -> Self {
        Self {
            store: AlignedDashMap(DashMap::new()),
            resident_bytes: AlignedAtomicU64::new(0),
        }
    }

    fn map(&self) -> &DashMap<Bytes, CacheValue> {
        &self.store.0
    }

    fn entry_bytes(key: &[u8], record: &ValueRecord) -> u64 {
        estimated_cache_entry_bytes(key.len(), record.value.len())
    }

    fn replace_resident_bytes(&self, previous: u64, replacement: u64) {
        match replacement.cmp(&previous) {
            std::cmp::Ordering::Greater => self
                .resident_bytes
                .inc_by(replacement.saturating_sub(previous)),
            std::cmp::Ordering::Less => self
                .resident_bytes
                .dec_by_saturating(previous.saturating_sub(replacement)),
            std::cmp::Ordering::Equal => {}
        }
    }

    fn select_eviction_candidate(
        &self,
        now_ms: u64,
        sample_size: usize,
        is_eligible: &(dyn Fn(&[u8], &ValueRecord) -> bool + Send + Sync),
    ) -> Option<(Bytes, ValueRecord)> {
        if sample_size == 0 {
            return None;
        }

        let mut best: Option<(u128, Bytes, ValueRecord)> = None;
        for entry in self.map().iter().take(sample_size) {
            if !is_eligible(entry.key(), &entry.record) {
                continue;
            }
            if entry.record.is_expired(now_ms) {
                return Some((entry.key().clone(), entry.record.clone()));
            }

            let score = entry.score();
            if best
                .as_ref()
                .is_none_or(|(current_score, _, _)| candidate_outranks(score, *current_score))
            {
                best = Some((score, entry.key().clone(), entry.record.clone()));
            }
        }

        best.map(|(_, key, record)| (key, record))
    }

    fn remove_expired_records(&self, records: Vec<(Bytes, ValueRecord)>) -> usize {
        let mut removed = 0usize;
        for (key, record) in records {
            if self.remove_if_record(&key, &record) {
                removed = removed.saturating_add(1);
            }
        }
        removed
    }
}

impl Default for DashMapCacheRepository {
    fn default() -> Self {
        Self::new()
    }
}

impl CacheRepository for DashMapCacheRepository {
    fn lookup(&self, key: &[u8], now_ms: u64) -> CacheLookup {
        let Some(entry) = self.map().get(key) else {
            return CacheLookup::Miss;
        };
        let record = entry.record.clone();
        if record.is_expired(now_ms) {
            return CacheLookup::Expired(record);
        }
        entry.touch(now_ms);
        CacheLookup::Hit(record)
    }

    fn peek(&self, key: &[u8]) -> Option<ValueRecord> {
        self.map().get(key).map(|entry| entry.record.clone())
    }

    fn set(&self, key: Bytes, record: ValueRecord) {
        let now = now_ms();
        match self.map().entry(key) {
            Entry::Occupied(mut entry) => {
                let previous_bytes = Self::entry_bytes(entry.key(), &entry.get().record);
                let replacement_bytes = Self::entry_bytes(entry.key(), &record);
                let value = entry.get_mut();
                let previous_hits = *value.access_count.get_mut();
                value.record = record;
                *value.access_count.get_mut() = previous_hits.saturating_add(1);
                *value.last_access_ms.get_mut() = now;
                self.replace_resident_bytes(previous_bytes, replacement_bytes);
            }
            Entry::Vacant(entry) => {
                let bytes = Self::entry_bytes(entry.key(), &record);
                entry.insert(CacheValue::new(record, 1, now));
                self.resident_bytes.inc_by(bytes);
            }
        }
    }

    fn insert_if_absent(&self, key: Bytes, record: ValueRecord, now_ms: u64) -> bool {
        let value = CacheValue::new(record, 1, now_ms);
        match self.map().entry(key) {
            Entry::Vacant(entry) => {
                let bytes = Self::entry_bytes(entry.key(), &value.record);
                entry.insert(value);
                self.resident_bytes.inc_by(bytes);
                true
            }
            Entry::Occupied(mut entry) if entry.get().record.is_expired(now_ms) => {
                let previous_bytes = Self::entry_bytes(entry.key(), &entry.get().record);
                let replacement_bytes = Self::entry_bytes(entry.key(), &value.record);
                entry.insert(value);
                self.replace_resident_bytes(previous_bytes, replacement_bytes);
                true
            }
            Entry::Occupied(_) => false,
        }
    }

    fn delete(&self, key: &[u8]) -> bool {
        let Some((key, value)) = self.map().remove(key) else {
            return false;
        };
        self.resident_bytes
            .dec_by_saturating(Self::entry_bytes(&key, &value.record));
        true
    }

    fn remove_if_record(&self, key: &[u8], record: &ValueRecord) -> bool {
        let Some((key, value)) = self
            .map()
            .remove_if(key, |_, current| current.record == *record)
        else {
            return false;
        };
        self.resident_bytes
            .dec_by_saturating(Self::entry_bytes(&key, &value.record));
        true
    }

    fn replace_if_record(
        &self,
        key: &[u8],
        expected: &ValueRecord,
        replacement: ValueRecord,
    ) -> bool {
        let Some(mut entry) = self.map().get_mut(key) else {
            return false;
        };
        if entry.record != *expected {
            return false;
        }
        let previous_bytes = Self::entry_bytes(key, &entry.record);
        let replacement_bytes = Self::entry_bytes(key, &replacement);
        entry.record = replacement;
        let previous_hits = *entry.access_count.get_mut();
        *entry.access_count.get_mut() = previous_hits.saturating_add(1);
        *entry.last_access_ms.get_mut() = now_ms();
        self.replace_resident_bytes(previous_bytes, replacement_bytes);
        true
    }

    fn eviction_candidate_matching(
        &self,
        now_ms: u64,
        sample_size: usize,
        is_eligible: &(dyn Fn(&[u8], &ValueRecord) -> bool + Send + Sync),
    ) -> Option<(Bytes, ValueRecord)> {
        self.select_eviction_candidate(now_ms, sample_size, is_eligible)
    }

    fn evict_one_approx(&self, now_ms: u64, sample_size: usize) -> Option<(Bytes, ValueRecord)> {
        let (key, record) = self.select_eviction_candidate(now_ms, sample_size, &|_, _| true)?;
        self.remove_if_record(&key, &record)
            .then_some((key, record))
    }

    fn live_keys(&self, now_ms: u64) -> Vec<Bytes> {
        self.map()
            .iter()
            .filter(|entry| !entry.record.is_expired(now_ms))
            .map(|entry| entry.key().clone())
            .collect()
    }

    fn len(&self) -> usize {
        self.map().len()
    }

    fn is_empty(&self) -> bool {
        self.map().is_empty()
    }

    fn resident_bytes(&self) -> u64 {
        self.resident_bytes.get()
    }

    fn expired_records(&self, now_ms: u64, limit: usize) -> Vec<(Bytes, ValueRecord)> {
        self.map()
            .iter()
            .filter(|entry| entry.record.is_expired(now_ms))
            .take(limit)
            .map(|entry| (entry.key().clone(), entry.record.clone()))
            .collect()
    }

    fn sweep_expired(&self, now_ms: u64, chunk_size: usize) -> usize {
        let expired_records = self.expired_records(now_ms, chunk_size);
        self.remove_expired_records(expired_records)
    }
}

fn now_ms() -> u64 {
    unix_time_ms(SystemTime::now())
}

fn unix_time_ms(time: SystemTime) -> u64 {
    match time.duration_since(UNIX_EPOCH) {
        Ok(duration) => duration.as_millis() as u64,
        Err(_) => 0,
    }
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]
    use std::mem::align_of;
    use std::sync::Arc;
    use std::sync::atomic::Ordering;
    use std::thread;
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    use bytes::Bytes;

    use super::{CacheValue, DashMapCacheRepository, candidate_outranks, unix_time_ms};
    use crate::domain::entities::record::ValueRecord;
    use crate::domain::entities::storage::StorageClass;
    use crate::domain::ports::cache_repository::{CacheLookup, CacheRepository};

    #[test]
    fn unix_time_conversion_is_bounded_before_and_after_the_epoch() {
        assert_eq!(
            unix_time_ms(UNIX_EPOCH + Duration::from_millis(1_234)),
            1_234
        );
        assert_eq!(unix_time_ms(UNIX_EPOCH - Duration::from_millis(1)), 0);
        assert!(unix_time_ms(SystemTime::now()) > 0);
    }

    #[test]
    fn eviction_score_comparison_prefers_only_strictly_lower_scores() {
        assert!(candidate_outranks(1, 2));
        assert!(!candidate_outranks(2, 1));
        assert!(!candidate_outranks(2, 2));
    }

    #[test]
    fn cache_values_are_cache_line_aligned() {
        assert_eq!(align_of::<CacheValue>(), 64);
    }

    #[test]
    fn resident_bytes_follow_insert_replace_conditional_remove_and_delete() {
        let cache = DashMapCacheRepository::new();
        let key = Bytes::from_static(b"key");
        let small = ValueRecord {
            value: Bytes::from_static(b"value"),
            class: StorageClass::Hot,
            expires_at_ms: None,
        };
        let large = ValueRecord {
            value: Bytes::from_static(b"larger-value"),
            class: StorageClass::Hot,
            expires_at_ms: None,
        };
        assert_eq!(cache.resident_bytes(), 0);
        cache.set(key.clone(), small.clone());
        assert_eq!(cache.resident_bytes(), 3 + 5 + 128);
        cache.set(key.clone(), large.clone());
        assert_eq!(cache.resident_bytes(), 3 + 12 + 128);
        assert!(cache.replace_if_record(&key, &large, small.clone()));
        assert_eq!(cache.resident_bytes(), 3 + 5 + 128);
        assert!(!cache.remove_if_record(&key, &large));
        assert_eq!(cache.resident_bytes(), 3 + 5 + 128);
        assert!(cache.delete(&key));
        assert_eq!(cache.resident_bytes(), 0);
        assert!(!cache.delete(&key));
    }

    #[test]
    fn concurrent_replacement_keeps_resident_memory_exact() {
        const WORKERS: usize = 8;
        const WRITES_PER_WORKER: usize = 1_000;

        let cache = Arc::new(DashMapCacheRepository::new());
        let key = Bytes::from_static(b"shared-key");
        thread::scope(|scope| {
            for worker in 0..WORKERS {
                let cache = Arc::clone(&cache);
                let key = key.clone();
                scope.spawn(move || {
                    for write in 0..WRITES_PER_WORKER {
                        let value = vec![worker as u8; 1 + (write % 32)];
                        cache.set(
                            key.clone(),
                            ValueRecord {
                                value: Bytes::from(value),
                                class: StorageClass::Hot,
                                expires_at_ms: None,
                            },
                        );
                    }
                });
            }
        });

        let record = cache.peek(&key).expect("last replacement");
        assert_eq!(
            cache.resident_bytes(),
            (key.len() + record.value.len() + 128) as u64
        );
    }

    #[test]
    fn lookup_distinguishes_miss_hit_and_expiration_without_eager_removal() {
        let cache = DashMapCacheRepository::new();
        let record = ValueRecord {
            value: Bytes::from_static(b"value"),
            class: StorageClass::Hot,
            expires_at_ms: Some(20),
        };

        assert_eq!(cache.lookup(b"key", 19), CacheLookup::Miss);
        cache.set(Bytes::from_static(b"key"), record.clone());
        assert_eq!(cache.lookup(b"key", 19), CacheLookup::Hit(record.clone()));
        assert_eq!(
            cache.lookup(b"key", 20),
            CacheLookup::Expired(record.clone())
        );
        assert_eq!(cache.peek(b"key"), Some(record));

        assert!(cache.get(b"key", 20).is_none());
        assert!(cache.peek(b"key").is_none());
    }

    #[test]
    fn concurrent_lookup_metadata_is_exact_and_saturates_without_wrapping() {
        const WORKERS: usize = 8;
        const READS_PER_WORKER: usize = 1_000;

        let cache = Arc::new(DashMapCacheRepository::new());
        let key = Bytes::from_static(b"contended");
        let record = ValueRecord {
            value: Bytes::from_static(b"value"),
            class: StorageClass::Hot,
            expires_at_ms: None,
        };
        cache.set(key.clone(), record.clone());

        thread::scope(|scope| {
            for worker in 0..WORKERS {
                let cache = Arc::clone(&cache);
                let key = key.clone();
                let record = record.clone();
                scope.spawn(move || {
                    for read in 0..READS_PER_WORKER {
                        let now_ms = (worker * READS_PER_WORKER + read) as u64;
                        assert_eq!(cache.lookup(&key, now_ms), CacheLookup::Hit(record.clone()));
                    }
                });
            }
        });

        {
            let entry = cache.map().get(&key).expect("live cache entry");
            assert_eq!(
                entry.access_count.load(Ordering::Relaxed),
                1 + (WORKERS * READS_PER_WORKER) as u32
            );
            entry.access_count.store(u32::MAX, Ordering::Relaxed);
        }

        assert_eq!(cache.lookup(&key, u64::MAX), CacheLookup::Hit(record));
        let entry = cache.map().get(&key).expect("live cache entry");
        assert_eq!(entry.access_count.load(Ordering::Relaxed), u32::MAX);
    }

    #[test]
    fn insert_if_absent_preserves_live_record_and_replaces_expired_record() {
        let cache = DashMapCacheRepository::new();
        let live = ValueRecord {
            value: Bytes::from_static(b"live"),
            class: StorageClass::Hot,
            expires_at_ms: Some(20),
        };
        let replacement = ValueRecord {
            value: Bytes::from_static(b"replacement"),
            class: StorageClass::Cold,
            expires_at_ms: None,
        };
        cache.set(Bytes::from_static(b"key"), live.clone());

        assert!(!cache.insert_if_absent(Bytes::from_static(b"key"), replacement.clone(), 19));
        assert_eq!(cache.get(b"key", 19), Some(live));
        assert!(cache.insert_if_absent(Bytes::from_static(b"key"), replacement.clone(), 20));
        assert_eq!(cache.get(b"key", 20), Some(replacement));
    }

    #[test]
    fn conditional_remove_does_not_delete_a_newer_record() {
        let cache = DashMapCacheRepository::new();
        let stale = ValueRecord {
            value: Bytes::from_static(b"stale"),
            class: StorageClass::Hot,
            expires_at_ms: Some(10),
        };
        let current = ValueRecord {
            value: Bytes::from_static(b"current"),
            class: StorageClass::Hot,
            expires_at_ms: None,
        };
        cache.set(Bytes::from_static(b"key"), current.clone());

        assert!(!cache.remove_if_record(b"key", &stale));
        assert_eq!(cache.get(b"key", 11), Some(current));

        cache.set(Bytes::from_static(b"expired-key"), stale.clone());
        let observed = cache.expired_records(11, 1);
        cache.set(
            Bytes::from_static(b"expired-key"),
            ValueRecord {
                value: Bytes::from_static(b"replacement"),
                expires_at_ms: None,
                ..stale
            },
        );
        assert_eq!(cache.remove_expired_records(observed), 0);
    }

    #[test]
    fn conditional_replace_restores_only_the_expected_record() {
        let cache = DashMapCacheRepository::new();
        let published = ValueRecord {
            value: Bytes::from_static(b"published"),
            class: StorageClass::Warm,
            expires_at_ms: None,
        };
        let previous = ValueRecord {
            value: Bytes::from_static(b"previous"),
            class: StorageClass::Hot,
            expires_at_ms: None,
        };
        let newer = ValueRecord {
            value: Bytes::from_static(b"newer"),
            class: StorageClass::Hot,
            expires_at_ms: None,
        };
        cache.set(Bytes::from_static(b"key"), published.clone());
        assert!(cache.replace_if_record(b"key", &published, previous.clone()));
        assert_eq!(cache.get(b"key", u64::MAX), Some(previous));

        cache.set(Bytes::from_static(b"key"), newer.clone());
        assert!(!cache.replace_if_record(b"key", &published, published.clone()));
        assert_eq!(cache.get(b"key", u64::MAX), Some(newer));
    }

    #[test]
    fn lazy_expiration_removes_expired_values() {
        let cache = DashMapCacheRepository::new();
        cache.set(
            Bytes::from_static(b"a"),
            ValueRecord {
                value: Bytes::from_static(b"1"),
                class: StorageClass::Hot,
                expires_at_ms: Some(10),
            },
        );

        assert!(cache.get(&Bytes::from_static(b"a"), 11).is_none());
        assert_eq!(cache.len(), 0);
    }

    #[test]
    fn sweeper_removes_in_chunks() {
        let cache = DashMapCacheRepository::new();
        for idx in 0..5u8 {
            let key = Bytes::from(vec![idx]);
            cache.set(
                key,
                ValueRecord {
                    value: Bytes::from_static(b"v"),
                    class: StorageClass::Hot,
                    expires_at_ms: Some(1),
                },
            );
        }

        let removed_first = cache.sweep_expired(10, 2);
        let removed_second = cache.sweep_expired(10, 2);
        let removed_third = cache.sweep_expired(10, 2);

        assert_eq!(removed_first, 2);
        assert_eq!(removed_second, 2);
        assert_eq!(removed_third, 1);
        assert!(cache.is_empty());
    }

    #[test]
    fn approx_eviction_prefers_cold_entry() {
        let cache = DashMapCacheRepository::new();

        let cold_key = Bytes::from_static(b"cold");
        let hot_key = Bytes::from_static(b"hot");

        cache.set(
            cold_key.clone(),
            ValueRecord {
                value: Bytes::from_static(b"cold-value"),
                class: StorageClass::Hot,
                expires_at_ms: None,
            },
        );
        cache.set(
            hot_key.clone(),
            ValueRecord {
                value: Bytes::from_static(b"hot-value"),
                class: StorageClass::Hot,
                expires_at_ms: None,
            },
        );

        for step in 0..10u64 {
            drop(cache.get(&hot_key, 100 + step));
        }

        let (evicted_key, _) = cache
            .evict_one_approx(1_000, 32)
            .expect("cold candidate must be evicted");

        assert_eq!(evicted_key, cold_key);
        assert!(cache.get(&hot_key, 1_001).is_some());
    }

    #[test]
    fn zero_sample_expired_candidate_and_missing_replacement_are_explicit() {
        let cache = DashMapCacheRepository::default();
        let expired = ValueRecord {
            value: Bytes::from_static(b"expired"),
            class: StorageClass::Warm,
            expires_at_ms: Some(10),
        };
        cache.set(Bytes::from_static(b"expired"), expired.clone());

        assert!(cache.evict_one_approx(11, 0).is_none());
        assert_eq!(
            cache.evict_one_approx(11, 1),
            Some((Bytes::from_static(b"expired"), expired.clone()))
        );
        assert!(!cache.replace_if_record(
            b"missing",
            &expired,
            ValueRecord {
                value: Bytes::from_static(b"replacement"),
                class: StorageClass::Hot,
                expires_at_ms: None,
            }
        ));
    }

    #[test]
    fn default_eviction_candidate_accepts_every_live_record() {
        let cache = DashMapCacheRepository::new();
        cache.set(
            Bytes::from_static(b"candidate"),
            ValueRecord {
                value: Bytes::from_static(b"value"),
                class: StorageClass::Warm,
                expires_at_ms: None,
            },
        );

        let candidate = cache.eviction_candidate(1, 8);

        assert_eq!(
            candidate.map(|(key, record)| (key, record.value)),
            Some((
                Bytes::from_static(b"candidate"),
                Bytes::from_static(b"value")
            ))
        );
    }
}
