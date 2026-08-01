#![no_main]

use bytes::Bytes;
use libfuzzer_sys::fuzz_target;
use ultra_kv::domain::entities::record::ValueRecord;
use ultra_kv::domain::entities::storage::StorageClass;
use ultra_kv::domain::ports::cache_repository::CacheRepository;
use ultra_kv::infrastructure::memory::DashMapCacheRepository;

fn record(value: u8, class: StorageClass) -> ValueRecord {
    ValueRecord {
        value: Bytes::from(vec![value]),
        class,
        expires_at_ms: None,
    }
}

fuzz_target!(|data: &[u8]| {
    let cache = DashMapCacheRepository::new();
    for operation in data.chunks_exact(4) {
        let key = Bytes::from(vec![operation[1]]);
        let class = match operation[2] % 4 {
            0 => StorageClass::Hot,
            1 => StorageClass::Warm,
            2 => StorageClass::Cold,
            _ => StorageClass::Persistent,
        };
        let current = record(operation[3], class);
        match operation[0] % 4 {
            0 => cache.set(key, current),
            1 => {
                let expected = record(operation[3].wrapping_add(1), class);
                let replacement = record(operation[3].wrapping_add(2), StorageClass::Hot);
                let before = cache.get(&key, 0);
                let replaced = cache.replace_if_record(&key, &expected, replacement);
                if !replaced {
                    assert_eq!(cache.get(&key, 0), before);
                }
            }
            2 => {
                let candidate = cache.eviction_candidate_matching(
                    0,
                    256,
                    &|_, candidate| candidate.class != StorageClass::Hot,
                );
                if let Some((candidate_key, candidate_record)) = candidate {
                    assert_ne!(candidate_record.class, StorageClass::Hot);
                    let _ = cache.remove_if_record(&candidate_key, &candidate_record);
                }
            }
            _ => {
                let stale = record(operation[3].wrapping_add(1), class);
                let before = cache.get(&key, 0);
                if !cache.remove_if_record(&key, &stale) {
                    assert_eq!(cache.get(&key, 0), before);
                }
            }
        }
    }
});
