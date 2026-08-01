#![no_main]

use bytes::Bytes;
use libfuzzer_sys::fuzz_target;
use ultra_kv::domain::entities::record::ValueRecord;
use ultra_kv::domain::entities::storage::StorageClass;
use ultra_kv::domain::ports::cache_repository::CacheRepository;
use ultra_kv::infrastructure::memory::DashMapCacheRepository;

fuzz_target!(|data: &[u8]| {
    let cache = DashMapCacheRepository::new();
    for operation in data.chunks(4) {
        if operation.len() < 4 {
            break;
        }
        let key = Bytes::from(vec![operation[1]]);
        let now_ms = u64::from(operation[3]);
        match operation[0] % 6 {
            0 => cache.set(
                key,
                ValueRecord {
                    value: Bytes::from(vec![operation[2]; usize::from(operation[2] % 32)]),
                    class: StorageClass::Hot,
                    expires_at_ms: (operation[3] % 2 == 0).then_some(now_ms),
                },
            ),
            1 => {
                let _ = cache.get(&key, now_ms);
            }
            2 => {
                cache.delete(&key);
            }
            3 => {
                let _ = cache.evict_one_approx(now_ms, usize::from(operation[2]));
            }
            4 => {
                cache.sweep_expired(now_ms, usize::from(operation[2]));
            }
            _ => {
                let record = ValueRecord {
                    value: Bytes::from_static(b"value"),
                    class: StorageClass::Warm,
                    expires_at_ms: None,
                };
                cache.insert_if_absent(key, record, now_ms);
            }
        }
        let live_keys = cache.live_keys(now_ms);
        assert!(live_keys.len() <= cache.len());
    }
});
