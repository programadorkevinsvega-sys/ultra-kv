use std::collections::BTreeMap;

use bytes::Bytes;
use proptest::prelude::*;
use proptest::test_runner::{Config, TestCaseError, TestRunner};
use tempfile::tempdir;
use ultra_kv::domain::entities::record::ValueRecord;
use ultra_kv::domain::entities::storage::StorageClass;
use ultra_kv::domain::ports::cache_repository::CacheRepository;
use ultra_kv::domain::ports::disk_repository::DiskRepository;
use ultra_kv::infrastructure::disk::{BitcaskDiskRepository, BitcaskOptions};
use ultra_kv::infrastructure::memory::DashMapCacheRepository;

#[derive(Debug, Clone)]
enum CacheOp {
    Set(u8, Vec<u8>, Option<u16>),
    Delete(u8),
    Get(u8, u16),
}

fn cache_operation() -> impl Strategy<Value = CacheOp> {
    prop_oneof![
        (
            0u8..16,
            prop::collection::vec(any::<u8>(), 0..64),
            any::<Option<u16>>()
        )
            .prop_map(|(key, value, expiry)| CacheOp::Set(key, value, expiry)),
        (0u8..16).prop_map(CacheOp::Delete),
        (0u8..16, any::<u16>()).prop_map(|(key, now)| CacheOp::Get(key, now)),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    fn cache_matches_reference_model(operations in prop::collection::vec(cache_operation(), 1..256)) {
        let cache = DashMapCacheRepository::new();
        let mut model = BTreeMap::<u8, (Vec<u8>, Option<u64>)>::new();

        for operation in operations {
            match operation {
                CacheOp::Set(key, value, expiry) => {
                    let expiry = expiry.map(u64::from);
                    cache.set(
                        Bytes::from(vec![key]),
                        ValueRecord {
                            value: Bytes::from(value.clone()),
                            class: StorageClass::Hot,
                            expires_at_ms: expiry,
                        },
                    );
                    model.insert(key, (value, expiry));
                }
                CacheOp::Delete(key) => {
                    let actual = cache.delete(&[key]);
                    let expected = model.remove(&key).is_some();
                    prop_assert_eq!(actual, expected);
                }
                CacheOp::Get(key, now) => {
                    let now = u64::from(now);
                    let expected = match model.get(&key).cloned() {
                        Some((_, Some(expiry))) if now >= expiry => {
                            model.remove(&key);
                            None
                        }
                        Some((value, _)) => Some(value),
                        None => None,
                    };
                    let actual = cache.get(&[key], now).map(|record| record.value.to_vec());
                    prop_assert_eq!(actual, expected);
                }
            }
        }

        prop_assert_eq!(cache.len(), model.len());
    }
}

#[derive(Debug, Clone)]
enum DiskOp {
    Set(u8, Vec<u8>),
    Delete(u8),
}

fn disk_operation() -> impl Strategy<Value = DiskOp> {
    prop_oneof![
        (0u8..12, prop::collection::vec(any::<u8>(), 0..96))
            .prop_map(|(key, value)| DiskOp::Set(key, value)),
        (0u8..12).prop_map(DiskOp::Delete),
    ]
}

#[test]
fn bitcask_replay_matches_reference_model_after_random_sequences()
-> Result<(), Box<dyn std::error::Error>> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let strategy = prop::collection::vec(disk_operation(), 1..80);
    let mut runner = TestRunner::new(Config {
        cases: 32,
        ..Config::default()
    });

    runner.run(&strategy, |operations| {
        runtime.block_on(async {
            let dir = tempdir().map_err(|err| TestCaseError::fail(err.to_string()))?;
            let path = dir.path().join("integrity.log");
            let options = BitcaskOptions {
                max_segment_bytes: 512,
                compaction_min_stale_ratio: 0.35,
                compaction_min_stale_bytes: 64,
                wal_sync_every_n_writes: 1,
                wal_sync_max_interval_ms: 1,
                ..BitcaskOptions::default()
            };
            let repo = BitcaskDiskRepository::open_with_options(&path, options)
                .map_err(|err| TestCaseError::fail(err.to_string()))?;
            let mut model = BTreeMap::<u8, Vec<u8>>::new();

            for operation in operations {
                match operation {
                    DiskOp::Set(key, value) => {
                        repo.set(
                            Bytes::from(vec![key]),
                            ValueRecord {
                                value: Bytes::from(value.clone()),
                                class: StorageClass::Persistent,
                                expires_at_ms: None,
                            },
                        )
                        .await
                        .map_err(|err| TestCaseError::fail(err.to_string()))?;
                        model.insert(key, value);
                    }
                    DiskOp::Delete(key) => {
                        repo.delete(&[key])
                            .await
                            .map_err(|err| TestCaseError::fail(err.to_string()))?;
                        model.remove(&key);
                    }
                }
            }
            drop(repo);

            let reopened = BitcaskDiskRepository::open_with_options(&path, options)
                .map_err(|err| TestCaseError::fail(err.to_string()))?;
            prop_assert_eq!(reopened.len(), model.len());

            for key in 0u8..12 {
                let actual = reopened
                    .get(&[key], 0)
                    .await
                    .map_err(|err| TestCaseError::fail(err.to_string()))?
                    .map(|record| record.value.to_vec());
                prop_assert_eq!(actual, model.get(&key).cloned());
            }

            Ok(())
        })
    })?;

    Ok(())
}
