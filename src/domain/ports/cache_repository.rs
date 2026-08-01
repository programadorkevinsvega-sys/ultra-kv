use bytes::Bytes;

use crate::domain::entities::record::ValueRecord;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CacheLookup {
    Hit(ValueRecord),
    Expired(ValueRecord),
    Miss,
}

pub trait CacheRepository: Send + Sync {
    fn lookup(&self, key: &[u8], now_ms: u64) -> CacheLookup;
    fn get(&self, key: &[u8], now_ms: u64) -> Option<ValueRecord> {
        match self.lookup(key, now_ms) {
            CacheLookup::Hit(record) => Some(record),
            CacheLookup::Expired(record) => {
                self.remove_if_record(key, &record);
                None
            }
            CacheLookup::Miss => None,
        }
    }
    fn peek(&self, key: &[u8]) -> Option<ValueRecord>;
    fn set(&self, key: Bytes, record: ValueRecord);
    fn insert_if_absent(&self, key: Bytes, record: ValueRecord, now_ms: u64) -> bool;
    fn delete(&self, key: &[u8]) -> bool;
    fn remove_if_record(&self, key: &[u8], record: &ValueRecord) -> bool;
    fn replace_if_record(
        &self,
        key: &[u8],
        expected: &ValueRecord,
        replacement: ValueRecord,
    ) -> bool;
    fn eviction_candidate_matching(
        &self,
        now_ms: u64,
        sample_size: usize,
        is_eligible: &(dyn Fn(&[u8], &ValueRecord) -> bool + Send + Sync),
    ) -> Option<(Bytes, ValueRecord)>;
    fn eviction_candidate(&self, now_ms: u64, sample_size: usize) -> Option<(Bytes, ValueRecord)> {
        self.eviction_candidate_matching(now_ms, sample_size, &|_, _| true)
    }
    fn evict_one_approx(&self, now_ms: u64, sample_size: usize) -> Option<(Bytes, ValueRecord)>;
    fn live_keys(&self, now_ms: u64) -> Vec<Bytes>;
    fn len(&self) -> usize;
    fn is_empty(&self) -> bool;
    fn resident_bytes(&self) -> u64;
    fn expired_records(&self, now_ms: u64, limit: usize) -> Vec<(Bytes, ValueRecord)>;
    fn sweep_expired(&self, now_ms: u64, chunk_size: usize) -> usize;
}
