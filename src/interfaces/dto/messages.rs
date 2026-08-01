use bytes::Bytes;
use serde::{Deserialize, Serialize};
use wincode::{SchemaRead, SchemaWrite};

use crate::application::engine::EngineValue;
use crate::domain::entities::storage::StorageClass;

#[derive(
    Debug, Clone, Copy, Default, Serialize, Deserialize, SchemaWrite, SchemaRead, PartialEq, Eq,
)]
pub struct DetailedEngineStats {
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
    pub promotions: u64,
    pub eviction_failures: u64,
    pub promotion_failures: u64,
    pub ttl_sweep_removals: u64,
    pub disk_reads: u64,
    pub disk_writes: u64,
    pub bytes_read: u64,
    pub bytes_written: u64,
    pub disk_queue_depth_max: u64,
    pub wal_flush_count: u64,
    pub wal_flush_time_total_us: u64,
    pub wal_flush_time_max_us: u64,
    pub wal_pending_writes: u64,
    pub durable_write_count: u64,
    pub wal_sync_failure_count: u64,
    pub recovery_truncation_count: u64,
    pub compaction_count: u64,
    pub compaction_failure_count: u64,
    pub segment_count: u64,
    pub segment_total_bytes: u64,
    pub promotion_latency_count: u64,
    pub promotion_latency_total_us: u64,
    pub promotion_latency_max_us: u64,
    pub eviction_latency_count: u64,
    pub eviction_latency_total_us: u64,
    pub eviction_latency_max_us: u64,
    pub cache_items: usize,
    pub disk_items: usize,
    pub items: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, SchemaWrite, SchemaRead, PartialEq, Eq)]
pub enum Request {
    Ping,
    Get {
        key: Bytes,
    },
    Set {
        key: Bytes,
        value: Bytes,
        ttl_ms: Option<u64>,
        class: StorageClass,
    },
    Del {
        key: Bytes,
    },
    SetPolicy {
        key: Bytes,
        class: StorageClass,
    },
    Stats,
    DetailedStats,
}

#[derive(Debug, Clone, Deserialize, SchemaRead, PartialEq, Eq)]
pub enum BorrowedRequest<'buf> {
    Ping,
    Get {
        #[serde(borrow)]
        key: &'buf [u8],
    },
    Set {
        #[serde(borrow)]
        key: &'buf [u8],
        #[serde(borrow)]
        value: &'buf [u8],
        ttl_ms: Option<u64>,
        class: StorageClass,
    },
    Del {
        #[serde(borrow)]
        key: &'buf [u8],
    },
    SetPolicy {
        #[serde(borrow)]
        key: &'buf [u8],
        class: StorageClass,
    },
    Stats,
    DetailedStats,
}

impl<'buf> BorrowedRequest<'buf> {
    pub fn into_owned(self) -> Request {
        match self {
            Self::Ping => Request::Ping,
            Self::Get { key } => Request::Get {
                key: Bytes::copy_from_slice(key),
            },
            Self::Set {
                key,
                value,
                ttl_ms,
                class,
            } => Request::Set {
                key: Bytes::copy_from_slice(key),
                value: Bytes::copy_from_slice(value),
                ttl_ms,
                class,
            },
            Self::Del { key } => Request::Del {
                key: Bytes::copy_from_slice(key),
            },
            Self::SetPolicy { key, class } => Request::SetPolicy {
                key: Bytes::copy_from_slice(key),
                class,
            },
            Self::Stats => Request::Stats,
            Self::DetailedStats => Request::DetailedStats,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, SchemaWrite, SchemaRead, PartialEq, Eq)]
pub enum Response {
    Pong,
    Ack,
    Value {
        value: Option<EngineValue>,
    },
    Deleted {
        existed: bool,
    },
    Stats {
        hits: u64,
        misses: u64,
        evictions: u64,
        promotions: u64,
        disk_reads: u64,
        disk_writes: u64,
        items: usize,
    },
    Error {
        message: String,
    },
    DetailedStats {
        stats: DetailedEngineStats,
    },
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]
    use bytes::Bytes;

    use super::{BorrowedRequest, Request};
    use crate::domain::entities::storage::StorageClass;
    use crate::infrastructure::protocol::bincode_codec::{decode, encode};

    #[test]
    fn every_borrowed_request_converts_to_the_equivalent_owned_request() {
        let borrowed = [
            BorrowedRequest::Ping,
            BorrowedRequest::Get { key: b"get" },
            BorrowedRequest::Set {
                key: b"set",
                value: b"value",
                ttl_ms: Some(42),
                class: StorageClass::Persistent,
            },
            BorrowedRequest::Del { key: b"del" },
            BorrowedRequest::SetPolicy {
                key: b"policy",
                class: StorageClass::Cold,
            },
            BorrowedRequest::Stats,
            BorrowedRequest::DetailedStats,
        ];
        let expected = [
            Request::Ping,
            Request::Get {
                key: Bytes::from_static(b"get"),
            },
            Request::Set {
                key: Bytes::from_static(b"set"),
                value: Bytes::from_static(b"value"),
                ttl_ms: Some(42),
                class: StorageClass::Persistent,
            },
            Request::Del {
                key: Bytes::from_static(b"del"),
            },
            Request::SetPolicy {
                key: Bytes::from_static(b"policy"),
                class: StorageClass::Cold,
            },
            Request::Stats,
            Request::DetailedStats,
        ];

        for (borrowed, expected) in borrowed.into_iter().zip(expected) {
            assert_eq!(borrowed.into_owned(), expected);
        }
    }

    #[test]
    fn every_wire_request_deserializes_without_copying_before_dispatch() {
        let requests = [
            Request::Ping,
            Request::Get {
                key: Bytes::from_static(b"get"),
            },
            Request::Set {
                key: Bytes::from_static(b"set"),
                value: Bytes::from_static(b"value"),
                ttl_ms: None,
                class: StorageClass::Warm,
            },
            Request::Del {
                key: Bytes::from_static(b"del"),
            },
            Request::SetPolicy {
                key: Bytes::from_static(b"policy"),
                class: StorageClass::Persistent,
            },
            Request::Stats,
            Request::DetailedStats,
        ];

        for expected in requests {
            let frame = encode(&expected).expect("encode request");
            let borrowed: BorrowedRequest<'_> = decode(frame.as_ref()).expect("borrow request");
            assert_eq!(borrowed.into_owned(), expected);
        }
    }
}
