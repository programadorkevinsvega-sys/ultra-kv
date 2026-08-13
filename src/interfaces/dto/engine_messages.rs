use bytes::Bytes;
use serde::{Deserialize, Serialize};
use wincode::{SchemaRead, SchemaWrite};

use crate::application::engine::EngineValue;
use crate::interfaces::dto::messages::DetailedEngineStats;
use crate::shared::error::KvError;

#[derive(
    Debug, Clone, Copy, Serialize, Deserialize, SchemaWrite, SchemaRead, PartialEq, Eq, Hash,
)]
pub struct EngineErrorCode(u16);

impl EngineErrorCode {
    pub const TARGET_MISMATCH: Self = Self(1);
    pub const ENGINE_UNAVAILABLE: Self = Self(2);
    pub const UNSUPPORTED_OPERATION: Self = Self(3);
    pub const BACKPRESSURE: Self = Self(4);
    pub const INVALID_REQUEST: Self = Self(5);
    pub const INTERNAL: Self = Self(6);
    pub const PROTOCOL: Self = Self(7);
    pub const AUTHENTICATION: Self = Self(8);
    pub const RATE_LIMITED: Self = Self(9);
    pub const AUTHORIZATION: Self = Self(10);

    pub const fn from_u16(value: u16) -> Option<Self> {
        match value {
            1 => Some(Self::TARGET_MISMATCH),
            2 => Some(Self::ENGINE_UNAVAILABLE),
            3 => Some(Self::UNSUPPORTED_OPERATION),
            4 => Some(Self::BACKPRESSURE),
            5 => Some(Self::INVALID_REQUEST),
            6 => Some(Self::INTERNAL),
            7 => Some(Self::PROTOCOL),
            8 => Some(Self::AUTHENTICATION),
            9 => Some(Self::RATE_LIMITED),
            10 => Some(Self::AUTHORIZATION),
            _ => None,
        }
    }

    pub const fn as_u16(self) -> u16 {
        self.0
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, SchemaWrite, SchemaRead, PartialEq, Eq)]
pub enum EngineRequest {
    Ping,
    Get {
        key: Bytes,
    },
    Set {
        key: Bytes,
        value: Bytes,
        ttl_ms: Option<u64>,
    },
    Del {
        key: Bytes,
    },
    Exists {
        key: Bytes,
    },
    Stats,
    DetailedStats,
}

#[derive(Debug, Clone, Deserialize, SchemaRead, PartialEq, Eq)]
pub enum BorrowedEngineRequest<'buf> {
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
    },
    Del {
        #[serde(borrow)]
        key: &'buf [u8],
    },
    Exists {
        #[serde(borrow)]
        key: &'buf [u8],
    },
    Stats,
    DetailedStats,
}

impl<'buf> BorrowedEngineRequest<'buf> {
    pub fn into_owned(self) -> EngineRequest {
        match self {
            Self::Ping => EngineRequest::Ping,
            Self::Get { key } => EngineRequest::Get {
                key: Bytes::copy_from_slice(key),
            },
            Self::Set { key, value, ttl_ms } => EngineRequest::Set {
                key: Bytes::copy_from_slice(key),
                value: Bytes::copy_from_slice(value),
                ttl_ms,
            },
            Self::Del { key } => EngineRequest::Del {
                key: Bytes::copy_from_slice(key),
            },
            Self::Exists { key } => EngineRequest::Exists {
                key: Bytes::copy_from_slice(key),
            },
            Self::Stats => EngineRequest::Stats,
            Self::DetailedStats => EngineRequest::DetailedStats,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, SchemaWrite, SchemaRead, PartialEq, Eq)]
pub enum EngineResponse {
    Pong,
    Ack,
    Value {
        value: Option<EngineValue>,
    },
    Deleted {
        existed: bool,
    },
    Exists {
        exists: bool,
    },
    Stats {
        hits: u64,
        misses: u64,
        items: usize,
    },
    DetailedStats {
        stats: Box<DetailedEngineStats>,
    },
    Error {
        code: EngineErrorCode,
        message: String,
    },
}

pub fn engine_error_response(error: KvError) -> EngineResponse {
    let (code, message) = match &error {
        KvError::InvalidRequest(message) => (
            EngineErrorCode::INVALID_REQUEST,
            format!("invalid request: {message}"),
        ),
        KvError::WarmQueueFull { .. }
        | KvError::WarmEnqueueTimeout { .. }
        | KvError::WarmPipelineDegraded
        | KvError::DirectIoBufferPoolExhausted
        | KvError::DirectIoBufferAcquireTimeout { .. }
        | KvError::CacheCapacityExhausted { .. }
        | KvError::CacheMemoryCapacityExhausted { .. }
        | KvError::ClientPoolSaturated { .. } => (
            EngineErrorCode::BACKPRESSURE,
            "engine is saturated".to_string(),
        ),
        KvError::Closed | KvError::WarmPipelineClosed => (
            EngineErrorCode::ENGINE_UNAVAILABLE,
            "engine is unavailable".to_string(),
        ),
        KvError::RemoteEngine { code, message } => (
            EngineErrorCode::from_u16(*code).unwrap_or(EngineErrorCode::INTERNAL),
            message.clone(),
        ),
        _ => (
            EngineErrorCode::INTERNAL,
            "engine request failed".to_string(),
        ),
    };
    EngineResponse::Error { code, message }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::{BorrowedEngineRequest, EngineErrorCode, EngineRequest, EngineResponse};
    use crate::infrastructure::protocol::{decode, encode};
    use crate::interfaces::dto::messages::DetailedEngineStats;

    #[test]
    fn engine_error_codes_are_stable_and_unknown_values_fail_closed() {
        let known = [
            EngineErrorCode::TARGET_MISMATCH,
            EngineErrorCode::ENGINE_UNAVAILABLE,
            EngineErrorCode::UNSUPPORTED_OPERATION,
            EngineErrorCode::BACKPRESSURE,
            EngineErrorCode::INVALID_REQUEST,
            EngineErrorCode::INTERNAL,
            EngineErrorCode::PROTOCOL,
            EngineErrorCode::AUTHENTICATION,
            EngineErrorCode::RATE_LIMITED,
            EngineErrorCode::AUTHORIZATION,
        ];
        for (offset, code) in known.into_iter().enumerate() {
            let expected = u16::try_from(offset + 1).expect("small stable error ID");
            assert_eq!(code.as_u16(), expected);
            assert_eq!(EngineErrorCode::from_u16(expected), Some(code));
        }
        assert_eq!(EngineErrorCode::from_u16(0), None);
        assert_eq!(EngineErrorCode::from_u16(11), None);
        assert_eq!(EngineErrorCode::from_u16(u16::MAX), None);
    }

    #[test]
    fn every_borrowed_engine_request_converts_without_storage_class() {
        let borrowed = [
            BorrowedEngineRequest::Ping,
            BorrowedEngineRequest::Get { key: b"get" },
            BorrowedEngineRequest::Set {
                key: b"set",
                value: b"value",
                ttl_ms: Some(42),
            },
            BorrowedEngineRequest::Del { key: b"del" },
            BorrowedEngineRequest::Exists { key: b"exists" },
            BorrowedEngineRequest::Stats,
            BorrowedEngineRequest::DetailedStats,
        ];
        let expected = [
            EngineRequest::Ping,
            EngineRequest::Get {
                key: Bytes::from_static(b"get"),
            },
            EngineRequest::Set {
                key: Bytes::from_static(b"set"),
                value: Bytes::from_static(b"value"),
                ttl_ms: Some(42),
            },
            EngineRequest::Del {
                key: Bytes::from_static(b"del"),
            },
            EngineRequest::Exists {
                key: Bytes::from_static(b"exists"),
            },
            EngineRequest::Stats,
            EngineRequest::DetailedStats,
        ];

        for (borrowed, expected) in borrowed.into_iter().zip(expected) {
            assert_eq!(borrowed.into_owned(), expected);
        }
    }

    #[test]
    fn every_engine_request_and_response_roundtrips() {
        let requests = [
            EngineRequest::Ping,
            EngineRequest::Get {
                key: Bytes::from_static(b"get"),
            },
            EngineRequest::Set {
                key: Bytes::from_static(b"set"),
                value: Bytes::from_static(b"value"),
                ttl_ms: None,
            },
            EngineRequest::Del {
                key: Bytes::from_static(b"del"),
            },
            EngineRequest::Exists {
                key: Bytes::from_static(b"exists"),
            },
            EngineRequest::Stats,
            EngineRequest::DetailedStats,
        ];
        let responses = [
            EngineResponse::Pong,
            EngineResponse::Ack,
            EngineResponse::Value {
                value: Some(Bytes::from_static(b"value").into()),
            },
            EngineResponse::Deleted { existed: true },
            EngineResponse::Exists { exists: false },
            EngineResponse::Stats {
                hits: 1,
                misses: 2,
                items: 3,
            },
            EngineResponse::DetailedStats {
                stats: Box::new(DetailedEngineStats::default()),
            },
            EngineResponse::Error {
                code: EngineErrorCode::BACKPRESSURE,
                message: String::from("bounded"),
            },
        ];

        for expected in requests {
            let encoded = encode(&expected).expect("encode engine request");
            let borrowed: BorrowedEngineRequest<'_> =
                decode(encoded.as_ref()).expect("decode borrowed engine request");
            assert_eq!(borrowed.into_owned(), expected);
        }
        for expected in responses {
            let encoded = encode(&expected).expect("encode engine response");
            assert_eq!(
                decode::<EngineResponse>(encoded.as_ref()).expect("decode engine response"),
                expected
            );
        }
    }
}
