use bytes::Bytes;
use ultra_kv::domain::entities::storage::StorageClass;
use ultra_kv::infrastructure::protocol::{MAX_PROTOCOL_FRAME_BYTES, decode, encode};
use ultra_kv::interfaces::dto::messages::{DetailedEngineStats, Request, Response};

#[test]
fn protocol_golden_snapshots_remain_stable() -> Result<(), Box<dyn std::error::Error>> {
    let cases = [
        (Request::Ping, vec![0, 0, 0, 0]),
        (
            Request::Get {
                key: Bytes::from_static(b"k"),
            },
            vec![1, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, b'k'],
        ),
    ];

    for (request, golden) in cases {
        let encoded = encode(&request)?;
        assert_eq!(encoded.as_ref(), golden.as_slice());
        assert_eq!(decode::<Request>(&golden)?, request);
    }

    assert_eq!(encode(&Response::Pong)?.as_ref(), &[0, 0, 0, 0]);
    assert_eq!(encode(&Request::Stats)?.as_ref(), &[5, 0, 0, 0]);
    assert_eq!(
        encode(&Response::Error {
            message: String::new()
        })?
        .as_ref(),
        &[5, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]
    );
    Ok(())
}

#[test]
fn every_request_and_response_variant_roundtrips() -> Result<(), Box<dyn std::error::Error>> {
    let requests = [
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
    let responses = [
        Response::Pong,
        Response::Ack,
        Response::Value {
            value: Some(Bytes::from_static(b"value").into()),
        },
        Response::Deleted { existed: true },
        Response::Stats {
            hits: 1,
            misses: 2,
            evictions: 3,
            promotions: 4,
            disk_reads: 5,
            disk_writes: 6,
            items: 7,
        },
        Response::Error {
            message: "invalid".to_string(),
        },
        Response::DetailedStats {
            stats: DetailedEngineStats {
                hits: 1,
                misses: 2,
                items: 3,
                ..DetailedEngineStats::default()
            },
        },
    ];

    for request in requests {
        let encoded = encode(&request)?;
        assert_eq!(decode::<Request>(&encoded)?, request);
    }
    for response in responses {
        let encoded = encode(&response)?;
        assert_eq!(decode::<Response>(&encoded)?, response);
    }

    Ok(())
}

#[test]
fn malformed_protocol_inputs_fail_without_panicking() {
    assert!(decode::<Request>(&[]).is_err());

    let truncated_get = [1, 0, 0, 0, 8, 0, 0, 0];
    assert!(decode::<Request>(&truncated_get).is_err());

    let invalid_variant = [u8::MAX; 4];
    assert!(decode::<Request>(&invalid_variant).is_err());

    let ping_with_trailing_byte = [0, 0, 0, 0, 1];
    assert!(decode::<Request>(&ping_with_trailing_byte).is_err());

    let oversized = vec![0; MAX_PROTOCOL_FRAME_BYTES + 1];
    assert!(decode::<Request>(&oversized).is_err());
}

#[test]
fn oversized_outbound_payload_is_rejected() {
    let request = Request::Set {
        key: Bytes::from_static(b"k"),
        value: Bytes::from(vec![0; MAX_PROTOCOL_FRAME_BYTES]),
        ttl_ms: None,
        class: StorageClass::Hot,
    };

    assert!(encode(&request).is_err());
}

#[test]
fn extended_protocol_golden_snapshots_remain_stable() -> Result<(), Box<dyn std::error::Error>> {
    let mut detailed_stats_golden = vec![6, 0, 0, 0];
    for value in [1_u64, 2]
        .into_iter()
        .chain(std::iter::repeat_n(0, 29))
        .chain([3])
    {
        detailed_stats_golden.extend_from_slice(&value.to_le_bytes());
    }

    let cases = [
        (
            encode(&Request::Set {
                key: Bytes::from_static(b"k"),
                value: Bytes::from_static(b"value"),
                ttl_ms: Some(42),
                class: StorageClass::Persistent,
            })?,
            vec![
                2, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, b'k', 5, 0, 0, 0, 0, 0, 0, 0, b'v', b'a', b'l',
                b'u', b'e', 1, 42, 0, 0, 0, 0, 0, 0, 0, 3, 0, 0, 0,
            ],
        ),
        (
            encode(&Request::SetPolicy {
                key: Bytes::from_static(b"policy"),
                class: StorageClass::Cold,
            })?,
            vec![
                4, 0, 0, 0, 6, 0, 0, 0, 0, 0, 0, 0, b'p', b'o', b'l', b'i', b'c', b'y', 2, 0, 0, 0,
            ],
        ),
        (
            encode(&Response::Value {
                value: Some(Bytes::from_static(b"value").into()),
            })?,
            vec![
                2, 0, 0, 0, 1, 5, 0, 0, 0, 0, 0, 0, 0, b'v', b'a', b'l', b'u', b'e',
            ],
        ),
        (
            encode(&Response::Stats {
                hits: 1,
                misses: 2,
                evictions: 3,
                promotions: 4,
                disk_reads: 5,
                disk_writes: 6,
                items: 7,
            })?,
            vec![
                4, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0,
                4, 0, 0, 0, 0, 0, 0, 0, 5, 0, 0, 0, 0, 0, 0, 0, 6, 0, 0, 0, 0, 0, 0, 0, 7, 0, 0, 0,
                0, 0, 0, 0,
            ],
        ),
        (
            encode(&Response::DetailedStats {
                stats: DetailedEngineStats {
                    hits: 1,
                    misses: 2,
                    items: 3,
                    ..DetailedEngineStats::default()
                },
            })?,
            detailed_stats_golden,
        ),
    ];

    for (encoded, golden) in cases {
        assert_eq!(encoded.as_ref(), golden.as_slice());
    }
    Ok(())
}
