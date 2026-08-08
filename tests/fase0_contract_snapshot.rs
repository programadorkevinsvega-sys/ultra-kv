use bytes::Bytes;
use ultra_kv::infrastructure::protocol::{MAX_PROTOCOL_FRAME_BYTES, decode, encode};
use ultra_kv::{DetailedEngineStats, EngineErrorCode, EngineRequest, EngineResponse};

#[test]
fn internal_engine_message_golden_snapshots_remain_stable() -> Result<(), Box<dyn std::error::Error>>
{
    let cases = [
        (EngineRequest::Ping, vec![0, 0, 0, 0]),
        (
            EngineRequest::Get {
                key: Bytes::from_static(b"k"),
            },
            vec![1, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, b'k'],
        ),
    ];

    for (request, golden) in cases {
        let encoded = encode(&request)?;
        assert_eq!(encoded.as_ref(), golden.as_slice());
        assert_eq!(decode::<EngineRequest>(&golden)?, request);
    }

    assert_eq!(encode(&EngineResponse::Pong)?.as_ref(), &[0, 0, 0, 0]);
    assert_eq!(encode(&EngineRequest::Stats)?.as_ref(), &[5, 0, 0, 0]);
    Ok(())
}

#[test]
fn every_internal_engine_message_variant_roundtrips() -> Result<(), Box<dyn std::error::Error>> {
    let requests = [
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
    let responses = [
        EngineResponse::Pong,
        EngineResponse::Ack,
        EngineResponse::Value {
            value: Some(Bytes::from_static(b"value").into()),
        },
        EngineResponse::Deleted { existed: true },
        EngineResponse::Exists { exists: true },
        EngineResponse::Stats {
            hits: 1,
            misses: 2,
            items: 3,
        },
        EngineResponse::DetailedStats {
            stats: Box::new(DetailedEngineStats {
                hits: 1,
                misses: 2,
                items: 3,
                ..DetailedEngineStats::default()
            }),
        },
        EngineResponse::Error {
            code: EngineErrorCode::INVALID_REQUEST,
            message: "invalid".to_string(),
        },
    ];

    for request in requests {
        let encoded = encode(&request)?;
        assert_eq!(decode::<EngineRequest>(&encoded)?, request);
    }
    for response in responses {
        let encoded = encode(&response)?;
        assert_eq!(decode::<EngineResponse>(&encoded)?, response);
    }
    Ok(())
}

#[test]
fn malformed_internal_engine_messages_fail_without_panicking() {
    assert!(decode::<EngineRequest>(&[]).is_err());
    assert!(decode::<EngineRequest>(&[1, 0, 0, 0, 8, 0, 0, 0]).is_err());
    assert!(decode::<EngineRequest>(&[u8::MAX; 4]).is_err());
    assert!(decode::<EngineRequest>(&[0, 0, 0, 0, 1]).is_err());
    assert!(decode::<EngineRequest>(&vec![0; MAX_PROTOCOL_FRAME_BYTES + 1]).is_err());
}

#[test]
fn oversized_internal_engine_message_payload_is_rejected() {
    let request = EngineRequest::Set {
        key: Bytes::from_static(b"k"),
        value: Bytes::from(vec![0; MAX_PROTOCOL_FRAME_BYTES]),
        ttl_ms: None,
    };
    assert!(encode(&request).is_err());
}
