use std::sync::Arc;

use bytes::{Bytes, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use ultra_kv::application::dashmap_engine::DashMapEngine;
use ultra_kv::application::use_cases::KvUseCase;
use ultra_kv::domain::services::{DefaultStoragePolicy, StoragePolicy};
use ultra_kv::infrastructure::disk::BitcaskDiskRepository;
use ultra_kv::infrastructure::memory::DashMapCacheRepository;
use ultra_kv::infrastructure::protocol::{
    V1_HEADER_BYTES, V1_MAGIC, V1_VERSION, V2_DIRECT_REQUEST_HEADER_BYTES, V2Opcode, V2RequestMode,
    V2Status, decode, decode_v1_envelope, encode, encode_v1_envelope, parse_v2_set_payload,
    try_decode_v2_request_header,
};
use ultra_kv::interfaces::dto::v2_wire::{
    append_v2_detailed_stats_response, append_v2_empty_response, append_v2_response,
    append_v2_stats_response,
};
use ultra_kv::interfaces::tcp::TcpKvServer;
use ultra_kv::{
    BorrowedEngineRequest, DetailedEngineStats, EngineErrorCode, EngineRequest, EngineResponse,
    EngineTarget, KvClient, KvError,
};

#[test]
fn legacy_v1_contract_routes_the_same_payload_to_every_engine_target()
-> Result<(), Box<dyn std::error::Error>> {
    let request = EngineRequest::Set {
        key: Bytes::from_static(b"key"),
        value: Bytes::from_static(b"value"),
        ttl_ms: Some(42),
    };
    let payload = encode(&request)?;

    for (index, target) in EngineTarget::ALL.into_iter().enumerate() {
        let request_id = u64::try_from(index + 1)?;
        let mut frame = BytesMut::new();
        encode_v1_envelope(target, request_id, 0, payload.as_ref(), &mut frame)?;
        let envelope = decode_v1_envelope(frame.as_ref())?;
        let borrowed: BorrowedEngineRequest<'_> = decode(envelope.payload)?;

        assert_eq!(envelope.target, target);
        assert_eq!(envelope.request_id, request_id);
        assert_eq!(borrowed.into_owned(), request);
    }
    Ok(())
}

#[test]
fn legacy_v1_header_and_typed_error_golden_bytes_are_stable()
-> Result<(), Box<dyn std::error::Error>> {
    let mut frame = BytesMut::new();
    encode_v1_envelope(EngineTarget::Hot, 1, 0, b"", &mut frame)?;

    let mut expected = Vec::from(V1_MAGIC);
    expected.push(V1_VERSION);
    expected.push(EngineTarget::Hot.as_u8());
    expected.extend_from_slice(&0_u16.to_le_bytes());
    expected.extend_from_slice(&1_u64.to_le_bytes());
    expected.extend_from_slice(&0_u32.to_le_bytes());
    expected.extend_from_slice(&0_u32.to_le_bytes());
    assert_eq!(frame.as_ref(), expected.as_slice());
    assert_eq!(frame.len(), V1_HEADER_BYTES);

    let response = EngineResponse::Error {
        code: EngineErrorCode::ENGINE_UNAVAILABLE,
        message: String::from("unavailable"),
    };
    assert_eq!(decode::<EngineResponse>(&encode(&response)?)?, response);
    Ok(())
}

#[tokio::test]
async fn targeted_client_executes_the_complete_contract_on_one_v2_connection()
-> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?.to_string();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("accept targeted client");
        let mut response_frame = BytesMut::new();

        for expected_request_id in 1_u64..=7 {
            let mut header_bytes = [0_u8; V2_DIRECT_REQUEST_HEADER_BYTES];
            stream
                .read_exact(&mut header_bytes)
                .await
                .expect("read targeted request header");
            let header = try_decode_v2_request_header(&header_bytes, V2RequestMode::Direct)
                .expect("decode targeted request header")
                .expect("complete targeted request header");
            assert_eq!(header.target, None);
            assert_eq!(header.request_id, expected_request_id);
            let mut payload = vec![0_u8; header.payload_len];
            stream
                .read_exact(&mut payload)
                .await
                .expect("read targeted request payload");

            response_frame.clear();
            match header.opcode {
                V2Opcode::Ping => {
                    assert!(payload.is_empty());
                    append_v2_empty_response(
                        &mut response_frame,
                        expected_request_id,
                        V2Status::Ok,
                    )
                    .expect("encode PING response");
                }
                V2Opcode::Set => {
                    let set = parse_v2_set_payload(&payload).expect("decode SET payload");
                    assert_eq!(set.key, b"key");
                    assert_eq!(set.value, b"value");
                    assert_eq!(set.ttl_ms, Some(42));
                    append_v2_empty_response(
                        &mut response_frame,
                        expected_request_id,
                        V2Status::Ok,
                    )
                    .expect("encode SET response");
                }
                V2Opcode::Get => {
                    assert_eq!(payload, b"key");
                    append_v2_response(
                        &mut response_frame,
                        expected_request_id,
                        V2Status::Value,
                        b"value",
                    )
                    .expect("encode GET response");
                }
                V2Opcode::Del => {
                    assert_eq!(payload, b"key");
                    append_v2_empty_response(
                        &mut response_frame,
                        expected_request_id,
                        V2Status::True,
                    )
                    .expect("encode DEL response");
                }
                V2Opcode::Exists => {
                    assert_eq!(payload, b"key");
                    append_v2_empty_response(
                        &mut response_frame,
                        expected_request_id,
                        V2Status::False,
                    )
                    .expect("encode EXISTS response");
                }
                V2Opcode::Stats => {
                    assert!(payload.is_empty());
                    append_v2_stats_response(&mut response_frame, expected_request_id, 1, 2, 3)
                        .expect("encode STATS response");
                }
                V2Opcode::DetailedStats => {
                    assert!(payload.is_empty());
                    append_v2_detailed_stats_response(
                        &mut response_frame,
                        expected_request_id,
                        &DetailedEngineStats {
                            hits: 4,
                            items: 5,
                            ..DetailedEngineStats::default()
                        },
                    )
                    .expect("encode DETAILED_STATS response");
                }
            }
            stream
                .write_all(&response_frame)
                .await
                .expect("send response");
        }
    });

    let mut client = KvClient::connect(&address, EngineTarget::Hot).await?;
    assert_eq!(client.target(), EngineTarget::Hot);
    client.ping().await?;
    client
        .set(
            Bytes::from_static(b"key"),
            Bytes::from_static(b"value"),
            Some(42),
        )
        .await?;
    assert_eq!(
        client.get(Bytes::from_static(b"key")).await?,
        Some(Bytes::from_static(b"value"))
    );
    assert!(client.del(Bytes::from_static(b"key")).await?);
    assert!(!client.exists(Bytes::from_static(b"key")).await?);
    assert_eq!(client.stats().await?.items, 3);
    let detailed = client.detailed_stats().await?;
    assert_eq!(detailed.hits, 4);
    assert_eq!(detailed.items, 5);

    server.await?;
    Ok(())
}

#[tokio::test]
async fn targeted_server_infers_endpoint_identity_and_executes_hot_contract()
-> Result<(), Box<dyn std::error::Error>> {
    let directory = tempfile::tempdir()?;
    let disk = Arc::new(BitcaskDiskRepository::open(
        &directory.path().join("mi1-targeted-server.log"),
    )?);
    let policy: Arc<dyn StoragePolicy> = Arc::new(DefaultStoragePolicy);
    let use_case = Arc::new(KvUseCase::new(
        Arc::new(DashMapCacheRepository::new()),
        disk,
        policy,
    )?);
    let server = TcpKvServer::bind(
        "127.0.0.1:0",
        DashMapEngine::new(use_case),
        EngineTarget::Hot,
    )
    .await?;
    let address = server.local_addr()?.to_string();
    let shutdown = CancellationToken::new();
    let server_shutdown = shutdown.clone();
    let server_task =
        tokio::spawn(async move { server.run_until(server_shutdown.cancelled()).await });

    let mut hot = KvClient::connect(&address, EngineTarget::Hot).await?;
    hot.ping().await?;
    hot.set(
        Bytes::from_static(b"hot-key"),
        Bytes::from_static(b"hot-value"),
        None,
    )
    .await?;
    assert!(hot.exists(Bytes::from_static(b"hot-key")).await?);
    assert_eq!(
        hot.get(Bytes::from_static(b"hot-key")).await?,
        Some(Bytes::from_static(b"hot-value"))
    );
    assert_eq!(hot.stats().await?.items, 1);
    assert_eq!(hot.detailed_stats().await?.items, 1);
    assert!(hot.del(Bytes::from_static(b"hot-key")).await?);
    assert!(!hot.exists(Bytes::from_static(b"hot-key")).await?);

    assert!(matches!(
        hot.set(Bytes::new(), Bytes::from_static(b"value"), None)
            .await,
        Err(KvError::RemoteEngine { code: 5, .. })
    ));

    let mut alternate_route = KvClient::connect(&address, EngineTarget::Warm).await?;
    assert_eq!(alternate_route.target(), EngineTarget::Warm);
    alternate_route.ping().await?;

    shutdown.cancel();
    server_task.await??;
    Ok(())
}
