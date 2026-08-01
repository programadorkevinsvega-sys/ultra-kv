use std::sync::Arc;

use bytes::{Bytes, BytesMut};
use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpListener;
use tokio_util::codec::{Framed, LengthDelimitedCodec};
use tokio_util::sync::CancellationToken;
use ultra_kv::application::dashmap_engine::DashMapEngine;
use ultra_kv::application::use_cases::KvUseCase;
use ultra_kv::domain::services::{DefaultStoragePolicy, StoragePolicy};
use ultra_kv::infrastructure::disk::BitcaskDiskRepository;
use ultra_kv::infrastructure::memory::DashMapCacheRepository;
use ultra_kv::infrastructure::protocol::{
    MAX_PROTOCOL_FRAME_BYTES, V2_HEADER_BYTES, V2_MAGIC, V2_VERSION, decode, decode_v2_envelope,
    encode, encode_into, encode_v2_envelope,
};
use ultra_kv::interfaces::tcp::TcpKvServer;
use ultra_kv::{
    BorrowedEngineRequest, DetailedEngineStats, EngineErrorCode, EngineKvClient, EngineRequest,
    EngineResponse, EngineTarget, KvError,
};

#[test]
fn public_v2_contract_routes_the_same_payload_to_every_engine_target()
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
        encode_v2_envelope(target, request_id, 0, payload.as_ref(), &mut frame)?;
        let envelope = decode_v2_envelope(frame.as_ref())?;
        let borrowed: BorrowedEngineRequest<'_> = decode(envelope.payload)?;

        assert_eq!(envelope.target, target);
        assert_eq!(envelope.request_id, request_id);
        assert_eq!(borrowed.into_owned(), request);
    }
    Ok(())
}

#[test]
fn v2_header_and_typed_error_golden_bytes_are_stable() -> Result<(), Box<dyn std::error::Error>> {
    let mut frame = BytesMut::new();
    encode_v2_envelope(EngineTarget::Hot, 1, 0, b"", &mut frame)?;

    let mut expected = Vec::from(V2_MAGIC);
    expected.push(V2_VERSION);
    expected.push(EngineTarget::Hot.as_u8());
    expected.extend_from_slice(&0_u16.to_le_bytes());
    expected.extend_from_slice(&1_u64.to_le_bytes());
    expected.extend_from_slice(&0_u32.to_le_bytes());
    expected.extend_from_slice(&0_u32.to_le_bytes());
    assert_eq!(frame.as_ref(), expected.as_slice());
    assert_eq!(frame.len(), V2_HEADER_BYTES);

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
        let (stream, _) = listener.accept().await.expect("accept targeted client");
        let codec = LengthDelimitedCodec::builder()
            .max_frame_length(MAX_PROTOCOL_FRAME_BYTES)
            .new_codec();
        let mut framed = Framed::new(stream, codec);
        let mut response_payload = BytesMut::new();
        let mut response_frame = BytesMut::new();

        for expected_request_id in 1_u64..=7 {
            let frame = framed
                .next()
                .await
                .expect("targeted request")
                .expect("targeted frame");
            let envelope = decode_v2_envelope(frame.as_ref()).expect("request envelope");
            assert_eq!(envelope.target, EngineTarget::Hot);
            assert_eq!(envelope.request_id, expected_request_id);
            let request: EngineRequest = decode(envelope.payload).expect("engine request");
            let response = match request {
                EngineRequest::Ping => EngineResponse::Pong,
                EngineRequest::Set { key, value, ttl_ms } => {
                    assert_eq!(key, Bytes::from_static(b"key"));
                    assert_eq!(value, Bytes::from_static(b"value"));
                    assert_eq!(ttl_ms, Some(42));
                    EngineResponse::Ack
                }
                EngineRequest::Get { key } => {
                    assert_eq!(key, Bytes::from_static(b"key"));
                    EngineResponse::Value {
                        value: Some(Bytes::from_static(b"value").into()),
                    }
                }
                EngineRequest::Del { key } => {
                    assert_eq!(key, Bytes::from_static(b"key"));
                    EngineResponse::Deleted { existed: true }
                }
                EngineRequest::Exists { key } => {
                    assert_eq!(key, Bytes::from_static(b"key"));
                    EngineResponse::Exists { exists: false }
                }
                EngineRequest::Stats => EngineResponse::Stats {
                    hits: 1,
                    misses: 2,
                    items: 3,
                },
                EngineRequest::DetailedStats => EngineResponse::DetailedStats {
                    stats: Box::new(DetailedEngineStats {
                        hits: 4,
                        items: 5,
                        ..DetailedEngineStats::default()
                    }),
                },
            };
            encode_into(&response, &mut response_payload).expect("encode response payload");
            encode_v2_envelope(
                EngineTarget::Hot,
                expected_request_id,
                0,
                response_payload.as_ref(),
                &mut response_frame,
            )
            .expect("encode response envelope");
            framed
                .send(response_frame.split().freeze())
                .await
                .expect("send response");
        }
    });

    let mut client = EngineKvClient::connect(&address, EngineTarget::Hot).await?;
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
async fn targeted_server_enforces_endpoint_identity_and_executes_hot_contract()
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
    let server = TcpKvServer::bind_targeted_engine(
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

    let mut hot = EngineKvClient::connect(&address, EngineTarget::Hot).await?;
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

    let mut wrong_target = EngineKvClient::connect(&address, EngineTarget::Warm).await?;
    assert!(matches!(
        wrong_target.ping().await,
        Err(KvError::RemoteEngine { code: 1, .. })
    ));

    shutdown.cancel();
    server_task.await??;
    Ok(())
}
