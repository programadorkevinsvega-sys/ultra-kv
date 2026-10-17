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
    V2_DIRECT_REQUEST_HEADER_BYTES, V2_GATEWAY_REQUEST_HEADER_BYTES, V2Opcode, V2RequestMode,
    V2Status, append_v2_request_header, append_v2_set_payload, parse_v2_set_payload,
    try_decode_v2_request_header,
};
use ultra_kv::interfaces::dto::v2_wire::{
    append_v2_detailed_stats_response, append_v2_empty_response, append_v2_response,
    append_v2_stats_response,
};
use ultra_kv::interfaces::tcp::TcpKvServer;
use ultra_kv::{DetailedEngineStats, EngineTarget, KvClient, KvError};

#[test]
fn native_v2_gateway_contract_routes_payloads_to_every_engine_target()
-> Result<(), Box<dyn std::error::Error>> {
    for target in EngineTarget::ALL {
        let mut frame = BytesMut::new();
        append_v2_request_header(&mut frame, V2RequestMode::Gateway(target), V2Opcode::Get, 3)?;
        frame.extend_from_slice(b"key");

        let header = try_decode_v2_request_header(&frame, V2RequestMode::Gateway(target))?
            .expect("complete gateway header");
        assert_eq!(header.target, Some(target));
        assert_eq!(header.opcode, V2Opcode::Get);
        assert_eq!(header.payload_len, 3);
        assert_eq!(header.frame_len, V2_GATEWAY_REQUEST_HEADER_BYTES + 3);
        assert_eq!(&frame[V2_GATEWAY_REQUEST_HEADER_BYTES..], b"key");
    }
    Ok(())
}

#[test]
fn native_v2_direct_and_gateway_headers_have_stable_golden_bytes()
-> Result<(), Box<dyn std::error::Error>> {
    let mut direct_get = BytesMut::new();
    append_v2_request_header(
        &mut direct_get,
        V2RequestMode::Direct,
        V2Opcode::Get,
        b"key".len(),
    )?;
    direct_get.extend_from_slice(b"key");
    assert_eq!(direct_get.as_ref(), &[0x01, 3, 0, 0, 0, b'k', b'e', b'y']);

    let mut gateway_ping = BytesMut::new();
    append_v2_request_header(
        &mut gateway_ping,
        V2RequestMode::Gateway(EngineTarget::Warm),
        V2Opcode::Ping,
        0,
    )?;
    assert_eq!(
        gateway_ping.as_ref(),
        &[EngineTarget::Warm.as_u8(), 0x05, 0, 0, 0, 0]
    );

    let mut set_payload = BytesMut::new();
    let payload_len = append_v2_set_payload(&mut set_payload, b"k", b"value", Some(42))?;
    let mut set_frame = BytesMut::new();
    append_v2_request_header(
        &mut set_frame,
        V2RequestMode::Direct,
        V2Opcode::Set,
        payload_len,
    )?;
    set_frame.extend_from_slice(&set_payload);
    assert_eq!(&set_frame[..5], &[0x02, 19, 0, 0, 0]);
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

        for _ in 0..7 {
            let mut header_bytes = [0_u8; V2_DIRECT_REQUEST_HEADER_BYTES];
            stream
                .read_exact(&mut header_bytes)
                .await
                .expect("read targeted request header");
            let header = try_decode_v2_request_header(&header_bytes, V2RequestMode::Direct)
                .expect("decode targeted request header")
                .expect("complete targeted request header");
            assert_eq!(header.target, None);
            let mut payload = vec![0_u8; header.payload_len];
            stream
                .read_exact(&mut payload)
                .await
                .expect("read targeted request payload");

            response_frame.clear();
            match header.opcode {
                V2Opcode::Ping => {
                    assert!(payload.is_empty());
                    append_v2_empty_response(&mut response_frame, V2Status::Ok)
                        .expect("encode PING response");
                }
                V2Opcode::Set => {
                    let set = parse_v2_set_payload(&payload).expect("decode SET payload");
                    assert_eq!(set.key, b"key");
                    assert_eq!(set.value, b"value");
                    assert_eq!(set.ttl_ms, Some(42));
                    append_v2_empty_response(&mut response_frame, V2Status::Ok)
                        .expect("encode SET response");
                }
                V2Opcode::Get => {
                    assert_eq!(payload, b"key");
                    append_v2_response(&mut response_frame, V2Status::Value, b"value")
                        .expect("encode GET response");
                }
                V2Opcode::Del => {
                    assert_eq!(payload, b"key");
                    append_v2_empty_response(&mut response_frame, V2Status::True)
                        .expect("encode DEL response");
                }
                V2Opcode::Exists => {
                    assert_eq!(payload, b"key");
                    append_v2_empty_response(&mut response_frame, V2Status::False)
                        .expect("encode EXISTS response");
                }
                V2Opcode::Stats => {
                    assert!(payload.is_empty());
                    append_v2_stats_response(&mut response_frame, 1, 2, 3)
                        .expect("encode STATS response");
                }
                V2Opcode::DetailedStats => {
                    assert!(payload.is_empty());
                    append_v2_detailed_stats_response(
                        &mut response_frame,
                        &DetailedEngineStats {
                            hits: 4,
                            items: 5,
                            ..DetailedEngineStats::default()
                        },
                    )
                    .expect("encode DETAILED_STATS response");
                }
                V2Opcode::Auth
                | V2Opcode::Health
                | V2Opcode::Ready
                | V2Opcode::ClusterPing
                | V2Opcode::ClusterForwardGet
                | V2Opcode::ClusterForwardSet
                | V2Opcode::ClusterForwardDel
                | V2Opcode::ClusterForwardExists
                | V2Opcode::ClusterShardMapSync
                | V2Opcode::ClusterJoin
                | V2Opcode::ClusterHeartbeat => {
                    panic!(
                        "gateway control and cluster opcodes are not part of the direct SDK contract"
                    )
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
