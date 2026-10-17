use std::net::SocketAddr;
use std::sync::Arc;

use async_trait::async_trait;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tracing::{error, info, warn};

use super::rpc_codec::{RPC_HEADER_LEN, RPC_MAX_PAYLOAD, decode_rpc_request, encode_rpc_response};
use crate::domain::ports::cluster_membership::ClusterMembership;
use crate::domain::ports::cluster_rpc::{ClusterRpcRequest, ClusterRpcResponse};
use crate::domain::ports::shard_router::ShardRouter;
use crate::shared::engine_target::EngineTarget;
use crate::shared::error::{KvError, KvResult};

/// Validates whether a socket address belongs to a private VPC or loopback IP range.
///
/// Inter-node RPC traffic must only originate from private network interfaces.
pub fn is_private_vpc_ip(addr: SocketAddr) -> bool {
    let ip = addr.ip();
    match ip {
        std::net::IpAddr::V4(ip4) => {
            ip4.is_loopback()
                || ip4.is_private()
                || ip4.octets()[0] == 10
                || (ip4.octets()[0] == 172 && (16..=31).contains(&ip4.octets()[1]))
                || (ip4.octets()[0] == 192 && ip4.octets()[1] == 168)
        }
        std::net::IpAddr::V6(ip6) => ip6.is_loopback(),
    }
}

/// Server engine provider executing KV operations for an `EngineTarget`.
#[async_trait]
pub trait EngineProvider: Send + Sync {
    async fn execute_get(&self, target: EngineTarget, key: &[u8]) -> KvResult<Option<Vec<u8>>>;
    async fn execute_put(
        &self,
        target: EngineTarget,
        key: &[u8],
        value: &[u8],
        ttl_ms: Option<u64>,
    ) -> KvResult<()>;
    async fn execute_delete(&self, target: EngineTarget, key: &[u8]) -> KvResult<bool>;
}

/// Server that handles inter-node RPC operations on the private VPC address.
pub struct ClusterRpcServer {
    bind_addr: SocketAddr,
    membership: Arc<dyn ClusterMembership>,
    shard_router: Arc<dyn ShardRouter>,
    engine_provider: Arc<dyn EngineProvider>,
}

impl ClusterRpcServer {
    pub fn new(
        bind_addr: SocketAddr,
        membership: Arc<dyn ClusterMembership>,
        shard_router: Arc<dyn ShardRouter>,
        engine_provider: Arc<dyn EngineProvider>,
    ) -> Self {
        Self {
            bind_addr,
            membership,
            shard_router,
            engine_provider,
        }
    }

    /// Runs the inter-node RPC TCP listener until a shutdown signal is received.
    pub async fn run(&self, mut shutdown_rx: watch::Receiver<bool>) -> KvResult<()> {
        let listener = TcpListener::bind(self.bind_addr).await?;
        info!(
            "Cluster RPC server listening on VPC endpoint {}",
            self.bind_addr
        );

        loop {
            tokio::select! {
                res = listener.accept() => {
                    match res {
                        Ok((stream, peer_addr)) => {
                            if !is_private_vpc_ip(peer_addr) {
                                warn!("Rejecting inter-node RPC connection from non-VPC public IP {}", peer_addr);
                                continue;
                            }
                            if let Err(nodelay_err) = stream.set_nodelay(true) {
                                warn!("Failed to set TCP_NODELAY for RPC connection from {peer_addr}: {nodelay_err}");
                            }

                            let membership = self.membership.clone();
                            let shard_router = self.shard_router.clone();
                            let provider = self.engine_provider.clone();

                            tokio::spawn(async move {
                                info!("Accepted VPC inter-node RPC connection from {peer_addr}");
                                if let Err(err) = Self::handle_connection(stream, peer_addr, membership, shard_router, provider).await {
                                    warn!("RPC connection from {peer_addr} closed with error: {err}");
                                } else {
                                    info!("RPC connection from {peer_addr} closed gracefully");
                                }
                            });
                        }
                        Err(io_err) => {
                            error!("RPC listener accept error: {io_err}");
                        }
                    }
                }
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        info!("Cluster RPC server shutting down");
                        break;
                    }
                }
            }
        }
        Ok(())
    }

    async fn handle_connection(
        mut stream: TcpStream,
        peer_addr: SocketAddr,
        membership: Arc<dyn ClusterMembership>,
        shard_router: Arc<dyn ShardRouter>,
        provider: Arc<dyn EngineProvider>,
    ) -> KvResult<()> {
        let mut header_buf = [0_u8; RPC_HEADER_LEN];

        loop {
            match stream.read_exact(&mut header_buf).await {
                Ok(_) => {}
                Err(io_err) if io_err.kind() == std::io::ErrorKind::UnexpectedEof => {
                    info!("Remote peer {peer_addr} disconnected gracefully");
                    break;
                }
                Err(io_err) => return Err(KvError::Io(io_err)),
            }

            let payload_len =
                u32::from_le_bytes([header_buf[4], header_buf[5], header_buf[6], header_buf[7]])
                    as usize;

            if payload_len > RPC_MAX_PAYLOAD {
                return Err(KvError::ProtocolPayloadTooLarge {
                    actual: payload_len,
                    maximum: RPC_MAX_PAYLOAD,
                });
            }

            let mut full_frame = vec![0_u8; RPC_HEADER_LEN + payload_len];
            full_frame[..RPC_HEADER_LEN].copy_from_slice(&header_buf);

            if payload_len > 0 {
                stream.read_exact(&mut full_frame[RPC_HEADER_LEN..]).await?;
            }

            let request = match decode_rpc_request(&full_frame) {
                Ok(req) => req,
                Err(err) => {
                    warn!("Failed to decode RPC request from {peer_addr}: {err}");
                    let err_resp = ClusterRpcResponse::ErrMessage(err.to_string());
                    let encoded_resp = encode_rpc_response(&err_resp)?;
                    stream.write_all(&encoded_resp).await?;
                    stream.flush().await?;
                    continue;
                }
            };

            let response =
                Self::process_request(request, &membership, &shard_router, &provider).await;
            let encoded_resp = encode_rpc_response(&response)?;
            stream.write_all(&encoded_resp).await?;
            stream.flush().await?;
        }

        Ok(())
    }

    async fn process_request(
        request: ClusterRpcRequest,
        membership: &Arc<dyn ClusterMembership>,
        shard_router: &Arc<dyn ShardRouter>,
        provider: &Arc<dyn EngineProvider>,
    ) -> ClusterRpcResponse {
        match request {
            ClusterRpcRequest::Heartbeat { sender } => {
                let sender_id = sender.id;
                let sender_state = sender.state;
                if membership.node_by_id(&sender_id).is_some() {
                    match membership.update_node_state(&sender_id, sender_state) {
                        Ok(()) => ClusterRpcResponse::OkSuccess,
                        Err(err) => ClusterRpcResponse::ErrMessage(err.to_string()),
                    }
                } else {
                    match membership.add_node(sender) {
                        Ok(()) => ClusterRpcResponse::OkSuccess,
                        Err(err) => ClusterRpcResponse::ErrMessage(err.to_string()),
                    }
                }
            }
            ClusterRpcRequest::Get { target, key } => {
                match provider.execute_get(target, &key).await {
                    Ok(opt_val) => ClusterRpcResponse::OkValue(opt_val),
                    Err(err) => ClusterRpcResponse::ErrMessage(err.to_string()),
                }
            }
            ClusterRpcRequest::Put {
                target,
                key,
                value,
                ttl_ms,
            } => match provider.execute_put(target, &key, &value, ttl_ms).await {
                Ok(()) => ClusterRpcResponse::OkSuccess,
                Err(err) => ClusterRpcResponse::ErrMessage(err.to_string()),
            },
            ClusterRpcRequest::Delete { target, key } => {
                match provider.execute_delete(target, &key).await {
                    Ok(deleted) => ClusterRpcResponse::OkDeleted(deleted),
                    Err(err) => ClusterRpcResponse::ErrMessage(err.to_string()),
                }
            }
            ClusterRpcRequest::ShardMapSync { map } => match shard_router.update_shard_map(map) {
                Ok(()) => ClusterRpcResponse::OkSuccess,
                Err(err) => ClusterRpcResponse::ErrMessage(err.to_string()),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]

    use std::sync::Arc;
    use std::time::Duration;

    use async_trait::async_trait;
    use tokio::sync::watch;

    use super::*;
    use crate::application::engine::KvEngine;
    use crate::domain::entities::node::{NodeId, NodeIdentity, NodeState};
    use crate::domain::entities::shard::ShardMap;
    use crate::domain::ports::cluster_rpc::ClusterRpcClient;
    use crate::domain::ports::local_ram_engine::LocalRamEngineConfig;
    use crate::infrastructure::cluster::rpc_pool::RpcConnectionPool;
    use crate::infrastructure::cluster::shard_map_store::ShardMapStore;
    use crate::infrastructure::memory::HotEngine;

    fn test_hot_engine_config() -> LocalRamEngineConfig {
        LocalRamEngineConfig {
            max_key_bytes: 64,
            max_value_bytes: 1024,
            max_ttl_ms: 60000,
            max_entries: 1000,
            max_memory_bytes: 1 << 20,
            metrics_enabled: false,
        }
    }

    struct MapEngineProvider {
        hot_engine: Arc<HotEngine>,
    }

    #[async_trait]
    impl EngineProvider for MapEngineProvider {
        async fn execute_get(&self, target: EngineTarget, key: &[u8]) -> KvResult<Option<Vec<u8>>> {
            if target == EngineTarget::Hot {
                let mut engine = self.hot_engine.as_ref().clone();
                let val = engine.get(key).await?;
                Ok(val.map(|v| v.as_ref().to_vec()))
            } else {
                Err(KvError::Message("unsupported engine target".into()))
            }
        }

        async fn execute_put(
            &self,
            target: EngineTarget,
            key: &[u8],
            value: &[u8],
            ttl_ms: Option<u64>,
        ) -> KvResult<()> {
            if target == EngineTarget::Hot {
                let mut engine = self.hot_engine.as_ref().clone();
                engine
                    .set(
                        key,
                        value,
                        ttl_ms,
                        crate::domain::entities::storage::StorageClass::Hot,
                    )
                    .await
            } else {
                Err(KvError::Message("unsupported engine target".into()))
            }
        }

        async fn execute_delete(&self, target: EngineTarget, key: &[u8]) -> KvResult<bool> {
            if target == EngineTarget::Hot {
                let mut engine = self.hot_engine.as_ref().clone();
                engine.delete(key).await
            } else {
                Err(KvError::Message("unsupported engine target".into()))
            }
        }
    }

    fn test_identity(id: u128, port: u16) -> NodeIdentity {
        NodeIdentity {
            id: NodeId::from_raw(id),
            rpc_addr: format!("127.0.0.1:{port}").parse().unwrap(),
            client_addr: format!("127.0.0.1:{}", port + 1000).parse().unwrap(),
            region: "us-east-1".into(),
            zone: "us-east-1a".into(),
            capacity_weight: 100,
            state: NodeState::Active,
            joined_at_ms: 1000,
        }
    }

    #[test]
    fn private_vpc_ip_validation() {
        assert!(is_private_vpc_ip("127.0.0.1:7380".parse().unwrap()));
        assert!(is_private_vpc_ip("10.0.1.5:7380".parse().unwrap()));
        assert!(is_private_vpc_ip("172.16.0.10:7380".parse().unwrap()));
        assert!(is_private_vpc_ip("192.168.1.100:7380".parse().unwrap()));
        assert!(!is_private_vpc_ip("8.8.8.8:7380".parse().unwrap()));
        assert!(!is_private_vpc_ip("1.1.1.1:7380".parse().unwrap()));
    }

    #[tokio::test]
    async fn rpc_server_handles_get_put_delete_and_heartbeat() {
        let identity = test_identity(1, 17380);
        let map = ShardMap::single_node(identity.id);
        let store = Arc::new(ShardMapStore::new(identity.clone(), map));

        let hot_engine = Arc::new(HotEngine::new(test_hot_engine_config()).unwrap());

        let provider = Arc::new(MapEngineProvider { hot_engine });

        let server =
            ClusterRpcServer::new(identity.rpc_addr, store.clone(), store.clone(), provider);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let server_task = tokio::spawn(async move {
            server.run(shutdown_rx).await.unwrap();
        });

        tokio::time::sleep(Duration::from_millis(50)).await;

        let client_pool = RpcConnectionPool::new(2, 1000);

        // 1. Remote PUT
        client_pool
            .execute_remote_put(&identity, EngineTarget::Hot, b"k1", b"v1", None)
            .await
            .unwrap();

        // 2. Remote GET
        let val = client_pool
            .execute_remote_get(&identity, EngineTarget::Hot, b"k1")
            .await
            .unwrap();
        assert_eq!(val, Some(b"v1".to_vec()));

        // 3. Remote DELETE
        let deleted = client_pool
            .execute_remote_delete(&identity, EngineTarget::Hot, b"k1")
            .await
            .unwrap();
        assert!(deleted);

        // 4. Remote GET after DELETE
        let val_after = client_pool
            .execute_remote_get(&identity, EngineTarget::Hot, b"k1")
            .await
            .unwrap();
        assert_eq!(val_after, None);

        // 5. Heartbeat
        client_pool
            .send_heartbeat(&identity, &identity)
            .await
            .unwrap();

        // Shutdown server
        shutdown_tx.send(true).expect("send shutdown signal");
        let task_res = server_task.await;
        assert!(task_res.is_ok());
    }
}
