use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use dashmap::DashMap;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::Mutex;
use tokio::time::timeout;

use super::rpc_codec::{decode_rpc_response, encode_rpc_request};

use crate::domain::entities::node::NodeIdentity;
use crate::domain::ports::cluster_rpc::{ClusterRpcClient, ClusterRpcRequest, ClusterRpcResponse};
use crate::shared::engine_target::EngineTarget;
use crate::shared::error::{KvError, KvResult};

/// Inner pooled TCP connection for an RPC endpoint.
struct PooledRpcConnection {
    stream: TcpStream,
}

impl PooledRpcConnection {
    async fn connect(addr: SocketAddr, timeout_duration: Duration) -> KvResult<Self> {
        let stream = match timeout(timeout_duration, TcpStream::connect(addr)).await {
            Ok(Ok(stream)) => stream,
            Ok(Err(io_err)) => {
                return Err(KvError::ClusterNodeUnreachable {
                    node_id: format!("{addr}: {io_err}"),
                });
            }
            Err(_) => {
                return Err(KvError::ClusterRpcTimeout {
                    node_id: addr.to_string(),
                    timeout_ms: timeout_duration.as_millis() as u64,
                });
            }
        };
        stream.set_nodelay(true)?;
        Ok(Self { stream })
    }

    async fn send_request(
        &mut self,
        req: &ClusterRpcRequest,
        timeout_duration: Duration,
    ) -> KvResult<ClusterRpcResponse> {
        let frame = encode_rpc_request(req)?;

        let write_fut = async {
            self.stream.write_all(&frame).await?;
            self.stream.flush().await
        };

        match timeout(timeout_duration, write_fut).await {
            Ok(Ok(())) => {}
            Ok(Err(io_err)) => return Err(KvError::Io(io_err)),
            Err(_) => {
                return Err(KvError::ClusterRpcTimeout {
                    node_id: self
                        .stream
                        .peer_addr()
                        .map(|a| a.to_string())
                        .unwrap_or_default(),
                    timeout_ms: timeout_duration.as_millis() as u64,
                });
            }
        }

        // Read response header: 1 byte status + 4 bytes payload len
        let mut header = [0_u8; 5];
        let read_header_fut = self.stream.read_exact(&mut header);

        match timeout(timeout_duration, read_header_fut).await {
            Ok(Ok(_)) => {}
            Ok(Err(io_err)) => return Err(KvError::Io(io_err)),
            Err(_) => {
                return Err(KvError::ClusterRpcTimeout {
                    node_id: self
                        .stream
                        .peer_addr()
                        .map(|a| a.to_string())
                        .unwrap_or_default(),
                    timeout_ms: timeout_duration.as_millis() as u64,
                });
            }
        }

        let payload_len = u32::from_le_bytes([header[1], header[2], header[3], header[4]]) as usize;
        let mut response_buf = vec![0_u8; 5 + payload_len];
        response_buf[..5].copy_from_slice(&header);

        if payload_len > 0 {
            let read_payload_fut = self.stream.read_exact(&mut response_buf[5..]);
            match timeout(timeout_duration, read_payload_fut).await {
                Ok(Ok(_)) => {}
                Ok(Err(io_err)) => return Err(KvError::Io(io_err)),
                Err(_) => {
                    return Err(KvError::ClusterRpcTimeout {
                        node_id: self
                            .stream
                            .peer_addr()
                            .map(|a| a.to_string())
                            .unwrap_or_default(),
                        timeout_ms: timeout_duration.as_millis() as u64,
                    });
                }
            }
        }

        decode_rpc_response(&response_buf)
    }
}

/// Thread-safe RPC connection pool targeting remote node RPC addresses.
pub struct RpcConnectionPool {
    pool_size: usize,
    timeout_ms: u64,
    pools: DashMap<SocketAddr, Arc<Mutex<Vec<PooledRpcConnection>>>>,
}

impl RpcConnectionPool {
    pub fn new(pool_size: usize, timeout_ms: u64) -> Self {
        Self {
            pool_size: pool_size.max(1),
            timeout_ms: timeout_ms.max(10),
            pools: DashMap::new(),
        }
    }

    async fn execute_on_node(
        &self,
        addr: SocketAddr,
        req: &ClusterRpcRequest,
    ) -> KvResult<ClusterRpcResponse> {
        let timeout_duration = Duration::from_millis(self.timeout_ms);

        let node_pool = self
            .pools
            .entry(addr)
            .or_insert_with(|| Arc::new(Mutex::new(Vec::new())))
            .clone();

        let mut maybe_conn = {
            let mut guard = node_pool.lock().await;
            guard.pop()
        };

        if maybe_conn.is_none() {
            maybe_conn = Some(PooledRpcConnection::connect(addr, timeout_duration).await?);
        }

        let mut conn = maybe_conn.unwrap();

        match conn.send_request(req, timeout_duration).await {
            Ok(response) => {
                let mut guard = node_pool.lock().await;
                if guard.len() < self.pool_size {
                    guard.push(conn);
                }
                Ok(response)
            }
            Err(err) => {
                // Connection failed or timed out: do not return to pool.
                Err(err)
            }
        }
    }
}

#[async_trait]
impl ClusterRpcClient for RpcConnectionPool {
    async fn execute_remote_get(
        &self,
        target_node: &NodeIdentity,
        engine_target: EngineTarget,
        key: &[u8],
    ) -> KvResult<Option<Vec<u8>>> {
        let req = ClusterRpcRequest::Get {
            target: engine_target,
            key: key.to_vec(),
        };

        match self.execute_on_node(target_node.rpc_addr, &req).await? {
            ClusterRpcResponse::OkValue(opt_val) => Ok(opt_val),
            ClusterRpcResponse::ErrSlotNotOwned { slot, owner_addr } => {
                Err(KvError::ClusterSlotNotOwned { slot, owner_addr })
            }
            ClusterRpcResponse::ErrNodeUnreachable { node_id } => {
                Err(KvError::ClusterNodeUnreachable { node_id })
            }
            ClusterRpcResponse::ErrMessage(msg) => Err(KvError::RemoteEngine {
                code: 500,
                message: msg,
            }),
            _ => Err(KvError::Protocol("unexpected RPC response for GET")),
        }
    }

    async fn execute_remote_put(
        &self,
        target_node: &NodeIdentity,
        engine_target: EngineTarget,
        key: &[u8],
        value: &[u8],
        ttl_ms: Option<u64>,
    ) -> KvResult<()> {
        let req = ClusterRpcRequest::Put {
            target: engine_target,
            key: key.to_vec(),
            value: value.to_vec(),
            ttl_ms,
        };

        match self.execute_on_node(target_node.rpc_addr, &req).await? {
            ClusterRpcResponse::OkSuccess => Ok(()),
            ClusterRpcResponse::ErrSlotNotOwned { slot, owner_addr } => {
                Err(KvError::ClusterSlotNotOwned { slot, owner_addr })
            }
            ClusterRpcResponse::ErrNodeUnreachable { node_id } => {
                Err(KvError::ClusterNodeUnreachable { node_id })
            }
            ClusterRpcResponse::ErrMessage(msg) => Err(KvError::RemoteEngine {
                code: 500,
                message: msg,
            }),
            _ => Err(KvError::Protocol("unexpected RPC response for PUT")),
        }
    }

    async fn execute_remote_delete(
        &self,
        target_node: &NodeIdentity,
        engine_target: EngineTarget,
        key: &[u8],
    ) -> KvResult<bool> {
        let req = ClusterRpcRequest::Delete {
            target: engine_target,
            key: key.to_vec(),
        };

        match self.execute_on_node(target_node.rpc_addr, &req).await? {
            ClusterRpcResponse::OkDeleted(deleted) => Ok(deleted),
            ClusterRpcResponse::OkSuccess => Ok(true),
            ClusterRpcResponse::OkValue(None) => Ok(false),
            ClusterRpcResponse::ErrSlotNotOwned { slot, owner_addr } => {
                Err(KvError::ClusterSlotNotOwned { slot, owner_addr })
            }
            ClusterRpcResponse::ErrNodeUnreachable { node_id } => {
                Err(KvError::ClusterNodeUnreachable { node_id })
            }
            ClusterRpcResponse::ErrMessage(msg) => Err(KvError::RemoteEngine {
                code: 500,
                message: msg,
            }),
            _ => Err(KvError::Protocol("unexpected RPC response for DELETE")),
        }
    }

    async fn send_heartbeat(
        &self,
        target_node: &NodeIdentity,
        local_identity: &NodeIdentity,
    ) -> KvResult<()> {
        let req = ClusterRpcRequest::Heartbeat {
            sender: local_identity.clone(),
        };

        match self.execute_on_node(target_node.rpc_addr, &req).await? {
            ClusterRpcResponse::OkSuccess => Ok(()),
            ClusterRpcResponse::ErrMessage(msg) => Err(KvError::RemoteEngine {
                code: 500,
                message: msg,
            }),
            _ => Err(KvError::Protocol("unexpected RPC response for Heartbeat")),
        }
    }
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]

    use super::*;
    use crate::domain::entities::node::{NodeId, NodeState};

    #[tokio::test]
    async fn rpc_pool_reports_unreachable_for_invalid_addr() {
        let pool = RpcConnectionPool::new(4, 100);
        let dummy_target = NodeIdentity {
            id: NodeId::from_raw(99),
            rpc_addr: "127.0.0.1:59999".parse().unwrap(),
            client_addr: "127.0.0.1:59998".parse().unwrap(),
            region: "us-east-1".into(),
            zone: "us-east-1a".into(),
            capacity_weight: 100,
            state: NodeState::Active,
            joined_at_ms: 1000,
        };

        let result = pool
            .execute_remote_get(&dummy_target, EngineTarget::Hot, b"k")
            .await;
        assert!(result.is_err());
        let err_str = result.unwrap_err().to_string();
        assert!(
            err_str.contains("unreachable")
                || err_str.contains("refused")
                || err_str.contains("timed out"),
            "expected connection failure: {err_str}"
        );
    }
}
