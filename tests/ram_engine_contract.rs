use std::net::TcpListener as StdTcpListener;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use ultra_kv::domain::ports::local_ram_engine::LocalRamEngineConfig;
use ultra_kv::infrastructure::memory::{HotEngine, SharedNothingEngine};
use ultra_kv::interfaces::tcp::{SharedNothingServer, SharedNothingServerConfig, TcpKvServer};
use ultra_kv::sdk::{EngineStatsResponse, KvClient, ShardedKvClient};
use ultra_kv::{EngineTarget, KvResult};

#[async_trait]
trait RamContractClient {
    async fn ping(&mut self) -> KvResult<()>;
    async fn set(&mut self, key: Bytes, value: Bytes, ttl_ms: Option<u64>) -> KvResult<()>;
    async fn get(&mut self, key: Bytes) -> KvResult<Option<Bytes>>;
    async fn del(&mut self, key: Bytes) -> KvResult<bool>;
    async fn stats(&mut self) -> KvResult<EngineStatsResponse>;
}

#[async_trait]
impl RamContractClient for KvClient {
    async fn ping(&mut self) -> KvResult<()> {
        self.ping().await
    }

    async fn set(&mut self, key: Bytes, value: Bytes, ttl_ms: Option<u64>) -> KvResult<()> {
        self.set(key, value, ttl_ms).await
    }

    async fn get(&mut self, key: Bytes) -> KvResult<Option<Bytes>> {
        self.get(key).await
    }

    async fn del(&mut self, key: Bytes) -> KvResult<bool> {
        self.del(key).await
    }

    async fn stats(&mut self) -> KvResult<EngineStatsResponse> {
        self.stats().await
    }
}

#[async_trait]
impl RamContractClient for ShardedKvClient {
    async fn ping(&mut self) -> KvResult<()> {
        self.ping().await
    }

    async fn set(&mut self, key: Bytes, value: Bytes, ttl_ms: Option<u64>) -> KvResult<()> {
        self.set(key, value, ttl_ms).await
    }

    async fn get(&mut self, key: Bytes) -> KvResult<Option<Bytes>> {
        self.get(key).await
    }

    async fn del(&mut self, key: Bytes) -> KvResult<bool> {
        self.del(key).await
    }

    async fn stats(&mut self) -> KvResult<EngineStatsResponse> {
        self.stats().await
    }
}

async fn assert_hot_contract(client: &mut (impl RamContractClient + Send)) -> KvResult<()> {
    let key = Bytes::from_static(b"contract-key");
    client.ping().await?;
    assert_eq!(client.get(key.clone()).await?, None);
    client
        .set(key.clone(), Bytes::from_static(b"value"), None)
        .await?;
    assert_eq!(
        client.get(key.clone()).await?,
        Some(Bytes::from_static(b"value"))
    );
    assert!(client.del(key.clone()).await?);
    assert!(!client.del(key).await?);

    let expired = Bytes::from_static(b"expired-key");
    client
        .set(expired.clone(), Bytes::from_static(b"value"), Some(0))
        .await?;
    assert_eq!(client.get(expired).await?, None);
    assert!(client.get(Bytes::new()).await.is_err());

    let stats = client.stats().await?;
    assert!(stats.hits >= 1);
    assert!(stats.misses >= 2);
    assert_eq!(stats.items, 0);
    Ok(())
}

struct DashMapFixture {
    shutdown: CancellationToken,
    server_task: JoinHandle<std::io::Result<()>>,
    endpoint: String,
}

impl DashMapFixture {
    async fn start() -> Result<Self, Box<dyn std::error::Error>> {
        let engine = HotEngine::new(LocalRamEngineConfig {
            max_key_bytes: 64,
            max_value_bytes: 1_024,
            max_ttl_ms: 60_000,
            max_entries: 64,
            max_memory_bytes: u64::MAX,
            metrics_enabled: true,
        })?;
        let server = TcpKvServer::bind("127.0.0.1:0", engine, EngineTarget::Hot).await?;
        let endpoint = server.local_addr()?.to_string();
        let shutdown = CancellationToken::new();
        let server_shutdown = shutdown.clone();
        let server_task =
            tokio::spawn(async move { server.run_until(server_shutdown.cancelled()).await });
        Ok(Self {
            shutdown,
            server_task,
            endpoint,
        })
    }

    async fn shutdown(self) -> Result<(), Box<dyn std::error::Error>> {
        self.shutdown.cancel();
        self.server_task.await??;
        Ok(())
    }
}

fn shared_config(endpoints: Vec<std::net::SocketAddr>) -> SharedNothingServerConfig {
    SharedNothingServerConfig {
        endpoints,
        max_key_bytes: 64,
        max_value_bytes: 1_024,
        max_ttl_ms: 60_000,
        max_connections_per_shard: 32,
        max_frame_bytes: 8 * 1024,
        max_entries: 64,
        max_memory_bytes: u64::MAX,
        idle_timeout: Duration::from_secs(5),
        io_timeout: Duration::from_secs(5),
        shutdown_grace: Duration::from_secs(5),
        metrics_enabled: true,
        external_telemetry_enabled: false,
    }
}

fn reserve_endpoints(count: usize) -> std::io::Result<Vec<std::net::SocketAddr>> {
    let mut listeners = Vec::with_capacity(count);
    for _ in 0..count {
        listeners.push(StdTcpListener::bind("127.0.0.1:0")?);
    }
    let endpoints = listeners
        .iter()
        .map(StdTcpListener::local_addr)
        .collect::<Result<Vec<_>, _>>()?;
    drop(listeners);
    Ok(endpoints)
}

#[tokio::test]
async fn identical_hot_contract_passes_for_dashmap_and_shared_nothing()
-> Result<(), Box<dyn std::error::Error>> {
    let dashmap = DashMapFixture::start().await?;
    let mut dashmap_client = KvClient::connect(&dashmap.endpoint, EngineTarget::Hot).await?;
    assert_hot_contract(&mut dashmap_client).await?;
    drop(dashmap_client);
    dashmap.shutdown().await?;

    let endpoints = reserve_endpoints(4)?;
    let server =
        SharedNothingServer::start(shared_config(endpoints.clone()), SharedNothingEngine::new)?;
    let endpoint_strings = endpoints
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>();
    let mut shared_client =
        ShardedKvClient::connect(&endpoint_strings, EngineTarget::SharedNothing).await?;
    assert_eq!(shared_client.shard_count(), 4);
    assert_hot_contract(&mut shared_client).await?;
    drop(shared_client);
    tokio::task::spawn_blocking(move || server.shutdown()).await??;
    Ok(())
}

#[tokio::test]
async fn shared_nothing_routes_all_keys_to_stable_shards() -> Result<(), Box<dyn std::error::Error>>
{
    let endpoints = reserve_endpoints(4)?;
    let server =
        SharedNothingServer::start(shared_config(endpoints.clone()), SharedNothingEngine::new)?;
    let endpoint_strings = endpoints
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>();
    let mut client =
        ShardedKvClient::connect(&endpoint_strings, EngineTarget::SharedNothing).await?;

    let mut keys = vec![None, None, None, None];
    for sequence in 0_u64..10_000 {
        let key = Bytes::from(format!("key-{sequence}"));
        let shard = client.shard_for_key(&key);
        if keys[shard].is_none() {
            keys[shard] = Some(key);
        }
        if keys.iter().all(Option::is_some) {
            break;
        }
    }
    for key in keys.into_iter().flatten() {
        client.set(key, Bytes::from_static(b"value"), None).await?;
    }
    assert_eq!(client.stats().await?.items, 4);

    drop(client);
    tokio::task::spawn_blocking(move || server.shutdown()).await??;
    Ok(())
}
