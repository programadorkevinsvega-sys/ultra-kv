use std::env;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::{Mutex as AsyncMutex, OwnedSemaphorePermit, Semaphore};
use tokio::time::timeout;
use tracing::error;

use crate::interfaces::dto::messages::DetailedEngineStats;
use crate::sdk::client::EngineStatsResponse;
use crate::sdk::client::KvClient;
use crate::sdk::sharded_client::ShardedKvClient;
use crate::shared::engine_target::EngineTarget;
use crate::shared::environment::load_dotenv;
use crate::shared::error::{KvError, KvResult};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SdkRoutingMode {
    Direct,
    Unified,
}

impl SdkRoutingMode {
    pub fn parse(value: &str) -> KvResult<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "direct" => Ok(Self::Direct),
            "unified" => Ok(Self::Unified),
            _ => Err(KvError::InvalidConfig(
                "ULTRA_KV_SDK_ROUTING_MODE must be direct or unified",
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UltraKvClientConfig {
    pub routing_mode: SdkRoutingMode,
    pub hot_endpoint: String,
    pub shared_nothing_endpoints: Vec<String>,
    pub warm_endpoint: String,
    pub cold_endpoint: String,
    pub persistent_endpoint: String,
    pub unified_endpoint: String,
    pub gateway_auth_token: Option<String>,
    pub pool_size_per_target: usize,
    pub pool_acquire_timeout: Duration,
}

impl UltraKvClientConfig {
    pub fn direct<I, S>(
        hot_endpoint: impl Into<String>,
        shared_nothing_endpoints: I,
        warm_endpoint: impl Into<String>,
        cold_endpoint: impl Into<String>,
        persistent_endpoint: impl Into<String>,
        pool_size_per_target: usize,
        pool_acquire_timeout: Duration,
    ) -> KvResult<Self>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let config = Self {
            routing_mode: SdkRoutingMode::Direct,
            hot_endpoint: hot_endpoint.into(),
            shared_nothing_endpoints: shared_nothing_endpoints
                .into_iter()
                .map(Into::into)
                .collect(),
            warm_endpoint: warm_endpoint.into(),
            cold_endpoint: cold_endpoint.into(),
            persistent_endpoint: persistent_endpoint.into(),
            unified_endpoint: String::new(),
            gateway_auth_token: None,
            pool_size_per_target,
            pool_acquire_timeout,
        };
        config.validate()?;
        Ok(config)
    }

    pub fn unified(
        unified_endpoint: impl Into<String>,
        pool_size_per_target: usize,
        pool_acquire_timeout: Duration,
    ) -> KvResult<Self> {
        let config = Self {
            routing_mode: SdkRoutingMode::Unified,
            hot_endpoint: String::new(),
            shared_nothing_endpoints: Vec::new(),
            warm_endpoint: String::new(),
            cold_endpoint: String::new(),
            persistent_endpoint: String::new(),
            unified_endpoint: unified_endpoint.into(),
            gateway_auth_token: None,
            pool_size_per_target,
            pool_acquire_timeout,
        };
        config.validate()?;
        Ok(config)
    }

    pub fn unified_authenticated(
        unified_endpoint: impl Into<String>,
        gateway_auth_token: impl Into<String>,
        pool_size_per_target: usize,
        pool_acquire_timeout: Duration,
    ) -> KvResult<Self> {
        let config = Self {
            routing_mode: SdkRoutingMode::Unified,
            hot_endpoint: String::new(),
            shared_nothing_endpoints: Vec::new(),
            warm_endpoint: String::new(),
            cold_endpoint: String::new(),
            persistent_endpoint: String::new(),
            unified_endpoint: unified_endpoint.into(),
            gateway_auth_token: Some(gateway_auth_token.into()),
            pool_size_per_target,
            pool_acquire_timeout,
        };
        config.validate()?;
        Ok(config)
    }

    pub fn from_env() -> KvResult<Self> {
        load_dotenv()?;
        let config = Self {
            routing_mode: SdkRoutingMode::parse(&required_env("ULTRA_KV_SDK_ROUTING_MODE")?)?,
            hot_endpoint: required_env("ULTRA_KV_HOT_ENDPOINT")?,
            shared_nothing_endpoints: parse_endpoints(&required_env(
                "ULTRA_KV_SHARED_NOTHING_ENDPOINTS",
            )?)?,
            warm_endpoint: required_env("ULTRA_KV_WARM_ENDPOINT")?,
            cold_endpoint: required_env("ULTRA_KV_COLD_ENDPOINT")?,
            persistent_endpoint: required_env("ULTRA_KV_PERSISTENT_ENDPOINT")?,
            unified_endpoint: required_env("ULTRA_KV_UNIFIED_ENDPOINT")?,
            gateway_auth_token: optional_env("ULTRA_KV_GATEWAY_AUTH_TOKEN")?,
            pool_size_per_target: required_env_parse(
                "ULTRA_KV_SDK_POOL_SIZE_PER_TARGET",
                "ULTRA_KV_SDK_POOL_SIZE_PER_TARGET must be usize",
            )?,
            pool_acquire_timeout: Duration::from_millis(required_env_parse(
                "ULTRA_KV_SDK_POOL_ACQUIRE_TIMEOUT_MS",
                "ULTRA_KV_SDK_POOL_ACQUIRE_TIMEOUT_MS must be u64",
            )?),
        };
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> KvResult<()> {
        match self.routing_mode {
            SdkRoutingMode::Direct => {
                for endpoint in [
                    self.hot_endpoint.as_str(),
                    self.warm_endpoint.as_str(),
                    self.cold_endpoint.as_str(),
                    self.persistent_endpoint.as_str(),
                ] {
                    validate_socket_addr(endpoint, "SDK endpoint must be a socket address")?;
                }
                if self.shared_nothing_endpoints.is_empty() {
                    return Err(KvError::InvalidConfig(
                        "Shared-Nothing requires at least one endpoint",
                    ));
                }
                for endpoint in &self.shared_nothing_endpoints {
                    validate_socket_addr(
                        endpoint,
                        "Shared-Nothing endpoint must be a socket address",
                    )?;
                }
            }
            SdkRoutingMode::Unified => {
                validate_socket_addr(
                    &self.unified_endpoint,
                    "SDK unified endpoint must be a socket address",
                )?;
            }
        }
        if self.pool_size_per_target == 0 || self.pool_acquire_timeout.is_zero() {
            return Err(KvError::InvalidConfig(
                "SDK pool size and acquire timeout must be greater than zero",
            ));
        }
        if let Some(token) = &self.gateway_auth_token
            && (token.trim().is_empty() || token.len() < 32)
        {
            return Err(KvError::InvalidConfig(
                "SDK gateway auth token must contain at least 32 non-empty bytes",
            ));
        }
        Ok(())
    }
}

#[derive(Clone)]
enum EngineClientRoute {
    Single {
        endpoint: String,
        target: EngineTarget,
    },
    Gateway {
        endpoint: String,
        target: EngineTarget,
        auth_token: Option<String>,
    },
    Sharded {
        endpoints: Vec<String>,
        target: EngineTarget,
    },
}

impl EngineClientRoute {
    fn target(&self) -> EngineTarget {
        match self {
            Self::Single { target, .. }
            | Self::Gateway { target, .. }
            | Self::Sharded { target, .. } => *target,
        }
    }

    async fn connect(&self) -> KvResult<EngineClient> {
        match self {
            Self::Single { endpoint, target } => {
                EngineClient::connect_single(endpoint, *target).await
            }
            Self::Gateway {
                endpoint,
                target,
                auth_token,
            } => {
                EngineClient::connect_gateway_authenticated(
                    endpoint,
                    *target,
                    auth_token.as_deref(),
                )
                .await
            }
            Self::Sharded { endpoints, target } => {
                EngineClient::connect_sharded(endpoints, *target).await
            }
        }
    }
}

struct EnginePoolSlot {
    route: EngineClientRoute,
    client: Option<EngineClient>,
}

impl EnginePoolSlot {
    async fn connect(route: EngineClientRoute) -> KvResult<Self> {
        let client = route.connect().await?;
        Ok(Self {
            route,
            client: Some(client),
        })
    }

    async fn client(&mut self) -> KvResult<&mut EngineClient> {
        if self.client.is_none() {
            self.client = Some(self.route.connect().await?);
        }
        self.client.as_mut().ok_or(KvError::ClientPoolInvariant {
            target: self.route.target().as_str(),
        })
    }

    fn observe_result<T>(&mut self, result: &KvResult<T>) {
        if result.as_ref().is_err_and(connection_is_broken) {
            self.client = None;
        }
    }
}

struct EnginePoolInner {
    target: EngineTarget,
    slots: Vec<AsyncMutex<EnginePoolSlot>>,
    available: StdMutex<Vec<usize>>,
    permits: Arc<Semaphore>,
    acquire_timeout: Duration,
}

#[derive(Clone)]
pub struct EngineClientPool {
    inner: Arc<EnginePoolInner>,
}

struct EnginePoolLease {
    inner: Arc<EnginePoolInner>,
    slot_index: usize,
    permit: Option<OwnedSemaphorePermit>,
}

impl Drop for EnginePoolLease {
    fn drop(&mut self) {
        let mut available = match self.inner.available.lock() {
            Ok(available) => available,
            Err(poisoned) => {
                error!(
                    target = self.inner.target.as_str(),
                    "SDK available-slot mutex was poisoned; recovering ownership"
                );
                poisoned.into_inner()
            }
        };
        available.push(self.slot_index);
        drop(self.permit.take());
    }
}

impl EngineClientPool {
    pub async fn connect_single(
        endpoint: &str,
        target: EngineTarget,
        size: usize,
        acquire_timeout: Duration,
    ) -> KvResult<Self> {
        Self::connect(
            EngineClientRoute::Single {
                endpoint: endpoint.to_string(),
                target,
            },
            size,
            acquire_timeout,
        )
        .await
    }

    pub async fn connect_sharded(
        endpoints: &[String],
        target: EngineTarget,
        size: usize,
        acquire_timeout: Duration,
    ) -> KvResult<Self> {
        Self::connect(
            EngineClientRoute::Sharded {
                endpoints: endpoints.to_vec(),
                target,
            },
            size,
            acquire_timeout,
        )
        .await
    }

    pub async fn connect_gateway(
        endpoint: &str,
        target: EngineTarget,
        size: usize,
        acquire_timeout: Duration,
    ) -> KvResult<Self> {
        Self::connect_gateway_authenticated(endpoint, target, None, size, acquire_timeout).await
    }

    pub async fn connect_gateway_authenticated(
        endpoint: &str,
        target: EngineTarget,
        auth_token: Option<&str>,
        size: usize,
        acquire_timeout: Duration,
    ) -> KvResult<Self> {
        Self::connect(
            EngineClientRoute::Gateway {
                endpoint: endpoint.to_string(),
                target,
                auth_token: auth_token.map(str::to_string),
            },
            size,
            acquire_timeout,
        )
        .await
    }

    async fn connect(
        route: EngineClientRoute,
        size: usize,
        acquire_timeout: Duration,
    ) -> KvResult<Self> {
        if size == 0 || acquire_timeout.is_zero() {
            return Err(KvError::InvalidConfig(
                "SDK pool size and acquire timeout must be greater than zero",
            ));
        }
        let target = route.target();
        let mut slots = Vec::with_capacity(size);
        for slot_index in 0..size {
            debug_assert!(slot_index < size);
            slots.push(AsyncMutex::new(
                EnginePoolSlot::connect(route.clone()).await?,
            ));
        }
        Ok(Self {
            inner: Arc::new(EnginePoolInner {
                target,
                slots,
                available: StdMutex::new((0..size).rev().collect()),
                permits: Arc::new(Semaphore::new(size)),
                acquire_timeout,
            }),
        })
    }

    pub fn target(&self) -> EngineTarget {
        self.inner.target
    }

    pub fn size(&self) -> usize {
        self.inner.slots.len()
    }

    async fn acquire(&self) -> KvResult<EnginePoolLease> {
        let permit = timeout(
            self.inner.acquire_timeout,
            Arc::clone(&self.inner.permits).acquire_owned(),
        )
        .await
        .map_err(|_| KvError::ClientPoolSaturated {
            target: self.inner.target.as_str(),
            timeout_ms: self.inner.acquire_timeout.as_millis() as u64,
        })?
        .map_err(|_| KvError::Closed)?;
        let slot_index = match self.inner.available.lock() {
            Ok(mut available) => available.pop(),
            Err(poisoned) => {
                error!(
                    target = self.inner.target.as_str(),
                    "SDK available-slot mutex was poisoned; recovering ownership"
                );
                poisoned.into_inner().pop()
            }
        };
        match slot_index {
            Some(slot_index) => Ok(EnginePoolLease {
                inner: Arc::clone(&self.inner),
                slot_index,
                permit: Some(permit),
            }),
            None => {
                drop(permit);
                Err(KvError::ClientPoolInvariant {
                    target: self.inner.target.as_str(),
                })
            }
        }
    }

    fn slot<'lease>(
        &'lease self,
        lease: &EnginePoolLease,
    ) -> KvResult<&'lease AsyncMutex<EnginePoolSlot>> {
        self.inner
            .slots
            .get(lease.slot_index)
            .ok_or(KvError::ClientPoolInvariant {
                target: self.inner.target.as_str(),
            })
    }

    pub async fn ping(&self) -> KvResult<()> {
        let lease = self.acquire().await?;
        let mut slot = self.slot(&lease)?.lock().await;
        let result = slot.client().await?.ping().await;
        slot.observe_result(&result);
        drop(slot);
        drop(lease);
        result
    }

    pub async fn health(&self) -> KvResult<()> {
        let lease = self.acquire().await?;
        let mut slot = self.slot(&lease)?.lock().await;
        let result = slot.client().await?.health().await;
        slot.observe_result(&result);
        drop(slot);
        drop(lease);
        result
    }

    pub async fn ready(&self) -> KvResult<()> {
        let lease = self.acquire().await?;
        let mut slot = self.slot(&lease)?.lock().await;
        let result = slot.client().await?.ready().await;
        slot.observe_result(&result);
        drop(slot);
        drop(lease);
        result
    }

    pub async fn set(&self, key: Bytes, value: Bytes, ttl_ms: Option<u64>) -> KvResult<()> {
        let lease = self.acquire().await?;
        let mut slot = self.slot(&lease)?.lock().await;
        let result = slot.client().await?.set(key, value, ttl_ms).await;
        slot.observe_result(&result);
        drop(slot);
        drop(lease);
        result
    }

    pub async fn get(&self, key: Bytes) -> KvResult<Option<Bytes>> {
        let lease = self.acquire().await?;
        let mut slot = self.slot(&lease)?.lock().await;
        let result = slot.client().await?.get(key).await;
        slot.observe_result(&result);
        drop(slot);
        drop(lease);
        result
    }

    pub async fn del(&self, key: Bytes) -> KvResult<bool> {
        let lease = self.acquire().await?;
        let mut slot = self.slot(&lease)?.lock().await;
        let result = slot.client().await?.del(key).await;
        slot.observe_result(&result);
        drop(slot);
        drop(lease);
        result
    }

    pub async fn exists(&self, key: Bytes) -> KvResult<bool> {
        let lease = self.acquire().await?;
        let mut slot = self.slot(&lease)?.lock().await;
        let result = slot.client().await?.exists(key).await;
        slot.observe_result(&result);
        drop(slot);
        drop(lease);
        result
    }

    pub async fn stats(&self) -> KvResult<EngineStatsResponse> {
        let lease = self.acquire().await?;
        let mut slot = self.slot(&lease)?.lock().await;
        let result = slot.client().await?.stats().await;
        slot.observe_result(&result);
        drop(slot);
        drop(lease);
        result
    }

    pub async fn detailed_stats(&self) -> KvResult<DetailedEngineStats> {
        let lease = self.acquire().await?;
        let mut slot = self.slot(&lease)?.lock().await;
        let result = slot.client().await?.detailed_stats().await;
        slot.observe_result(&result);
        drop(slot);
        drop(lease);
        result
    }
}

pub enum EngineClient {
    Single(Box<KvClient>),
    Sharded(ShardedKvClient),
}

impl EngineClient {
    pub async fn connect_single(addr: &str, target: EngineTarget) -> KvResult<Self> {
        KvClient::connect(addr, target)
            .await
            .map(Box::new)
            .map(Self::Single)
    }

    pub async fn connect_sharded(endpoints: &[String], target: EngineTarget) -> KvResult<Self> {
        ShardedKvClient::connect(endpoints, target)
            .await
            .map(Self::Sharded)
    }

    pub async fn connect_gateway(addr: &str, target: EngineTarget) -> KvResult<Self> {
        Self::connect_gateway_authenticated(addr, target, None).await
    }

    pub async fn connect_gateway_authenticated(
        addr: &str,
        target: EngineTarget,
        auth_token: Option<&str>,
    ) -> KvResult<Self> {
        let mut client = KvClient::connect_gateway(addr, target).await?;
        if let Some(token) = auth_token {
            client.authenticate(token).await?;
        }
        Ok(Self::Single(Box::new(client)))
    }

    pub fn target(&self) -> EngineTarget {
        match self {
            Self::Single(client) => client.target(),
            Self::Sharded(client) => client.target(),
        }
    }

    pub async fn ping(&mut self) -> KvResult<()> {
        match self {
            Self::Single(client) => client.ping().await,
            Self::Sharded(client) => client.ping().await,
        }
    }

    pub async fn health(&mut self) -> KvResult<()> {
        match self {
            Self::Single(client) => client.health().await,
            Self::Sharded(client) => client.ping().await,
        }
    }

    pub async fn ready(&mut self) -> KvResult<()> {
        match self {
            Self::Single(client) => client.ready().await,
            Self::Sharded(client) => client.ping().await,
        }
    }

    pub async fn set(&mut self, key: Bytes, value: Bytes, ttl_ms: Option<u64>) -> KvResult<()> {
        match self {
            Self::Single(client) => client.set(key, value, ttl_ms).await,
            Self::Sharded(client) => client.set(key, value, ttl_ms).await,
        }
    }

    pub(crate) async fn set_ref(
        &mut self,
        key: &[u8],
        value: &[u8],
        ttl_ms: Option<u64>,
    ) -> KvResult<()> {
        match self {
            Self::Single(client) => client.set_ref(key, value, ttl_ms).await,
            Self::Sharded(client) => client.set_ref(key, value, ttl_ms).await,
        }
    }

    pub async fn get(&mut self, key: Bytes) -> KvResult<Option<Bytes>> {
        match self {
            Self::Single(client) => client.get(key).await,
            Self::Sharded(client) => client.get(key).await,
        }
    }

    pub(crate) async fn get_ref(&mut self, key: &[u8]) -> KvResult<Option<Bytes>> {
        match self {
            Self::Single(client) => client.get_ref(key).await,
            Self::Sharded(client) => client.get_ref(key).await,
        }
    }

    pub async fn del(&mut self, key: Bytes) -> KvResult<bool> {
        match self {
            Self::Single(client) => client.del(key).await,
            Self::Sharded(client) => client.del(key).await,
        }
    }

    pub(crate) async fn del_ref(&mut self, key: &[u8]) -> KvResult<bool> {
        match self {
            Self::Single(client) => client.del_ref(key).await,
            Self::Sharded(client) => client.del_ref(key).await,
        }
    }

    pub async fn exists(&mut self, key: Bytes) -> KvResult<bool> {
        match self {
            Self::Single(client) => client.exists(key).await,
            Self::Sharded(client) => client.exists(key).await,
        }
    }

    pub(crate) async fn exists_ref(&mut self, key: &[u8]) -> KvResult<bool> {
        match self {
            Self::Single(client) => client.exists_ref(key).await,
            Self::Sharded(client) => client.exists_ref(key).await,
        }
    }

    pub async fn stats(&mut self) -> KvResult<EngineStatsResponse> {
        match self {
            Self::Single(client) => client.stats().await,
            Self::Sharded(client) => client.stats().await,
        }
    }

    pub async fn detailed_stats(&mut self) -> KvResult<DetailedEngineStats> {
        match self {
            Self::Single(client) => client.detailed_stats().await,
            Self::Sharded(client) => client.detailed_stats().await,
        }
    }
}

pub struct UltraKvClient {
    pub hot: EngineClientPool,
    pub shared_nothing: EngineClientPool,
    pub warm: EngineClientPool,
    pub cold: EngineClientPool,
    pub persistent: EngineClientPool,
}

impl UltraKvClient {
    pub async fn connect_from_env() -> KvResult<Self> {
        Self::connect(UltraKvClientConfig::from_env()?).await
    }

    pub async fn connect(config: UltraKvClientConfig) -> KvResult<Self> {
        config.validate()?;
        match config.routing_mode {
            SdkRoutingMode::Direct => Self::connect_direct(config).await,
            SdkRoutingMode::Unified => Self::connect_unified(config).await,
        }
    }

    pub fn pool_for(&self, target: EngineTarget) -> &EngineClientPool {
        match target {
            EngineTarget::Hot => &self.hot,
            EngineTarget::Warm => &self.warm,
            EngineTarget::Cold => &self.cold,
            EngineTarget::Persistent => &self.persistent,
            EngineTarget::SharedNothing => &self.shared_nothing,
        }
    }

    async fn connect_direct(config: UltraKvClientConfig) -> KvResult<Self> {
        let size = config.pool_size_per_target;
        let acquire_timeout = config.pool_acquire_timeout;
        let hot = EngineClientPool::connect_single(
            &config.hot_endpoint,
            EngineTarget::Hot,
            size,
            acquire_timeout,
        );
        let shared = EngineClientPool::connect_sharded(
            &config.shared_nothing_endpoints,
            EngineTarget::SharedNothing,
            size,
            acquire_timeout,
        );
        let warm = EngineClientPool::connect_single(
            &config.warm_endpoint,
            EngineTarget::Warm,
            size,
            acquire_timeout,
        );
        let cold = EngineClientPool::connect_single(
            &config.cold_endpoint,
            EngineTarget::Cold,
            size,
            acquire_timeout,
        );
        let persistent = EngineClientPool::connect_single(
            &config.persistent_endpoint,
            EngineTarget::Persistent,
            size,
            acquire_timeout,
        );
        let (hot, shared_nothing, warm, cold, persistent) =
            tokio::try_join!(hot, shared, warm, cold, persistent)?;
        Ok(Self {
            hot,
            shared_nothing,
            warm,
            cold,
            persistent,
        })
    }

    async fn connect_unified(config: UltraKvClientConfig) -> KvResult<Self> {
        let size = config.pool_size_per_target;
        let acquire_timeout = config.pool_acquire_timeout;
        let auth_token = config.gateway_auth_token.as_deref();
        let hot = EngineClientPool::connect_gateway_authenticated(
            &config.unified_endpoint,
            EngineTarget::Hot,
            auth_token,
            size,
            acquire_timeout,
        );
        let shared = EngineClientPool::connect_gateway_authenticated(
            &config.unified_endpoint,
            EngineTarget::SharedNothing,
            auth_token,
            size,
            acquire_timeout,
        );
        let warm = EngineClientPool::connect_gateway_authenticated(
            &config.unified_endpoint,
            EngineTarget::Warm,
            auth_token,
            size,
            acquire_timeout,
        );
        let cold = EngineClientPool::connect_gateway_authenticated(
            &config.unified_endpoint,
            EngineTarget::Cold,
            auth_token,
            size,
            acquire_timeout,
        );
        let persistent = EngineClientPool::connect_gateway_authenticated(
            &config.unified_endpoint,
            EngineTarget::Persistent,
            auth_token,
            size,
            acquire_timeout,
        );
        let (hot, shared_nothing, warm, cold, persistent) =
            tokio::try_join!(hot, shared, warm, cold, persistent)?;
        Ok(Self {
            hot,
            shared_nothing,
            warm,
            cold,
            persistent,
        })
    }
}

fn required_env(name: &'static str) -> KvResult<String> {
    env::var(name).map_err(|_| KvError::Message(format!("{name} is required")))
}

fn required_env_parse<T>(name: &'static str, message: &'static str) -> KvResult<T>
where
    T: std::str::FromStr,
{
    required_env(name)?
        .parse::<T>()
        .map_err(|_| KvError::InvalidConfig(message))
}

fn optional_env(name: &'static str) -> KvResult<Option<String>> {
    match env::var(name) {
        Ok(value) if !value.trim().is_empty() => Ok(Some(value)),
        Ok(_) => Ok(None),
        Err(env::VarError::NotPresent) => Ok(None),
        Err(env::VarError::NotUnicode(_)) => Err(KvError::InvalidConfig(
            "SDK environment must be valid UTF-8",
        )),
    }
}

fn validate_socket_addr(endpoint: &str, message: &'static str) -> KvResult<()> {
    endpoint
        .parse::<std::net::SocketAddr>()
        .map(|_| ())
        .map_err(|_| KvError::InvalidConfig(message))
}

fn connection_is_broken(error: &KvError) -> bool {
    !matches!(
        error,
        KvError::RemoteEngine { .. }
            | KvError::InvalidRequest(_)
            | KvError::ClientPoolSaturated { .. }
    )
}

fn parse_endpoints(value: &str) -> KvResult<Vec<String>> {
    let endpoints = value
        .split(',')
        .map(str::trim)
        .filter(|endpoint| !endpoint.is_empty())
        .map(str::to_string)
        .collect::<Vec<_>>();
    if endpoints.is_empty() {
        return Err(KvError::InvalidConfig(
            "Shared-Nothing endpoint list must not be empty",
        ));
    }
    let mut unique = std::collections::HashSet::with_capacity(endpoints.len());
    if endpoints
        .iter()
        .any(|endpoint| !unique.insert(endpoint.as_str()))
    {
        return Err(KvError::InvalidConfig(
            "Shared-Nothing endpoints must be unique",
        ));
    }
    Ok(endpoints)
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::time::Duration;

    use bytes::{Buf, BytesMut};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    use super::{
        EngineClientPool, SdkRoutingMode, UltraKvClient, UltraKvClientConfig, parse_endpoints,
    };
    use crate::infrastructure::protocol::{
        V2Opcode, V2RequestMode, V2Status, try_decode_v2_request_header,
    };
    use crate::interfaces::dto::v2_wire::append_v2_empty_response;
    use crate::shared::engine_target::EngineTarget;
    use crate::shared::error::KvError;

    async fn receive_ping(stream: &mut TcpStream, read_buffer: &mut BytesMut) -> io::Result<()> {
        loop {
            if let Some(header) = try_decode_v2_request_header(read_buffer, V2RequestMode::Direct)
                .map_err(io::Error::other)?
                && header.frame_len <= read_buffer.len()
            {
                if header.target.is_some()
                    || header.opcode != V2Opcode::Ping
                    || header.payload_len != 0
                {
                    return Err(io::Error::other("SDK test backend received wrong request"));
                }
                read_buffer.advance(header.frame_len);
                return Ok(());
            }
            if stream.read_buf(read_buffer).await? == 0 {
                return Err(io::Error::other("SDK test backend connection closed"));
            }
        }
    }

    async fn send_pong(stream: &mut TcpStream) -> io::Result<()> {
        let mut frame = BytesMut::new();
        append_v2_empty_response(&mut frame, V2Status::Ok).map_err(io::Error::other)?;
        stream.write_all(&frame).await
    }

    #[tokio::test]
    async fn sdk_pool_saturation_is_typed_and_released_capacity_is_reusable()
    -> Result<(), Box<dyn std::error::Error>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = listener.local_addr()?.to_string();
        let backend = tokio::spawn(async move {
            let (mut stream, peer) = listener.accept().await?;
            let mut read_buffer = BytesMut::new();
            receive_ping(&mut stream, &mut read_buffer).await?;
            send_pong(&mut stream).await.map_err(|error| {
                io::Error::other(format!("SDK saturation backend {peer} failed: {error}"))
            })
        });
        let pool = EngineClientPool::connect_single(
            &endpoint,
            EngineTarget::Hot,
            1,
            Duration::from_millis(10),
        )
        .await?;
        let held_lease = pool.acquire().await?;
        assert!(matches!(
            pool.ping().await,
            Err(KvError::ClientPoolSaturated {
                target: "hot",
                timeout_ms: 10
            })
        ));
        drop(held_lease);
        pool.ping().await?;
        backend.await??;
        Ok(())
    }

    #[tokio::test]
    async fn sdk_pool_reconnects_the_failed_slot_to_the_same_target()
    -> Result<(), Box<dyn std::error::Error>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = listener.local_addr()?.to_string();
        let backend = tokio::spawn(async move {
            let (mut first, _) = listener.accept().await?;
            let mut read_buffer = BytesMut::new();
            receive_ping(&mut first, &mut read_buffer).await?;
            drop(first);

            let (mut second, _) = listener.accept().await?;
            read_buffer.clear();
            receive_ping(&mut second, &mut read_buffer).await?;
            send_pong(&mut second).await
        });
        let pool = EngineClientPool::connect_single(
            &endpoint,
            EngineTarget::Hot,
            1,
            Duration::from_millis(50),
        )
        .await?;
        assert!(pool.ping().await.is_err());
        pool.ping().await?;
        backend.await??;
        Ok(())
    }

    #[test]
    fn sdk_configuration_rejects_unbounded_pools_and_duplicate_shards() {
        let config = UltraKvClientConfig {
            routing_mode: SdkRoutingMode::Direct,
            hot_endpoint: String::from("127.0.0.1:1"),
            shared_nothing_endpoints: vec![String::from("127.0.0.1:2")],
            warm_endpoint: String::from("127.0.0.1:3"),
            cold_endpoint: String::from("127.0.0.1:4"),
            persistent_endpoint: String::from("127.0.0.1:5"),
            unified_endpoint: String::from("127.0.0.1:6"),
            gateway_auth_token: None,
            pool_size_per_target: 0,
            pool_acquire_timeout: Duration::from_millis(1),
        };
        assert!(config.validate().is_err());
        assert!(parse_endpoints("127.0.0.1:1,127.0.0.1:1").is_err());
        assert!(parse_endpoints(" , ").is_err());
        assert!(SdkRoutingMode::parse("unknown").is_err());
    }

    #[test]
    fn sdk_release_builders_validate_only_the_selected_routing_surface() {
        let direct = UltraKvClientConfig::direct(
            "127.0.0.1:1",
            ["127.0.0.1:2", "127.0.0.1:3"],
            "127.0.0.1:4",
            "127.0.0.1:5",
            "127.0.0.1:6",
            4,
            Duration::from_millis(25),
        )
        .expect("valid direct SDK config");
        assert_eq!(direct.routing_mode, SdkRoutingMode::Direct);
        assert_eq!(direct.shared_nothing_endpoints.len(), 2);
        assert!(direct.unified_endpoint.is_empty());

        let unified = UltraKvClientConfig::unified("127.0.0.1:9", 4, Duration::from_millis(25))
            .expect("valid unified SDK config");
        assert_eq!(unified.routing_mode, SdkRoutingMode::Unified);
        assert_eq!(unified.unified_endpoint, "127.0.0.1:9");
        assert!(unified.hot_endpoint.is_empty());
        assert!(unified.shared_nothing_endpoints.is_empty());
        assert!(unified.gateway_auth_token.is_none());

        let authenticated = UltraKvClientConfig::unified_authenticated(
            "127.0.0.1:9",
            "01234567890123456789012345678901",
            4,
            Duration::from_millis(25),
        )
        .expect("valid authenticated unified SDK config");
        assert!(authenticated.gateway_auth_token.is_some());

        assert!(
            UltraKvClientConfig::unified("not-an-endpoint", 4, Duration::from_millis(25)).is_err()
        );
        assert!(
            UltraKvClientConfig::unified_authenticated(
                "127.0.0.1:9",
                "short",
                4,
                Duration::from_millis(25),
            )
            .is_err()
        );
        assert!(
            UltraKvClientConfig::direct(
                "127.0.0.1:1",
                Vec::<&str>::new(),
                "127.0.0.1:4",
                "127.0.0.1:5",
                "127.0.0.1:6",
                4,
                Duration::from_millis(25),
            )
            .is_err()
        );
    }

    #[test]
    fn sdk_pool_selector_maps_each_public_target_to_its_pool() {
        let pool = EngineClientPool {
            inner: std::sync::Arc::new(super::EnginePoolInner {
                target: EngineTarget::Hot,
                slots: Vec::new(),
                available: std::sync::Mutex::new(Vec::new()),
                permits: std::sync::Arc::new(tokio::sync::Semaphore::new(0)),
                acquire_timeout: Duration::from_millis(1),
            }),
        };
        let client = UltraKvClient {
            hot: pool.clone(),
            shared_nothing: EngineClientPool {
                inner: std::sync::Arc::new(super::EnginePoolInner {
                    target: EngineTarget::SharedNothing,
                    slots: Vec::new(),
                    available: std::sync::Mutex::new(Vec::new()),
                    permits: std::sync::Arc::new(tokio::sync::Semaphore::new(0)),
                    acquire_timeout: Duration::from_millis(1),
                }),
            },
            warm: EngineClientPool {
                inner: std::sync::Arc::new(super::EnginePoolInner {
                    target: EngineTarget::Warm,
                    slots: Vec::new(),
                    available: std::sync::Mutex::new(Vec::new()),
                    permits: std::sync::Arc::new(tokio::sync::Semaphore::new(0)),
                    acquire_timeout: Duration::from_millis(1),
                }),
            },
            cold: EngineClientPool {
                inner: std::sync::Arc::new(super::EnginePoolInner {
                    target: EngineTarget::Cold,
                    slots: Vec::new(),
                    available: std::sync::Mutex::new(Vec::new()),
                    permits: std::sync::Arc::new(tokio::sync::Semaphore::new(0)),
                    acquire_timeout: Duration::from_millis(1),
                }),
            },
            persistent: EngineClientPool {
                inner: std::sync::Arc::new(super::EnginePoolInner {
                    target: EngineTarget::Persistent,
                    slots: Vec::new(),
                    available: std::sync::Mutex::new(Vec::new()),
                    permits: std::sync::Arc::new(tokio::sync::Semaphore::new(0)),
                    acquire_timeout: Duration::from_millis(1),
                }),
            },
        };

        for target in EngineTarget::ALL {
            assert_eq!(client.pool_for(target).target(), target);
        }
    }
}
