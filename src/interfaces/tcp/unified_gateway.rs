use std::future::Future;
use std::io;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use bytes::BytesMut;
use futures_util::{SinkExt, StreamExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex as AsyncMutex, OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinSet;
use tokio::time::timeout;
use tokio_util::codec::{Framed, LengthDelimitedCodec};
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

use crate::infrastructure::protocol::{
    MAX_PROTOCOL_FRAME_BYTES, decode, decode_v2_envelope, encode_into, encode_v2_envelope,
};
use crate::interfaces::dto::engine_messages::{
    EngineRequest, EngineResponse, engine_error_response,
};
use crate::sdk::{EngineClient, UltraKvClientConfig};
use crate::shared::engine_target::EngineTarget;
use crate::shared::environment::load_dotenv;
use crate::shared::error::{KvError, KvResult};

#[derive(Debug, Clone)]
pub struct UnifiedGatewayConfig {
    pub bind_addr: String,
    pub pool_size_per_target: usize,
    pub pool_acquire_timeout: Duration,
    pub max_connections: usize,
    pub max_frame_bytes: usize,
    pub idle_timeout: Duration,
    pub io_timeout: Duration,
    pub shutdown_grace: Duration,
    pub routes: UltraKvClientConfig,
}

impl UnifiedGatewayConfig {
    pub fn from_env() -> KvResult<Self> {
        load_dotenv()?;
        let config = Self {
            bind_addr: required_env("ULTRA_KV_UNIFIED_ENDPOINT")?,
            pool_size_per_target: required_usize("ULTRA_KV_GATEWAY_POOL_SIZE_PER_TARGET")?,
            pool_acquire_timeout: Duration::from_millis(required_u64(
                "ULTRA_KV_GATEWAY_POOL_ACQUIRE_TIMEOUT_MS",
            )?),
            max_connections: required_usize("ULTRA_KV_TCP_MAX_CONNECTIONS")?,
            max_frame_bytes: crate::shared::capacity::parse_byte_size(&required_env(
                "ULTRA_KV_TCP_MAX_FRAME_BYTES",
            )?)?
            .try_into()
            .map_err(|_| KvError::InvalidConfig("gateway frame size exceeds usize"))?,
            idle_timeout: Duration::from_millis(required_u64("ULTRA_KV_TCP_IDLE_TIMEOUT_MS")?),
            io_timeout: Duration::from_millis(required_u64("ULTRA_KV_TCP_IO_TIMEOUT_MS")?),
            shutdown_grace: Duration::from_millis(required_u64("ULTRA_KV_SHUTDOWN_GRACE_MS")?),
            routes: UltraKvClientConfig::from_env()?,
        };
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> KvResult<()> {
        self.bind_addr
            .parse::<std::net::SocketAddr>()
            .map_err(|_| {
                KvError::InvalidConfig("ULTRA_KV_UNIFIED_ENDPOINT must be a socket address")
            })?;
        if self.pool_size_per_target == 0
            || self.max_connections == 0
            || self.pool_acquire_timeout.is_zero()
            || self.idle_timeout.is_zero()
            || self.io_timeout.is_zero()
            || self.shutdown_grace.is_zero()
        {
            return Err(KvError::InvalidConfig(
                "gateway pools, connection limits and timeouts must be greater than zero",
            ));
        }
        if self.max_frame_bytes == 0 || self.max_frame_bytes > MAX_PROTOCOL_FRAME_BYTES {
            return Err(KvError::InvalidConfig(
                "gateway frame size exceeds protocol bounds",
            ));
        }
        self.routes.validate()
    }
}

#[derive(Clone)]
enum GatewayRoute {
    Single {
        endpoint: String,
        target: EngineTarget,
    },
    Sharded {
        endpoints: Vec<String>,
        target: EngineTarget,
    },
}

impl GatewayRoute {
    async fn connect(&self) -> KvResult<EngineClient> {
        match self {
            Self::Single { endpoint, target } => {
                EngineClient::connect_single(endpoint, *target).await
            }
            Self::Sharded { endpoints, target } => {
                EngineClient::connect_sharded(endpoints, *target).await
            }
        }
    }
}

struct GatewaySlot {
    route: GatewayRoute,
    client: Option<EngineClient>,
}

impl GatewaySlot {
    async fn connect(route: GatewayRoute) -> KvResult<Self> {
        let client = route.connect().await?;
        Ok(Self {
            route,
            client: Some(client),
        })
    }

    async fn execute(&mut self, request: EngineRequest) -> KvResult<EngineResponse> {
        if self.client.is_none() {
            self.client = Some(self.route.connect().await?);
        }
        let result = execute_request(
            self.client
                .as_mut()
                .ok_or(KvError::InvalidData("gateway slot has no client"))?,
            request,
        )
        .await;
        if result.as_ref().is_err_and(connection_is_broken) {
            self.client = None;
        }
        result
    }
}

#[derive(Clone)]
struct GatewayPool {
    slots: Arc<Vec<AsyncMutex<GatewaySlot>>>,
    available: Arc<StdMutex<Vec<usize>>>,
    permits: Arc<Semaphore>,
    acquire_timeout: Duration,
}

struct GatewayLease {
    available: Arc<StdMutex<Vec<usize>>>,
    slot_index: usize,
    permit: Option<OwnedSemaphorePermit>,
}

impl GatewayLease {
    fn new(
        available: Arc<StdMutex<Vec<usize>>>,
        slot_index: usize,
        permit: OwnedSemaphorePermit,
    ) -> Self {
        Self {
            available,
            slot_index,
            permit: Some(permit),
        }
    }
}

impl Drop for GatewayLease {
    fn drop(&mut self) {
        let mut available = match self.available.lock() {
            Ok(available) => available,
            Err(poisoned) => {
                error!("gateway available-slot mutex was poisoned; recovering ownership");
                poisoned.into_inner()
            }
        };
        available.push(self.slot_index);
        drop(self.permit.take());
    }
}

impl GatewayPool {
    async fn connect(
        route: GatewayRoute,
        size: usize,
        acquire_timeout: Duration,
    ) -> KvResult<Self> {
        let mut slots = Vec::with_capacity(size);
        for slot_index in 0..size {
            debug_assert!(slot_index < size);
            slots.push(AsyncMutex::new(GatewaySlot::connect(route.clone()).await?));
        }
        Ok(Self {
            slots: Arc::new(slots),
            available: Arc::new(StdMutex::new((0..size).rev().collect())),
            permits: Arc::new(Semaphore::new(size)),
            acquire_timeout,
        })
    }

    async fn execute(&self, request: EngineRequest) -> EngineResponse {
        let permit = match timeout(
            self.acquire_timeout,
            Arc::clone(&self.permits).acquire_owned(),
        )
        .await
        {
            Ok(Ok(permit)) => permit,
            Ok(Err(error)) => return engine_error_response(KvError::Message(error.to_string())),
            Err(_) => {
                return EngineResponse::Error {
                    code: crate::interfaces::dto::engine_messages::EngineErrorCode::BACKPRESSURE,
                    message: "gateway target pool is saturated".to_string(),
                };
            }
        };
        let slot_index = match self.available.lock() {
            Ok(mut available) => available.pop(),
            Err(poisoned) => {
                error!("gateway available-slot mutex was poisoned; recovering ownership");
                poisoned.into_inner().pop()
            }
        };
        let Some(slot_index) = slot_index else {
            drop(permit);
            return engine_error_response(KvError::InvalidData(
                "gateway pool permit has no corresponding slot",
            ));
        };
        let lease = GatewayLease::new(Arc::clone(&self.available), slot_index, permit);
        let Some(slot) = self.slots.get(slot_index) else {
            drop(lease);
            return engine_error_response(KvError::InvalidData(
                "gateway pool slot index is outside the configured pool",
            ));
        };
        let result = slot.lock().await.execute(request).await;
        drop(lease);
        match result {
            Ok(response) => response,
            Err(error) => engine_error_response(error),
        }
    }
}

#[derive(Clone)]
struct GatewayPools {
    hot: GatewayPool,
    shared_nothing: GatewayPool,
    warm: GatewayPool,
    cold: GatewayPool,
    persistent: GatewayPool,
}

impl GatewayPools {
    fn for_target(&self, target: EngineTarget) -> &GatewayPool {
        match target {
            EngineTarget::Hot => &self.hot,
            EngineTarget::SharedNothing => &self.shared_nothing,
            EngineTarget::Warm => &self.warm,
            EngineTarget::Cold => &self.cold,
            EngineTarget::Persistent => &self.persistent,
        }
    }
}

pub struct UnifiedGateway {
    listener: TcpListener,
    pools: GatewayPools,
    config: UnifiedGatewayConfig,
}

impl UnifiedGateway {
    pub async fn bind(config: UnifiedGatewayConfig) -> KvResult<Self> {
        config.validate()?;
        let size = config.pool_size_per_target;
        let acquire_timeout = config.pool_acquire_timeout;
        let hot_route = GatewayRoute::Single {
            endpoint: config.routes.hot_endpoint.clone(),
            target: EngineTarget::Hot,
        };
        let shared_route = GatewayRoute::Sharded {
            endpoints: config.routes.shared_nothing_endpoints.clone(),
            target: EngineTarget::SharedNothing,
        };
        let warm_route = GatewayRoute::Single {
            endpoint: config.routes.warm_endpoint.clone(),
            target: EngineTarget::Warm,
        };
        let cold_route = GatewayRoute::Single {
            endpoint: config.routes.cold_endpoint.clone(),
            target: EngineTarget::Cold,
        };
        let persistent_route = GatewayRoute::Single {
            endpoint: config.routes.persistent_endpoint.clone(),
            target: EngineTarget::Persistent,
        };
        let (hot, shared_nothing, warm, cold, persistent) = tokio::try_join!(
            GatewayPool::connect(hot_route, size, acquire_timeout),
            GatewayPool::connect(shared_route, size, acquire_timeout),
            GatewayPool::connect(warm_route, size, acquire_timeout),
            GatewayPool::connect(cold_route, size, acquire_timeout),
            GatewayPool::connect(persistent_route, size, acquire_timeout),
        )?;
        let listener = TcpListener::bind(&config.bind_addr).await?;
        Ok(Self {
            listener,
            pools: GatewayPools {
                hot,
                shared_nothing,
                warm,
                cold,
                persistent,
            },
            config,
        })
    }

    pub fn local_addr(&self) -> io::Result<std::net::SocketAddr> {
        self.listener.local_addr()
    }

    pub async fn run_until<F>(self, shutdown: F) -> io::Result<()>
    where
        F: Future<Output = ()> + Send,
    {
        tokio::pin!(shutdown);
        let connection_shutdown = CancellationToken::new();
        let connection_limit = Arc::new(Semaphore::new(self.config.max_connections));
        let mut connections = JoinSet::new();
        info!(
            endpoint = %self.config.bind_addr,
            pool_size_per_target = self.config.pool_size_per_target,
            "unified gateway listening"
        );

        loop {
            tokio::select! {
                () = &mut shutdown => break,
                accepted = self.listener.accept() => {
                    let (stream, peer) = accepted?;
                    let permit = match Arc::clone(&connection_limit).try_acquire_owned() {
                        Ok(permit) => permit,
                        Err(error) => {
                            warn!(%peer, error = %error, "gateway connection rejected at capacity");
                            drop(stream);
                            continue;
                        }
                    };
                    let context = GatewayConnectionContext {
                        pools: self.pools.clone(),
                        max_frame_bytes: self.config.max_frame_bytes,
                        idle_timeout: self.config.idle_timeout,
                        io_timeout: self.config.io_timeout,
                        shutdown: connection_shutdown.clone(),
                    };
                    connections.spawn(run_gateway_connection(stream, context, permit));
                }
                joined = connections.join_next(), if !connections.is_empty() => {
                    observe_connection(joined);
                }
            }
        }

        connection_shutdown.cancel();
        let drain = async {
            while let Some(joined) = connections.join_next().await {
                observe_connection(Some(joined));
            }
        };
        if timeout(self.config.shutdown_grace, drain).await.is_err() {
            connections.abort_all();
            while let Some(joined) = connections.join_next().await {
                observe_connection(Some(joined));
            }
        }
        Ok(())
    }
}

struct GatewayConnectionContext {
    pools: GatewayPools,
    max_frame_bytes: usize,
    idle_timeout: Duration,
    io_timeout: Duration,
    shutdown: CancellationToken,
}

async fn run_gateway_connection(
    stream: TcpStream,
    context: GatewayConnectionContext,
    connection_permit: OwnedSemaphorePermit,
) -> io::Result<()> {
    stream.set_nodelay(true)?;
    let codec = LengthDelimitedCodec::builder()
        .max_frame_length(context.max_frame_bytes)
        .new_codec();
    let mut framed = Framed::new(stream, codec);
    let mut response_payload = BytesMut::with_capacity(2_048);
    let mut response_frame = BytesMut::with_capacity(2_048);

    loop {
        let frame = tokio::select! {
            () = context.shutdown.cancelled() => break,
            received = timeout(context.idle_timeout, framed.next()) => match received {
                Ok(Some(Ok(frame))) => frame,
                Ok(Some(Err(error))) => return Err(error),
                Ok(None) | Err(_) => break,
            },
        };
        let envelope = decode_v2_envelope(frame.as_ref()).map_err(io::Error::other)?;
        let request = decode::<EngineRequest>(envelope.payload).map_err(io::Error::other)?;
        let response = context
            .pools
            .for_target(envelope.target)
            .execute(request)
            .await;
        encode_into(&response, &mut response_payload).map_err(io::Error::other)?;
        encode_v2_envelope(
            envelope.target,
            envelope.request_id,
            0,
            response_payload.as_ref(),
            &mut response_frame,
        )
        .map_err(io::Error::other)?;
        let encoded = response_frame.split().freeze();
        timeout(context.io_timeout, framed.send(encoded))
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "gateway write timed out"))??;
    }
    drop(connection_permit);
    Ok(())
}

async fn execute_request(
    client: &mut EngineClient,
    request: EngineRequest,
) -> KvResult<EngineResponse> {
    match request {
        EngineRequest::Ping => {
            client.ping().await?;
            Ok(EngineResponse::Pong)
        }
        EngineRequest::Get { key } => client.get(key).await.map(|value| EngineResponse::Value {
            value: value.map(Into::into),
        }),
        EngineRequest::Set { key, value, ttl_ms } => {
            client.set(key, value, ttl_ms).await?;
            Ok(EngineResponse::Ack)
        }
        EngineRequest::Del { key } => client
            .del(key)
            .await
            .map(|existed| EngineResponse::Deleted { existed }),
        EngineRequest::Exists { key } => client
            .exists(key)
            .await
            .map(|exists| EngineResponse::Exists { exists }),
        EngineRequest::Stats => {
            let stats = client.stats().await?;
            Ok(EngineResponse::Stats {
                hits: stats.hits,
                misses: stats.misses,
                items: stats.items,
            })
        }
        EngineRequest::DetailedStats => {
            client
                .detailed_stats()
                .await
                .map(|stats| EngineResponse::DetailedStats {
                    stats: Box::new(stats),
                })
        }
    }
}

fn connection_is_broken(error: &KvError) -> bool {
    !matches!(
        error,
        KvError::RemoteEngine { .. } | KvError::InvalidRequest(_)
    )
}

fn observe_connection(joined: Option<Result<io::Result<()>, tokio::task::JoinError>>) {
    match joined {
        Some(Ok(Ok(()))) | None => {}
        Some(Ok(Err(error))) => warn!(error = %error, "gateway connection closed after I/O error"),
        Some(Err(error)) if error.is_cancelled() => {}
        Some(Err(error)) => error!(error = %error, "gateway connection task failed"),
    }
}

fn required_env(name: &'static str) -> KvResult<String> {
    std::env::var(name).map_err(|_| KvError::Message(format!("{name} is required")))
}

fn required_usize(name: &'static str) -> KvResult<usize> {
    required_env(name)?
        .parse::<usize>()
        .map_err(|_| KvError::Message(format!("{name} must be usize")))
}

fn required_u64(name: &'static str) -> KvResult<u64> {
    required_env(name)?
        .parse::<u64>()
        .map_err(|_| KvError::Message(format!("{name} must be u64")))
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::time::Duration;

    use bytes::BytesMut;
    use futures_util::{SinkExt, StreamExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::oneshot;
    use tokio_util::codec::{Framed, LengthDelimitedCodec};

    use super::{GatewayPool, GatewayRoute};
    use crate::infrastructure::protocol::{
        MAX_PROTOCOL_FRAME_BYTES, decode, decode_v2_envelope, encode_into, encode_v2_envelope,
    };
    use crate::interfaces::dto::engine_messages::{EngineErrorCode, EngineRequest, EngineResponse};
    use crate::shared::engine_target::EngineTarget;

    async fn receive_ping(framed: &mut Framed<TcpStream, LengthDelimitedCodec>) -> io::Result<u64> {
        let frame = framed
            .next()
            .await
            .ok_or_else(|| io::Error::other("gateway backend connection closed"))??;
        let envelope = decode_v2_envelope(frame.as_ref()).map_err(io::Error::other)?;
        let request = decode::<EngineRequest>(envelope.payload).map_err(io::Error::other)?;
        if envelope.target != EngineTarget::Hot || request != EngineRequest::Ping {
            return Err(io::Error::other(format!(
                "unexpected gateway backend request: target={}, request={request:?}",
                envelope.target
            )));
        }
        Ok(envelope.request_id)
    }

    async fn send_pong(
        framed: &mut Framed<TcpStream, LengthDelimitedCodec>,
        request_id: u64,
        response_payload: &mut BytesMut,
        response_frame: &mut BytesMut,
    ) -> io::Result<()> {
        encode_into(&EngineResponse::Pong, response_payload).map_err(io::Error::other)?;
        encode_v2_envelope(
            EngineTarget::Hot,
            request_id,
            0,
            response_payload.as_ref(),
            response_frame,
        )
        .map_err(io::Error::other)?;
        framed.send(response_frame.split().freeze()).await
    }

    #[tokio::test]
    async fn bounded_pool_returns_backpressure_and_reuses_the_released_slot()
    -> Result<(), Box<dyn std::error::Error>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = listener.local_addr()?.to_string();
        let (started_tx, started_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let backend = tokio::spawn(async move {
            let (stream, peer) = listener.accept().await?;
            let mut framed = Framed::new(
                stream,
                LengthDelimitedCodec::builder()
                    .max_frame_length(MAX_PROTOCOL_FRAME_BYTES)
                    .new_codec(),
            );
            let mut response_payload = BytesMut::new();
            let mut response_frame = BytesMut::new();
            let first_request_id = receive_ping(&mut framed).await?;
            started_tx.send(()).map_err(|()| {
                io::Error::other(format!(
                    "gateway saturation observer for backend {peer} was dropped"
                ))
            })?;
            release_rx.await.map_err(|error| {
                io::Error::other(format!("gateway release signal failed: {error}"))
            })?;
            send_pong(
                &mut framed,
                first_request_id,
                &mut response_payload,
                &mut response_frame,
            )
            .await?;

            let second_request_id = receive_ping(&mut framed).await?;
            send_pong(
                &mut framed,
                second_request_id,
                &mut response_payload,
                &mut response_frame,
            )
            .await?;
            Ok::<(), io::Error>(())
        });

        let pool = GatewayPool::connect(
            GatewayRoute::Single {
                endpoint,
                target: EngineTarget::Hot,
            },
            1,
            Duration::from_millis(10),
        )
        .await?;
        let first_pool = pool.clone();
        let first = tokio::spawn(async move { first_pool.execute(EngineRequest::Ping).await });
        started_rx.await?;

        let saturated = pool.execute(EngineRequest::Ping).await;
        assert_eq!(
            saturated,
            EngineResponse::Error {
                code: EngineErrorCode::BACKPRESSURE,
                message: String::from("gateway target pool is saturated"),
            }
        );

        release_tx
            .send(())
            .map_err(|()| io::Error::other("gateway held request ended before release"))?;
        assert_eq!(first.await?, EngineResponse::Pong);
        assert_eq!(
            pool.execute(EngineRequest::Ping).await,
            EngineResponse::Pong
        );
        backend.await??;
        Ok(())
    }
}
