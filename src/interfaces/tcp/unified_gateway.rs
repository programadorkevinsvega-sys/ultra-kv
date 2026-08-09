use std::future::Future;
use std::io;
use std::io::BufReader;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use bytes::{Buf, BytesMut};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex as AsyncMutex, OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinSet;
use tokio::time::timeout;
use tokio_rustls::TlsAcceptor;
use tokio_rustls::rustls::ServerConfig;
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

use crate::infrastructure::protocol::{
    MAX_PROTOCOL_FRAME_BYTES, V2_GATEWAY_REQUEST_HEADER_BYTES, V2Opcode, V2RequestMode, V2Status,
    parse_v2_set_payload, try_decode_v2_request_header,
};
use crate::interfaces::dto::engine_messages::EngineErrorCode;
use crate::interfaces::dto::v2_wire::{
    append_v2_detailed_stats_response, append_v2_empty_response, append_v2_error_response,
    append_v2_response, append_v2_stats_response,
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
    pub public_mode: bool,
    pub tls_mode: GatewayTlsMode,
    pub tls_cert_file: Option<PathBuf>,
    pub tls_key_file: Option<PathBuf>,
    pub auth_required: bool,
    pub auth_token: Option<String>,
    pub rate_limit_requests_per_window: usize,
    pub rate_limit_window: Duration,
    pub routes: UltraKvClientConfig,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GatewayTlsMode {
    Native,
    Off,
    External,
}

impl GatewayTlsMode {
    fn parse(value: &str) -> KvResult<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "native" => Ok(Self::Native),
            "off" => Ok(Self::Off),
            "external" => Ok(Self::External),
            _ => Err(KvError::InvalidConfig(
                "ULTRA_KV_GATEWAY_TLS_MODE must be native, external or off",
            )),
        }
    }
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
            public_mode: required_bool("ULTRA_KV_GATEWAY_PUBLIC_MODE")?,
            tls_mode: GatewayTlsMode::parse(&required_env("ULTRA_KV_GATEWAY_TLS_MODE")?)?,
            tls_cert_file: optional_path_env("ULTRA_KV_GATEWAY_TLS_CERT_FILE")?,
            tls_key_file: optional_path_env("ULTRA_KV_GATEWAY_TLS_KEY_FILE")?,
            auth_required: required_bool("ULTRA_KV_GATEWAY_AUTH_REQUIRED")?,
            auth_token: optional_env("ULTRA_KV_GATEWAY_AUTH_TOKEN")?,
            rate_limit_requests_per_window: required_usize(
                "ULTRA_KV_GATEWAY_RATE_LIMIT_REQUESTS_PER_WINDOW",
            )?,
            rate_limit_window: Duration::from_millis(required_u64(
                "ULTRA_KV_GATEWAY_RATE_LIMIT_WINDOW_MS",
            )?),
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
        if self.rate_limit_requests_per_window > 0 && self.rate_limit_window.is_zero() {
            return Err(KvError::InvalidConfig(
                "gateway rate-limit window must be greater than zero when rate limiting is enabled",
            ));
        }
        if let Some(token) = &self.auth_token {
            validate_gateway_token(token)?;
        }
        if self.auth_required && self.auth_token.is_none() {
            return Err(KvError::InvalidConfig(
                "ULTRA_KV_GATEWAY_AUTH_TOKEN is required when gateway auth is enabled",
            ));
        }
        if self.tls_mode == GatewayTlsMode::Native
            && (self.tls_cert_file.is_none() || self.tls_key_file.is_none())
        {
            return Err(KvError::InvalidConfig(
                "native gateway TLS requires ULTRA_KV_GATEWAY_TLS_CERT_FILE and ULTRA_KV_GATEWAY_TLS_KEY_FILE",
            ));
        }
        if self.public_mode {
            if self.tls_mode == GatewayTlsMode::Off {
                return Err(KvError::InvalidConfig(
                    "public gateway mode requires TLS termination",
                ));
            }
            if !self.auth_required {
                return Err(KvError::InvalidConfig(
                    "public gateway mode requires authentication",
                ));
            }
            if self.rate_limit_requests_per_window == 0 {
                return Err(KvError::InvalidConfig(
                    "public gateway mode requires a non-zero rate limit",
                ));
            }
        }
        self.routes.validate()
    }
}

fn validate_gateway_token(token: &str) -> KvResult<()> {
    if token.trim().is_empty() || token.len() < 32 {
        return Err(KvError::InvalidConfig(
            "gateway auth token must contain at least 32 non-empty bytes",
        ));
    }
    Ok(())
}

#[derive(Debug, Clone, Copy)]
struct GatewayRateLimitConfig {
    requests_per_window: usize,
    window: Duration,
}

impl GatewayRateLimitConfig {
    fn disabled() -> Self {
        Self {
            requests_per_window: 0,
            window: Duration::from_secs(1),
        }
    }

    fn enabled(self) -> bool {
        self.requests_per_window > 0
    }
}

struct GatewayRateLimiter {
    config: GatewayRateLimitConfig,
    window_started: Instant,
    requests: usize,
}

impl GatewayRateLimiter {
    fn new(config: GatewayRateLimitConfig, now: Instant) -> Self {
        Self {
            config,
            window_started: now,
            requests: 0,
        }
    }

    fn allow(&mut self, now: Instant) -> bool {
        if !self.config.enabled() {
            return true;
        }
        if now.duration_since(self.window_started) >= self.config.window {
            self.window_started = now;
            self.requests = 0;
        }
        if self.requests >= self.config.requests_per_window {
            return false;
        }
        self.requests += 1;
        true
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

    async fn execute_v2(
        &mut self,
        opcode: V2Opcode,
        payload: &[u8],
        output: &mut BytesMut,
    ) -> KvResult<()> {
        if self.client.is_none() {
            self.client = Some(self.route.connect().await?);
        }
        let result = execute_v2_request(
            self.client
                .as_mut()
                .ok_or(KvError::InvalidData("gateway slot has no client"))?,
            opcode,
            payload,
            output,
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

    async fn execute_v2(
        &self,
        opcode: V2Opcode,
        payload: &[u8],
        output: &mut BytesMut,
    ) -> KvResult<()> {
        let permit = match timeout(
            self.acquire_timeout,
            Arc::clone(&self.permits).acquire_owned(),
        )
        .await
        {
            Ok(Ok(permit)) => permit,
            Ok(Err(error)) => {
                append_v2_error_response(output, &KvError::Message(error.to_string()))?;
                return Ok(());
            }
            Err(_) => {
                append_v2_error_response(
                    output,
                    &KvError::RemoteEngine {
                        code:
                            crate::interfaces::dto::engine_messages::EngineErrorCode::BACKPRESSURE
                                .as_u16(),
                        message: "gateway target pool is saturated".to_string(),
                    },
                )?;
                return Ok(());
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
            append_v2_error_response(
                output,
                &KvError::InvalidData("gateway pool permit has no corresponding slot"),
            )?;
            return Ok(());
        };
        let lease = GatewayLease::new(Arc::clone(&self.available), slot_index, permit);
        let Some(slot) = self.slots.get(slot_index) else {
            drop(lease);
            append_v2_error_response(
                output,
                &KvError::InvalidData("gateway pool slot index is outside the configured pool"),
            )?;
            return Ok(());
        };
        let result = slot.lock().await.execute_v2(opcode, payload, output).await;
        drop(lease);
        match result {
            Ok(()) => Ok(()),
            Err(error) => {
                append_v2_error_response(output, &error)?;
                Ok(())
            }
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
    tls_acceptor: Option<TlsAcceptor>,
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
        let tls_acceptor = if config.tls_mode == GatewayTlsMode::Native {
            Some(load_gateway_tls_acceptor(&config)?)
        } else {
            None
        };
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
            tls_acceptor,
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
            public_mode = self.config.public_mode,
            tls_mode = ?self.config.tls_mode,
            auth_required = self.config.auth_required,
            rate_limit_requests_per_window = self.config.rate_limit_requests_per_window,
            "unified gateway listening"
        );
        let auth_token = self.config.auth_token.as_deref().map(Arc::<str>::from);
        let rate_limit = if self.config.rate_limit_requests_per_window == 0 {
            GatewayRateLimitConfig::disabled()
        } else {
            GatewayRateLimitConfig {
                requests_per_window: self.config.rate_limit_requests_per_window,
                window: self.config.rate_limit_window,
            }
        };

        loop {
            tokio::select! {
                () = &mut shutdown => break,
                accepted = self.listener.accept() => {
                    let (stream, peer) = accepted?;
                    stream.set_nodelay(true)?;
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
                        auth_required: self.config.auth_required,
                        auth_token: auth_token.clone(),
                        rate_limit,
                    };
                    if let Some(tls_acceptor) = self.tls_acceptor.clone() {
                        connections.spawn(run_gateway_tls_connection(
                            stream,
                            tls_acceptor,
                            context,
                            permit,
                        ));
                    } else {
                        connections.spawn(run_gateway_connection(stream, context, permit));
                    }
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

fn load_gateway_tls_acceptor(config: &UnifiedGatewayConfig) -> KvResult<TlsAcceptor> {
    let cert_file = config
        .tls_cert_file
        .as_deref()
        .ok_or(KvError::InvalidConfig(
            "native gateway TLS certificate is missing",
        ))?;
    let key_file = config
        .tls_key_file
        .as_deref()
        .ok_or(KvError::InvalidConfig("native gateway TLS key is missing"))?;
    let certs = load_gateway_tls_certs(cert_file)?;
    let key = load_gateway_tls_key(key_file)?;
    let tls_config = ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(|error| KvError::Message(format!("gateway TLS certificate rejected: {error}")))?;
    Ok(TlsAcceptor::from(Arc::new(tls_config)))
}

fn load_gateway_tls_certs(path: &Path) -> KvResult<Vec<CertificateDer<'static>>> {
    let file = std::fs::File::open(path).map_err(|error| {
        KvError::Message(format!(
            "open gateway TLS certificate {}: {error}",
            path.display()
        ))
    })?;
    let mut reader = BufReader::new(file);
    let certs = rustls_pemfile::certs(&mut reader)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| {
            KvError::Message(format!(
                "read gateway TLS certificate {}: {error}",
                path.display()
            ))
        })?;
    if certs.is_empty() {
        return Err(KvError::Message(format!(
            "gateway TLS certificate {} contains no certificates",
            path.display()
        )));
    }
    Ok(certs)
}

fn load_gateway_tls_key(path: &Path) -> KvResult<PrivateKeyDer<'static>> {
    let file = std::fs::File::open(path).map_err(|error| {
        KvError::Message(format!("open gateway TLS key {}: {error}", path.display()))
    })?;
    let mut reader = BufReader::new(file);
    rustls_pemfile::private_key(&mut reader)
        .map_err(|error| {
            KvError::Message(format!("read gateway TLS key {}: {error}", path.display()))
        })?
        .ok_or_else(|| {
            KvError::Message(format!(
                "gateway TLS key {} contains no private key",
                path.display()
            ))
        })
}

struct GatewayConnectionContext {
    pools: GatewayPools,
    max_frame_bytes: usize,
    idle_timeout: Duration,
    io_timeout: Duration,
    shutdown: CancellationToken,
    auth_required: bool,
    auth_token: Option<Arc<str>>,
    rate_limit: GatewayRateLimitConfig,
}

struct GatewayConnectionState {
    authenticated: bool,
    rate_limiter: GatewayRateLimiter,
}

impl GatewayConnectionState {
    fn new(context: &GatewayConnectionContext) -> Self {
        Self {
            authenticated: !context.auth_required,
            rate_limiter: GatewayRateLimiter::new(context.rate_limit, Instant::now()),
        }
    }
}

async fn run_gateway_tls_connection(
    stream: TcpStream,
    tls_acceptor: TlsAcceptor,
    context: GatewayConnectionContext,
    connection_permit: OwnedSemaphorePermit,
) -> io::Result<()> {
    let io_timeout = context.io_timeout;
    let stream = timeout(io_timeout, tls_acceptor.accept(stream))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "gateway TLS handshake timed out"))?
        .map_err(|error| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("gateway TLS handshake failed: {error}"),
            )
        })?;
    run_gateway_connection(stream, context, connection_permit).await
}

async fn run_gateway_connection<S>(
    mut stream: S,
    context: GatewayConnectionContext,
    connection_permit: OwnedSemaphorePermit,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut read_buffer = BytesMut::with_capacity(8 * 1024);
    let mut write_buffer = BytesMut::with_capacity(8 * 1024);
    let mut state = GatewayConnectionState::new(&context);

    loop {
        let Some(header) = read_gateway_frame(&mut stream, &mut read_buffer, &context).await?
        else {
            break;
        };
        let payload = &read_buffer[V2_GATEWAY_REQUEST_HEADER_BYTES..header.frame_len];
        write_buffer.clear();
        let close_after_response =
            process_gateway_frame(header, payload, &context, &mut state, &mut write_buffer)
                .await
                .map_err(io::Error::other)?;
        read_buffer.advance(header.frame_len);
        timeout(context.io_timeout, stream.write_all(&write_buffer))
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "gateway write timed out"))??;
        if close_after_response {
            break;
        }
    }
    drop(connection_permit);
    Ok(())
}

async fn process_gateway_frame(
    header: crate::infrastructure::protocol::V2RequestHeader,
    payload: &[u8],
    context: &GatewayConnectionContext,
    state: &mut GatewayConnectionState,
    output: &mut BytesMut,
) -> KvResult<bool> {
    if !state.rate_limiter.allow(Instant::now()) {
        append_gateway_error(
            output,
            EngineErrorCode::RATE_LIMITED,
            "gateway connection rate limit exceeded",
        )?;
        return Ok(false);
    }
    match header.opcode {
        V2Opcode::Health => {
            require_empty_payload(payload)?;
            append_v2_empty_response(output, V2Status::Ok)?;
            Ok(false)
        }
        V2Opcode::Ready => {
            require_empty_payload(payload)?;
            let target = header
                .target
                .ok_or(KvError::Protocol("gateway readiness frame has no target"))?;
            context
                .pools
                .for_target(target)
                .execute_v2(V2Opcode::Ping, &[], output)
                .await?;
            Ok(false)
        }
        V2Opcode::Auth => {
            if !context.auth_required {
                state.authenticated = true;
                append_v2_empty_response(output, V2Status::Ok)?;
                return Ok(false);
            }
            let Some(token) = context.auth_token.as_deref() else {
                append_gateway_error(
                    output,
                    EngineErrorCode::AUTHENTICATION,
                    "gateway authentication is not configured",
                )?;
                return Ok(true);
            };
            if constant_time_eq(payload, token.as_bytes()) {
                state.authenticated = true;
                append_v2_empty_response(output, V2Status::Ok)?;
                Ok(false)
            } else {
                append_gateway_error(
                    output,
                    EngineErrorCode::AUTHENTICATION,
                    "gateway authentication failed",
                )?;
                Ok(true)
            }
        }
        _ if !state.authenticated => {
            append_gateway_error(
                output,
                EngineErrorCode::AUTHENTICATION,
                "gateway authentication required",
            )?;
            Ok(false)
        }
        _ => {
            let target = header
                .target
                .ok_or(KvError::Protocol("gateway v2 frame has no target"))?;
            context
                .pools
                .for_target(target)
                .execute_v2(header.opcode, payload, output)
                .await?;
            Ok(false)
        }
    }
}

fn append_gateway_error(
    output: &mut BytesMut,
    code: EngineErrorCode,
    message: &'static str,
) -> KvResult<usize> {
    append_v2_error_response(
        output,
        &KvError::RemoteEngine {
            code: code.as_u16(),
            message: message.to_string(),
        },
    )
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut diff = 0_u8;
    for (left, right) in left.iter().zip(right) {
        diff |= left ^ right;
    }
    diff == 0
}

async fn read_gateway_frame<S>(
    stream: &mut S,
    read_buffer: &mut BytesMut,
    context: &GatewayConnectionContext,
) -> io::Result<Option<crate::infrastructure::protocol::V2RequestHeader>>
where
    S: AsyncRead + Unpin,
{
    loop {
        let header =
            try_decode_v2_request_header(read_buffer, V2RequestMode::Gateway(EngineTarget::Hot))
                .map_err(io::Error::other)?;
        if let Some(header) = header {
            if header.frame_len > context.max_frame_bytes {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "gateway native v2 frame exceeds configured limit",
                ));
            }
            if header.frame_len <= read_buffer.len() {
                return Ok(Some(header));
            }
        }
        let received = tokio::select! {
            () = context.shutdown.cancelled() => return Ok(None),
            received = timeout(context.idle_timeout, stream.read_buf(read_buffer)) => received,
        };
        match received {
            Ok(Ok(0)) if read_buffer.is_empty() => return Ok(None),
            Ok(Ok(0)) => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "gateway connection closed with an incomplete native v2 frame",
                ));
            }
            Ok(Ok(_)) => {}
            Ok(Err(error)) => return Err(error),
            Err(_) => return Ok(None),
        }
    }
}

async fn execute_v2_request(
    client: &mut EngineClient,
    opcode: V2Opcode,
    payload: &[u8],
    output: &mut BytesMut,
) -> KvResult<()> {
    let result = match opcode {
        V2Opcode::Ping => {
            require_empty_payload(payload)?;
            client.ping().await?;
            append_v2_empty_response(output, V2Status::Ok)
        }
        V2Opcode::Get => match client.get_ref(payload).await? {
            Some(value) => append_v2_response(output, V2Status::Value, &value),
            None => append_v2_empty_response(output, V2Status::NotFound),
        },
        V2Opcode::Set => {
            let set = parse_v2_set_payload(payload)?;
            client.set_ref(set.key, set.value, set.ttl_ms).await?;
            append_v2_empty_response(output, V2Status::Ok)
        }
        V2Opcode::Del => append_v2_empty_response(
            output,
            if client.del_ref(payload).await? {
                V2Status::True
            } else {
                V2Status::False
            },
        ),
        V2Opcode::Exists => append_v2_empty_response(
            output,
            if client.exists_ref(payload).await? {
                V2Status::True
            } else {
                V2Status::False
            },
        ),
        V2Opcode::Stats => {
            require_empty_payload(payload)?;
            let stats = client.stats().await?;
            append_v2_stats_response(output, stats.hits, stats.misses, stats.items)
        }
        V2Opcode::DetailedStats => {
            require_empty_payload(payload)?;
            append_v2_detailed_stats_response(output, &client.detailed_stats().await?)
        }
        V2Opcode::Auth | V2Opcode::Health | V2Opcode::Ready => append_gateway_error(
            output,
            EngineErrorCode::UNSUPPORTED_OPERATION,
            "gateway control operation is not supported by backend pools",
        ),
    };
    result.map(|_| ())
}

fn require_empty_payload(payload: &[u8]) -> KvResult<()> {
    if payload.is_empty() {
        Ok(())
    } else {
        Err(KvError::Protocol(
            "native v2 operation requires an empty payload",
        ))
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

fn required_bool(name: &'static str) -> KvResult<bool> {
    match required_env(name)?.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Ok(true),
        "false" | "0" | "no" | "off" => Ok(false),
        _ => Err(KvError::InvalidConfig("gateway boolean setting is invalid")),
    }
}

fn optional_env(name: &'static str) -> KvResult<Option<String>> {
    match std::env::var(name) {
        Ok(value) if !value.trim().is_empty() => Ok(Some(value)),
        Ok(_) => Ok(None),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(std::env::VarError::NotUnicode(_)) => Err(KvError::InvalidConfig(
            "gateway environment setting must be valid UTF-8",
        )),
    }
}

fn optional_path_env(name: &'static str) -> KvResult<Option<PathBuf>> {
    optional_env(name).map(|value| value.map(PathBuf::from))
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use bytes::{Buf, BytesMut};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::oneshot;
    use tokio_rustls::TlsConnector;
    use tokio_rustls::rustls::pki_types::ServerName;
    use tokio_rustls::rustls::{ClientConfig, RootCertStore};

    use super::{
        GatewayPool, GatewayRateLimitConfig, GatewayRateLimiter, GatewayRoute, GatewayTlsMode,
        UnifiedGatewayConfig, constant_time_eq, load_gateway_tls_acceptor,
    };
    use crate::infrastructure::protocol::{
        V2_DIRECT_REQUEST_HEADER_BYTES, V2_RESPONSE_HEADER_BYTES, V2Opcode, V2RequestMode,
        V2Status, try_decode_v2_request_header, try_decode_v2_response_header,
    };
    use crate::interfaces::dto::engine_messages::EngineErrorCode;
    use crate::interfaces::dto::v2_wire::{append_v2_empty_response, decode_v2_error_payload};
    use crate::shared::engine_target::EngineTarget;
    use crate::shared::error::KvError;

    fn sdk_routes() -> crate::sdk::UltraKvClientConfig {
        crate::sdk::UltraKvClientConfig::direct(
            "127.0.0.1:1",
            ["127.0.0.1:2"],
            "127.0.0.1:3",
            "127.0.0.1:4",
            "127.0.0.1:5",
            1,
            Duration::from_millis(10),
        )
        .expect("routes")
    }

    fn gateway_config() -> UnifiedGatewayConfig {
        UnifiedGatewayConfig {
            bind_addr: String::from("127.0.0.1:0"),
            pool_size_per_target: 1,
            pool_acquire_timeout: Duration::from_millis(10),
            max_connections: 8,
            max_frame_bytes: 1024,
            idle_timeout: Duration::from_secs(1),
            io_timeout: Duration::from_secs(1),
            shutdown_grace: Duration::from_secs(1),
            public_mode: false,
            tls_mode: GatewayTlsMode::Off,
            tls_cert_file: None,
            tls_key_file: None,
            auth_required: false,
            auth_token: None,
            rate_limit_requests_per_window: 0,
            rate_limit_window: Duration::from_secs(1),
            routes: sdk_routes(),
        }
    }

    #[test]
    fn gateway_public_mode_requires_tls_auth_and_rate_limit() -> Result<(), KvError> {
        let mut config = gateway_config();
        config.public_mode = true;
        assert!(config.validate().is_err());

        config.tls_mode = GatewayTlsMode::External;
        assert!(config.validate().is_err());

        config.auth_required = true;
        config.auth_token = Some(String::from("01234567890123456789012345678901"));
        assert!(config.validate().is_err());

        config.rate_limit_requests_per_window = 64;
        assert!(config.validate().is_ok());
        assert_eq!(GatewayTlsMode::parse("native")?, GatewayTlsMode::Native);
        Ok::<(), KvError>(())
    }

    #[test]
    fn native_gateway_tls_requires_certificate_and_key_paths() {
        let mut config = gateway_config();
        config.tls_mode = GatewayTlsMode::Native;
        assert!(config.validate().is_err());

        config.tls_cert_file = Some("gateway.crt".into());
        assert!(config.validate().is_err());

        config.tls_key_file = Some("gateway.key".into());
        assert!(config.validate().is_ok());
    }

    #[tokio::test]
    async fn native_gateway_tls_acceptor_completes_a_real_handshake()
    -> Result<(), Box<dyn std::error::Error>> {
        let certified = rcgen::generate_simple_self_signed(vec!["localhost".to_string()])?;
        let cert_pem = certified.cert.pem();
        let key_pem = certified.key_pair.serialize_pem();
        let tempdir = tempfile::tempdir()?;
        let cert_path = tempdir.path().join("gateway.crt");
        let key_path = tempdir.path().join("gateway.key");
        std::fs::write(&cert_path, cert_pem.as_bytes())?;
        std::fs::write(&key_path, key_pem.as_bytes())?;

        let mut config = gateway_config();
        config.tls_mode = GatewayTlsMode::Native;
        config.tls_cert_file = Some(cert_path);
        config.tls_key_file = Some(key_path);
        let acceptor = load_gateway_tls_acceptor(&config)?;

        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await?;
            let mut stream = acceptor.accept(stream).await?;
            let mut request = [0_u8; 4];
            stream.read_exact(&mut request).await?;
            if &request != b"ping" {
                return Err(io::Error::other("unexpected TLS test payload"));
            }
            stream.write_all(b"pong").await
        });

        let mut roots = RootCertStore::empty();
        roots.add(certified.cert.der().clone())?;
        let client_config = ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let connector = TlsConnector::from(Arc::new(client_config));
        let server_name = ServerName::try_from("localhost")?;
        let stream = TcpStream::connect(addr).await?;
        let mut stream = connector.connect(server_name, stream).await?;
        stream.write_all(b"ping").await?;
        let mut response = [0_u8; 4];
        stream.read_exact(&mut response).await?;
        assert_eq!(&response, b"pong");
        server.await??;
        Ok(())
    }

    #[test]
    fn gateway_rate_limiter_is_connection_local_and_window_bounded() {
        let now = Instant::now();
        let mut limiter = GatewayRateLimiter::new(
            GatewayRateLimitConfig {
                requests_per_window: 2,
                window: Duration::from_secs(1),
            },
            now,
        );
        assert!(limiter.allow(now));
        assert!(limiter.allow(now));
        assert!(!limiter.allow(now));
        assert!(limiter.allow(now + Duration::from_secs(1)));
        assert!(constant_time_eq(b"same", b"same"));
        assert!(!constant_time_eq(b"same", b"different"));
    }

    async fn receive_ping(stream: &mut TcpStream, read_buffer: &mut BytesMut) -> io::Result<()> {
        loop {
            if let Some(header) = try_decode_v2_request_header(read_buffer, V2RequestMode::Direct)
                .map_err(io::Error::other)?
                && header.frame_len <= read_buffer.len()
            {
                if header.opcode != V2Opcode::Ping
                    || header.target.is_some()
                    || header.payload_len != 0
                {
                    return Err(io::Error::other("unexpected native v2 backend request"));
                }
                read_buffer.advance(header.frame_len);
                return Ok(());
            }
            if stream.read_buf(read_buffer).await? == 0 {
                return Err(io::Error::other("gateway backend connection closed"));
            }
        }
    }

    async fn send_pong(stream: &mut TcpStream, response_frame: &mut BytesMut) -> io::Result<()> {
        response_frame.clear();
        append_v2_empty_response(response_frame, V2Status::Ok).map_err(io::Error::other)?;
        stream.write_all(response_frame).await
    }

    fn decode_response(output: &[u8]) -> Result<(V2Status, &[u8]), KvError> {
        let header = try_decode_v2_response_header(output)?
            .ok_or(KvError::Protocol("incomplete native v2 response header"))?;
        if header.frame_len != output.len() {
            return Err(KvError::Protocol("incomplete native v2 response frame"));
        }
        Ok((header.status, &output[V2_RESPONSE_HEADER_BYTES..]))
    }

    #[tokio::test]
    async fn bounded_pool_returns_backpressure_and_reuses_the_released_slot()
    -> Result<(), Box<dyn std::error::Error>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = listener.local_addr()?.to_string();
        let (started_tx, started_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let backend = tokio::spawn(async move {
            let (mut stream, peer) = listener.accept().await?;
            let mut read_buffer = BytesMut::with_capacity(V2_DIRECT_REQUEST_HEADER_BYTES);
            let mut response_frame = BytesMut::new();
            receive_ping(&mut stream, &mut read_buffer).await?;
            started_tx.send(()).map_err(|()| {
                io::Error::other(format!(
                    "gateway saturation observer for backend {peer} was dropped"
                ))
            })?;
            release_rx.await.map_err(|error| {
                io::Error::other(format!("gateway release signal failed: {error}"))
            })?;
            send_pong(&mut stream, &mut response_frame).await?;

            receive_ping(&mut stream, &mut read_buffer).await?;
            send_pong(&mut stream, &mut response_frame).await?;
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
        let first = tokio::spawn(async move {
            let mut output = BytesMut::new();
            first_pool
                .execute_v2(V2Opcode::Ping, &[], &mut output)
                .await?;
            Ok::<BytesMut, KvError>(output)
        });
        started_rx.await?;

        let mut saturated = BytesMut::new();
        pool.execute_v2(V2Opcode::Ping, &[], &mut saturated).await?;
        let (status, payload) = decode_response(&saturated)?;
        assert_eq!(status, V2Status::Error);
        assert!(matches!(
            decode_v2_error_payload(payload),
            Ok(KvError::RemoteEngine { code, ref message })
                if code == EngineErrorCode::BACKPRESSURE.as_u16()
                    && message == "gateway target pool is saturated"
        ));

        release_tx
            .send(())
            .map_err(|()| io::Error::other("gateway held request ended before release"))?;
        assert_eq!(decode_response(&first.await??)?.0, V2Status::Ok);
        let mut reused = BytesMut::new();
        pool.execute_v2(V2Opcode::Ping, &[], &mut reused).await?;
        assert_eq!(decode_response(&reused)?.0, V2Status::Ok);
        backend.await??;
        Ok(())
    }
}
