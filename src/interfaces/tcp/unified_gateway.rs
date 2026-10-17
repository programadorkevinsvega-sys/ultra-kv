use std::collections::HashSet;
use std::future::Future;
use std::io;
use std::io::BufReader;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use bytes::{Buf, BytesMut};
use serde::Deserialize;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex as AsyncMutex, OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinSet;
use tokio::time::timeout;
use tokio_rustls::TlsAcceptor;
use tokio_rustls::rustls::ServerConfig;
use tokio_rustls::rustls::pki_types::pem::{Error as PemError, PemObject};
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

use crate::infrastructure::protocol::{
    MAX_PROTOCOL_FRAME_BYTES, V2_GATEWAY_REQUEST_HEADER_BYTES, V2Opcode, V2RequestMode, V2Status,
    parse_v2_set_payload, try_decode_v2_request_header, try_decode_v2_response_header,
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
use crate::shared::metrics::{AtomicHistogram, PercentileSnapshot};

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
    pub auth_identities: Vec<GatewayIdentityConfig>,
    pub rate_limit_requests_per_window: usize,
    pub rate_limit_window: Duration,
    pub metrics_enabled: bool,
    pub routes: UltraKvClientConfig,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GatewayIdentityConfig {
    pub id: String,
    pub token: String,
    pub allowed_commands: GatewayCommandSet,
    pub key_prefixes: Vec<Vec<u8>>,
    pub rate_limit_requests_per_window: usize,
    pub rate_limit_window: Duration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GatewayCommandSet {
    bits: u16,
}

impl GatewayCommandSet {
    const PING: u16 = 1 << 0;
    const GET: u16 = 1 << 1;
    const SET: u16 = 1 << 2;
    const DEL: u16 = 1 << 3;
    const EXISTS: u16 = 1 << 4;
    const STATS: u16 = 1 << 5;
    const DETAILED_STATS: u16 = 1 << 6;
    const READY: u16 = 1 << 7;
    const ALL: u16 = Self::PING
        | Self::GET
        | Self::SET
        | Self::DEL
        | Self::EXISTS
        | Self::STATS
        | Self::DETAILED_STATS
        | Self::READY;

    pub const fn all() -> Self {
        Self { bits: Self::ALL }
    }

    pub const fn empty() -> Self {
        Self { bits: 0 }
    }

    fn contains(self, opcode: V2Opcode) -> bool {
        let required = match opcode {
            V2Opcode::Ping => Self::PING,
            V2Opcode::Get => Self::GET,
            V2Opcode::Set => Self::SET,
            V2Opcode::Del => Self::DEL,
            V2Opcode::Exists => Self::EXISTS,
            V2Opcode::Stats => Self::STATS,
            V2Opcode::DetailedStats => Self::DETAILED_STATS,
            V2Opcode::Ready => Self::READY,
            V2Opcode::Auth | V2Opcode::Health => return true,
            V2Opcode::ClusterPing
            | V2Opcode::ClusterForwardGet
            | V2Opcode::ClusterForwardSet
            | V2Opcode::ClusterForwardDel
            | V2Opcode::ClusterForwardExists
            | V2Opcode::ClusterShardMapSync
            | V2Opcode::ClusterJoin
            | V2Opcode::ClusterHeartbeat => return false,
        };
        self.bits & required == required
    }

    fn insert_name(&mut self, name: &str) -> KvResult<()> {
        let bit = match name.trim().to_ascii_lowercase().as_str() {
            "*" | "all" => {
                self.bits = Self::ALL;
                return Ok(());
            }
            "ping" => Self::PING,
            "get" => Self::GET,
            "set" | "put" => Self::SET,
            "del" | "delete" => Self::DEL,
            "exists" => Self::EXISTS,
            "stats" => Self::STATS,
            "detailed_stats" | "detailed-stats" => Self::DETAILED_STATS,
            "ready" | "readiness" => Self::READY,
            unknown => {
                return Err(KvError::Message(format!(
                    "unknown gateway ACL command `{unknown}`"
                )));
            }
        };
        self.bits |= bit;
        Ok(())
    }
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
            "" => Err(KvError::InvalidConfig(
                "ULTRA_KV_GATEWAY_TLS_MODE must not be empty",
            )),
            unknown => Err(KvError::Message(format!(
                "invalid ULTRA_KV_GATEWAY_TLS_MODE `{unknown}`; expected native, external or off"
            ))),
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
            .map_err(|error| {
                KvError::Message(format!("gateway frame size exceeds usize: {error}"))
            })?,
            idle_timeout: Duration::from_millis(required_u64("ULTRA_KV_TCP_IDLE_TIMEOUT_MS")?),
            io_timeout: Duration::from_millis(required_u64("ULTRA_KV_TCP_IO_TIMEOUT_MS")?),
            shutdown_grace: Duration::from_millis(required_u64("ULTRA_KV_SHUTDOWN_GRACE_MS")?),
            public_mode: required_bool("ULTRA_KV_GATEWAY_PUBLIC_MODE")?,
            tls_mode: GatewayTlsMode::parse(&required_env("ULTRA_KV_GATEWAY_TLS_MODE")?)?,
            tls_cert_file: optional_path_env("ULTRA_KV_GATEWAY_TLS_CERT_FILE")?,
            tls_key_file: optional_path_env("ULTRA_KV_GATEWAY_TLS_KEY_FILE")?,
            auth_required: required_bool("ULTRA_KV_GATEWAY_AUTH_REQUIRED")?,
            auth_token: optional_env("ULTRA_KV_GATEWAY_AUTH_TOKEN")?,
            auth_identities: gateway_identities_from_env()?,
            rate_limit_requests_per_window: required_usize(
                "ULTRA_KV_GATEWAY_RATE_LIMIT_REQUESTS_PER_WINDOW",
            )?,
            rate_limit_window: Duration::from_millis(required_u64(
                "ULTRA_KV_GATEWAY_RATE_LIMIT_WINDOW_MS",
            )?),
            metrics_enabled: optional_bool("ULTRA_KV_METRICS_ENABLED", false)?,
            routes: UltraKvClientConfig::from_env()?,
        };
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> KvResult<()> {
        self.bind_addr
            .parse::<std::net::SocketAddr>()
            .map_err(|error| {
                KvError::Message(format!(
                    "ULTRA_KV_UNIFIED_ENDPOINT must be a socket address: {error}"
                ))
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
        validate_gateway_identities(&self.auth_identities)?;
        if self.auth_required && self.auth_token.is_none() && self.auth_identities.is_empty() {
            return Err(KvError::InvalidConfig(
                "gateway auth requires either ULTRA_KV_GATEWAY_AUTH_TOKEN or ULTRA_KV_GATEWAY_IDENTITIES_JSON",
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

#[derive(Debug, Deserialize)]
struct GatewayIdentityJson {
    id: String,
    token: String,
    #[serde(default)]
    allowed_commands: Vec<String>,
    #[serde(default)]
    key_prefixes: Vec<String>,
    #[serde(default)]
    rate_limit_requests_per_window: usize,
    #[serde(default)]
    rate_limit_window_ms: u64,
}

fn gateway_identities_from_env() -> KvResult<Vec<GatewayIdentityConfig>> {
    let Some(json) = optional_env("ULTRA_KV_GATEWAY_IDENTITIES_JSON")? else {
        return Ok(Vec::new());
    };
    let identities: Vec<GatewayIdentityJson> = serde_json::from_str(&json)
        .map_err(|error| KvError::Message(format!("invalid gateway identities JSON: {error}")))?;
    identities
        .into_iter()
        .map(gateway_identity_from_json)
        .collect()
}

fn gateway_identity_from_json(identity: GatewayIdentityJson) -> KvResult<GatewayIdentityConfig> {
    let mut allowed_commands = GatewayCommandSet::empty();
    if identity.allowed_commands.is_empty() {
        allowed_commands = GatewayCommandSet::all();
    } else {
        for command in identity.allowed_commands {
            allowed_commands.insert_name(&command)?;
        }
    }
    let key_prefixes = identity
        .key_prefixes
        .into_iter()
        .map(|prefix| prefix.into_bytes())
        .collect();
    let rate_limit_window = if identity.rate_limit_window_ms == 0 {
        Duration::from_secs(1)
    } else {
        Duration::from_millis(identity.rate_limit_window_ms)
    };
    Ok(GatewayIdentityConfig {
        id: identity.id,
        token: identity.token,
        allowed_commands,
        key_prefixes,
        rate_limit_requests_per_window: identity.rate_limit_requests_per_window,
        rate_limit_window,
    })
}

fn validate_gateway_identities(identities: &[GatewayIdentityConfig]) -> KvResult<()> {
    let mut ids = HashSet::with_capacity(identities.len());
    for identity in identities {
        if identity.id.trim().is_empty() {
            return Err(KvError::InvalidConfig(
                "gateway identity id must not be empty",
            ));
        }
        if !ids.insert(identity.id.as_str()) {
            return Err(KvError::Message(format!(
                "duplicate gateway identity `{}`",
                identity.id
            )));
        }
        validate_gateway_token(&identity.token)?;
        if identity.allowed_commands.bits == 0 {
            return Err(KvError::InvalidConfig(
                "gateway identity must allow at least one command",
            ));
        }
        if identity.rate_limit_requests_per_window > 0 && identity.rate_limit_window.is_zero() {
            return Err(KvError::InvalidConfig(
                "gateway identity rate-limit window must be greater than zero",
            ));
        }
        for prefix in &identity.key_prefixes {
            if prefix.is_empty() {
                return Err(KvError::InvalidConfig(
                    "gateway identity key prefixes must not be empty",
                ));
            }
        }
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
struct GatewayIdentityRuntime {
    id: Arc<str>,
    token: Arc<str>,
    allowed_commands: GatewayCommandSet,
    key_prefixes: Arc<[Vec<u8>]>,
    rate_limiter: Option<Arc<StdMutex<GatewayRateLimiter>>>,
}

#[derive(Clone)]
struct GatewayAuthenticatedIdentity {
    id: Arc<str>,
    allowed_commands: GatewayCommandSet,
    key_prefixes: Arc<[Vec<u8>]>,
    rate_limiter: Option<Arc<StdMutex<GatewayRateLimiter>>>,
}

impl GatewayIdentityRuntime {
    fn from_config(config: &GatewayIdentityConfig, now: Instant) -> Self {
        let rate_limiter = (config.rate_limit_requests_per_window > 0).then(|| {
            Arc::new(StdMutex::new(GatewayRateLimiter::new(
                GatewayRateLimitConfig {
                    requests_per_window: config.rate_limit_requests_per_window,
                    window: config.rate_limit_window,
                },
                now,
            )))
        });
        Self {
            id: Arc::<str>::from(config.id.as_str()),
            token: Arc::<str>::from(config.token.as_str()),
            allowed_commands: config.allowed_commands,
            key_prefixes: Arc::from(config.key_prefixes.clone().into_boxed_slice()),
            rate_limiter,
        }
    }

    fn authenticated(&self) -> GatewayAuthenticatedIdentity {
        GatewayAuthenticatedIdentity {
            id: self.id.clone(),
            allowed_commands: self.allowed_commands,
            key_prefixes: self.key_prefixes.clone(),
            rate_limiter: self.rate_limiter.clone(),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GatewayMetricsSnapshot {
    pub accepted_connections: u64,
    pub completed_connections: u64,
    pub active_connections: u64,
    pub peak_connections: u64,
    pub rejected_connections: u64,
    pub tls_handshake_successes: u64,
    pub tls_handshake_failures: u64,
    pub plaintext_connections: u64,
    pub auth_successes: u64,
    pub auth_failures: u64,
    pub authorization_failures: u64,
    pub rate_limited_requests: u64,
    pub requests: u64,
    pub request_errors: u64,
    pub backend_errors: u64,
    pub protocol_errors: u64,
    pub target_requests: [u64; 5],
    pub target_errors: [u64; 5],
    pub latency_ns: PercentileSnapshot,
    pub target_latency_ns: [PercentileSnapshot; 5],
}

struct GatewayMetrics {
    accepted_connections: AtomicU64,
    completed_connections: AtomicU64,
    active_connections: AtomicU64,
    peak_connections: AtomicU64,
    rejected_connections: AtomicU64,
    tls_handshake_successes: AtomicU64,
    tls_handshake_failures: AtomicU64,
    plaintext_connections: AtomicU64,
    auth_successes: AtomicU64,
    auth_failures: AtomicU64,
    authorization_failures: AtomicU64,
    rate_limited_requests: AtomicU64,
    requests: AtomicU64,
    request_errors: AtomicU64,
    backend_errors: AtomicU64,
    protocol_errors: AtomicU64,
    target_requests: [AtomicU64; 5],
    target_errors: [AtomicU64; 5],
    latency_ns: AtomicHistogram,
    target_latency_ns: [AtomicHistogram; 5],
}

impl GatewayMetrics {
    fn new() -> Self {
        Self {
            accepted_connections: AtomicU64::new(0),
            completed_connections: AtomicU64::new(0),
            active_connections: AtomicU64::new(0),
            peak_connections: AtomicU64::new(0),
            rejected_connections: AtomicU64::new(0),
            tls_handshake_successes: AtomicU64::new(0),
            tls_handshake_failures: AtomicU64::new(0),
            plaintext_connections: AtomicU64::new(0),
            auth_successes: AtomicU64::new(0),
            auth_failures: AtomicU64::new(0),
            authorization_failures: AtomicU64::new(0),
            rate_limited_requests: AtomicU64::new(0),
            requests: AtomicU64::new(0),
            request_errors: AtomicU64::new(0),
            backend_errors: AtomicU64::new(0),
            protocol_errors: AtomicU64::new(0),
            target_requests: std::array::from_fn(|index| {
                debug_assert!(index < 5);
                AtomicU64::new(0)
            }),
            target_errors: std::array::from_fn(|index| {
                debug_assert!(index < 5);
                AtomicU64::new(0)
            }),
            latency_ns: AtomicHistogram::new(),
            target_latency_ns: std::array::from_fn(|index| {
                debug_assert!(index < 5);
                AtomicHistogram::new()
            }),
        }
    }

    fn inc_active(&self) {
        let active = self
            .active_connections
            .fetch_add(1, Ordering::Relaxed)
            .saturating_add(1);
        update_atomic_max(&self.peak_connections, active);
    }

    fn dec_active(&self) {
        match self
            .active_connections
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
                Some(value.saturating_sub(1))
            }) {
            Ok(previous) => debug_assert!(previous > 0),
            Err(current) => debug_assert_eq!(current, 0),
        }
    }

    fn snapshot(&self) -> GatewayMetricsSnapshot {
        GatewayMetricsSnapshot {
            accepted_connections: self.accepted_connections.load(Ordering::Relaxed),
            completed_connections: self.completed_connections.load(Ordering::Relaxed),
            active_connections: self.active_connections.load(Ordering::Relaxed),
            peak_connections: self.peak_connections.load(Ordering::Relaxed),
            rejected_connections: self.rejected_connections.load(Ordering::Relaxed),
            tls_handshake_successes: self.tls_handshake_successes.load(Ordering::Relaxed),
            tls_handshake_failures: self.tls_handshake_failures.load(Ordering::Relaxed),
            plaintext_connections: self.plaintext_connections.load(Ordering::Relaxed),
            auth_successes: self.auth_successes.load(Ordering::Relaxed),
            auth_failures: self.auth_failures.load(Ordering::Relaxed),
            authorization_failures: self.authorization_failures.load(Ordering::Relaxed),
            rate_limited_requests: self.rate_limited_requests.load(Ordering::Relaxed),
            requests: self.requests.load(Ordering::Relaxed),
            request_errors: self.request_errors.load(Ordering::Relaxed),
            backend_errors: self.backend_errors.load(Ordering::Relaxed),
            protocol_errors: self.protocol_errors.load(Ordering::Relaxed),
            target_requests: std::array::from_fn(|index| {
                self.target_requests[index].load(Ordering::Relaxed)
            }),
            target_errors: std::array::from_fn(|index| {
                self.target_errors[index].load(Ordering::Relaxed)
            }),
            latency_ns: self.latency_ns.snapshot(),
            target_latency_ns: std::array::from_fn(|index| {
                self.target_latency_ns[index].snapshot()
            }),
        }
    }
}

#[derive(Clone, Default)]
pub struct GatewayTelemetry {
    metrics: Option<Arc<GatewayMetrics>>,
}

impl GatewayTelemetry {
    pub fn snapshot(&self) -> GatewayMetricsSnapshot {
        self.metrics
            .as_deref()
            .map_or_else(GatewayMetricsSnapshot::default, GatewayMetrics::snapshot)
    }

    fn enabled(enabled: bool) -> Self {
        Self {
            metrics: enabled.then(|| Arc::new(GatewayMetrics::new())),
        }
    }

    fn record_accepted_connection(&self) {
        if let Some(metrics) = self.metrics.as_deref() {
            metrics.accepted_connections.fetch_add(1, Ordering::Relaxed);
            metrics.inc_active();
        }
    }

    fn record_completed_connection(&self) {
        if let Some(metrics) = self.metrics.as_deref() {
            metrics
                .completed_connections
                .fetch_add(1, Ordering::Relaxed);
            metrics.dec_active();
        }
    }

    fn record_rejected_connection(&self) {
        if let Some(metrics) = self.metrics.as_deref() {
            metrics.rejected_connections.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn record_plaintext_connection(&self) {
        if let Some(metrics) = self.metrics.as_deref() {
            metrics
                .plaintext_connections
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    fn record_tls_handshake_success(&self) {
        if let Some(metrics) = self.metrics.as_deref() {
            metrics
                .tls_handshake_successes
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    fn record_tls_handshake_failure(&self) {
        if let Some(metrics) = self.metrics.as_deref() {
            metrics
                .tls_handshake_failures
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    fn record_auth_success(&self) {
        if let Some(metrics) = self.metrics.as_deref() {
            metrics.auth_successes.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn record_auth_failure(&self) {
        if let Some(metrics) = self.metrics.as_deref() {
            metrics.auth_failures.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn record_authorization_failure(&self) {
        if let Some(metrics) = self.metrics.as_deref() {
            metrics
                .authorization_failures
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    fn record_rate_limited(&self) {
        if let Some(metrics) = self.metrics.as_deref() {
            metrics
                .rate_limited_requests
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    fn record_protocol_error(&self) {
        if let Some(metrics) = self.metrics.as_deref() {
            metrics.protocol_errors.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn record_backend_error(&self, target: EngineTarget) {
        if let Some(metrics) = self.metrics.as_deref() {
            let index = gateway_target_index(target);
            metrics.backend_errors.fetch_add(1, Ordering::Relaxed);
            metrics.target_errors[index].fetch_add(1, Ordering::Relaxed);
        }
    }

    fn record_request(&self, target: Option<EngineTarget>, elapsed: Duration, failed: bool) {
        if let Some(metrics) = self.metrics.as_deref() {
            metrics.requests.fetch_add(1, Ordering::Relaxed);
            if failed {
                metrics.request_errors.fetch_add(1, Ordering::Relaxed);
            }
            if let Some(target) = target {
                let index = gateway_target_index(target);
                metrics.target_requests[index].fetch_add(1, Ordering::Relaxed);
                if failed {
                    metrics.target_errors[index].fetch_add(1, Ordering::Relaxed);
                }
                metrics.target_latency_ns[index].observe(duration_ns(elapsed));
            }
            metrics.latency_ns.observe(duration_ns(elapsed));
        }
    }
}

fn update_atomic_max(max: &AtomicU64, value: u64) {
    let mut current = max.load(Ordering::Relaxed);
    while value > current {
        match max.compare_exchange_weak(current, value, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(previous) => {
                debug_assert!(previous <= value);
                break;
            }
            Err(observed) => current = observed,
        }
    }
}

fn duration_ns(duration: Duration) -> u64 {
    duration.as_nanos().min(u128::from(u64::MAX)) as u64
}

fn gateway_target_index(target: EngineTarget) -> usize {
    match target {
        EngineTarget::Hot => 0,
        EngineTarget::SharedNothing => 1,
        EngineTarget::Warm => 2,
        EngineTarget::Cold => 3,
        EngineTarget::Persistent => 4,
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
            Err(elapsed) => {
                warn!(error = %elapsed, "gateway target pool is saturated");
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
    telemetry: GatewayTelemetry,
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
        let telemetry = GatewayTelemetry::enabled(config.metrics_enabled);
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
            telemetry,
        })
    }

    pub fn local_addr(&self) -> io::Result<std::net::SocketAddr> {
        self.listener.local_addr()
    }

    pub fn telemetry(&self) -> GatewayTelemetry {
        self.telemetry.clone()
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
        let identities: Arc<[GatewayIdentityRuntime]> = Arc::from(
            self.config
                .auth_identities
                .iter()
                .map(|identity| GatewayIdentityRuntime::from_config(identity, Instant::now()))
                .collect::<Vec<_>>()
                .into_boxed_slice(),
        );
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
                            self.telemetry.record_rejected_connection();
                            drop(stream);
                            continue;
                        }
                    };
                    self.telemetry.record_accepted_connection();
                    let context = GatewayConnectionContext {
                        pools: self.pools.clone(),
                        max_frame_bytes: self.config.max_frame_bytes,
                        idle_timeout: self.config.idle_timeout,
                        io_timeout: self.config.io_timeout,
                        shutdown: connection_shutdown.clone(),
                        auth_required: self.config.auth_required,
                        auth_token: auth_token.clone(),
                        identities: identities.clone(),
                        rate_limit,
                        telemetry: self.telemetry.clone(),
                    };
                    if let Some(tls_acceptor) = self.tls_acceptor.clone() {
                        connections.spawn(run_gateway_tls_connection(
                            stream,
                            tls_acceptor,
                            context,
                            permit,
                        ));
                    } else {
                        self.telemetry.record_plaintext_connection();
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
    let certs = CertificateDer::pem_reader_iter(&mut reader)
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
    match PrivateKeyDer::from_pem_reader(&mut reader) {
        Ok(key) => Ok(key),
        Err(PemError::NoItemsFound) => Err(KvError::Message(format!(
            "gateway TLS key {} contains no private key",
            path.display()
        ))),
        Err(error) => Err(KvError::Message(format!(
            "read gateway TLS key {}: {error}",
            path.display()
        ))),
    }
}

struct GatewayConnectionContext {
    pools: GatewayPools,
    max_frame_bytes: usize,
    idle_timeout: Duration,
    io_timeout: Duration,
    shutdown: CancellationToken,
    auth_required: bool,
    auth_token: Option<Arc<str>>,
    identities: Arc<[GatewayIdentityRuntime]>,
    rate_limit: GatewayRateLimitConfig,
    telemetry: GatewayTelemetry,
}

struct GatewayConnectionState {
    authenticated: bool,
    identity: Option<GatewayAuthenticatedIdentity>,
    rate_limiter: GatewayRateLimiter,
}

impl GatewayConnectionState {
    fn new(context: &GatewayConnectionContext) -> Self {
        Self {
            authenticated: !context.auth_required,
            identity: None,
            rate_limiter: GatewayRateLimiter::new(context.rate_limit, Instant::now()),
        }
    }
}

struct GatewayConnectionGuard {
    telemetry: GatewayTelemetry,
    connection_permit: Option<OwnedSemaphorePermit>,
}

impl GatewayConnectionGuard {
    fn new(telemetry: GatewayTelemetry, connection_permit: OwnedSemaphorePermit) -> Self {
        Self {
            telemetry,
            connection_permit: Some(connection_permit),
        }
    }
}

impl Drop for GatewayConnectionGuard {
    fn drop(&mut self) {
        self.telemetry.record_completed_connection();
        drop(self.connection_permit.take());
    }
}

async fn run_gateway_tls_connection(
    stream: TcpStream,
    tls_acceptor: TlsAcceptor,
    context: GatewayConnectionContext,
    connection_permit: OwnedSemaphorePermit,
) -> io::Result<()> {
    let io_timeout = context.io_timeout;
    let stream = match timeout(io_timeout, tls_acceptor.accept(stream)).await {
        Ok(Ok(stream)) => {
            context.telemetry.record_tls_handshake_success();
            stream
        }
        Ok(Err(error)) => {
            context.telemetry.record_tls_handshake_failure();
            context.telemetry.record_completed_connection();
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("gateway TLS handshake failed: {error}"),
            ));
        }
        Err(elapsed) => {
            context.telemetry.record_tls_handshake_failure();
            context.telemetry.record_completed_connection();
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!("gateway TLS handshake timed out: {elapsed}"),
            ));
        }
    };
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
    let connection_guard =
        GatewayConnectionGuard::new(context.telemetry.clone(), connection_permit);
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
        let started = Instant::now();
        let process_result =
            process_gateway_frame(header, payload, &context, &mut state, &mut write_buffer).await;
        let failed = process_result.is_err();
        context
            .telemetry
            .record_request(header.target, started.elapsed(), failed);
        let close_after_response = process_result.map_err(|error| {
            context.telemetry.record_protocol_error();
            io::Error::other(error)
        })?;
        read_buffer.advance(header.frame_len);
        timeout(context.io_timeout, stream.write_all(&write_buffer))
            .await
            .map_err(|elapsed| {
                io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!("gateway write timed out: {elapsed}"),
                )
            })??;
        if close_after_response {
            break;
        }
    }
    drop(connection_guard);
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
        context.telemetry.record_rate_limited();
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
        V2Opcode::Auth => {
            if !context.auth_required {
                state.authenticated = true;
                context.telemetry.record_auth_success();
                append_v2_empty_response(output, V2Status::Ok)?;
                return Ok(false);
            }
            match authenticate_gateway_payload(payload, context) {
                Some(identity) => {
                    state.authenticated = true;
                    state.identity = identity;
                    context.telemetry.record_auth_success();
                    append_v2_empty_response(output, V2Status::Ok)?;
                    Ok(false)
                }
                None => {
                    context.telemetry.record_auth_failure();
                    append_gateway_error(
                        output,
                        EngineErrorCode::AUTHENTICATION,
                        "gateway authentication failed",
                    )?;
                    Ok(true)
                }
            }
        }
        opcode if !state.authenticated => {
            debug_assert_ne!(opcode, V2Opcode::Auth);
            context.telemetry.record_auth_failure();
            append_gateway_error(
                output,
                EngineErrorCode::AUTHENTICATION,
                "gateway authentication required",
            )?;
            Ok(false)
        }
        opcode => {
            if let Some(denial) = authorize_gateway_request(opcode, payload, state, context)? {
                append_gateway_error(output, denial.code, denial.message)?;
                return Ok(false);
            }
            let target = header
                .target
                .ok_or(KvError::Protocol("gateway v2 frame has no target"))?;
            if opcode == V2Opcode::Ready {
                require_empty_payload(payload)?;
                context
                    .pools
                    .for_target(target)
                    .execute_v2(V2Opcode::Ping, &[], output)
                    .await?;
            } else {
                context
                    .pools
                    .for_target(target)
                    .execute_v2(opcode, payload, output)
                    .await?;
            }
            if output_has_error_response(output) {
                context.telemetry.record_backend_error(target);
            }
            Ok(false)
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct GatewayRequestDenial {
    code: EngineErrorCode,
    message: &'static str,
}

fn authenticate_gateway_payload(
    payload: &[u8],
    context: &GatewayConnectionContext,
) -> Option<Option<GatewayAuthenticatedIdentity>> {
    if let Some(token) = context.auth_token.as_deref()
        && constant_time_eq(payload, token.as_bytes())
    {
        return Some(None);
    }
    let Ok(payload_text) = std::str::from_utf8(payload) else {
        return None;
    };
    let (identity_id, token) = payload_text.split_once(':')?;
    for identity in context.identities.iter() {
        if identity.id.as_ref() == identity_id
            && constant_time_eq(token.as_bytes(), identity.token.as_bytes())
        {
            return Some(Some(identity.authenticated()));
        }
    }
    None
}

fn authorize_gateway_request(
    opcode: V2Opcode,
    payload: &[u8],
    state: &GatewayConnectionState,
    context: &GatewayConnectionContext,
) -> KvResult<Option<GatewayRequestDenial>> {
    let Some(identity) = state.identity.as_ref() else {
        return Ok(None);
    };
    if !identity.allowed_commands.contains(opcode) {
        context.telemetry.record_authorization_failure();
        return Ok(Some(GatewayRequestDenial {
            code: EngineErrorCode::AUTHORIZATION,
            message: "gateway identity is not allowed to execute this command",
        }));
    }
    if !identity_key_prefix_allowed(identity, opcode, payload)? {
        context.telemetry.record_authorization_failure();
        return Ok(Some(GatewayRequestDenial {
            code: EngineErrorCode::AUTHORIZATION,
            message: "gateway identity is not allowed to access this key",
        }));
    }
    if let Some(rate_limiter) = &identity.rate_limiter {
        let mut limiter = match rate_limiter.lock() {
            Ok(limiter) => limiter,
            Err(poisoned) => {
                error!(
                    identity = %identity.id,
                    "gateway identity rate limiter mutex was poisoned; recovering ownership"
                );
                poisoned.into_inner()
            }
        };
        if !limiter.allow(Instant::now()) {
            context.telemetry.record_rate_limited();
            return Ok(Some(GatewayRequestDenial {
                code: EngineErrorCode::RATE_LIMITED,
                message: "gateway identity rate limit exceeded",
            }));
        }
    }
    Ok(None)
}

fn identity_key_prefix_allowed(
    identity: &GatewayAuthenticatedIdentity,
    opcode: V2Opcode,
    payload: &[u8],
) -> KvResult<bool> {
    if identity.key_prefixes.is_empty() {
        return Ok(true);
    }
    let key = match opcode {
        V2Opcode::Get | V2Opcode::Del | V2Opcode::Exists => Some(payload),
        V2Opcode::Set => Some(parse_v2_set_payload(payload)?.key),
        V2Opcode::Ping
        | V2Opcode::Stats
        | V2Opcode::DetailedStats
        | V2Opcode::Ready
        | V2Opcode::Auth
        | V2Opcode::Health
        | V2Opcode::ClusterPing
        | V2Opcode::ClusterForwardGet
        | V2Opcode::ClusterForwardSet
        | V2Opcode::ClusterForwardDel
        | V2Opcode::ClusterForwardExists
        | V2Opcode::ClusterShardMapSync
        | V2Opcode::ClusterJoin
        | V2Opcode::ClusterHeartbeat => None,
    };
    let Some(key) = key else {
        return Ok(true);
    };
    Ok(identity
        .key_prefixes
        .iter()
        .any(|prefix| key.starts_with(prefix)))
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

fn output_has_error_response(output: &[u8]) -> bool {
    matches!(
        try_decode_v2_response_header(output),
        Ok(Some(header)) if header.status == V2Status::Error && header.frame_len <= output.len()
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
            Ok(Ok(bytes_read)) => debug_assert!(bytes_read > 0),
            Ok(Err(error)) => return Err(error),
            Err(elapsed) => {
                let elapsed_message = elapsed.to_string();
                if elapsed_message.is_empty() {
                    warn!("gateway idle timeout elapsed without a diagnostic message");
                }
                return Ok(None);
            }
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
        | V2Opcode::ClusterHeartbeat => append_gateway_error(
            output,
            EngineErrorCode::UNSUPPORTED_OPERATION,
            "gateway control or cluster operation is not supported by backend pools",
        ),
    };
    match result {
        Ok(bytes_written) => {
            debug_assert!(bytes_written <= output.len());
            Ok(())
        }
        Err(error) => Err(error),
    }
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
    match error {
        KvError::RemoteEngine { .. } => false,
        KvError::InvalidRequest("") => false,
        KvError::InvalidRequest(request) => {
            debug_assert!(!request.is_empty());
            false
        }
        other => {
            debug_assert!(!matches!(other, KvError::RemoteEngine { .. }));
            true
        }
    }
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
    std::env::var(name).map_err(|error| KvError::Message(format!("{name} is required: {error}")))
}

fn required_usize(name: &'static str) -> KvResult<usize> {
    required_env(name)?
        .parse::<usize>()
        .map_err(|error| KvError::Message(format!("{name} must be usize: {error}")))
}

fn required_u64(name: &'static str) -> KvResult<u64> {
    required_env(name)?
        .parse::<u64>()
        .map_err(|error| KvError::Message(format!("{name} must be u64: {error}")))
}

fn required_bool(name: &'static str) -> KvResult<bool> {
    match required_env(name)?.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Ok(true),
        "false" | "0" | "no" | "off" => Ok(false),
        unknown => Err(KvError::Message(format!(
            "gateway boolean setting `{unknown}` is invalid"
        ))),
    }
}

fn optional_bool(name: &'static str, default: bool) -> KvResult<bool> {
    match optional_env(name)? {
        Some(value) => match value.trim().to_ascii_lowercase().as_str() {
            "true" | "1" | "yes" | "on" => Ok(true),
            "false" | "0" | "no" | "off" => Ok(false),
            unknown => Err(KvError::Message(format!(
                "{name} has invalid boolean value `{unknown}`"
            ))),
        },
        None => Ok(default),
    }
}

fn optional_env(name: &'static str) -> KvResult<Option<String>> {
    match std::env::var(name) {
        Ok(value) if !value.trim().is_empty() => Ok(Some(value)),
        Ok(value) => {
            debug_assert!(value.trim().is_empty());
            Ok(None)
        }
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(std::env::VarError::NotUnicode(value)) => Err(KvError::Message(format!(
            "gateway environment setting must be valid UTF-8: {value:?}"
        ))),
    }
}

fn optional_path_env(name: &'static str) -> KvResult<Option<PathBuf>> {
    optional_env(name).map(|value| value.map(PathBuf::from))
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use bytes::{Buf, BytesMut};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::{Semaphore, oneshot};
    use tokio_rustls::TlsConnector;
    use tokio_rustls::rustls::pki_types::ServerName;
    use tokio_rustls::rustls::{ClientConfig, RootCertStore};
    use tokio_util::sync::CancellationToken;

    use super::{
        GatewayCommandSet, GatewayConnectionContext, GatewayConnectionState, GatewayIdentityConfig,
        GatewayIdentityJson, GatewayIdentityRuntime, GatewayPool, GatewayPools,
        GatewayRateLimitConfig, GatewayRateLimiter, GatewayRoute, GatewayTelemetry, GatewayTlsMode,
        UnifiedGatewayConfig, constant_time_eq, gateway_identity_from_json, gateway_target_index,
        load_gateway_tls_acceptor, process_gateway_frame, validate_gateway_identities,
    };
    use crate::infrastructure::protocol::{
        V2_DIRECT_REQUEST_HEADER_BYTES, V2_GATEWAY_REQUEST_HEADER_BYTES, V2_RESPONSE_HEADER_BYTES,
        V2Opcode, V2RequestMode, V2Status, append_v2_set_payload, try_decode_v2_request_header,
        try_decode_v2_response_header,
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
            auth_identities: Vec::new(),
            rate_limit_requests_per_window: 0,
            rate_limit_window: Duration::from_secs(1),
            metrics_enabled: false,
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

    fn write_tls_fixture(
        cert_pem: &str,
        key_pem: &str,
    ) -> Result<(tempfile::TempDir, PathBuf, PathBuf), Box<dyn std::error::Error>> {
        let tempdir = tempfile::tempdir()?;
        let cert_path = tempdir.path().join("gateway.crt");
        let key_path = tempdir.path().join("gateway.key");
        std::fs::write(&cert_path, cert_pem.as_bytes())?;
        std::fs::write(&key_path, key_pem.as_bytes())?;
        Ok((tempdir, cert_path, key_path))
    }

    fn tls_config_with_files(cert_path: PathBuf, key_path: PathBuf) -> UnifiedGatewayConfig {
        let mut config = gateway_config();
        config.tls_mode = GatewayTlsMode::Native;
        config.tls_cert_file = Some(cert_path);
        config.tls_key_file = Some(key_path);
        config
    }

    #[tokio::test]
    async fn native_gateway_tls_acceptor_completes_a_real_handshake()
    -> Result<(), Box<dyn std::error::Error>> {
        let certified = rcgen::generate_simple_self_signed(vec!["localhost".to_string()])?;
        let cert_pem = certified.cert.pem();
        let key_pem = certified.key_pair.serialize_pem();
        let (tls_tempdir, cert_path, key_path) = write_tls_fixture(&cert_pem, &key_pem)?;
        debug_assert!(tls_tempdir.path().exists());
        let config = tls_config_with_files(cert_path, key_path);
        let acceptor = load_gateway_tls_acceptor(&config)?;

        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let server = tokio::spawn(async move {
            let (stream, peer_addr) = listener.accept().await?;
            debug_assert!(peer_addr.port() > 0);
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
    fn native_gateway_tls_rejects_malformed_certificate_and_key()
    -> Result<(), Box<dyn std::error::Error>> {
        let certified = rcgen::generate_simple_self_signed(vec!["localhost".to_string()])?;
        let cert_pem = certified.cert.pem();
        let key_pem = certified.key_pair.serialize_pem();

        let (bad_cert_tempdir, bad_cert_path, valid_key_path) =
            write_tls_fixture("not a certificate", &key_pem)?;
        debug_assert!(bad_cert_tempdir.path().exists());
        let bad_cert_config = tls_config_with_files(bad_cert_path, valid_key_path);
        assert!(load_gateway_tls_acceptor(&bad_cert_config).is_err());

        let (bad_key_tempdir, valid_cert_path, bad_key_path) =
            write_tls_fixture(&cert_pem, "not a private key")?;
        debug_assert!(bad_key_tempdir.path().exists());
        let bad_key_config = tls_config_with_files(valid_cert_path, bad_key_path);
        assert!(load_gateway_tls_acceptor(&bad_key_config).is_err());
        Ok(())
    }

    #[test]
    fn native_gateway_tls_rejects_mismatched_certificate_and_key()
    -> Result<(), Box<dyn std::error::Error>> {
        let certificate = rcgen::generate_simple_self_signed(vec!["localhost".to_string()])?;
        let other_certificate = rcgen::generate_simple_self_signed(vec!["localhost".to_string()])?;
        let (tls_tempdir, cert_path, key_path) = write_tls_fixture(
            &certificate.cert.pem(),
            &other_certificate.key_pair.serialize_pem(),
        )?;
        debug_assert!(tls_tempdir.path().exists());
        let config = tls_config_with_files(cert_path, key_path);
        assert!(load_gateway_tls_acceptor(&config).is_err());
        Ok(())
    }

    #[tokio::test]
    async fn plaintext_client_fails_against_native_tls_transport()
    -> Result<(), Box<dyn std::error::Error>> {
        let certified = rcgen::generate_simple_self_signed(vec!["localhost".to_string()])?;
        let (tls_tempdir, cert_path, key_path) =
            write_tls_fixture(&certified.cert.pem(), &certified.key_pair.serialize_pem())?;
        debug_assert!(tls_tempdir.path().exists());
        let acceptor = load_gateway_tls_acceptor(&tls_config_with_files(cert_path, key_path))?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let server = tokio::spawn(async move {
            let (stream, peer_addr) = listener.accept().await?;
            debug_assert!(peer_addr.port() > 0);
            acceptor.accept(stream).await.map(|stream| {
                drop(stream);
            })
        });
        let mut client = TcpStream::connect(addr).await?;
        client.write_all(b"plain").await?;
        let server_result = server.await?;
        assert!(server_result.is_err());
        Ok(())
    }

    #[tokio::test]
    async fn tls_client_fails_against_plaintext_gateway_transport()
    -> Result<(), Box<dyn std::error::Error>> {
        let certified = rcgen::generate_simple_self_signed(vec!["localhost".to_string()])?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let server = tokio::spawn(async move {
            let (mut stream, peer_addr) = listener.accept().await?;
            debug_assert!(peer_addr.port() > 0);
            let mut first_byte = [0_u8; 1];
            let bytes_read = stream.read(&mut first_byte).await?;
            debug_assert!(bytes_read <= 1);
            Ok::<(), io::Error>(())
        });

        let mut roots = RootCertStore::empty();
        roots.add(certified.cert.der().clone())?;
        let client_config = ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let connector = TlsConnector::from(Arc::new(client_config));
        let stream = TcpStream::connect(addr).await?;
        let server_name = ServerName::try_from("localhost")?;
        assert!(connector.connect(server_name, stream).await.is_err());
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

    fn empty_gateway_pool() -> GatewayPool {
        GatewayPool {
            slots: Arc::new(Vec::new()),
            available: Arc::new(std::sync::Mutex::new(Vec::new())),
            permits: Arc::new(Semaphore::new(0)),
            acquire_timeout: Duration::from_millis(1),
        }
    }

    fn isolated_gateway_context(
        identities: Vec<GatewayIdentityConfig>,
        telemetry: GatewayTelemetry,
    ) -> GatewayConnectionContext {
        let identity_runtime: Arc<[GatewayIdentityRuntime]> = Arc::from(
            identities
                .iter()
                .map(|identity| GatewayIdentityRuntime::from_config(identity, Instant::now()))
                .collect::<Vec<_>>()
                .into_boxed_slice(),
        );
        GatewayConnectionContext {
            pools: GatewayPools {
                hot: empty_gateway_pool(),
                shared_nothing: empty_gateway_pool(),
                warm: empty_gateway_pool(),
                cold: empty_gateway_pool(),
                persistent: empty_gateway_pool(),
            },
            max_frame_bytes: 1024,
            idle_timeout: Duration::from_secs(1),
            io_timeout: Duration::from_secs(1),
            shutdown: CancellationToken::new(),
            auth_required: true,
            auth_token: None,
            identities: identity_runtime,
            rate_limit: GatewayRateLimitConfig::disabled(),
            telemetry,
        }
    }

    fn read_only_identity() -> GatewayIdentityConfig {
        GatewayIdentityConfig {
            id: String::from("reader"),
            token: String::from("01234567890123456789012345678901"),
            allowed_commands: {
                let mut commands = GatewayCommandSet::empty();
                commands.insert_name("get").expect("valid get command");
                commands
            },
            key_prefixes: vec![b"tenant:".to_vec()],
            rate_limit_requests_per_window: 0,
            rate_limit_window: Duration::from_secs(1),
        }
    }

    #[test]
    fn gateway_identity_json_parses_commands_prefixes_and_limits()
    -> Result<(), Box<dyn std::error::Error>> {
        let json = r#"[{
            "id":"writer",
            "token":"01234567890123456789012345678901",
            "allowed_commands":["get","set","delete"],
            "key_prefixes":["tenant:"],
            "rate_limit_requests_per_window":7,
            "rate_limit_window_ms":250
        }]"#;
        let parsed: Vec<GatewayIdentityJson> = serde_json::from_str(json)?;
        let identity = gateway_identity_from_json(parsed.into_iter().next().expect("identity"))?;
        assert_eq!(identity.id, "writer");
        assert!(identity.allowed_commands.contains(V2Opcode::Get));
        assert!(identity.allowed_commands.contains(V2Opcode::Set));
        assert!(identity.allowed_commands.contains(V2Opcode::Del));
        assert!(!identity.allowed_commands.contains(V2Opcode::Stats));
        assert_eq!(identity.key_prefixes, vec![b"tenant:".to_vec()]);
        assert_eq!(identity.rate_limit_requests_per_window, 7);
        assert_eq!(identity.rate_limit_window, Duration::from_millis(250));
        validate_gateway_identities(&[identity])?;
        Ok(())
    }

    #[tokio::test]
    async fn gateway_identity_acl_rejects_disallowed_command_and_key_prefix()
    -> Result<(), Box<dyn std::error::Error>> {
        let telemetry = GatewayTelemetry::enabled(true);
        let context = isolated_gateway_context(vec![read_only_identity()], telemetry.clone());
        let mut state = GatewayConnectionState::new(&context);
        let mut output = BytesMut::new();
        process_gateway_frame(
            crate::infrastructure::protocol::V2RequestHeader {
                opcode: V2Opcode::Auth,
                target: Some(EngineTarget::Hot),
                payload_len: 39,
                frame_len: V2_GATEWAY_REQUEST_HEADER_BYTES + 39,
            },
            b"reader:01234567890123456789012345678901",
            &context,
            &mut state,
            &mut output,
        )
        .await?;
        assert_eq!(decode_response(&output)?.0, V2Status::Ok);

        let mut set_payload = BytesMut::new();
        append_v2_set_payload(&mut set_payload, b"tenant:key", b"value", None)?;
        output.clear();
        process_gateway_frame(
            crate::infrastructure::protocol::V2RequestHeader {
                opcode: V2Opcode::Set,
                target: Some(EngineTarget::Hot),
                payload_len: set_payload.len(),
                frame_len: V2_GATEWAY_REQUEST_HEADER_BYTES + set_payload.len(),
            },
            &set_payload,
            &context,
            &mut state,
            &mut output,
        )
        .await?;
        let (status, payload) = decode_response(&output)?;
        assert_eq!(status, V2Status::Error);
        assert!(matches!(
            decode_v2_error_payload(payload),
            Ok(KvError::RemoteEngine { code, ref message })
                if code == EngineErrorCode::AUTHORIZATION.as_u16()
                    && message == "gateway identity is not allowed to execute this command"
        ));

        output.clear();
        process_gateway_frame(
            crate::infrastructure::protocol::V2RequestHeader {
                opcode: V2Opcode::Get,
                target: Some(EngineTarget::Hot),
                payload_len: 9,
                frame_len: V2_GATEWAY_REQUEST_HEADER_BYTES + 9,
            },
            b"other:key",
            &context,
            &mut state,
            &mut output,
        )
        .await?;
        let (status, payload) = decode_response(&output)?;
        assert_eq!(status, V2Status::Error);
        assert!(matches!(
            decode_v2_error_payload(payload),
            Ok(KvError::RemoteEngine { code, ref message })
                if code == EngineErrorCode::AUTHORIZATION.as_u16()
                    && message == "gateway identity is not allowed to access this key"
        ));
        let snapshot = telemetry.snapshot();
        assert_eq!(snapshot.auth_successes, 1);
        assert_eq!(snapshot.authorization_failures, 2);
        Ok(())
    }

    #[tokio::test]
    async fn gateway_identity_rate_limit_is_shared_after_authentication()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut identity = read_only_identity();
        identity.rate_limit_requests_per_window = 1;
        identity.rate_limit_window = Duration::from_secs(10);
        let telemetry = GatewayTelemetry::enabled(true);
        let context = isolated_gateway_context(vec![identity], telemetry.clone());
        let mut state = GatewayConnectionState::new(&context);
        let mut output = BytesMut::new();
        process_gateway_frame(
            crate::infrastructure::protocol::V2RequestHeader {
                opcode: V2Opcode::Auth,
                target: Some(EngineTarget::Hot),
                payload_len: 39,
                frame_len: V2_GATEWAY_REQUEST_HEADER_BYTES + 39,
            },
            b"reader:01234567890123456789012345678901",
            &context,
            &mut state,
            &mut output,
        )
        .await?;
        output.clear();
        process_gateway_frame(
            crate::infrastructure::protocol::V2RequestHeader {
                opcode: V2Opcode::Get,
                target: Some(EngineTarget::Hot),
                payload_len: 10,
                frame_len: V2_GATEWAY_REQUEST_HEADER_BYTES + 10,
            },
            b"tenant:key",
            &context,
            &mut state,
            &mut output,
        )
        .await?;
        assert_eq!(decode_response(&output)?.0, V2Status::Error);

        output.clear();
        process_gateway_frame(
            crate::infrastructure::protocol::V2RequestHeader {
                opcode: V2Opcode::Get,
                target: Some(EngineTarget::Hot),
                payload_len: 10,
                frame_len: V2_GATEWAY_REQUEST_HEADER_BYTES + 10,
            },
            b"tenant:key",
            &context,
            &mut state,
            &mut output,
        )
        .await?;
        let (status, payload) = decode_response(&output)?;
        assert_eq!(status, V2Status::Error);
        assert!(matches!(
            decode_v2_error_payload(payload),
            Ok(KvError::RemoteEngine { code, ref message })
                if code == EngineErrorCode::RATE_LIMITED.as_u16()
                    && message == "gateway identity rate limit exceeded"
        ));
        assert_eq!(telemetry.snapshot().rate_limited_requests, 1);
        Ok(())
    }

    #[test]
    fn gateway_telemetry_records_security_and_target_categories() {
        let telemetry = GatewayTelemetry::enabled(true);
        telemetry.record_accepted_connection();
        telemetry.record_plaintext_connection();
        telemetry.record_tls_handshake_success();
        telemetry.record_tls_handshake_failure();
        telemetry.record_auth_success();
        telemetry.record_auth_failure();
        telemetry.record_authorization_failure();
        telemetry.record_rate_limited();
        telemetry.record_request(Some(EngineTarget::Hot), Duration::from_micros(250), false);
        telemetry.record_backend_error(EngineTarget::Hot);
        telemetry.record_protocol_error();
        telemetry.record_completed_connection();

        let hot_index = gateway_target_index(EngineTarget::Hot);
        let snapshot = telemetry.snapshot();
        assert_eq!(snapshot.accepted_connections, 1);
        assert_eq!(snapshot.completed_connections, 1);
        assert_eq!(snapshot.active_connections, 0);
        assert_eq!(snapshot.peak_connections, 1);
        assert_eq!(snapshot.plaintext_connections, 1);
        assert_eq!(snapshot.tls_handshake_successes, 1);
        assert_eq!(snapshot.tls_handshake_failures, 1);
        assert_eq!(snapshot.auth_successes, 1);
        assert_eq!(snapshot.auth_failures, 1);
        assert_eq!(snapshot.authorization_failures, 1);
        assert_eq!(snapshot.rate_limited_requests, 1);
        assert_eq!(snapshot.requests, 1);
        assert_eq!(snapshot.request_errors, 0);
        assert_eq!(snapshot.backend_errors, 1);
        assert_eq!(snapshot.protocol_errors, 1);
        assert_eq!(snapshot.target_requests[hot_index], 1);
        assert_eq!(snapshot.target_errors[hot_index], 1);
        assert_eq!(snapshot.latency_ns.samples, 1);
        assert_eq!(snapshot.target_latency_ns[hot_index].samples, 1);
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
