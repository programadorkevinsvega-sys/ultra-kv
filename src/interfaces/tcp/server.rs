use std::array;
use std::future::Future;
use std::io::{self, IoSlice};
use std::net::SocketAddr;
#[cfg(target_os = "linux")]
use std::os::fd::AsRawFd;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::{Buf, BytesMut};
use futures_util::FutureExt;
use opentelemetry::metrics::{Counter, Histogram};
use opentelemetry::trace::TraceContextExt;
use opentelemetry::{KeyValue, global};
#[cfg(target_os = "linux")]
use socket2::{Domain, Protocol, Socket, Type};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::{JoinError, JoinSet};
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, debug, error, info, info_span, warn};
use tracing_opentelemetry::OpenTelemetrySpanExt;

use crate::application::engine::{EngineValue, KvEngine};
use crate::application::use_cases::EngineStats;
use crate::domain::entities::storage::StorageClass;
use crate::infrastructure::protocol::{
    MAX_PROTOCOL_FRAME_BYTES, V2_DIRECT_REQUEST_HEADER_BYTES, V2_MAX_PIPELINE_BYTES,
    V2_MAX_PIPELINE_OPS, V2_RESPONSE_HEADER_BYTES, V2Opcode, V2RequestHeader, V2RequestMode,
    V2Status, append_v2_response_header, parse_v2_set_payload, try_decode_v2_request_header,
};
use crate::interfaces::dto::messages::DetailedEngineStats;
use crate::interfaces::dto::v2_wire::{
    append_v2_detailed_stats_response, append_v2_empty_response, append_v2_error_response,
    append_v2_stats_response,
};
use crate::shared::atomic::AlignedAtomicU64;
use crate::shared::engine_target::EngineTarget;
use crate::shared::error::{KvError, KvResult};
use crate::shared::metrics::{AtomicHistogram, PercentileSnapshot};
use crate::shared::network::TCP_BUSY_POLL_MAX_MICROS;

#[cfg(target_os = "linux")]
const LINUX_BUSY_POLL_SYSCTL: &str = "/proc/sys/net/core/busy_poll";
const V2_BATCH_TIME_CHECK_INTERVAL: usize = 32;
#[cfg(unix)]
const V2_MAX_WRITE_IO_SLICES: usize = 1_024;
#[cfg(not(unix))]
const V2_MAX_WRITE_IO_SLICES: usize = 64;

pub const TCP_OPERATIONS: [&str; 8] = [
    "ping",
    "get",
    "set",
    "del",
    "exists",
    "set_policy",
    "stats",
    "detailed_stats",
];
pub const TCP_REQUEST_DURATION_BUCKETS_SECONDS: [f64; 14] = [
    0.000_05, 0.000_1, 0.000_25, 0.000_5, 0.001, 0.002_5, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5,
    1.0,
];
#[derive(Debug, Clone, Copy)]
pub struct TcpServerConfig {
    pub listener_count: usize,
    pub max_connections: usize,
    pub max_frame_bytes: usize,
    pub idle_timeout: Duration,
    pub io_timeout: Duration,
    pub shutdown_grace: Duration,
    pub v2_pipeline_max_ops: usize,
    pub v2_pipeline_max_bytes: usize,
    pub v2_pipeline_max_duration: Duration,
    pub busy_poll_duration: Duration,
    pub metrics_enabled: bool,
    pub external_telemetry_enabled: bool,
}

impl Default for TcpServerConfig {
    fn default() -> Self {
        Self {
            listener_count: 1,
            max_connections: 1_024,
            max_frame_bytes: MAX_PROTOCOL_FRAME_BYTES,
            idle_timeout: Duration::from_secs(30),
            io_timeout: Duration::from_secs(5),
            shutdown_grace: Duration::from_secs(10),
            v2_pipeline_max_ops: 64,
            v2_pipeline_max_bytes: 16 * 1024 * 1024,
            v2_pipeline_max_duration: Duration::from_millis(1),
            busy_poll_duration: Duration::ZERO,
            metrics_enabled: false,
            external_telemetry_enabled: false,
        }
    }
}

impl TcpServerConfig {
    pub fn validate(self) -> io::Result<Self> {
        if self.listener_count == 0 || self.listener_count > 1_024 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "listener_count must be between 1 and 1024",
            ));
        }
        if self.max_connections == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "max_connections must be > 0",
            ));
        }
        if self.max_frame_bytes == 0 || self.max_frame_bytes > MAX_PROTOCOL_FRAME_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "max_frame_bytes must be within the protocol limit",
            ));
        }
        if self.idle_timeout.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "idle_timeout must be > 0",
            ));
        }
        if self.io_timeout.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "io_timeout must be > 0",
            ));
        }
        if self.shutdown_grace.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "shutdown_grace must be > 0",
            ));
        }
        if self.v2_pipeline_max_ops == 0 || self.v2_pipeline_max_ops > V2_MAX_PIPELINE_OPS {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "v2_pipeline_max_ops must be between 1 and 4096",
            ));
        }
        if self.v2_pipeline_max_bytes < self.max_frame_bytes {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "v2_pipeline_max_bytes must fit at least one maximum-sized frame",
            ));
        }
        if self.v2_pipeline_max_bytes > V2_MAX_PIPELINE_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "v2_pipeline_max_bytes exceeds the protocol pipeline limit",
            ));
        }
        if self.v2_pipeline_max_duration.is_zero()
            || self.v2_pipeline_max_duration > self.io_timeout
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "v2_pipeline_max_duration must be positive and not exceed io_timeout",
            ));
        }
        if self.busy_poll_duration > Duration::from_micros(TCP_BUSY_POLL_MAX_MICROS) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "busy_poll_duration must not exceed 1000000 microseconds",
            ));
        }
        #[cfg(not(target_os = "linux"))]
        if !self.busy_poll_duration.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "TCP busy polling is supported only on Linux",
            ));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TcpOperationStats {
    pub operation: &'static str,
    pub requests: u64,
    pub errors: u64,
    pub latency_ns: PercentileSnapshot,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TcpServerStats {
    pub accepted_connections: u64,
    pub rejected_connections: u64,
    pub active_connections: u64,
    pub peak_connections: u64,
    pub completed_connections: u64,
    pub requests: u64,
    pub request_errors: u64,
    pub protocol_errors: u64,
    pub timeouts: u64,
    pub bytes_received: u64,
    pub bytes_sent: u64,
    pub v2_batches: u64,
    pub v2_batch_errors: u64,
    pub v2_batch_operations: u64,
    pub v2_batch_operations_max: u64,
    pub v2_batch_bytes: u64,
    pub v2_batch_bytes_max: u64,
    pub request_latency_total_us: u64,
    pub request_latency_max_us: u64,
    pub operations: [TcpOperationStats; TCP_OPERATIONS.len()],
}

#[repr(align(64))]
struct TcpOperationMetrics {
    requests: AlignedAtomicU64,
    errors: AlignedAtomicU64,
    latency_ns: AtomicHistogram,
}

impl TcpOperationMetrics {
    fn new() -> Self {
        Self {
            requests: AlignedAtomicU64::new(0),
            errors: AlignedAtomicU64::new(0),
            latency_ns: AtomicHistogram::new(),
        }
    }

    fn observe(&self, latency_ns: u64, failed: bool) {
        self.requests.inc();
        if failed {
            self.errors.inc();
        }
        self.latency_ns.observe(latency_ns);
    }

    fn snapshot(&self, operation: &'static str) -> TcpOperationStats {
        TcpOperationStats {
            operation,
            requests: self.requests.get(),
            errors: self.errors.get(),
            latency_ns: self.latency_ns.snapshot(),
        }
    }
}

struct TcpOtelMetrics {
    requests: Counter<u64>,
    request_duration: Histogram<f64>,
    v2_batches: Counter<u64>,
    v2_batch_operations: Histogram<u64>,
    v2_batch_bytes: Histogram<u64>,
    v2_batch_success: [KeyValue; 1],
    v2_batch_error: [KeyValue; 1],
    operation_attributes: [TcpOtelOperationAttributes; TCP_OPERATIONS.len()],
}

struct TcpOtelOperationAttributes {
    duration: [KeyValue; 1],
    success: [KeyValue; 2],
    error: [KeyValue; 2],
}

impl TcpOtelMetrics {
    fn new() -> Self {
        let meter = global::meter("ultra-kv-tcp");
        Self {
            requests: meter
                .u64_counter("ultrakv_tcp_requests")
                .with_description("Completed UltraKV TCP requests")
                .build(),
            request_duration: meter
                .f64_histogram("ultrakv_tcp_request_duration")
                .with_description("End-to-end UltraKV TCP request duration")
                .with_unit("s")
                .with_boundaries(TCP_REQUEST_DURATION_BUCKETS_SECONDS.to_vec())
                .build(),
            v2_batches: meter
                .u64_counter("ultrakv_tcp_v2_batches")
                .with_description("Completed UltraKV protocol v2 response batches")
                .build(),
            v2_batch_operations: meter
                .u64_histogram("ultrakv_tcp_v2_batch_operations")
                .with_description("Operations included in each protocol v2 response batch")
                .build(),
            v2_batch_bytes: meter
                .u64_histogram("ultrakv_tcp_v2_batch_bytes")
                .with_description("Encoded payload bytes in each protocol v2 response batch")
                .with_unit("By")
                .build(),
            v2_batch_success: [KeyValue::new("result", "success")],
            v2_batch_error: [KeyValue::new("result", "error")],
            operation_attributes: array::from_fn(|index| {
                let operation = TCP_OPERATIONS[index];
                TcpOtelOperationAttributes {
                    duration: [KeyValue::new("operation", operation)],
                    success: [
                        KeyValue::new("operation", operation),
                        KeyValue::new("result", "success"),
                    ],
                    error: [
                        KeyValue::new("operation", operation),
                        KeyValue::new("result", "error"),
                    ],
                }
            }),
        }
    }

    fn observe_request(&self, operation_index: usize, elapsed: Duration, failed: bool) {
        let attributes = &self.operation_attributes[operation_index];
        let request_attributes = if failed {
            &attributes.error
        } else {
            &attributes.success
        };
        self.requests.add(1, request_attributes);
        self.request_duration
            .record(elapsed.as_secs_f64(), &attributes.duration);
    }

    fn observe_v2_batch(&self, operations: u64, bytes: u64, failed: bool) {
        let attributes = if failed {
            &self.v2_batch_error
        } else {
            &self.v2_batch_success
        };
        self.v2_batches.add(1, attributes);
        self.v2_batch_operations.record(operations, &[]);
        self.v2_batch_bytes.record(bytes, &[]);
    }
}

struct TcpServerMetrics {
    accepted_connections: AlignedAtomicU64,
    rejected_connections: AlignedAtomicU64,
    active_connections: AlignedAtomicU64,
    peak_connections: AlignedAtomicU64,
    completed_connections: AlignedAtomicU64,
    requests: AlignedAtomicU64,
    request_errors: AlignedAtomicU64,
    protocol_errors: AlignedAtomicU64,
    timeouts: AlignedAtomicU64,
    bytes_received: AlignedAtomicU64,
    bytes_sent: AlignedAtomicU64,
    v2_batches: AlignedAtomicU64,
    v2_batch_errors: AlignedAtomicU64,
    v2_batch_operations: AlignedAtomicU64,
    v2_batch_operations_max: AlignedAtomicU64,
    v2_batch_bytes: AlignedAtomicU64,
    v2_batch_bytes_max: AlignedAtomicU64,
    request_latency_total_us: AlignedAtomicU64,
    request_latency_max_us: AlignedAtomicU64,
    operations: [TcpOperationMetrics; TCP_OPERATIONS.len()],
}

impl TcpServerMetrics {
    fn new() -> Self {
        Self {
            accepted_connections: AlignedAtomicU64::new(0),
            rejected_connections: AlignedAtomicU64::new(0),
            active_connections: AlignedAtomicU64::new(0),
            peak_connections: AlignedAtomicU64::new(0),
            completed_connections: AlignedAtomicU64::new(0),
            requests: AlignedAtomicU64::new(0),
            request_errors: AlignedAtomicU64::new(0),
            protocol_errors: AlignedAtomicU64::new(0),
            timeouts: AlignedAtomicU64::new(0),
            bytes_received: AlignedAtomicU64::new(0),
            bytes_sent: AlignedAtomicU64::new(0),
            v2_batches: AlignedAtomicU64::new(0),
            v2_batch_errors: AlignedAtomicU64::new(0),
            v2_batch_operations: AlignedAtomicU64::new(0),
            v2_batch_operations_max: AlignedAtomicU64::new(0),
            v2_batch_bytes: AlignedAtomicU64::new(0),
            v2_batch_bytes_max: AlignedAtomicU64::new(0),
            request_latency_total_us: AlignedAtomicU64::new(0),
            request_latency_max_us: AlignedAtomicU64::new(0),
            operations: array::from_fn(|_| TcpOperationMetrics::new()),
        }
    }

    fn snapshot(&self) -> TcpServerStats {
        TcpServerStats {
            accepted_connections: self.accepted_connections.get(),
            rejected_connections: self.rejected_connections.get(),
            active_connections: self.active_connections.get(),
            peak_connections: self.peak_connections.get(),
            completed_connections: self.completed_connections.get(),
            requests: self.requests.get(),
            request_errors: self.request_errors.get(),
            protocol_errors: self.protocol_errors.get(),
            timeouts: self.timeouts.get(),
            bytes_received: self.bytes_received.get(),
            bytes_sent: self.bytes_sent.get(),
            v2_batches: self.v2_batches.get(),
            v2_batch_errors: self.v2_batch_errors.get(),
            v2_batch_operations: self.v2_batch_operations.get(),
            v2_batch_operations_max: self.v2_batch_operations_max.get(),
            v2_batch_bytes: self.v2_batch_bytes.get(),
            v2_batch_bytes_max: self.v2_batch_bytes_max.get(),
            request_latency_total_us: self.request_latency_total_us.get(),
            request_latency_max_us: self.request_latency_max_us.get(),
            operations: array::from_fn(|index| {
                self.operations[index].snapshot(TCP_OPERATIONS[index])
            }),
        }
    }
}

#[derive(Clone)]
pub struct TcpServerTelemetry {
    metrics: Option<Arc<TcpServerMetrics>>,
    otel: Option<Arc<TcpOtelMetrics>>,
    tracing_enabled: bool,
    trace_sequence: Option<Arc<AlignedAtomicU64>>,
}

impl TcpServerTelemetry {
    pub fn snapshot(&self) -> TcpServerStats {
        self.metrics
            .as_ref()
            .map_or_else(TcpServerStats::default, |metrics| metrics.snapshot())
    }

    pub fn metrics_enabled(&self) -> bool {
        self.metrics.is_some()
    }

    pub fn external_telemetry_enabled(&self) -> bool {
        self.tracing_enabled
    }

    fn request_observation_enabled(&self) -> bool {
        self.metrics.is_some() || self.otel.is_some() || self.tracing_enabled
    }

    fn accepted(&self) -> u64 {
        if let Some(metrics) = &self.metrics {
            metrics.accepted_connections.inc_and_get()
        } else {
            self.trace_sequence
                .as_ref()
                .map_or(0, |sequence| sequence.inc_and_get())
        }
    }

    fn rejected(&self) {
        if let Some(metrics) = &self.metrics {
            metrics.rejected_connections.inc();
        }
    }

    fn connection_started(&self) {
        if let Some(metrics) = &self.metrics {
            let active = metrics.active_connections.inc_and_get();
            metrics.peak_connections.update_max(active);
        }
    }

    fn connection_completed(&self) {
        if let Some(metrics) = &self.metrics {
            metrics.active_connections.dec_saturating();
            metrics.completed_connections.inc();
        }
    }

    fn protocol_error(&self) {
        if let Some(metrics) = &self.metrics {
            metrics.protocol_errors.inc();
        }
    }

    fn timeout(&self) {
        if let Some(metrics) = &self.metrics {
            metrics.timeouts.inc();
        }
    }

    fn bytes_received(&self, bytes: u64) {
        if let Some(metrics) = &self.metrics {
            metrics.bytes_received.inc_by(bytes);
        }
    }

    fn bytes_sent(&self, bytes: u64) {
        if let Some(metrics) = &self.metrics {
            metrics.bytes_sent.inc_by(bytes);
        }
    }

    fn observe_v2_batch(&self, operations: usize, bytes: u64, failed: bool) {
        let operations = operations as u64;
        if let Some(metrics) = &self.metrics {
            metrics.v2_batches.inc();
            if failed {
                metrics.v2_batch_errors.inc();
            }
            metrics.v2_batch_operations.inc_by(operations);
            metrics.v2_batch_operations_max.update_max(operations);
            metrics.v2_batch_bytes.inc_by(bytes);
            metrics.v2_batch_bytes_max.update_max(bytes);
        }
        if let Some(otel) = &self.otel {
            otel.observe_v2_batch(operations, bytes, failed);
        }
    }

    fn record_request_started(&self) {
        if let Some(metrics) = &self.metrics {
            metrics.requests.inc();
        }
    }

    fn observe_request(&self, operation_index: usize, elapsed: Duration, failed: bool) {
        if let Some(metrics) = &self.metrics {
            if failed {
                metrics.request_errors.inc();
            }
            let elapsed_ns = elapsed.as_nanos().min(u128::from(u64::MAX)) as u64;
            metrics.operations[operation_index].observe(elapsed_ns, failed);
            let elapsed_us = elapsed.as_micros() as u64;
            metrics.request_latency_total_us.inc_by(elapsed_us);
            metrics.request_latency_max_us.update_max(elapsed_us);
        }
        if let Some(otel) = &self.otel {
            otel.observe_request(operation_index, elapsed, failed);
        }
    }
}

pub struct TcpKvServer<E> {
    listeners: Vec<TcpListener>,
    engine: E,
    config: TcpServerConfig,
    target: EngineTarget,
    telemetry: TcpServerTelemetry,
}

async fn bind_tcp_listeners(addr: &str, listener_count: usize) -> io::Result<Vec<TcpListener>> {
    if listener_count == 1 {
        return Ok(vec![TcpListener::bind(addr).await?]);
    }

    #[cfg(target_os = "linux")]
    {
        let requested_addr = addr.parse::<SocketAddr>().map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "SO_REUSEPORT endpoint must be a socket address",
            )
        })?;
        let first = bind_reuse_port_listener(requested_addr)?;
        let bound_addr = first.local_addr()?;
        let mut listeners = Vec::with_capacity(listener_count);
        listeners.push(first);
        for _ in 1..listener_count {
            listeners.push(bind_reuse_port_listener(bound_addr)?);
        }
        Ok(listeners)
    }

    #[cfg(not(target_os = "linux"))]
    {
        let _ = addr;
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "multiple TCP listeners require Linux SO_REUSEPORT",
        ))
    }
}

#[cfg(target_os = "linux")]
fn bind_reuse_port_listener(addr: SocketAddr) -> io::Result<TcpListener> {
    let socket = Socket::new(Domain::for_address(addr), Type::STREAM, Some(Protocol::TCP))?;
    socket.set_reuse_address(true)?;
    socket.set_reuse_port(true)?;
    socket.set_nonblocking(true)?;
    socket.bind(&addr.into())?;
    socket.listen(libc::SOMAXCONN)?;
    TcpListener::from_std(socket.into())
}

impl<E> TcpKvServer<E>
where
    E: KvEngine + Clone + Send + 'static,
{
    pub async fn bind(addr: &str, engine: E, target: EngineTarget) -> io::Result<Self> {
        Self::bind_with_config(addr, engine, target, TcpServerConfig::default()).await
    }

    pub async fn bind_with_config(
        addr: &str,
        engine: E,
        target: EngineTarget,
        config: TcpServerConfig,
    ) -> io::Result<Self> {
        let config = config.validate()?;
        #[cfg(target_os = "linux")]
        validate_linux_busy_poll_host(config.busy_poll_duration)?;
        let listeners = bind_tcp_listeners(addr, config.listener_count).await?;
        for listener in &listeners {
            configure_busy_poll(listener, config.busy_poll_duration)?;
        }
        let metrics = config
            .metrics_enabled
            .then(|| Arc::new(TcpServerMetrics::new()));
        let otel = (config.metrics_enabled && config.external_telemetry_enabled)
            .then(|| Arc::new(TcpOtelMetrics::new()));
        let trace_sequence = (metrics.is_none() && config.external_telemetry_enabled)
            .then(|| Arc::new(AlignedAtomicU64::new(0)));
        Ok(Self {
            listeners,
            engine,
            config,
            target,
            telemetry: TcpServerTelemetry {
                metrics,
                otel,
                tracing_enabled: config.external_telemetry_enabled,
                trace_sequence,
            },
        })
    }

    pub fn run(self) -> impl Future<Output = io::Result<()>> {
        // This process-lifetime adapter intentionally has no successful terminal event.
        // The cancellable run_until path owns shutdown and drain verification.
        self.run_until(std::future::pending())
    }

    pub async fn run_until<F>(self, shutdown: F) -> io::Result<()>
    where
        F: Future<Output = ()> + Send,
    {
        tokio::pin!(shutdown);
        self.run_until_inner(shutdown.as_mut()).await
    }

    async fn run_until_inner(
        self,
        mut shutdown: Pin<&mut (dyn Future<Output = ()> + Send)>,
    ) -> io::Result<()> {
        let Self {
            listeners,
            engine,
            config,
            target,
            telemetry,
        } = self;
        let local_addr = listeners
            .first()
            .and_then(|listener| listener.local_addr().ok());
        let semaphore = Arc::new(Semaphore::new(config.max_connections));
        let connection_shutdown = CancellationToken::new();
        let mut acceptors = JoinSet::new();

        info!(
            ?local_addr,
            listener_count = config.listener_count,
            max_connections = config.max_connections,
            max_frame_bytes = config.max_frame_bytes,
            metrics_enabled = config.metrics_enabled,
            external_telemetry_enabled = config.external_telemetry_enabled,
            busy_poll_micros = config.busy_poll_duration.as_micros(),
            protocol = "native_v2",
            target = %target,
            "ultra-kv tcp server listening"
        );

        for listener in listeners {
            acceptors.spawn(run_listener(
                listener,
                engine.clone(),
                config,
                target,
                telemetry.clone(),
                Arc::clone(&semaphore),
                connection_shutdown.clone(),
            ));
        }

        let server_error = tokio::select! {
            _ = &mut shutdown => {
                info!("tcp server shutdown requested");
                None
            }
            joined = acceptors.join_next(), if !acceptors.is_empty() => {
                match joined {
                    Some(Ok(Err(error))) => Some(error),
                    Some(Err(error)) => Some(io::Error::other(format!(
                        "TCP listener task failed: {error}"
                    ))),
                    Some(Ok(Ok(()))) | None => Some(io::Error::other(
                        "TCP listener task stopped before server shutdown",
                    )),
                }
            }
        };

        connection_shutdown.cancel();
        drain_connections(&mut acceptors, config.shutdown_grace).await;

        let stats = telemetry.snapshot();
        info!(
            accepted_connections = stats.accepted_connections,
            rejected_connections = stats.rejected_connections,
            completed_connections = stats.completed_connections,
            requests = stats.requests,
            request_errors = stats.request_errors,
            protocol_errors = stats.protocol_errors,
            timeouts = stats.timeouts,
            v2_batches = stats.v2_batches,
            v2_batch_errors = stats.v2_batch_errors,
            v2_batch_operations = stats.v2_batch_operations,
            v2_batch_operations_max = stats.v2_batch_operations_max,
            v2_batch_bytes = stats.v2_batch_bytes,
            v2_batch_bytes_max = stats.v2_batch_bytes_max,
            "tcp server stopped"
        );
        server_error.map_or(Ok(()), Err)
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listeners
            .first()
            .ok_or_else(|| io::Error::other("TCP server has no listeners"))?
            .local_addr()
    }

    pub fn telemetry(&self) -> TcpServerTelemetry {
        self.telemetry.clone()
    }
}

async fn run_listener<E>(
    listener: TcpListener,
    engine: E,
    config: TcpServerConfig,
    target: EngineTarget,
    telemetry: TcpServerTelemetry,
    semaphore: Arc<Semaphore>,
    shutdown: CancellationToken,
) -> io::Result<()>
where
    E: KvEngine + Clone + Send + 'static,
{
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => break,
            accept_result = listener.accept() => {
                let (stream, peer) = accept_result?;
                let connection_id = telemetry.accepted();
                let permit = match Arc::clone(&semaphore).try_acquire_owned() {
                    Ok(permit) => permit,
                    Err(_) => {
                        telemetry.rejected();
                        report_connection_rejected(connection_id, peer);
                        drop(stream);
                        continue;
                    }
                };
                let engine = engine.clone();
                let telemetry = telemetry.clone();
                let shutdown = shutdown.clone();
                connections.spawn(async move {
                    run_connection(
                        stream,
                        engine,
                        ConnectionContext {
                            peer,
                            connection_id,
                            config,
                            target,
                            telemetry,
                            shutdown,
                        },
                        permit,
                    )
                    .await
                });
            }
            joined = connections.join_next(), if !connections.is_empty() => {
                observe_optional_connection_result(joined);
            }
        }
    }
    while let Some(joined) = connections.join_next().await {
        observe_connection_result(joined);
    }
    Ok(())
}

async fn drain_connections(connections: &mut JoinSet<io::Result<()>>, shutdown_grace: Duration) {
    let drain_result = timeout(shutdown_grace, async {
        while let Some(result) = connections.join_next().await {
            observe_connection_result(result);
        }
    })
    .await;

    if drain_result.is_err() {
        report_connection_drain_timeout();
        connections.abort_all();
        while let Some(result) = connections.join_next().await {
            observe_connection_result(result);
        }
    }
}

fn observe_connection_result(result: Result<io::Result<()>, JoinError>) {
    match result {
        Ok(Ok(())) => {}
        Ok(Err(err)) => debug!(error = %err, "connection closed after I/O error"),
        Err(err) if err.is_cancelled() => report_connection_cancelled(),
        Err(err) => error!(error = %err, "connection task failed"),
    }
}

fn observe_optional_connection_result(result: Option<Result<io::Result<()>, JoinError>>) {
    if let Some(result) = result {
        observe_connection_result(result);
    }
}

struct ConnectionContext {
    peer: SocketAddr,
    connection_id: u64,
    config: TcpServerConfig,
    target: EngineTarget,
    telemetry: TcpServerTelemetry,
    shutdown: CancellationToken,
}

async fn run_connection<E>(
    stream: TcpStream,
    engine: E,
    context: ConnectionContext,
    connection_permit: OwnedSemaphorePermit,
) -> io::Result<()>
where
    E: KvEngine + Send + 'static,
{
    let setup_result = stream
        .set_nodelay(true)
        .and_then(|()| configure_busy_poll(&stream, context.config.busy_poll_duration));
    let result = run_connection_after_setup(setup_result, stream, engine, context).await;
    drop(connection_permit);
    result
}

#[cfg(target_os = "linux")]
fn configure_busy_poll(socket: &impl AsRawFd, duration: Duration) -> io::Result<()> {
    if duration.is_zero() {
        return Ok(());
    }
    let micros = libc::c_int::try_from(duration.as_micros()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "TCP busy-poll duration exceeds the Linux socket option range",
        )
    })?;
    // SAFETY: setsockopt reads a valid c_int during this call; the descriptor is owned by socket.
    let result = unsafe {
        libc::setsockopt(
            socket.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_BUSY_POLL,
            std::ptr::from_ref(&micros).cast(),
            std::mem::size_of_val(&micros) as libc::socklen_t,
        )
    };
    if result == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(target_os = "linux")]
fn validate_linux_busy_poll_host(duration: Duration) -> io::Result<()> {
    if duration.is_zero() {
        return Ok(());
    }
    let value = std::fs::read_to_string(LINUX_BUSY_POLL_SYSCTL).map_err(|error| {
        io::Error::new(
            error.kind(),
            format!("read {LINUX_BUSY_POLL_SYSCTL} for TCP busy polling: {error}"),
        )
    })?;
    validate_linux_busy_poll_budget(&value, duration)
}

#[cfg(target_os = "linux")]
fn validate_linux_busy_poll_budget(value: &str, duration: Duration) -> io::Result<()> {
    let host_micros = value.trim().parse::<u64>().map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("{LINUX_BUSY_POLL_SYSCTL} must contain an unsigned integer"),
        )
    })?;
    let requested_micros = u64::try_from(duration.as_micros()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "TCP busy-poll duration exceeds the supported range",
        )
    })?;
    if host_micros != requested_micros {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "{LINUX_BUSY_POLL_SYSCTL}={host_micros} must equal \
                 ULTRA_KV_TCP_BUSY_POLL_MICROS={requested_micros} for Tokio epoll"
            ),
        ));
    }
    Ok(())
}

#[cfg(not(target_os = "linux"))]
fn configure_busy_poll<T>(_socket: &T, duration: Duration) -> io::Result<()> {
    if duration.is_zero() {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "TCP busy polling is supported only on Linux",
        ))
    }
}

async fn run_connection_after_setup<E>(
    setup_result: io::Result<()>,
    stream: TcpStream,
    engine: E,
    context: ConnectionContext,
) -> io::Result<()>
where
    E: KvEngine + Send + 'static,
{
    setup_result?;
    let ConnectionContext {
        peer,
        connection_id,
        config,
        target,
        telemetry,
        shutdown,
    } = context;
    telemetry.connection_started();
    let active_guard = ActiveConnectionGuard {
        telemetry: telemetry.clone(),
    };
    let result = if telemetry.external_telemetry_enabled() {
        let span = info_span!("tcp.connection", connection_id, %peer);
        handle_connection(stream, engine, config, target, telemetry, shutdown)
            .instrument(span)
            .await
    } else {
        handle_connection(stream, engine, config, target, telemetry, shutdown).await
    };
    drop(active_guard);
    result
}

struct ActiveConnectionGuard {
    telemetry: TcpServerTelemetry,
}

impl Drop for ActiveConnectionGuard {
    fn drop(&mut self) {
        self.telemetry.connection_completed();
    }
}

async fn handle_connection<S, E>(
    stream: S,
    mut engine: E,
    config: TcpServerConfig,
    target: EngineTarget,
    telemetry: TcpServerTelemetry,
    shutdown: CancellationToken,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
    E: KvEngine + Send,
{
    let mut stream = stream;

    if telemetry.request_observation_enabled() {
        handle_native_v2_connection(
            &mut stream,
            &mut engine,
            EnabledRequestObservations::default(),
            TargetedConnectionContext {
                config,
                endpoint_target: target,
                telemetry: &telemetry,
                shutdown: &shutdown,
            },
        )
        .await
    } else {
        handle_native_v2_connection(
            &mut stream,
            &mut engine,
            DisabledRequestObservations,
            TargetedConnectionContext {
                config,
                endpoint_target: target,
                telemetry: &telemetry,
                shutdown: &shutdown,
            },
        )
        .await
    }
}

struct PendingRequestObservation {
    span: Option<tracing::Span>,
    operation_index: usize,
    started: Instant,
    response_failed: bool,
}

trait RequestObservations {
    const ENABLED: bool;

    fn push(&mut self, observation: PendingRequestObservation);
    fn observe_batch(&mut self, telemetry: &TcpServerTelemetry, send_failed: bool);
}

struct DisabledRequestObservations;

impl RequestObservations for DisabledRequestObservations {
    const ENABLED: bool = false;

    #[inline(always)]
    fn push(&mut self, _observation: PendingRequestObservation) {}

    #[inline(always)]
    fn observe_batch(&mut self, _telemetry: &TcpServerTelemetry, _send_failed: bool) {}
}

#[derive(Default)]
struct EnabledRequestObservations {
    pending: Vec<PendingRequestObservation>,
}

impl RequestObservations for EnabledRequestObservations {
    const ENABLED: bool = true;

    fn push(&mut self, observation: PendingRequestObservation) {
        self.pending.push(observation);
    }

    fn observe_batch(&mut self, telemetry: &TcpServerTelemetry, send_failed: bool) {
        for observation in self.pending.drain(..) {
            observe_pending_request(telemetry, observation, send_failed);
        }
    }
}

struct TargetedConnectionContext<'context> {
    config: TcpServerConfig,
    endpoint_target: EngineTarget,
    telemetry: &'context TcpServerTelemetry,
    shutdown: &'context CancellationToken,
}

struct PendingV2Value {
    insert_at: usize,
    value: EngineValue,
}

#[derive(Clone, Copy)]
struct V2BatchSummary {
    operations: usize,
    encoded_response_bytes: u64,
}

#[derive(Clone, Copy)]
struct V2RequestExecutionContext<'context> {
    target: EngineTarget,
    io_timeout: Duration,
    telemetry: &'context TcpServerTelemetry,
}

async fn handle_native_v2_connection<S, E, O>(
    stream: &mut S,
    engine: &mut E,
    mut observations: O,
    context: TargetedConnectionContext<'_>,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
    E: KvEngine + Send,
    O: RequestObservations,
{
    let TargetedConnectionContext {
        config,
        endpoint_target,
        telemetry,
        shutdown,
    } = context;
    let mut read_buffer = BytesMut::with_capacity(8 * 1024);
    let mut write_buffer = BytesMut::with_capacity(8 * 1024);
    let mut pending_values = Vec::with_capacity(config.v2_pipeline_max_ops);
    let mut buffered_header = None;
    let mut request_sequence = 1_u64;
    loop {
        let Some(first_header) = read_complete_v2_frame(
            stream,
            &mut read_buffer,
            &mut buffered_header,
            config,
            telemetry,
            shutdown,
        )
        .await?
        else {
            return Ok(());
        };

        let batch_deadline = Instant::now() + config.v2_pipeline_max_duration;
        let mut batch_ops = 0usize;
        let mut batch_response_bytes = 0u64;
        let mut consumed = 0usize;
        let mut next_header = Some(first_header);
        let mut peer_closed = false;

        while let Some(header) = next_header.take() {
            let frame_start = consumed;
            let frame_end = frame_start + header.frame_len;
            if O::ENABLED {
                telemetry.bytes_received(header.frame_len as u64);
            }
            let response_start = write_buffer.len();
            let pending_values_before = pending_values.len();
            let payload_start = frame_start + V2_DIRECT_REQUEST_HEADER_BYTES;
            let payload = &read_buffer[payload_start..frame_end];
            let request_id = request_sequence;
            request_sequence = request_sequence.wrapping_add(1).max(1);
            let mut observation =
                prepare_v2_observation::<O>(request_id, header.opcode, header.frame_len, telemetry);
            let request_span = observation
                .as_ref()
                .and_then(|observation| observation.span.as_ref());
            let response_failed = if header.opcode == V2Opcode::Get && E::GET_HAS_IMMEDIATE_PATH {
                let _entered = request_span.map(tracing::Span::enter);
                execute_v2_immediate_get(engine, payload, &mut write_buffer, &mut pending_values)?
            } else {
                let operation = execute_v2_request(
                    engine,
                    header.opcode,
                    payload,
                    V2RequestExecutionContext {
                        target: endpoint_target,
                        io_timeout: config.io_timeout,
                        telemetry,
                    },
                    &mut write_buffer,
                    &mut pending_values,
                );
                if let Some(span) = request_span {
                    operation.instrument(span.clone()).await?
                } else {
                    operation.await?
                }
            };
            if let Some(observation) = observation.as_mut() {
                observation.response_failed = response_failed;
            }
            let retained_value_bytes = pending_values[pending_values_before..]
                .iter()
                .map(|pending| pending.value.as_ref().len())
                .sum::<usize>();
            let encoded_len =
                write_buffer.len().saturating_sub(response_start) + retained_value_bytes;
            batch_ops = batch_ops.saturating_add(1);
            batch_response_bytes = batch_response_bytes.saturating_add(encoded_len as u64);
            if let Some(observation) = observation {
                observations.push(observation);
            }
            consumed = frame_end;

            if batch_ops >= config.v2_pipeline_max_ops
                || batch_response_bytes >= config.v2_pipeline_max_bytes as u64
                || (should_check_v2_batch_time(batch_ops) && Instant::now() >= batch_deadline)
            {
                break;
            }

            next_header = decode_direct_v2_header(&read_buffer[consumed..], config, telemetry)?;
            if next_header.is_some_and(|next| next.frame_len <= read_buffer.len() - consumed) {
                continue;
            }
            if next_header.is_some() {
                buffered_header = next_header.take();
                break;
            }
            next_header = None;
            match stream.read_buf(&mut read_buffer).now_or_never() {
                Some(Ok(0)) => peer_closed = true,
                Some(Ok(_)) => {
                    next_header =
                        decode_direct_v2_header(&read_buffer[consumed..], config, telemetry)?;
                    if next_header
                        .is_some_and(|next| next.frame_len <= read_buffer.len() - consumed)
                    {
                        continue;
                    }
                    buffered_header = next_header.take();
                }
                Some(Err(error)) => return Err(error),
                None => break,
            }
        }
        read_buffer.advance(consumed);

        flush_v2_batch(
            stream,
            &mut write_buffer,
            &mut pending_values,
            &mut observations,
            V2BatchSummary {
                operations: batch_ops,
                encoded_response_bytes: batch_response_bytes,
            },
            config.io_timeout,
            telemetry,
        )
        .await?;
        if peer_closed {
            if !read_buffer.is_empty() {
                telemetry.protocol_error();
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "connection closed with an incomplete native v2 frame",
                ));
            }
            return Ok(());
        }
    }
}

async fn read_complete_v2_frame<S>(
    stream: &mut S,
    read_buffer: &mut BytesMut,
    buffered_header: &mut Option<V2RequestHeader>,
    config: TcpServerConfig,
    telemetry: &TcpServerTelemetry,
    shutdown: &CancellationToken,
) -> io::Result<Option<V2RequestHeader>>
where
    S: AsyncRead + Unpin + Send,
{
    loop {
        if buffered_header.is_none() {
            *buffered_header = decode_direct_v2_header(read_buffer, config, telemetry)?;
        }
        if let Some(header) = *buffered_header
            && header.frame_len <= read_buffer.len()
        {
            *buffered_header = None;
            return Ok(Some(header));
        }
        let read = tokio::select! {
            _ = shutdown.cancelled() => return Ok(None),
            result = timeout(config.idle_timeout, stream.read_buf(read_buffer)) => result,
        };
        match read {
            Err(_) => {
                telemetry.timeout();
                report_idle_timeout();
                return Ok(None);
            }
            Ok(Ok(0)) if read_buffer.is_empty() => return Ok(None),
            Ok(Ok(0)) => {
                telemetry.protocol_error();
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "connection closed with an incomplete native v2 frame",
                ));
            }
            Ok(Ok(_)) => {}
            Ok(Err(error)) => return Err(error),
        }
    }
}

fn decode_direct_v2_header(
    read_buffer: &[u8],
    config: TcpServerConfig,
    telemetry: &TcpServerTelemetry,
) -> io::Result<Option<crate::infrastructure::protocol::V2RequestHeader>> {
    let header =
        try_decode_v2_request_header(read_buffer, V2RequestMode::Direct).map_err(|error| {
            telemetry.protocol_error();
            report_invalid_protocol(&error);
            io::Error::new(io::ErrorKind::InvalidData, error)
        })?;
    if header.is_some_and(|header| header.frame_len > config.max_frame_bytes) {
        telemetry.protocol_error();
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "native v2 request exceeds configured frame limit",
        ));
    }
    Ok(header)
}

fn prepare_v2_observation<O: RequestObservations>(
    request_id: u64,
    opcode: V2Opcode,
    frame_len: usize,
    telemetry: &TcpServerTelemetry,
) -> Option<PendingRequestObservation> {
    if O::ENABLED {
        telemetry.record_request_started();
        let operation_index = engine_operation_index(opcode);
        let operation = TCP_OPERATIONS[operation_index];
        let span = request_span(
            telemetry.external_telemetry_enabled(),
            request_id,
            operation,
            frame_len,
        );
        Some(PendingRequestObservation {
            span,
            operation_index,
            started: Instant::now(),
            response_failed: false,
        })
    } else {
        None
    }
}

fn observe_request_result(
    telemetry: &TcpServerTelemetry,
    request_span: Option<&tracing::Span>,
    operation_index: usize,
    request_started: Instant,
    response_failed: bool,
    send_failed: bool,
) {
    let failed = response_failed || send_failed;
    if let Some(span) = request_span {
        span.record("result", if failed { "error" } else { "success" });
    }
    telemetry.observe_request(operation_index, request_started.elapsed(), failed);
}

fn request_span(
    external_telemetry_enabled: bool,
    request_id: u64,
    operation: &'static str,
    frame_bytes: usize,
) -> Option<tracing::Span> {
    external_telemetry_enabled.then(|| {
        let span = info_span!(
            "tcp.request",
            request_id,
            operation,
            frame_bytes,
            trace_id = tracing::field::Empty,
            result = tracing::field::Empty
        );
        let trace_context = span.context();
        let trace_id = trace_context.span().span_context().trace_id();
        record_trace_id(&span, trace_id);
        span
    })
}

fn record_trace_id(span: &tracing::Span, trace_id: opentelemetry::trace::TraceId) {
    if trace_id != opentelemetry::trace::TraceId::INVALID {
        span.record("trace_id", trace_id.to_string());
    }
}

fn report_connection_rejected(connection_id: u64, peer: SocketAddr) {
    warn!(connection_id, %peer, "connection rejected at capacity");
}

fn report_connection_drain_timeout() {
    warn!("tcp connection drain exceeded shutdown grace");
}

fn report_connection_cancelled() {
    debug!("connection task cancelled");
}

fn report_idle_timeout() {
    debug!("connection closed after idle timeout");
}

fn report_invalid_protocol(error: &KvError) {
    warn!(error = %error, "invalid protocol payload");
}

async fn flush_v2_batch<S, O>(
    stream: &mut S,
    write_buffer: &mut BytesMut,
    pending_values: &mut Vec<PendingV2Value>,
    observations: &mut O,
    summary: V2BatchSummary,
    io_timeout: Duration,
    telemetry: &TcpServerTelemetry,
) -> io::Result<()>
where
    S: AsyncWrite + Unpin + Send,
    O: RequestObservations,
{
    if write_buffer.is_empty() {
        pending_values.clear();
        return Ok(());
    }
    let send_result = match timeout(
        io_timeout,
        write_all_v2_vectored(stream, write_buffer, pending_values),
    )
    .await
    {
        Ok(Ok(())) => {
            if O::ENABLED {
                telemetry.bytes_sent(summary.encoded_response_bytes);
            }
            Ok(())
        }
        Ok(Err(error)) => Err(error),
        Err(_) => {
            if O::ENABLED {
                telemetry.timeout();
            }
            Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "native v2 response write timed out",
            ))
        }
    };
    let send_failed = send_result.is_err();
    if O::ENABLED {
        telemetry.observe_v2_batch(
            summary.operations,
            summary.encoded_response_bytes,
            send_failed,
        );
    }
    observations.observe_batch(telemetry, send_failed);
    write_buffer.clear();
    pending_values.clear();
    send_result
}

async fn write_all_v2_vectored<S>(
    stream: &mut S,
    write_buffer: &[u8],
    pending_values: &[PendingV2Value],
) -> io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    if pending_values.is_empty() {
        return stream.write_all(write_buffer).await;
    }

    let mut slices = Vec::with_capacity(pending_values.len().saturating_mul(2).saturating_add(1));
    let mut buffer_offset = 0usize;
    for pending in pending_values {
        if pending.insert_at > buffer_offset {
            slices.push(IoSlice::new(
                &write_buffer[buffer_offset..pending.insert_at],
            ));
        }
        if !pending.value.as_ref().is_empty() {
            slices.push(IoSlice::new(pending.value.as_ref()));
        }
        buffer_offset = pending.insert_at;
    }
    if buffer_offset < write_buffer.len() {
        slices.push(IoSlice::new(&write_buffer[buffer_offset..]));
    }

    let mut remaining = slices.as_mut_slice();
    while !remaining.is_empty() {
        let slice_count = remaining.len().min(V2_MAX_WRITE_IO_SLICES);
        let written = stream.write_vectored(&remaining[..slice_count]).await?;
        if written == 0 {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "failed to write native v2 response batch",
            ));
        }
        IoSlice::advance_slices(&mut remaining, written);
    }
    Ok(())
}

fn observe_pending_request(
    telemetry: &TcpServerTelemetry,
    observation: PendingRequestObservation,
    send_failed: bool,
) {
    observe_request_result(
        telemetry,
        observation.span.as_ref(),
        observation.operation_index,
        observation.started,
        observation.response_failed,
        send_failed,
    );
}

fn engine_operation_index(opcode: V2Opcode) -> usize {
    match opcode {
        V2Opcode::Ping => 0,
        V2Opcode::Get => 1,
        V2Opcode::Set => 2,
        V2Opcode::Del => 3,
        V2Opcode::Exists => 4,
        V2Opcode::Stats => 6,
        V2Opcode::DetailedStats => 7,
    }
}

#[inline(always)]
fn should_check_v2_batch_time(batch_ops: usize) -> bool {
    batch_ops.is_multiple_of(V2_BATCH_TIME_CHECK_INTERVAL)
}

#[inline(always)]
fn execute_v2_immediate_get<E>(
    engine: &mut E,
    key: &[u8],
    output: &mut BytesMut,
    pending_values: &mut Vec<PendingV2Value>,
) -> io::Result<bool>
where
    E: KvEngine,
{
    match engine.get_immediate(key) {
        Ok(Some(value)) => append_v2_value_response(output, pending_values, value)
            .map(|_| false)
            .map_err(io::Error::other),
        Ok(None) => append_v2_empty_response(output, V2Status::NotFound)
            .map(|_| false)
            .map_err(io::Error::other),
        Err(error) => append_engine_error(output, &error),
    }
}

#[inline(always)]
async fn execute_v2_request<E>(
    engine: &mut E,
    opcode: V2Opcode,
    payload: &[u8],
    context: V2RequestExecutionContext<'_>,
    output: &mut BytesMut,
    pending_values: &mut Vec<PendingV2Value>,
) -> io::Result<bool>
where
    E: KvEngine,
{
    let V2RequestExecutionContext {
        target,
        io_timeout,
        telemetry,
    } = context;
    let encoded = match opcode {
        V2Opcode::Ping => {
            if let Err(error) = validate_empty_v2_payload(payload) {
                return append_engine_error(output, &error);
            }
            append_v2_empty_response(output, V2Status::Ok)
        }
        V2Opcode::Get => match await_engine_operation(
            engine.get(payload),
            E::GET_FUTURES_CAN_YIELD,
            io_timeout,
            telemetry,
        )
        .await
        {
            Some(Ok(Some(value))) => append_v2_value_response(output, pending_values, value),
            Some(Ok(None)) => append_v2_empty_response(output, V2Status::NotFound),
            Some(Err(error)) => return append_engine_error(output, &error),
            None => return append_timeout_error(output),
        },
        V2Opcode::Set => {
            let set = match parse_v2_set_payload(payload) {
                Ok(set) => set,
                Err(error) => return append_engine_error(output, &error),
            };
            match await_engine_operation(
                engine.set(
                    set.key,
                    set.value,
                    set.ttl_ms,
                    storage_class_for_target(target),
                ),
                E::SET_FUTURES_CAN_YIELD,
                io_timeout,
                telemetry,
            )
            .await
            {
                Some(Ok(())) => append_v2_empty_response(output, V2Status::Ok),
                Some(Err(error)) => return append_engine_error(output, &error),
                None => return append_timeout_error(output),
            }
        }
        V2Opcode::Del => match await_engine_operation(
            engine.delete(payload),
            E::DELETE_FUTURES_CAN_YIELD,
            io_timeout,
            telemetry,
        )
        .await
        {
            Some(Ok(existed)) => append_v2_empty_response(
                output,
                if existed {
                    V2Status::True
                } else {
                    V2Status::False
                },
            ),
            Some(Err(error)) => return append_engine_error(output, &error),
            None => return append_timeout_error(output),
        },
        V2Opcode::Exists => match await_engine_operation(
            engine.exists(payload),
            E::EXISTS_FUTURES_CAN_YIELD,
            io_timeout,
            telemetry,
        )
        .await
        {
            Some(Ok(exists)) => append_v2_empty_response(
                output,
                if exists {
                    V2Status::True
                } else {
                    V2Status::False
                },
            ),
            Some(Err(error)) => return append_engine_error(output, &error),
            None => return append_timeout_error(output),
        },
        V2Opcode::Stats => {
            if let Err(error) = validate_empty_v2_payload(payload) {
                return append_engine_error(output, &error);
            }
            let stats = engine.stats();
            append_v2_stats_response(output, stats.hits, stats.misses, stats.items)
        }
        V2Opcode::DetailedStats => {
            if let Err(error) = validate_empty_v2_payload(payload) {
                return append_engine_error(output, &error);
            }
            append_v2_detailed_stats_response(output, &detailed_stats(engine.stats()))
        }
    };
    encoded.map(|_| false).map_err(io::Error::other)
}

fn append_v2_value_response(
    output: &mut BytesMut,
    pending_values: &mut Vec<PendingV2Value>,
    value: EngineValue,
) -> KvResult<usize> {
    let value_len = value.as_ref().len();
    append_v2_response_header(output, V2Status::Value, value_len)?;
    pending_values.push(PendingV2Value {
        insert_at: output.len(),
        value,
    });
    Ok(V2_RESPONSE_HEADER_BYTES + value_len)
}

#[inline(always)]
async fn await_engine_operation<F, T>(
    operation: F,
    can_yield: bool,
    io_timeout: Duration,
    telemetry: &TcpServerTelemetry,
) -> Option<T>
where
    F: Future<Output = T>,
{
    if !can_yield {
        return Some(operation.await);
    }
    match timeout(io_timeout, operation).await {
        Ok(result) => Some(result),
        Err(_) => {
            telemetry.timeout();
            None
        }
    }
}

fn validate_empty_v2_payload(payload: &[u8]) -> KvResult<()> {
    if payload.is_empty() {
        Ok(())
    } else {
        Err(KvError::Protocol(
            "native v2 operation requires an empty payload",
        ))
    }
}

fn append_engine_error(output: &mut BytesMut, error: &KvError) -> io::Result<bool> {
    append_v2_error_response(output, error)
        .map(|_| true)
        .map_err(io::Error::other)
}

fn append_timeout_error(output: &mut BytesMut) -> io::Result<bool> {
    append_engine_error(
        output,
        &KvError::RemoteEngine {
            code: crate::interfaces::dto::engine_messages::EngineErrorCode::ENGINE_UNAVAILABLE
                .as_u16(),
            message: "request timed out".to_string(),
        },
    )
}

const fn storage_class_for_target(target: EngineTarget) -> StorageClass {
    match target {
        EngineTarget::Hot => StorageClass::Hot,
        EngineTarget::Warm => StorageClass::Warm,
        EngineTarget::Cold => StorageClass::Cold,
        EngineTarget::Persistent => StorageClass::Persistent,
        EngineTarget::SharedNothing => StorageClass::Hot,
    }
}

fn detailed_stats(stats: EngineStats) -> DetailedEngineStats {
    DetailedEngineStats {
        hits: stats.hits,
        misses: stats.misses,
        evictions: stats.evictions,
        promotions: stats.promotions,
        eviction_failures: stats.eviction_failures,
        promotion_failures: stats.promotion_failures,
        ttl_sweep_removals: stats.ttl_sweep_removals,
        disk_reads: stats.disk_reads,
        disk_writes: stats.disk_writes,
        bytes_read: stats.bytes_read,
        bytes_written: stats.bytes_written,
        disk_queue_depth_max: stats.disk_queue_depth_max,
        wal_flush_count: stats.wal_flush_count,
        wal_flush_time_total_us: stats.wal_flush_time_total_us,
        wal_flush_time_max_us: stats.wal_flush_time_max_us,
        wal_pending_writes: stats.wal_pending_writes,
        durable_write_count: stats.durable_write_count,
        wal_sync_failure_count: stats.wal_sync_failure_count,
        recovery_truncation_count: stats.recovery_truncation_count,
        compaction_count: stats.compaction_count,
        compaction_failure_count: stats.compaction_failure_count,
        segment_count: stats.segment_count,
        segment_total_bytes: stats.segment_total_bytes,
        promotion_latency_count: stats.promotion_latency_count,
        promotion_latency_total_us: stats.promotion_latency_total_us,
        promotion_latency_max_us: stats.promotion_latency_max_us,
        eviction_latency_count: stats.eviction_latency_count,
        eviction_latency_total_us: stats.eviction_latency_total_us,
        eviction_latency_max_us: stats.eviction_latency_max_us,
        cache_items: stats.cache_items,
        disk_items: stats.disk_items,
        items: stats.items,
    }
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]
    use std::future;
    use std::io;
    use std::io::IoSlice;
    #[cfg(unix)]
    use std::os::fd::AsRawFd;
    use std::pin::Pin;
    use std::sync::Arc;
    use std::task::{Context, Poll};
    use std::time::{Duration, Instant};

    use bytes::{Bytes, BytesMut};
    use opentelemetry::trace::TraceId;
    use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::Semaphore;
    use tokio::task::JoinSet;
    use tokio::time::timeout;
    use tokio_util::sync::CancellationToken;
    use tracing::instrument::WithSubscriber as _;

    #[cfg(target_os = "linux")]
    use super::validate_linux_busy_poll_budget;
    use super::{
        ConnectionContext, EnabledRequestObservations, PendingRequestObservation,
        RequestObservations, TCP_OPERATIONS, TCP_REQUEST_DURATION_BUCKETS_SECONDS, TcpKvServer,
        TcpOtelMetrics, TcpServerConfig, TcpServerMetrics, TcpServerStats, TcpServerTelemetry,
        V2BatchSummary, append_v2_value_response, configure_busy_poll, drain_connections,
        engine_operation_index, flush_v2_batch, handle_connection, observe_connection_result,
        observe_optional_connection_result, record_trace_id, report_connection_cancelled,
        report_connection_drain_timeout, report_connection_rejected, report_idle_timeout,
        report_invalid_protocol, request_span, run_connection_after_setup, write_all_v2_vectored,
    };
    use crate::application::dashmap_engine::DashMapEngine;
    use crate::application::engine::EngineValue;
    use crate::application::use_cases::KvUseCase;
    use crate::domain::entities::storage::StorageClass;
    use crate::domain::services::{DefaultStoragePolicy, StoragePolicy};
    use crate::infrastructure::disk::BitcaskDiskRepository;
    use crate::infrastructure::memory::DashMapCacheRepository;
    use crate::infrastructure::protocol::{
        MAX_PROTOCOL_FRAME_BYTES, V2_MAX_PIPELINE_BYTES, V2_MAX_PIPELINE_OPS,
        V2_RESPONSE_HEADER_BYTES, V2Opcode, V2RequestMode, V2Status, append_v2_request_header,
        try_decode_v2_response_header,
    };
    use crate::interfaces::dto::engine_messages::EngineErrorCode;
    use crate::interfaces::dto::v2_wire::{
        append_v2_empty_response, append_v2_error_response, append_v2_response,
        decode_v2_error_payload,
    };
    use crate::sdk::client::KvClient;
    use crate::shared::atomic::AlignedAtomicU64;
    use crate::shared::engine_target::EngineTarget;
    use crate::shared::error::KvError;
    #[cfg(target_os = "linux")]
    use std::os::fd::RawFd;

    async fn panic_connection_fixture() -> io::Result<()> {
        panic!("connection panic fixture")
    }

    #[test]
    fn telemetry_dimensions_and_slo_bucket_are_fixed() {
        assert_eq!(TCP_OPERATIONS.len(), 8);
        let mut operations = TCP_OPERATIONS.to_vec();
        operations.sort_unstable();
        operations.dedup();
        assert_eq!(operations.len(), TCP_OPERATIONS.len());
        assert!(TCP_REQUEST_DURATION_BUCKETS_SECONDS.contains(&0.005));
        assert!(
            TCP_REQUEST_DURATION_BUCKETS_SECONDS
                .windows(2)
                .all(|window| window[0] < window[1])
        );

        let subscriber = tracing_subscriber::fmt()
            .with_test_writer()
            .with_max_level(tracing::Level::TRACE)
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            report_connection_rejected(1, "127.0.0.1:1".parse().expect("peer address"));
            report_connection_drain_timeout();
            report_connection_cancelled();
            report_idle_timeout();
            report_invalid_protocol(&KvError::InvalidData("protocol fixture"));
        });
    }

    #[test]
    fn v2_response_framing_reuses_capacity_and_rejects_oversized_frames_atomically() {
        let mut write_buffer = BytesMut::with_capacity(64);
        let initial_capacity = write_buffer.capacity();
        let encoded = append_v2_empty_response(&mut write_buffer, V2Status::Ok)
            .expect("bounded response frame");
        assert_eq!(encoded, V2_RESPONSE_HEADER_BYTES);
        let header = try_decode_v2_response_header(&write_buffer)
            .expect("response header")
            .expect("complete response header");
        assert_eq!(header.status, V2Status::Ok);
        assert_eq!(header.payload_len, 0);

        write_buffer.clear();
        assert_eq!(write_buffer.capacity(), initial_capacity);
        write_buffer.extend_from_slice(b"sentinel");
        let before = write_buffer.clone();
        assert!(
            append_v2_response(
                &mut write_buffer,
                V2Status::Value,
                &vec![0; MAX_PROTOCOL_FRAME_BYTES]
            )
            .is_err()
        );
        assert_eq!(write_buffer, before);
    }

    #[test]
    fn tcp_v2_pipeline_configuration_accepts_exact_limits_and_rejects_every_boundary() {
        let valid = TcpServerConfig {
            max_frame_bytes: MAX_PROTOCOL_FRAME_BYTES,
            v2_pipeline_max_ops: V2_MAX_PIPELINE_OPS,
            v2_pipeline_max_bytes: V2_MAX_PIPELINE_BYTES,
            v2_pipeline_max_duration: Duration::from_secs(5),
            io_timeout: Duration::from_secs(5),
            ..TcpServerConfig::default()
        };
        assert!(valid.validate().is_ok());

        for invalid in [
            TcpServerConfig {
                listener_count: 0,
                ..valid
            },
            TcpServerConfig {
                listener_count: 1_025,
                ..valid
            },
            TcpServerConfig {
                v2_pipeline_max_ops: 0,
                ..valid
            },
            TcpServerConfig {
                v2_pipeline_max_ops: V2_MAX_PIPELINE_OPS + 1,
                ..valid
            },
            TcpServerConfig {
                v2_pipeline_max_bytes: MAX_PROTOCOL_FRAME_BYTES - 1,
                ..valid
            },
            TcpServerConfig {
                v2_pipeline_max_bytes: V2_MAX_PIPELINE_BYTES + 1,
                ..valid
            },
            TcpServerConfig {
                v2_pipeline_max_duration: Duration::ZERO,
                ..valid
            },
            TcpServerConfig {
                v2_pipeline_max_duration: Duration::from_secs(6),
                ..valid
            },
            TcpServerConfig {
                busy_poll_duration: Duration::from_micros(
                    crate::shared::network::TCP_BUSY_POLL_MAX_MICROS + 1,
                ),
                ..valid
            },
        ] {
            assert!(invalid.validate().is_err());
        }
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn reuse_port_binds_every_listener_to_the_same_endpoint()
    -> Result<(), Box<dyn std::error::Error>> {
        let (use_case, _directory) = tcp_fixture("tcp-reuse-port").await?;
        let server = TcpKvServer::bind_with_config(
            "127.0.0.1:0",
            DashMapEngine::new(use_case),
            EngineTarget::Hot,
            TcpServerConfig {
                listener_count: 2,
                ..TcpServerConfig::default()
            },
        )
        .await?;
        let addresses = server
            .listeners
            .iter()
            .map(TcpListener::local_addr)
            .collect::<io::Result<Vec<_>>>()?;
        assert_eq!(addresses, vec![addresses[0]; 2]);
        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn linux_busy_poll_reports_setsockopt_failures() {
        struct InvalidSocket;

        impl AsRawFd for InvalidSocket {
            fn as_raw_fd(&self) -> RawFd {
                -1
            }
        }

        let error = configure_busy_poll(&InvalidSocket, Duration::from_micros(1))
            .expect_err("invalid socket descriptor must fail");
        assert_eq!(error.raw_os_error(), Some(libc::EBADF));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn linux_busy_poll_requires_an_exact_epoll_host_budget() {
        assert!(validate_linux_busy_poll_budget("25\n", Duration::from_micros(25)).is_ok());
        for value in ["0", "50", "invalid"] {
            assert!(validate_linux_busy_poll_budget(value, Duration::from_micros(25)).is_err());
        }
    }

    #[test]
    fn v2_operation_dimensions_and_error_translation_are_total() {
        let operations = [
            (V2Opcode::Ping, 0),
            (V2Opcode::Get, 1),
            (V2Opcode::Set, 2),
            (V2Opcode::Del, 3),
            (V2Opcode::Exists, 4),
            (V2Opcode::Stats, 6),
            (V2Opcode::DetailedStats, 7),
        ];
        for (opcode, expected) in operations {
            assert_eq!(engine_operation_index(opcode), expected);
        }

        for (error, expected_code, expected_message) in [
            (
                KvError::WarmQueueFull { partition: 0 },
                EngineErrorCode::BACKPRESSURE,
                "engine is saturated",
            ),
            (
                KvError::Closed,
                EngineErrorCode::ENGINE_UNAVAILABLE,
                "engine is unavailable",
            ),
            (
                KvError::InvalidRequest("fixture"),
                EngineErrorCode::INVALID_REQUEST,
                "invalid request: fixture",
            ),
            (
                KvError::InvalidData("fixture"),
                EngineErrorCode::INTERNAL,
                "engine request failed",
            ),
        ] {
            let mut encoded = BytesMut::new();
            append_v2_error_response(&mut encoded, &error).expect("error response");
            let header = try_decode_v2_response_header(&encoded)
                .expect("decode response")
                .expect("response header");
            let decoded = decode_v2_error_payload(&encoded[V2_RESPONSE_HEADER_BYTES..]);
            assert_eq!(header.status, V2Status::Error);
            assert!(matches!(
                decoded,
                Ok(KvError::RemoteEngine { code, ref message })
                    if code == expected_code.as_u16() && message == expected_message
            ));
        }
    }

    #[test]
    fn telemetry_channels_are_independently_opt_in() {
        let telemetry = TcpServerTelemetry {
            metrics: None,
            otel: None,
            tracing_enabled: false,
            trace_sequence: None,
        };
        assert!(!telemetry.metrics_enabled());
        assert!(!telemetry.external_telemetry_enabled());
        assert!(!telemetry.request_observation_enabled());
        assert!(request_span(false, 1, "get", 64).is_none());
        assert_eq!(telemetry.snapshot(), TcpServerStats::default());

        let local = Arc::new(TcpServerMetrics::new());
        local.operations[1].observe(1_000, false);
        let local_telemetry = TcpServerTelemetry {
            metrics: Some(local),
            otel: None,
            tracing_enabled: false,
            trace_sequence: None,
        };
        let snapshot = local_telemetry.snapshot();
        assert!(local_telemetry.request_observation_enabled());
        assert_eq!(snapshot.operations[1].requests, 1);
        assert_eq!(snapshot.operations[1].latency_ns.samples, 1);

        let trace_only = TcpServerTelemetry {
            metrics: None,
            otel: None,
            tracing_enabled: true,
            trace_sequence: Some(Arc::new(AlignedAtomicU64::new(0))),
        };
        assert!(trace_only.external_telemetry_enabled());
        assert!(trace_only.request_observation_enabled());
        assert!(!trace_only.metrics_enabled());
        assert!(trace_only.otel.is_none());
        assert!(request_span(true, 2, "get", 64).is_some());

        let otel = TcpOtelMetrics::new();
        otel.observe_request(1, Duration::from_micros(50), false);
        otel.observe_request(1, Duration::from_micros(50), true);
    }

    #[tokio::test]
    async fn enabled_external_telemetry_preserves_tcp_request_behavior()
    -> Result<(), Box<dyn std::error::Error>> {
        let (use_case, _directory) = tcp_fixture("tcp-external-telemetry").await?;
        let config = TcpServerConfig {
            metrics_enabled: true,
            external_telemetry_enabled: true,
            ..TcpServerConfig::default()
        };
        let server = TcpKvServer::bind_with_config(
            "127.0.0.1:0",
            DashMapEngine::new(use_case),
            EngineTarget::Hot,
            config,
        )
        .await?;
        let address = server.local_addr()?.to_string();
        let telemetry = server.telemetry();
        let shutdown = CancellationToken::new();
        let server_shutdown = shutdown.clone();
        let server_task =
            tokio::spawn(async move { server.run_until(server_shutdown.cancelled()).await });

        let mut client = KvClient::connect(&address, EngineTarget::Hot).await?;
        client.ping().await?;
        drop(client);
        shutdown.cancel();
        timeout(Duration::from_secs(1), server_task).await???;

        let snapshot = telemetry.snapshot();
        assert!(telemetry.external_telemetry_enabled());
        assert_eq!(snapshot.requests, 1);
        assert_eq!(snapshot.operations[0].requests, 1);
        Ok(())
    }

    #[tokio::test]
    async fn connection_drain_and_join_observation_cover_terminal_task_states() {
        observe_optional_connection_result(None);
        let successful = tokio::spawn(async { Ok(()) });
        observe_optional_connection_result(Some(successful.await));

        let failed = tokio::spawn(async { Err(std::io::Error::other("connection fixture")) });
        observe_connection_result(failed.await);

        let cancelled = tokio::spawn(std::future::pending::<std::io::Result<()>>());
        cancelled.abort();
        observe_connection_result(cancelled.await);

        let panicked = tokio::spawn(panic_connection_fixture());
        observe_connection_result(panicked.await);

        let mut connections = JoinSet::new();
        connections.spawn(std::future::pending::<std::io::Result<()>>());
        drain_connections(&mut connections, Duration::ZERO).await;
        assert!(connections.is_empty());
    }

    async fn tcp_fixture(
        name: &str,
    ) -> Result<(Arc<KvUseCase>, tempfile::TempDir), Box<dyn std::error::Error>> {
        let directory = tempfile::tempdir()?;
        let disk = Arc::new(BitcaskDiskRepository::open(
            &directory.path().join(format!("{name}.log")),
        )?);
        let policy: Arc<dyn StoragePolicy> = Arc::new(DefaultStoragePolicy);
        let use_case = Arc::new(KvUseCase::new(
            Arc::new(DashMapCacheRepository::new()),
            disk,
            policy,
        )?);
        Ok((use_case, directory))
    }

    struct MalformedReadBrokenWrite {
        input: Vec<u8>,
        offset: usize,
    }

    impl MalformedReadBrokenWrite {
        fn new(payload: &[u8]) -> Self {
            Self {
                input: payload.to_vec(),
                offset: 0,
            }
        }
    }

    impl AsyncRead for MalformedReadBrokenWrite {
        fn poll_read(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buffer: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            let remaining = &self.input[self.offset..];
            if remaining.is_empty() {
                return Poll::Ready(Ok(()));
            }
            let count = remaining.len().min(buffer.remaining());
            buffer.put_slice(&remaining[..count]);
            self.offset += count;
            Poll::Ready(Ok(()))
        }
    }

    impl AsyncWrite for MalformedReadBrokenWrite {
        fn poll_write(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            _buffer: &[u8],
        ) -> Poll<io::Result<usize>> {
            Poll::Ready(Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "injected response write failure",
            )))
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "injected response flush failure",
            )))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    struct PendingWrite;

    impl AsyncWrite for PendingWrite {
        fn poll_write(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            _buffer: &[u8],
        ) -> Poll<io::Result<usize>> {
            Poll::Pending
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Pending
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    struct PartialVectoredWriter {
        output: Vec<u8>,
        max_bytes_per_write: usize,
    }

    impl AsyncWrite for PartialVectoredWriter {
        fn poll_write(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buffer: &[u8],
        ) -> Poll<io::Result<usize>> {
            let written = buffer.len().min(self.max_bytes_per_write);
            self.output.extend_from_slice(&buffer[..written]);
            Poll::Ready(Ok(written))
        }

        fn poll_write_vectored(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buffers: &[IoSlice<'_>],
        ) -> Poll<io::Result<usize>> {
            let mut remaining = self.max_bytes_per_write;
            let mut written = 0usize;
            for buffer in buffers {
                if remaining == 0 {
                    break;
                }
                let count = buffer.len().min(remaining);
                self.output.extend_from_slice(&buffer[..count]);
                written += count;
                remaining -= count;
            }
            Poll::Ready(Ok(written))
        }

        fn is_write_vectored(&self) -> bool {
            true
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn native_v2_vectored_get_batch_preserves_order_across_partial_writes()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut headers = BytesMut::new();
        let mut pending_values = Vec::new();
        append_v2_value_response(
            &mut headers,
            &mut pending_values,
            EngineValue::from(Bytes::from_static(b"one")),
        )?;
        append_v2_empty_response(&mut headers, V2Status::NotFound)?;
        append_v2_value_response(
            &mut headers,
            &mut pending_values,
            EngineValue::from(Bytes::from_static(b"two")),
        )?;

        let mut expected = BytesMut::new();
        append_v2_response(&mut expected, V2Status::Value, b"one")?;
        append_v2_empty_response(&mut expected, V2Status::NotFound)?;
        append_v2_response(&mut expected, V2Status::Value, b"two")?;

        let mut writer = PartialVectoredWriter {
            output: Vec::new(),
            max_bytes_per_write: 2,
        };
        write_all_v2_vectored(&mut writer, &headers, &pending_values).await?;
        assert_eq!(writer.output, expected);
        Ok(())
    }

    #[tokio::test]
    async fn native_v2_vectored_write_zero_fails_closed() -> Result<(), Box<dyn std::error::Error>>
    {
        let mut headers = BytesMut::new();
        let mut pending_values = Vec::new();
        append_v2_value_response(
            &mut headers,
            &mut pending_values,
            EngineValue::from(Bytes::from_static(b"value")),
        )?;
        let mut writer = PartialVectoredWriter {
            output: Vec::new(),
            max_bytes_per_write: 0,
        };

        let error = write_all_v2_vectored(&mut writer, &headers, &pending_values)
            .await
            .expect_err("zero-byte vectored writes must fail");
        assert_eq!(error.kind(), io::ErrorKind::WriteZero);
        Ok(())
    }

    #[tokio::test]
    async fn native_v2_flushes_complete_frames_before_rejecting_truncated_tail()
    -> Result<(), Box<dyn std::error::Error>> {
        let (use_case, _directory) = tcp_fixture("tcp-v2-truncated-tail").await?;
        let telemetry = TcpServerTelemetry {
            metrics: Some(Arc::new(TcpServerMetrics::new())),
            otel: None,
            tracing_enabled: false,
            trace_sequence: None,
        };
        let (mut client, server) = tokio::io::duplex(256);
        let mut request = BytesMut::new();
        append_v2_request_header(&mut request, V2RequestMode::Direct, V2Opcode::Ping, 0)?;
        request.extend_from_slice(&[V2Opcode::Get as u8]);

        let server_result = handle_connection(
            server,
            DashMapEngine::new(use_case),
            TcpServerConfig::default(),
            EngineTarget::Hot,
            telemetry.clone(),
            CancellationToken::new(),
        );
        let client_result = async {
            client.write_all(&request).await?;
            client.shutdown().await?;
            let mut response = [0_u8; V2_RESPONSE_HEADER_BYTES];
            client.read_exact(&mut response).await?;
            let header = try_decode_v2_response_header(&response)
                .map_err(io::Error::other)?
                .ok_or_else(|| io::Error::other("missing PING response header"))?;
            assert_eq!(header.status, V2Status::Ok);
            Ok::<(), io::Error>(())
        };

        let (server_result, client_result) = tokio::join!(server_result, client_result);
        client_result?;
        let error = server_result.expect_err("truncated tail must fail closed");
        assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
        assert_eq!(telemetry.snapshot().protocol_errors, 1);
        Ok(())
    }

    #[tokio::test]
    async fn native_v2_batch_write_failure_is_observable_and_drains_pending_requests()
    -> Result<(), Box<dyn std::error::Error>> {
        let telemetry = TcpServerTelemetry {
            metrics: Some(Arc::new(TcpServerMetrics::new())),
            otel: None,
            tracing_enabled: false,
            trace_sequence: None,
        };
        let mut transport = MalformedReadBrokenWrite::new(&[]);
        let mut write_buffer = BytesMut::new();
        let mut pending_values = Vec::new();
        let mut observations = EnabledRequestObservations::default();

        flush_v2_batch(
            &mut transport,
            &mut write_buffer,
            &mut pending_values,
            &mut observations,
            V2BatchSummary {
                operations: 0,
                encoded_response_bytes: 0,
            },
            Duration::from_secs(1),
            &telemetry,
        )
        .await?;
        assert_eq!(telemetry.snapshot().v2_batches, 0);

        write_buffer.extend_from_slice(b"response");
        telemetry.record_request_started();
        observations.push(PendingRequestObservation {
            span: None,
            operation_index: 1,
            started: Instant::now(),
            response_failed: false,
        });
        let error = flush_v2_batch(
            &mut transport,
            &mut write_buffer,
            &mut pending_values,
            &mut observations,
            V2BatchSummary {
                operations: 1,
                encoded_response_bytes: 8,
            },
            Duration::from_secs(1),
            &telemetry,
        )
        .await
        .expect_err("injected v2 batch write failure must propagate");
        assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
        assert!(observations.pending.is_empty());

        let stats = telemetry.snapshot();
        assert_eq!(stats.v2_batches, 1);
        assert_eq!(stats.v2_batch_errors, 1);
        assert_eq!(stats.v2_batch_operations, 1);
        assert_eq!(stats.v2_batch_operations_max, 1);
        assert_eq!(stats.v2_batch_bytes, 8);
        assert_eq!(stats.v2_batch_bytes_max, 8);
        assert_eq!(stats.requests, 1);
        assert_eq!(stats.request_errors, 1);
        assert_eq!(stats.operations[1].requests, 1);
        assert_eq!(stats.operations[1].errors, 1);
        Ok(())
    }

    #[tokio::test]
    async fn bind_setup_and_response_encoding_propagate_typed_failures()
    -> Result<(), Box<dyn std::error::Error>> {
        let (use_case, _directory) = tcp_fixture("tcp-injected-errors").await?;
        let invalid = TcpServerConfig {
            max_connections: 0,
            ..TcpServerConfig::default()
        };
        assert!(
            TcpKvServer::bind_with_config(
                "127.0.0.1:0",
                DashMapEngine::new(Arc::clone(&use_case)),
                EngineTarget::Hot,
                invalid,
            )
            .await
            .is_err()
        );

        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let client = TcpStream::connect(listener.local_addr()?).await?;
        let (server_stream, peer) = listener.accept().await?;
        let permit = Arc::new(Semaphore::new(1))
            .try_acquire_owned()
            .expect("fixture semaphore has one permit");
        let telemetry = TcpServerTelemetry {
            metrics: Some(Arc::new(TcpServerMetrics::new())),
            otel: None,
            tracing_enabled: false,
            trace_sequence: None,
        };
        let error = run_connection_after_setup(
            Err(io::Error::other("socket setup fixture")),
            server_stream,
            DashMapEngine::new(Arc::clone(&use_case)),
            ConnectionContext {
                peer,
                connection_id: 1,
                config: TcpServerConfig::default(),
                target: EngineTarget::Hot,
                telemetry: telemetry.clone(),
                shutdown: CancellationToken::new(),
            },
        )
        .await
        .expect_err("injected socket setup must fail");
        assert_eq!(error.kind(), io::ErrorKind::Other);
        drop(permit);
        drop(client);

        let mut valid_request = BytesMut::new();
        append_v2_request_header(&mut valid_request, V2RequestMode::Direct, V2Opcode::Ping, 0)?;
        let error = handle_connection(
            MalformedReadBrokenWrite::new(&valid_request),
            DashMapEngine::new(Arc::clone(&use_case)),
            TcpServerConfig::default(),
            EngineTarget::Hot,
            telemetry.clone(),
            CancellationToken::new(),
        )
        .await
        .expect_err("native v2 response write failure must propagate");
        assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);

        let mut malformed_request = vec![0; 13];
        malformed_request[0] = 0xff;
        malformed_request[1..9].copy_from_slice(&1_u64.to_le_bytes());
        let error = handle_connection(
            MalformedReadBrokenWrite::new(&malformed_request),
            DashMapEngine::new(use_case),
            TcpServerConfig::default(),
            EngineTarget::Hot,
            telemetry.clone(),
            CancellationToken::new(),
        )
        .await
        .expect_err("unknown native v2 opcode must fail closed");
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert_eq!(telemetry.snapshot().protocol_errors, 1);
        Ok(())
    }

    #[cfg(unix)]
    fn set_receive_buffer(stream: &TcpStream, bytes: libc::c_int) -> io::Result<()> {
        // SAFETY: setsockopt reads the provided integer during this call and
        // does not retain its pointer. The stream keeps ownership of the fd.
        let result = unsafe {
            libc::setsockopt(
                stream.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_RCVBUF,
                std::ptr::from_ref(&bytes).cast(),
                std::mem::size_of_val(&bytes) as libc::socklen_t,
            )
        };
        if result == 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }

    #[cfg(unix)]
    fn reset_on_drop(stream: &TcpStream) -> io::Result<()> {
        let linger = libc::linger {
            l_onoff: 1,
            l_linger: 0,
        };
        // SAFETY: setsockopt copies the linger value synchronously and the
        // TcpStream remains the sole owner of its descriptor.
        let result = unsafe {
            libc::setsockopt(
                stream.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_LINGER,
                std::ptr::from_ref(&linger).cast(),
                std::mem::size_of_val(&linger) as libc::socklen_t,
            )
        };
        if result == 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn connection_write_failures_propagate_after_metrics_are_recorded()
    -> Result<(), Box<dyn std::error::Error>> {
        let (use_case, _directory) = tcp_fixture("tcp-write-failures").await?;
        let large_key = Bytes::from_static(b"large-response");
        use_case
            .set(
                large_key.clone(),
                Bytes::from(vec![7; 4 * 1024 * 1024]),
                None,
                StorageClass::Hot,
            )
            .await?;
        let server = TcpKvServer::bind_with_config(
            "127.0.0.1:0",
            DashMapEngine::new(Arc::clone(&use_case)),
            EngineTarget::Hot,
            TcpServerConfig {
                metrics_enabled: true,
                ..TcpServerConfig::default()
            },
        )
        .await?;
        let addr = server.local_addr()?;
        let telemetry = server.telemetry();
        let shutdown = CancellationToken::new();
        let server_shutdown = shutdown.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_test_writer()
            .with_max_level(tracing::Level::TRACE)
            .finish();
        let task = tokio::spawn(
            async move { server.run_until(server_shutdown.cancelled()).await }
                .with_subscriber(subscriber),
        );

        let mut stream = TcpStream::connect(addr).await?;
        set_receive_buffer(&stream, 1_024)?;
        let mut request_frame = BytesMut::new();
        append_v2_request_header(
            &mut request_frame,
            V2RequestMode::Direct,
            V2Opcode::Get,
            large_key.len(),
        )?;
        request_frame.extend_from_slice(&large_key);
        stream.write_all(&request_frame).await?;
        timeout(Duration::from_secs(1), async {
            while telemetry.snapshot().requests == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await?;
        reset_on_drop(&stream)?;
        drop(stream);
        timeout(Duration::from_secs(1), async {
            while telemetry.snapshot().request_errors == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await?;

        let mut stream = TcpStream::connect(addr).await?;
        set_receive_buffer(&stream, 1_024)?;
        for _ in 0..4_096 {
            if stream.write_all(b"invalid").await.is_err() {
                break;
            }
        }
        reset_on_drop(&stream)?;
        drop(stream);
        timeout(Duration::from_secs(1), async {
            while telemetry.snapshot().protocol_errors == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await?;

        shutdown.cancel();
        timeout(Duration::from_secs(1), task).await???;
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn server_loop_propagates_listener_accept_failure()
    -> Result<(), Box<dyn std::error::Error>> {
        let (use_case, _directory) = tcp_fixture("tcp-accept-error").await?;
        let server = TcpKvServer::bind(
            "127.0.0.1:0",
            DashMapEngine::new(use_case),
            EngineTarget::Hot,
        )
        .await?;
        // SAFETY: shutdown does not close or transfer ownership of the listener
        // descriptor; TcpListener remains its sole owner and drops it normally.
        let result = unsafe {
            libc::shutdown(
                server
                    .listeners
                    .first()
                    .expect("server listener")
                    .as_raw_fd(),
                libc::SHUT_RDWR,
            )
        };
        assert_eq!(result, 0);

        let error = timeout(Duration::from_secs(1), server.run_until(future::pending()))
            .await
            .expect("accept must wake after listener shutdown")
            .expect_err("shutdown listener must reject accept");
        assert!(
            matches!(
                error.kind(),
                io::ErrorKind::InvalidInput | io::ErrorKind::NotConnected | io::ErrorKind::Other
            ),
            "unexpected accept error: {error}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn process_lifetime_run_adapter_enters_the_cancellable_server_loop()
    -> Result<(), Box<dyn std::error::Error>> {
        let directory = tempfile::tempdir()?;
        let disk = Arc::new(BitcaskDiskRepository::open(
            &directory.path().join("tcp-run-adapter.log"),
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

        let task = tokio::spawn(server.run());
        tokio::task::yield_now().await;
        task.abort();
        assert!(
            task.await
                .expect_err("run adapter must be cancelled")
                .is_cancelled()
        );
        Ok(())
    }

    #[tokio::test]
    async fn v2_send_timeout_and_trace_errors_are_typed() -> Result<(), Box<dyn std::error::Error>>
    {
        let telemetry = TcpServerTelemetry {
            metrics: Some(Arc::new(TcpServerMetrics::new())),
            otel: None,
            tracing_enabled: false,
            trace_sequence: None,
        };
        let mut output = BytesMut::from(&b"success"[..]);
        let mut pending_values = Vec::new();
        let mut observations = EnabledRequestObservations::default();
        flush_v2_batch(
            &mut tokio::io::sink(),
            &mut output,
            &mut pending_values,
            &mut observations,
            V2BatchSummary {
                operations: 1,
                encoded_response_bytes: 7,
            },
            Duration::from_secs(1),
            &telemetry,
        )
        .await?;
        assert_eq!(telemetry.snapshot().bytes_sent, 7);

        let mut output = BytesMut::from(&b"failure"[..]);
        assert!(
            flush_v2_batch(
                &mut MalformedReadBrokenWrite::new(&[]),
                &mut output,
                &mut pending_values,
                &mut observations,
                V2BatchSummary {
                    operations: 1,
                    encoded_response_bytes: 7,
                },
                Duration::from_secs(1),
                &telemetry,
            )
            .await
            .is_err()
        );
        let mut output = BytesMut::from(&b"timeout"[..]);
        assert_eq!(
            flush_v2_batch(
                &mut PendingWrite,
                &mut output,
                &mut pending_values,
                &mut observations,
                V2BatchSummary {
                    operations: 1,
                    encoded_response_bytes: 7,
                },
                Duration::from_millis(1),
                &telemetry,
            )
            .await
            .expect_err("send timeout")
            .kind(),
            std::io::ErrorKind::TimedOut
        );

        let span = tracing::info_span!("trace-id-coverage", trace_id = tracing::field::Empty);
        record_trace_id(&span, TraceId::INVALID);
        record_trace_id(&span, TraceId::from_bytes([1; 16]));

        Ok(())
    }
}
