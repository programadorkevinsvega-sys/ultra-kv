use std::array;
use std::future::Future;
use std::io;
use std::mem::size_of;
use std::net::SocketAddr;
#[cfg(target_os = "linux")]
use std::os::fd::AsRawFd;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::BytesMut;
use futures_util::{FutureExt, SinkExt, StreamExt};
use opentelemetry::metrics::{Counter, Histogram};
use opentelemetry::trace::TraceContextExt;
use opentelemetry::{KeyValue, global};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::{JoinError, JoinSet};
use tokio::time::timeout;
use tokio_util::codec::{Framed, LengthDelimitedCodec};
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, debug, error, info, info_span, warn};
use tracing_opentelemetry::OpenTelemetrySpanExt;

use crate::application::engine::KvEngine;
use crate::application::use_cases::EngineStats;
use crate::domain::entities::storage::StorageClass;
use crate::infrastructure::protocol::bincode_codec::{encode_append_into, encoded_size};
use crate::infrastructure::protocol::v1_envelope::encode_v1_header;
use crate::infrastructure::protocol::{
    MAX_PROTOCOL_FRAME_BYTES, V1_HEADER_BYTES, V1_MAX_PIPELINE_BYTES, V1_MAX_PIPELINE_OPS, decode,
    decode_v1_envelope,
};
use crate::interfaces::dto::engine_messages::{
    BorrowedEngineRequest, EngineErrorCode, EngineResponse, engine_error_response,
};
use crate::interfaces::dto::messages::DetailedEngineStats;
use crate::shared::atomic::AlignedAtomicU64;
use crate::shared::engine_target::EngineTarget;
use crate::shared::error::KvError;
use crate::shared::metrics::{AtomicHistogram, PercentileSnapshot};
use crate::shared::network::TCP_BUSY_POLL_MAX_MICROS;

#[cfg(target_os = "linux")]
const LINUX_BUSY_POLL_SYSCTL: &str = "/proc/sys/net/core/busy_poll";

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
    pub max_connections: usize,
    pub max_frame_bytes: usize,
    pub idle_timeout: Duration,
    pub io_timeout: Duration,
    pub shutdown_grace: Duration,
    pub v1_pipeline_max_ops: usize,
    pub v1_pipeline_max_bytes: usize,
    pub v1_pipeline_max_duration: Duration,
    pub busy_poll_duration: Duration,
    pub metrics_enabled: bool,
    pub external_telemetry_enabled: bool,
}

impl Default for TcpServerConfig {
    fn default() -> Self {
        Self {
            max_connections: 1_024,
            max_frame_bytes: MAX_PROTOCOL_FRAME_BYTES,
            idle_timeout: Duration::from_secs(30),
            io_timeout: Duration::from_secs(5),
            shutdown_grace: Duration::from_secs(10),
            v1_pipeline_max_ops: 64,
            v1_pipeline_max_bytes: 16 * 1024 * 1024,
            v1_pipeline_max_duration: Duration::from_millis(1),
            busy_poll_duration: Duration::ZERO,
            metrics_enabled: false,
            external_telemetry_enabled: false,
        }
    }
}

impl TcpServerConfig {
    pub fn validate(self) -> io::Result<Self> {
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
        if self.v1_pipeline_max_ops == 0 || self.v1_pipeline_max_ops > V1_MAX_PIPELINE_OPS {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "v1_pipeline_max_ops must be between 1 and 4096",
            ));
        }
        if self.v1_pipeline_max_bytes < self.max_frame_bytes.saturating_add(size_of::<u32>()) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "v1_pipeline_max_bytes must fit at least one maximum-sized frame",
            ));
        }
        if self.v1_pipeline_max_bytes > V1_MAX_PIPELINE_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "v1_pipeline_max_bytes exceeds the protocol pipeline limit",
            ));
        }
        if self.v1_pipeline_max_duration.is_zero()
            || self.v1_pipeline_max_duration > self.io_timeout
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "v1_pipeline_max_duration must be positive and not exceed io_timeout",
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
    pub v1_batches: u64,
    pub v1_batch_errors: u64,
    pub v1_batch_operations: u64,
    pub v1_batch_operations_max: u64,
    pub v1_batch_bytes: u64,
    pub v1_batch_bytes_max: u64,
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
    v1_batches: Counter<u64>,
    v1_batch_operations: Histogram<u64>,
    v1_batch_bytes: Histogram<u64>,
    v1_batch_success: [KeyValue; 1],
    v1_batch_error: [KeyValue; 1],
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
            v1_batches: meter
                .u64_counter("ultrakv_tcp_v1_batches")
                .with_description("Completed UltraKV protocol v1 response batches")
                .build(),
            v1_batch_operations: meter
                .u64_histogram("ultrakv_tcp_v1_batch_operations")
                .with_description("Operations included in each protocol v1 response batch")
                .build(),
            v1_batch_bytes: meter
                .u64_histogram("ultrakv_tcp_v1_batch_bytes")
                .with_description("Encoded payload bytes in each protocol v1 response batch")
                .with_unit("By")
                .build(),
            v1_batch_success: [KeyValue::new("result", "success")],
            v1_batch_error: [KeyValue::new("result", "error")],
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

    fn observe_v1_batch(&self, operations: u64, bytes: u64, failed: bool) {
        let attributes = if failed {
            &self.v1_batch_error
        } else {
            &self.v1_batch_success
        };
        self.v1_batches.add(1, attributes);
        self.v1_batch_operations.record(operations, &[]);
        self.v1_batch_bytes.record(bytes, &[]);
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
    v1_batches: AlignedAtomicU64,
    v1_batch_errors: AlignedAtomicU64,
    v1_batch_operations: AlignedAtomicU64,
    v1_batch_operations_max: AlignedAtomicU64,
    v1_batch_bytes: AlignedAtomicU64,
    v1_batch_bytes_max: AlignedAtomicU64,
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
            v1_batches: AlignedAtomicU64::new(0),
            v1_batch_errors: AlignedAtomicU64::new(0),
            v1_batch_operations: AlignedAtomicU64::new(0),
            v1_batch_operations_max: AlignedAtomicU64::new(0),
            v1_batch_bytes: AlignedAtomicU64::new(0),
            v1_batch_bytes_max: AlignedAtomicU64::new(0),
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
            v1_batches: self.v1_batches.get(),
            v1_batch_errors: self.v1_batch_errors.get(),
            v1_batch_operations: self.v1_batch_operations.get(),
            v1_batch_operations_max: self.v1_batch_operations_max.get(),
            v1_batch_bytes: self.v1_batch_bytes.get(),
            v1_batch_bytes_max: self.v1_batch_bytes_max.get(),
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

    fn observe_v1_batch(&self, operations: usize, bytes: u64, failed: bool) {
        let operations = operations as u64;
        if let Some(metrics) = &self.metrics {
            metrics.v1_batches.inc();
            if failed {
                metrics.v1_batch_errors.inc();
            }
            metrics.v1_batch_operations.inc_by(operations);
            metrics.v1_batch_operations_max.update_max(operations);
            metrics.v1_batch_bytes.inc_by(bytes);
            metrics.v1_batch_bytes_max.update_max(bytes);
        }
        if let Some(otel) = &self.otel {
            otel.observe_v1_batch(operations, bytes, failed);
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
    listener: TcpListener,
    engine: E,
    config: TcpServerConfig,
    target: EngineTarget,
    telemetry: TcpServerTelemetry,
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
        let listener = TcpListener::bind(addr).await?;
        configure_busy_poll(&listener, config.busy_poll_duration)?;
        let metrics = config
            .metrics_enabled
            .then(|| Arc::new(TcpServerMetrics::new()));
        let otel = (config.metrics_enabled && config.external_telemetry_enabled)
            .then(|| Arc::new(TcpOtelMetrics::new()));
        let trace_sequence = (metrics.is_none() && config.external_telemetry_enabled)
            .then(|| Arc::new(AlignedAtomicU64::new(0)));
        Ok(Self {
            listener,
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
        let local_addr = self.listener.local_addr().ok();
        let semaphore = Arc::new(Semaphore::new(self.config.max_connections));
        let connection_shutdown = CancellationToken::new();
        let mut connections = JoinSet::new();
        let telemetry = self.telemetry.clone();

        info!(
            ?local_addr,
            max_connections = self.config.max_connections,
            max_frame_bytes = self.config.max_frame_bytes,
            metrics_enabled = self.config.metrics_enabled,
            external_telemetry_enabled = self.config.external_telemetry_enabled,
            busy_poll_micros = self.config.busy_poll_duration.as_micros(),
            protocol = "native_v1",
            target = %self.target,
            "ultra-kv tcp server listening"
        );

        loop {
            tokio::select! {
                _ = &mut shutdown => {
                    info!("tcp server shutdown requested");
                    break;
                }
                accept_result = self.listener.accept() => {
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

                    let engine = self.engine.clone();
                    let config = self.config;
                    let target = self.target;
                    let telemetry = telemetry.clone();
                    let shutdown = connection_shutdown.clone();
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

        connection_shutdown.cancel();
        drain_connections(&mut connections, self.config.shutdown_grace).await;

        let stats = telemetry.snapshot();
        info!(
            accepted_connections = stats.accepted_connections,
            rejected_connections = stats.rejected_connections,
            completed_connections = stats.completed_connections,
            requests = stats.requests,
            request_errors = stats.request_errors,
            protocol_errors = stats.protocol_errors,
            timeouts = stats.timeouts,
            v1_batches = stats.v1_batches,
            v1_batch_errors = stats.v1_batch_errors,
            v1_batch_operations = stats.v1_batch_operations,
            v1_batch_operations_max = stats.v1_batch_operations_max,
            v1_batch_bytes = stats.v1_batch_bytes,
            v1_batch_bytes_max = stats.v1_batch_bytes_max,
            "tcp server stopped"
        );
        Ok(())
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    pub fn telemetry(&self) -> TcpServerTelemetry {
        self.telemetry.clone()
    }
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
    let codec = LengthDelimitedCodec::builder()
        .max_frame_length(config.max_frame_bytes)
        .new_codec();
    let mut framed = Framed::new(stream, codec);

    if telemetry.request_observation_enabled() {
        handle_native_v1_connection(
            &mut framed,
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
        handle_native_v1_connection(
            &mut framed,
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
    fn observe_immediate(
        &mut self,
        telemetry: &TcpServerTelemetry,
        observation: PendingRequestObservation,
        send_failed: bool,
    );
    fn observe_batch(&mut self, telemetry: &TcpServerTelemetry, send_failed: bool);
}

struct DisabledRequestObservations;

impl RequestObservations for DisabledRequestObservations {
    const ENABLED: bool = false;

    #[inline(always)]
    fn push(&mut self, _observation: PendingRequestObservation) {}

    #[inline(always)]
    fn observe_immediate(
        &mut self,
        _telemetry: &TcpServerTelemetry,
        _observation: PendingRequestObservation,
        _send_failed: bool,
    ) {
    }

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

    fn observe_immediate(
        &mut self,
        telemetry: &TcpServerTelemetry,
        observation: PendingRequestObservation,
        send_failed: bool,
    ) {
        observe_pending_request(telemetry, observation, send_failed);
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

async fn handle_native_v1_connection<S, E, O>(
    framed: &mut Framed<S, LengthDelimitedCodec>,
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
    loop {
        let next_frame = tokio::select! {
            _ = shutdown.cancelled() => return Ok(()),
            result = timeout(config.idle_timeout, framed.next()) => result,
        };
        let first_frame = match next_frame {
            Err(_) => {
                telemetry.timeout();
                report_idle_timeout();
                return Ok(());
            }
            Ok(None) => return Ok(()),
            Ok(Some(Err(error))) => {
                telemetry.protocol_error();
                return Err(error);
            }
            Ok(Some(Ok(frame))) => frame,
        };

        let mut batch_started = Instant::now();
        let mut batch_ops = 0usize;
        let mut batch_payload_bytes = 0u64;
        let mut next_frame = Some(first_frame);
        let mut peer_closed = false;

        while let Some(frame) = next_frame.take() {
            if O::ENABLED {
                telemetry.bytes_received(frame.len() as u64);
            }
            let prepared = match prepare_targeted_frame::<E, O>(
                engine,
                frame.as_ref(),
                TargetedFrameContext {
                    endpoint_target,
                    config,
                    telemetry,
                },
            )
            .await
            {
                Ok(observation) => observation,
                Err(error) => {
                    if !framed.write_buffer().is_empty() {
                        flush_targeted_batch(
                            framed,
                            &mut observations,
                            batch_ops,
                            batch_payload_bytes,
                            config.io_timeout,
                            telemetry,
                        )
                        .await?;
                    }
                    return Err(error);
                }
            };
            let PreparedTargetedFrame {
                targeted,
                mut observation,
            } = prepared;
            let max_frame_bytes = framed.codec().max_frame_length();
            let frame_size = match targeted_response_frame_size(&targeted.response, max_frame_bytes)
            {
                Ok(frame_size) => frame_size,
                Err(error) => {
                    if let Some(observation) = observation.take() {
                        observations.observe_immediate(telemetry, observation, true);
                    }
                    if !framed.write_buffer().is_empty() {
                        flush_targeted_batch(
                            framed,
                            &mut observations,
                            batch_ops,
                            batch_payload_bytes,
                            config.io_timeout,
                            telemetry,
                        )
                        .await?;
                    }
                    return Err(error);
                }
            };
            let framed_bytes = frame_size.total_bytes;
            if batch_ops > 0
                && framed.write_buffer().len().saturating_add(framed_bytes)
                    > config.v1_pipeline_max_bytes
            {
                flush_targeted_batch(
                    framed,
                    &mut observations,
                    batch_ops,
                    batch_payload_bytes,
                    config.io_timeout,
                    telemetry,
                )
                .await?;
                batch_ops = 0;
                batch_payload_bytes = 0;
                batch_started = Instant::now();
            }
            let encoded_len = match append_targeted_response_frame(
                framed.write_buffer_mut(),
                targeted,
                frame_size,
            ) {
                Ok(encoded_len) => encoded_len,
                Err(error) => {
                    if let Some(observation) = observation.take() {
                        observations.observe_immediate(telemetry, observation, true);
                    }
                    if !framed.write_buffer().is_empty() {
                        flush_targeted_batch(
                            framed,
                            &mut observations,
                            batch_ops,
                            batch_payload_bytes,
                            config.io_timeout,
                            telemetry,
                        )
                        .await?;
                    }
                    return Err(error);
                }
            };
            batch_ops = batch_ops.saturating_add(1);
            batch_payload_bytes = batch_payload_bytes.saturating_add(encoded_len);
            if let Some(observation) = observation {
                observations.push(observation);
            }

            if batch_ops >= config.v1_pipeline_max_ops
                || framed.write_buffer().len() >= config.v1_pipeline_max_bytes
                || batch_started.elapsed() >= config.v1_pipeline_max_duration
            {
                break;
            }
            match framed.next().now_or_never() {
                Some(Some(Ok(frame))) => next_frame = Some(frame),
                Some(Some(Err(error))) => {
                    flush_targeted_batch(
                        framed,
                        &mut observations,
                        batch_ops,
                        batch_payload_bytes,
                        config.io_timeout,
                        telemetry,
                    )
                    .await?;
                    telemetry.protocol_error();
                    return Err(error);
                }
                Some(None) => peer_closed = true,
                None => {}
            }
        }

        flush_targeted_batch(
            framed,
            &mut observations,
            batch_ops,
            batch_payload_bytes,
            config.io_timeout,
            telemetry,
        )
        .await?;
        if peer_closed {
            return Ok(());
        }
    }
}

struct TargetedFrameContext<'telemetry> {
    endpoint_target: EngineTarget,
    config: TcpServerConfig,
    telemetry: &'telemetry TcpServerTelemetry,
}

struct PreparedTargetedFrame {
    targeted: TargetedResponse,
    observation: Option<PendingRequestObservation>,
}

async fn prepare_targeted_frame<E, O>(
    engine: &mut E,
    frame: &[u8],
    context: TargetedFrameContext<'_>,
) -> io::Result<PreparedTargetedFrame>
where
    E: KvEngine + Send,
    O: RequestObservations,
{
    let TargetedFrameContext {
        endpoint_target,
        config,
        telemetry,
    } = context;
    let request_started = O::ENABLED.then(Instant::now);
    let envelope = match decode_v1_envelope(frame) {
        Ok(envelope) => envelope,
        Err(err) => {
            telemetry.protocol_error();
            report_invalid_protocol(&err);
            return Err(io::Error::new(io::ErrorKind::InvalidData, err));
        }
    };
    if envelope.target != endpoint_target {
        telemetry.protocol_error();
        return Ok(PreparedTargetedFrame {
            targeted: TargetedResponse {
                target: envelope.target,
                request_id: envelope.request_id,
                response: EngineResponse::Error {
                    code: EngineErrorCode::TARGET_MISMATCH,
                    message: format!("endpoint serves only {endpoint_target}"),
                },
            },
            observation: None,
        });
    }

    let request = match decode::<BorrowedEngineRequest<'_>>(envelope.payload) {
        Ok(request) => request,
        Err(err) => {
            telemetry.protocol_error();
            report_invalid_protocol(&err);
            return Ok(PreparedTargetedFrame {
                targeted: TargetedResponse {
                    target: endpoint_target,
                    request_id: envelope.request_id,
                    response: EngineResponse::Error {
                        code: EngineErrorCode::PROTOCOL,
                        message: "invalid protocol payload".to_string(),
                    },
                },
                observation: None,
            });
        }
    };

    let observation = if O::ENABLED {
        telemetry.record_request_started();
        let operation_index = engine_operation_index(&request);
        let operation = TCP_OPERATIONS[operation_index];
        let span = request_span(
            telemetry.external_telemetry_enabled(),
            envelope.request_id,
            operation,
            frame.len(),
        );
        Some(PendingRequestObservation {
            span,
            operation_index,
            started: request_started.expect("enabled request observation has a start time"),
            response_failed: false,
        })
    } else {
        None
    };
    let operation_can_yield = engine_operation_future_can_yield::<E>(&request);
    let request_span = observation
        .as_ref()
        .and_then(|observation| observation.span.as_ref());
    let response = if let Some(span) = request_span {
        let operation =
            handle_engine_request(engine, endpoint_target, request).instrument(span.clone());
        if operation_can_yield {
            timeout(config.io_timeout, operation).await.ok()
        } else {
            Some(operation.await)
        }
    } else {
        let operation = handle_engine_request(engine, endpoint_target, request);
        if operation_can_yield {
            timeout(config.io_timeout, operation).await.ok()
        } else {
            Some(operation.await)
        }
    };
    let response = engine_response_or_timeout(response, telemetry);
    let response_failed = O::ENABLED && matches!(response, EngineResponse::Error { .. });
    Ok(PreparedTargetedFrame {
        targeted: TargetedResponse {
            target: endpoint_target,
            request_id: envelope.request_id,
            response,
        },
        observation: observation.map(|mut observation| {
            observation.response_failed = response_failed;
            observation
        }),
    })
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

fn engine_response_or_timeout(
    response: Option<EngineResponse>,
    telemetry: &TcpServerTelemetry,
) -> EngineResponse {
    match response {
        Some(response) => response,
        None => {
            telemetry.timeout();
            EngineResponse::Error {
                code: EngineErrorCode::ENGINE_UNAVAILABLE,
                message: "request timed out".to_string(),
            }
        }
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

struct TargetedResponse {
    target: EngineTarget,
    request_id: u64,
    response: EngineResponse,
}

#[derive(Clone, Copy)]
struct TargetedResponseFrameSize {
    payload_bytes: usize,
    envelope_bytes: usize,
    total_bytes: usize,
    frame_length: u32,
}

fn targeted_response_frame_size(
    response: &EngineResponse,
    max_frame_bytes: usize,
) -> io::Result<TargetedResponseFrameSize> {
    let payload_bytes = encoded_size(response).map_err(io::Error::other)?;
    let envelope_bytes = V1_HEADER_BYTES.saturating_add(payload_bytes);
    if envelope_bytes > max_frame_bytes || envelope_bytes > MAX_PROTOCOL_FRAME_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "response exceeds configured frame limit",
        ));
    }
    let frame_length = u32::try_from(envelope_bytes).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "response exceeds length-delimited frame capacity",
        )
    })?;
    Ok(TargetedResponseFrameSize {
        payload_bytes,
        envelope_bytes,
        total_bytes: size_of::<u32>().saturating_add(envelope_bytes),
        frame_length,
    })
}

async fn flush_targeted_batch<S, O>(
    framed: &mut Framed<S, LengthDelimitedCodec>,
    observations: &mut O,
    batch_operations: usize,
    encoded_payload_bytes: u64,
    io_timeout: Duration,
    telemetry: &TcpServerTelemetry,
) -> io::Result<()>
where
    S: AsyncWrite + Unpin + Send,
    O: RequestObservations,
{
    if framed.write_buffer().is_empty() {
        return Ok(());
    }
    let send_result =
        send_encoded_response::<O>(framed.flush(), encoded_payload_bytes, io_timeout, telemetry)
            .await;
    let send_failed = send_result.is_err();
    if O::ENABLED {
        telemetry.observe_v1_batch(batch_operations, encoded_payload_bytes, send_failed);
    }
    observations.observe_batch(telemetry, send_failed);
    send_result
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

fn append_targeted_response_frame(
    write_buffer: &mut BytesMut,
    targeted: TargetedResponse,
    frame_size: TargetedResponseFrameSize,
) -> io::Result<u64> {
    let frame_start = write_buffer.len();
    let envelope_start = frame_start.saturating_add(size_of::<u32>());
    let payload_start = envelope_start.saturating_add(V1_HEADER_BYTES);
    write_buffer.reserve(frame_size.total_bytes);
    write_buffer.extend_from_slice(&[0_u8; size_of::<u32>() + V1_HEADER_BYTES]);

    let written =
        match encode_append_into(&targeted.response, write_buffer, frame_size.payload_bytes) {
            Ok(written) => written,
            Err(error) => {
                write_buffer.truncate(frame_start);
                return Err(io::Error::other(error));
            }
        };
    if written != frame_size.payload_bytes {
        write_buffer.truncate(frame_start);
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "encoded response size changed while framing",
        ));
    }
    let payload_crc = crc32fast::hash(&write_buffer[payload_start..]);
    let mut header = [0_u8; V1_HEADER_BYTES];
    if let Err(error) = encode_v1_header(
        targeted.target,
        targeted.request_id,
        0,
        frame_size.payload_bytes,
        payload_crc,
        &mut header,
    ) {
        write_buffer.truncate(frame_start);
        return Err(io::Error::other(error));
    }
    write_buffer[frame_start..envelope_start]
        .copy_from_slice(&frame_size.frame_length.to_be_bytes());
    write_buffer[envelope_start..payload_start].copy_from_slice(&header);
    Ok(frame_size.envelope_bytes as u64)
}

async fn send_encoded_response<O>(
    send: impl Future<Output = io::Result<()>> + Send,
    encoded_len: u64,
    io_timeout: Duration,
    telemetry: &TcpServerTelemetry,
) -> io::Result<()>
where
    O: RequestObservations,
{
    match timeout(io_timeout, send).await {
        Ok(Ok(())) => {
            if O::ENABLED {
                telemetry.bytes_sent(encoded_len);
            }
            Ok(())
        }
        Ok(Err(err)) => Err(err),
        Err(_) => {
            if O::ENABLED {
                telemetry.timeout();
            }
            Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "response write timed out",
            ))
        }
    }
}

fn engine_operation_index(request: &BorrowedEngineRequest<'_>) -> usize {
    match request {
        BorrowedEngineRequest::Ping => 0,
        BorrowedEngineRequest::Get { .. } => 1,
        BorrowedEngineRequest::Set { .. } => 2,
        BorrowedEngineRequest::Del { .. } => 3,
        BorrowedEngineRequest::Exists { .. } => 4,
        BorrowedEngineRequest::Stats => 6,
        BorrowedEngineRequest::DetailedStats => 7,
    }
}

fn engine_operation_future_can_yield<E>(request: &BorrowedEngineRequest<'_>) -> bool
where
    E: KvEngine,
{
    match request {
        BorrowedEngineRequest::Ping
        | BorrowedEngineRequest::Stats
        | BorrowedEngineRequest::DetailedStats => false,
        BorrowedEngineRequest::Get { .. } => E::GET_FUTURES_CAN_YIELD,
        BorrowedEngineRequest::Set { .. } => E::SET_FUTURES_CAN_YIELD,
        BorrowedEngineRequest::Del { .. } => E::DELETE_FUTURES_CAN_YIELD,
        BorrowedEngineRequest::Exists { .. } => E::EXISTS_FUTURES_CAN_YIELD,
    }
}

async fn handle_engine_request<E>(
    engine: &mut E,
    target: EngineTarget,
    request: BorrowedEngineRequest<'_>,
) -> EngineResponse
where
    E: KvEngine,
{
    match request {
        BorrowedEngineRequest::Ping => EngineResponse::Pong,
        BorrowedEngineRequest::Get { key } => match engine.get(key).await {
            Ok(value) => EngineResponse::Value { value },
            Err(err) => engine_error_response(err),
        },
        BorrowedEngineRequest::Set { key, value, ttl_ms } => {
            match engine
                .set(key, value, ttl_ms, storage_class_for_target(target))
                .await
            {
                Ok(()) => EngineResponse::Ack,
                Err(err) => engine_error_response(err),
            }
        }
        BorrowedEngineRequest::Del { key } => match engine.delete(key).await {
            Ok(existed) => EngineResponse::Deleted { existed },
            Err(err) => engine_error_response(err),
        },
        BorrowedEngineRequest::Exists { key } => match engine.exists(key).await {
            Ok(exists) => EngineResponse::Exists { exists },
            Err(err) => engine_error_response(err),
        },
        BorrowedEngineRequest::Stats => {
            let stats = engine.stats();
            EngineResponse::Stats {
                hits: stats.hits,
                misses: stats.misses,
                items: stats.items,
            }
        }
        BorrowedEngineRequest::DetailedStats => EngineResponse::DetailedStats {
            stats: Box::new(detailed_stats(engine.stats())),
        },
    }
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
    #[cfg(unix)]
    use std::os::fd::AsRawFd;
    use std::pin::Pin;
    use std::sync::Arc;
    use std::task::{Context, Poll};
    use std::time::{Duration, Instant};

    use bytes::{Bytes, BytesMut};
    use futures_util::SinkExt;
    use opentelemetry::trace::TraceId;
    use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::Semaphore;
    use tokio::task::JoinSet;
    use tokio::time::timeout;
    use tokio_util::codec::{Framed, LengthDelimitedCodec};
    use tokio_util::sync::CancellationToken;
    use tracing::instrument::WithSubscriber as _;

    #[cfg(target_os = "linux")]
    use super::validate_linux_busy_poll_budget;
    use super::{
        ConnectionContext, EnabledRequestObservations, PendingRequestObservation,
        RequestObservations, TCP_OPERATIONS, TCP_REQUEST_DURATION_BUCKETS_SECONDS,
        TargetedResponse, TcpKvServer, TcpOtelMetrics, TcpServerConfig, TcpServerMetrics,
        TcpServerStats, TcpServerTelemetry, append_targeted_response_frame, configure_busy_poll,
        drain_connections, engine_error_response, engine_operation_future_can_yield,
        engine_operation_index, flush_targeted_batch, handle_connection, observe_connection_result,
        observe_optional_connection_result, record_trace_id, report_connection_cancelled,
        report_connection_drain_timeout, report_connection_rejected, report_idle_timeout,
        report_invalid_protocol, request_span, run_connection_after_setup, send_encoded_response,
        targeted_response_frame_size,
    };
    use crate::application::dashmap_engine::DashMapEngine;
    use crate::application::use_cases::KvUseCase;
    use crate::domain::entities::storage::StorageClass;
    use crate::domain::services::{DefaultStoragePolicy, StoragePolicy};
    use crate::infrastructure::disk::BitcaskDiskRepository;
    use crate::infrastructure::memory::{DashMapCacheRepository, HotEngine};
    use crate::infrastructure::protocol::{
        MAX_PROTOCOL_FRAME_BYTES, V1_MAX_PIPELINE_BYTES, V1_MAX_PIPELINE_OPS, decode,
        decode_v1_envelope, encode, encode_v1_envelope,
    };
    use crate::interfaces::dto::engine_messages::{
        BorrowedEngineRequest, EngineErrorCode, EngineRequest, EngineResponse,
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
    fn response_framing_reuses_capacity_and_rejects_oversized_payloads_atomically() {
        let mut write_buffer = BytesMut::with_capacity(64);
        let initial_capacity = write_buffer.capacity();
        let frame_size =
            targeted_response_frame_size(&EngineResponse::Pong, 64).expect("bounded response size");
        assert_eq!(
            append_targeted_response_frame(
                &mut write_buffer,
                TargetedResponse {
                    target: EngineTarget::Hot,
                    request_id: 1,
                    response: EngineResponse::Pong,
                },
                frame_size,
            )
            .expect("bounded response frame"),
            frame_size.envelope_bytes as u64
        );
        assert_eq!(&write_buffer[..4], &frame_size.frame_length.to_be_bytes());
        let envelope = decode_v1_envelope(&write_buffer[4..]).expect("response envelope");
        assert!(matches!(
            decode::<EngineResponse>(envelope.payload).expect("response payload"),
            EngineResponse::Pong
        ));

        write_buffer.clear();
        assert_eq!(write_buffer.capacity(), initial_capacity);
        write_buffer.extend_from_slice(b"sentinel");
        let before = write_buffer.clone();
        assert!(targeted_response_frame_size(&EngineResponse::Pong, 4).is_err());
        assert!(
            append_targeted_response_frame(
                &mut write_buffer,
                TargetedResponse {
                    target: EngineTarget::Hot,
                    request_id: 0,
                    response: EngineResponse::Pong,
                },
                frame_size,
            )
            .is_err()
        );
        assert_eq!(write_buffer, before);
    }

    #[test]
    fn tcp_v1_pipeline_configuration_accepts_exact_limits_and_rejects_every_boundary() {
        let valid = TcpServerConfig {
            max_frame_bytes: MAX_PROTOCOL_FRAME_BYTES,
            v1_pipeline_max_ops: V1_MAX_PIPELINE_OPS,
            v1_pipeline_max_bytes: V1_MAX_PIPELINE_BYTES,
            v1_pipeline_max_duration: Duration::from_secs(5),
            io_timeout: Duration::from_secs(5),
            ..TcpServerConfig::default()
        };
        assert!(valid.validate().is_ok());

        for invalid in [
            TcpServerConfig {
                v1_pipeline_max_ops: 0,
                ..valid
            },
            TcpServerConfig {
                v1_pipeline_max_ops: V1_MAX_PIPELINE_OPS + 1,
                ..valid
            },
            TcpServerConfig {
                v1_pipeline_max_bytes: MAX_PROTOCOL_FRAME_BYTES + 3,
                ..valid
            },
            TcpServerConfig {
                v1_pipeline_max_bytes: V1_MAX_PIPELINE_BYTES + 1,
                ..valid
            },
            TcpServerConfig {
                v1_pipeline_max_duration: Duration::ZERO,
                ..valid
            },
            TcpServerConfig {
                v1_pipeline_max_duration: Duration::from_secs(6),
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
    fn targeted_operation_dimensions_and_error_translation_are_total() {
        let operations = [
            (BorrowedEngineRequest::Ping, 0, false),
            (BorrowedEngineRequest::Get { key: b"get" }, 1, false),
            (
                BorrowedEngineRequest::Set {
                    key: b"set",
                    value: b"value",
                    ttl_ms: Some(1),
                },
                2,
                false,
            ),
            (BorrowedEngineRequest::Del { key: b"del" }, 3, false),
            (BorrowedEngineRequest::Exists { key: b"exists" }, 4, false),
            (BorrowedEngineRequest::Stats, 6, false),
            (BorrowedEngineRequest::DetailedStats, 7, false),
        ];
        for (request, expected, expected_can_yield) in operations {
            assert_eq!(engine_operation_index(&request), expected);
            assert_eq!(
                engine_operation_future_can_yield::<HotEngine>(&request),
                expected_can_yield
            );
        }

        let backpressure_errors = [
            KvError::WarmQueueFull { partition: 0 },
            KvError::WarmEnqueueTimeout {
                partition: 0,
                timeout_ms: 1,
            },
            KvError::WarmPipelineDegraded,
            KvError::DirectIoBufferPoolExhausted,
            KvError::DirectIoBufferAcquireTimeout { timeout_ms: 1 },
            KvError::CacheCapacityExhausted { max_entries: 1 },
            KvError::CacheMemoryCapacityExhausted { max_bytes: 1 },
        ];
        for error in backpressure_errors {
            assert!(matches!(
                engine_error_response(error),
                EngineResponse::Error { code, ref message }
                    if code == EngineErrorCode::BACKPRESSURE
                        && message == "engine is saturated"
            ));
        }

        for error in [KvError::Closed, KvError::WarmPipelineClosed] {
            assert!(matches!(
                engine_error_response(error),
                EngineResponse::Error { code, ref message }
                    if code == EngineErrorCode::ENGINE_UNAVAILABLE
                        && message == "engine is unavailable"
            ));
        }
        assert!(matches!(
            engine_error_response(KvError::InvalidRequest("fixture")),
            EngineResponse::Error { code, ref message }
                if code == EngineErrorCode::INVALID_REQUEST
                    && message == "invalid request: fixture"
        ));
        assert!(matches!(
            engine_error_response(KvError::InvalidData("fixture")),
            EngineResponse::Error { code, ref message }
                if code == EngineErrorCode::INTERNAL
                    && message == "engine request failed"
        ));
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
            let mut input = Vec::with_capacity(4 + payload.len());
            input.extend_from_slice(&(payload.len() as u32).to_be_bytes());
            input.extend_from_slice(payload);
            Self { input, offset: 0 }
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

    #[tokio::test]
    async fn targeted_v1_batch_write_failure_is_observable_and_drains_pending_requests()
    -> Result<(), Box<dyn std::error::Error>> {
        let telemetry = TcpServerTelemetry {
            metrics: Some(Arc::new(TcpServerMetrics::new())),
            otel: None,
            tracing_enabled: false,
            trace_sequence: None,
        };
        let transport = MalformedReadBrokenWrite::new(&[]);
        let mut framed = Framed::new(transport, LengthDelimitedCodec::new());
        let mut observations = EnabledRequestObservations::default();

        flush_targeted_batch(
            &mut framed,
            &mut observations,
            0,
            0,
            Duration::from_secs(1),
            &telemetry,
        )
        .await?;
        assert_eq!(telemetry.snapshot().v1_batches, 0);

        framed.write_buffer_mut().extend_from_slice(b"response");
        telemetry.record_request_started();
        observations.push(PendingRequestObservation {
            span: None,
            operation_index: 1,
            started: Instant::now(),
            response_failed: false,
        });
        let error = flush_targeted_batch(
            &mut framed,
            &mut observations,
            1,
            8,
            Duration::from_secs(1),
            &telemetry,
        )
        .await
        .expect_err("injected v1 batch write failure must propagate");
        assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
        assert!(observations.pending.is_empty());

        let stats = telemetry.snapshot();
        assert_eq!(stats.v1_batches, 1);
        assert_eq!(stats.v1_batch_errors, 1);
        assert_eq!(stats.v1_batch_operations, 1);
        assert_eq!(stats.v1_batch_operations_max, 1);
        assert_eq!(stats.v1_batch_bytes, 8);
        assert_eq!(stats.v1_batch_bytes_max, 8);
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

        let mut malformed_request = BytesMut::new();
        encode_v1_envelope(EngineTarget::Hot, 1, 0, b"invalid", &mut malformed_request)?;
        let error = handle_connection(
            MalformedReadBrokenWrite::new(&malformed_request),
            DashMapEngine::new(use_case),
            TcpServerConfig::default(),
            EngineTarget::Hot,
            telemetry.clone(),
            CancellationToken::new(),
        )
        .await
        .expect_err("invalid protocol error response write must propagate");
        assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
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

        let stream = TcpStream::connect(addr).await?;
        set_receive_buffer(&stream, 1_024)?;
        let mut framed = Framed::new(stream, LengthDelimitedCodec::new());
        let payload = encode(&EngineRequest::Get { key: large_key })?;
        let mut request_frame = BytesMut::new();
        encode_v1_envelope(
            EngineTarget::Hot,
            1,
            0,
            payload.as_ref(),
            &mut request_frame,
        )?;
        framed.send(request_frame.freeze()).await?;
        timeout(Duration::from_secs(1), async {
            while telemetry.snapshot().requests == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await?;
        let stream = framed.into_inner();
        reset_on_drop(&stream)?;
        drop(stream);
        timeout(Duration::from_secs(1), async {
            while telemetry.snapshot().request_errors == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await?;

        let stream = TcpStream::connect(addr).await?;
        set_receive_buffer(&stream, 1_024)?;
        let mut framed = Framed::new(stream, LengthDelimitedCodec::new());
        for _ in 0..4_096 {
            if framed.send(Bytes::from_static(b"invalid")).await.is_err() {
                break;
            }
        }
        let stream = framed.into_inner();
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
        let result = unsafe { libc::shutdown(server.listener.as_raw_fd(), libc::SHUT_RDWR) };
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
    async fn send_timeout_and_trace_errors_are_typed() -> Result<(), Box<dyn std::error::Error>> {
        let telemetry = TcpServerTelemetry {
            metrics: Some(Arc::new(TcpServerMetrics::new())),
            otel: None,
            tracing_enabled: false,
            trace_sequence: None,
        };
        send_encoded_response::<EnabledRequestObservations>(
            std::future::ready(Ok(())),
            7,
            Duration::from_secs(1),
            &telemetry,
        )
        .await?;
        assert_eq!(telemetry.snapshot().bytes_sent, 7);
        assert!(
            send_encoded_response::<EnabledRequestObservations>(
                std::future::ready(Err(std::io::Error::other("send fixture"))),
                0,
                Duration::from_secs(1),
                &telemetry,
            )
            .await
            .is_err()
        );
        assert_eq!(
            send_encoded_response::<EnabledRequestObservations>(
                std::future::pending(),
                0,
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
