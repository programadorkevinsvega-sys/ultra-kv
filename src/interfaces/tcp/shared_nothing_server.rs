use std::cell::RefCell;
use std::env;
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::{Buf, BytesMut};
use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;
use opentelemetry::metrics::{Counter, Gauge, Histogram, UpDownCounter};
use opentelemetry::{KeyValue, global};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::runtime::Builder;
use tokio::task::LocalSet;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, error, info, info_span, warn};

use crate::domain::entities::storage::StorageClass;
use crate::domain::ports::local_ram_engine::{
    LocalRamEngine, LocalRamEngineConfig, LocalRamEngineStats, LocalRamMemoryUsage,
};
use crate::infrastructure::protocol::{
    MAX_PROTOCOL_FRAME_BYTES, V2_DIRECT_REQUEST_HEADER_BYTES, V2_SET_PREFIX_BYTES, V2Opcode,
    V2RequestMode, V2Status, parse_v2_set_payload, try_decode_v2_request_header,
};
use crate::interfaces::dto::engine_messages::EngineErrorCode;
#[cfg(test)]
use crate::interfaces::dto::engine_messages::{
    BorrowedEngineRequest, EngineResponse, engine_error_response,
};
use crate::interfaces::dto::messages::DetailedEngineStats;
use crate::interfaces::dto::v2_wire::{
    append_v2_detailed_stats_response, append_v2_empty_response, append_v2_error_response,
    append_v2_response, append_v2_stats_response,
};
use crate::interfaces::tcp::server::{TCP_OPERATIONS, TCP_REQUEST_DURATION_BUCKETS_SECONDS};
use crate::shared::capacity::{detect_memory_capacity, parse_byte_size, parse_memory_limit};
use crate::shared::environment::load_dotenv;
use crate::shared::error::{KvError, KvResult};
use crate::shared::sharding::{shard_byte_capacity, shard_capacity, stable_shard_index};

pub const MAX_SHARED_NOTHING_SHARDS: usize = 64;
const FAILURE_TIMEOUT: usize = 1;
const FAILURE_IO: usize = 2;

#[derive(Clone, Copy)]
struct SharedNothingConnectionConfig {
    max_frame_bytes: usize,
    idle_timeout: Duration,
    io_timeout: Duration,
    external_telemetry_enabled: bool,
    shard: usize,
    shard_count: usize,
}

#[derive(Clone, Copy)]
struct SharedNothingShardCapacity {
    max_entries: usize,
    max_memory_bytes: u64,
}

struct SharedNothingOtelOperation {
    duration: [KeyValue; 1],
    success: [KeyValue; 2],
    error: [KeyValue; 2],
}

struct SharedNothingOtelMetrics {
    requests: Counter<u64>,
    request_duration: Histogram<f64>,
    connections: Counter<u64>,
    active_connections: UpDownCounter<i64>,
    failures: Counter<u64>,
    bytes: Counter<u64>,
    cache_memory: Gauge<u64>,
    operations: [SharedNothingOtelOperation; TCP_OPERATIONS.len()],
    connection_states: [[KeyValue; 1]; 4],
    failure_kinds: [[KeyValue; 1]; 3],
    byte_directions: [[KeyValue; 1]; 2],
    memory_kinds: [[KeyValue; 1]; 2],
}

impl SharedNothingOtelMetrics {
    fn new() -> Self {
        let meter = global::meter("ultra-kv-shared-nothing");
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
            connections: meter
                .u64_counter("ultrakv_tcp_connections")
                .with_description("UltraKV TCP connection lifecycle totals")
                .build(),
            active_connections: meter
                .i64_up_down_counter("ultrakv_tcp_active_connections")
                .with_description("Current active UltraKV TCP connections")
                .build(),
            failures: meter
                .u64_counter("ultrakv_tcp_failures")
                .with_description("UltraKV TCP failures by bounded kind")
                .build(),
            bytes: meter
                .u64_counter("ultrakv_tcp_bytes")
                .with_description("UltraKV TCP bytes by direction")
                .with_unit("By")
                .build(),
            cache_memory: meter
                .u64_gauge("ultrakv_cache_memory_bytes")
                .with_description("Shared-nothing cache memory usage and configured limit")
                .with_unit("By")
                .build(),
            operations: std::array::from_fn(|index| {
                let operation = TCP_OPERATIONS[index];
                SharedNothingOtelOperation {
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
            connection_states: [
                [KeyValue::new("state", "accepted")],
                [KeyValue::new("state", "rejected")],
                [KeyValue::new("state", "completed")],
                [KeyValue::new("state", "cancelled")],
            ],
            failure_kinds: [
                [KeyValue::new("kind", "protocol")],
                [KeyValue::new("kind", "timeout")],
                [KeyValue::new("kind", "io")],
            ],
            byte_directions: [
                [KeyValue::new("direction", "received")],
                [KeyValue::new("direction", "sent")],
            ],
            memory_kinds: [
                [KeyValue::new("kind", "used")],
                [KeyValue::new("kind", "limit")],
            ],
        }
    }

    fn observe(&self, operation: usize, elapsed: Duration, failed: bool) {
        let attributes = &self.operations[operation];
        self.requests.add(
            1,
            if failed {
                &attributes.error
            } else {
                &attributes.success
            },
        );
        self.request_duration
            .record(elapsed.as_secs_f64(), &attributes.duration);
    }

    fn connection_accepted(&self) {
        self.connections.add(1, &self.connection_states[0]);
        self.active_connections.add(1, &[]);
    }

    fn connection_rejected(&self) {
        self.connections.add(1, &self.connection_states[1]);
    }

    fn connection_completed(&self) {
        self.connections.add(1, &self.connection_states[2]);
        self.active_connections.add(-1, &[]);
    }

    fn connections_cancelled(&self, count: usize) {
        let count = count.min(i64::MAX as usize);
        self.connections
            .add(count as u64, &self.connection_states[3]);
        self.active_connections.add(-(count as i64), &[]);
    }

    fn failure(&self, kind: usize) {
        self.failures.add(1, &self.failure_kinds[kind]);
    }

    fn received(&self, bytes: usize) {
        self.bytes.add(bytes as u64, &self.byte_directions[0]);
    }

    fn sent(&self, bytes: usize) {
        self.bytes.add(bytes as u64, &self.byte_directions[1]);
    }

    fn observe_memory(&self, usage: LocalRamMemoryUsage) {
        self.cache_memory
            .record(usage.resident_bytes, &self.memory_kinds[0]);
        self.cache_memory
            .record(usage.limit_bytes, &self.memory_kinds[1]);
    }
}

#[derive(Debug, Clone)]
pub struct SharedNothingServerConfig {
    pub endpoints: Vec<SocketAddr>,
    pub max_key_bytes: usize,
    pub max_value_bytes: usize,
    pub max_ttl_ms: u64,
    pub max_connections_per_shard: usize,
    pub max_frame_bytes: usize,
    pub max_entries: usize,
    pub max_memory_bytes: u64,
    pub idle_timeout: Duration,
    pub io_timeout: Duration,
    pub shutdown_grace: Duration,
    pub metrics_enabled: bool,
    pub external_telemetry_enabled: bool,
}

impl SharedNothingServerConfig {
    pub fn from_env() -> KvResult<Self> {
        load_dotenv()?;
        let endpoints = required_env("ULTRA_KV_SHARED_NOTHING_ENDPOINTS")?
            .split(',')
            .map(str::trim)
            .map(|value| {
                value.parse::<SocketAddr>().map_err(|_| {
                    KvError::InvalidConfig(
                        "ULTRA_KV_SHARED_NOTHING_ENDPOINTS must contain socket addresses",
                    )
                })
            })
            .collect::<KvResult<Vec<_>>>()?;
        let expected_shards = required_usize("ULTRA_KV_SHARED_NOTHING_SHARDS")?;
        if endpoints.len() != expected_shards {
            return Err(KvError::InvalidConfig(
                "ULTRA_KV_SHARED_NOTHING_SHARDS must match the endpoint count",
            ));
        }
        let config = Self {
            endpoints,
            max_key_bytes: required_byte_usize("ULTRA_KV_MAX_KEY_BYTES")?,
            max_value_bytes: required_byte_usize("ULTRA_KV_MAX_VALUE_BYTES")?,
            max_ttl_ms: required_u64("ULTRA_KV_MAX_TTL_MS")?,
            max_connections_per_shard: required_usize(
                "ULTRA_KV_SHARED_NOTHING_CONNECTIONS_PER_SHARD",
            )?,
            max_frame_bytes: required_byte_usize("ULTRA_KV_TCP_MAX_FRAME_BYTES")?,
            max_entries: required_entry_limit("ULTRA_KV_CACHE_MAX_ENTRIES")?,
            max_memory_bytes: detect_memory_capacity(
                parse_memory_limit(&required_env("ULTRA_KV_MEMORY_LIMIT")?)?,
                required_byte_u64("ULTRA_KV_MEMORY_RESERVE")?,
            )?
            .limit_bytes,
            idle_timeout: Duration::from_millis(required_u64("ULTRA_KV_TCP_IDLE_TIMEOUT_MS")?),
            io_timeout: Duration::from_millis(required_u64("ULTRA_KV_TCP_IO_TIMEOUT_MS")?),
            shutdown_grace: Duration::from_millis(required_u64("ULTRA_KV_SHUTDOWN_GRACE_MS")?),
            metrics_enabled: optional_bool("ULTRA_KV_METRICS_ENABLED", false)?,
            external_telemetry_enabled: optional_bool("ULTRA_KV_OTEL_ENABLED", false)?,
        };
        config.validate()
    }

    pub fn validate(self) -> KvResult<Self> {
        if self.endpoints.is_empty() || self.endpoints.len() > MAX_SHARED_NOTHING_SHARDS {
            return Err(KvError::InvalidConfig(
                "shared-nothing endpoints must contain between 1 and 64 shards",
            ));
        }
        let mut unique = self.endpoints.clone();
        unique.sort_unstable();
        unique.dedup();
        if unique.len() != self.endpoints.len() {
            return Err(KvError::InvalidConfig(
                "shared-nothing endpoints must be unique",
            ));
        }
        if self.max_connections_per_shard == 0
            || self.idle_timeout.is_zero()
            || self.io_timeout.is_zero()
            || self.shutdown_grace.is_zero()
        {
            return Err(KvError::InvalidConfig(
                "shared-nothing server limits must all be greater than zero",
            ));
        }
        if self.max_entries < self.endpoints.len() {
            return Err(KvError::InvalidConfig(
                "shared-nothing capacity must provide at least one entry per shard",
            ));
        }
        if self.max_memory_bytes == 0 {
            return Err(KvError::InvalidConfig(
                "shared-nothing memory capacity must be greater than zero",
            ));
        }
        if self.max_frame_bytes == 0 || self.max_frame_bytes > MAX_PROTOCOL_FRAME_BYTES {
            return Err(KvError::InvalidConfig(
                "shared-nothing frame limit exceeds protocol bounds",
            ));
        }
        let maximum_set_frame = V2_DIRECT_REQUEST_HEADER_BYTES
            .checked_add(V2_SET_PREFIX_BYTES)
            .and_then(|bytes| bytes.checked_add(self.max_key_bytes))
            .and_then(|bytes| bytes.checked_add(self.max_value_bytes))
            .ok_or(KvError::InvalidConfig(
                "shared-nothing native v2 request limits overflow usize",
            ))?;
        if maximum_set_frame > self.max_frame_bytes {
            return Err(KvError::InvalidConfig(
                "shared-nothing key/value limits must fit together in one native v2 SET frame",
            ));
        }
        LocalRamEngineConfig {
            max_key_bytes: self.max_key_bytes,
            max_value_bytes: self.max_value_bytes,
            max_ttl_ms: self.max_ttl_ms,
            max_entries: self.max_entries,
            max_memory_bytes: self.max_memory_bytes,
            metrics_enabled: self.metrics_enabled,
        }
        .validate()?;
        Ok(self)
    }
}

pub struct SharedNothingServer {
    cancellation: CancellationToken,
    workers: Vec<thread::JoinHandle<KvResult<()>>>,
}

impl SharedNothingServer {
    pub fn start<E, F>(config: SharedNothingServerConfig, engine_factory: F) -> KvResult<Self>
    where
        E: LocalRamEngine + 'static,
        F: Fn(LocalRamEngineConfig) -> KvResult<E> + Clone + Send + 'static,
    {
        let config = config.validate()?;
        let cancellation = CancellationToken::new();
        let (ready_tx, ready_rx) = mpsc::channel();
        let shard_count = config.endpoints.len();
        let mut workers = Vec::with_capacity(shard_count);

        for (index, endpoint) in config.endpoints.iter().copied().enumerate() {
            let worker_config = config.clone();
            let worker_cancel = cancellation.clone();
            let worker_ready = ready_tx.clone();
            let worker_factory = engine_factory.clone();
            let max_entries = shard_capacity(config.max_entries, shard_count, index).ok_or(
                KvError::InvalidConfig("invalid shared-nothing shard capacity"),
            )?;
            let max_memory_bytes = shard_byte_capacity(config.max_memory_bytes, shard_count, index)
                .ok_or(KvError::InvalidConfig(
                    "invalid shared-nothing shard memory capacity",
                ))?;
            let worker = match thread::Builder::new()
                .name(format!("ultrakv-shard-{index}"))
                .spawn(move || {
                    run_shard(
                        index,
                        endpoint,
                        worker_config,
                        SharedNothingShardCapacity {
                            max_entries,
                            max_memory_bytes,
                        },
                        worker_cancel,
                        worker_ready,
                        worker_factory,
                    )
                }) {
                Ok(worker) => worker,
                Err(error) => {
                    cancellation.cancel();
                    join_workers(workers)?;
                    return Err(KvError::Io(error));
                }
            };
            workers.push(worker);
        }
        drop(ready_tx);

        for _ in 0..shard_count {
            let ready = ready_rx.recv().map_err(|_| {
                KvError::Message(
                    "shared-nothing worker exited before reporting readiness".to_string(),
                )
            });
            if let Err(error) = ready.and_then(|result| result) {
                cancellation.cancel();
                join_workers(workers)?;
                return Err(error);
            }
        }

        Ok(Self {
            cancellation,
            workers,
        })
    }

    pub fn worker_count(&self) -> usize {
        self.workers.len()
    }

    pub fn any_worker_finished(&self) -> bool {
        self.workers.iter().any(thread::JoinHandle::is_finished)
    }

    pub fn shutdown(self) -> KvResult<()> {
        self.cancellation.cancel();
        join_workers(self.workers)
    }
}

pub fn run_shared_nothing_server_from_env<E, F>(engine_factory: F) -> KvResult<()>
where
    E: LocalRamEngine + 'static,
    F: Fn(LocalRamEngineConfig) -> KvResult<E> + Clone + Send + 'static,
{
    run_shared_nothing_server(SharedNothingServerConfig::from_env()?, engine_factory)
}

pub fn run_shared_nothing_server<E, F>(
    config: SharedNothingServerConfig,
    engine_factory: F,
) -> KvResult<()>
where
    E: LocalRamEngine + 'static,
    F: Fn(LocalRamEngineConfig) -> KvResult<E> + Clone + Send + 'static,
{
    let server = SharedNothingServer::start(config, engine_factory)?;
    let control_runtime = Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(KvError::Io)?;
    control_runtime.block_on(wait_for_shutdown_or_worker_exit(&server));
    server.shutdown()
}

fn join_workers(workers: Vec<thread::JoinHandle<KvResult<()>>>) -> KvResult<()> {
    let mut first_error = None;
    for worker in workers {
        let result = match worker.join() {
            Ok(result) => result,
            Err(_) => Err(KvError::Message(
                "shared-nothing worker panicked".to_string(),
            )),
        };
        if first_error.is_none()
            && let Err(error) = result
        {
            first_error = Some(error);
        }
    }
    match first_error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

fn run_shard<E, F>(
    shard: usize,
    endpoint: SocketAddr,
    config: SharedNothingServerConfig,
    capacity: SharedNothingShardCapacity,
    cancellation: CancellationToken,
    ready: mpsc::Sender<KvResult<()>>,
    engine_factory: F,
) -> KvResult<()>
where
    E: LocalRamEngine + 'static,
    F: FnOnce(LocalRamEngineConfig) -> KvResult<E>,
{
    let engine_config = LocalRamEngineConfig {
        max_key_bytes: config.max_key_bytes,
        max_value_bytes: config.max_value_bytes,
        max_ttl_ms: config.max_ttl_ms,
        max_entries: capacity.max_entries,
        max_memory_bytes: capacity.max_memory_bytes,
        metrics_enabled: config.metrics_enabled,
    };
    let engine = match engine_factory(engine_config) {
        Ok(engine) => engine,
        Err(error) => {
            if let Err(send_error) = ready.send(Err(error)) {
                error!(error = %send_error, shard, "shared-nothing startup failure receiver closed");
            }
            return Ok(());
        }
    };
    let runtime = Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(KvError::Io)?;
    let local = LocalSet::new();
    runtime.block_on(local.run_until(async move {
        let shard_count = config.endpoints.len();
        let listener = match TcpListener::bind(endpoint).await {
            Ok(listener) => listener,
            Err(error) => {
                if let Err(send_error) = ready.send(Err(KvError::Io(error))) {
                    error!(error = %send_error, shard, "shared-nothing bind failure receiver closed");
                }
                return Ok(());
            }
        };
        if ready.send(Ok(())).is_err() {
            return Ok(());
        }
        info!(
            shard,
            %endpoint,
            max_entries = capacity.max_entries,
            max_memory_bytes = capacity.max_memory_bytes,
            max_connections = config.max_connections_per_shard,
            metrics_enabled = config.metrics_enabled,
            external_telemetry_enabled = config.external_telemetry_enabled,
            protocol = "native_v2",
            "shared-nothing shard listening"
        );

        let state = Rc::new(RefCell::new(engine));
        let otel = (config.metrics_enabled && config.external_telemetry_enabled)
            .then(|| Rc::new(SharedNothingOtelMetrics::new()));
        let connection_shutdown = CancellationToken::new();
        let connection_config = SharedNothingConnectionConfig {
            max_frame_bytes: config.max_frame_bytes,
            idle_timeout: config.idle_timeout,
            io_timeout: config.io_timeout,
            external_telemetry_enabled: config.external_telemetry_enabled,
            shard,
            shard_count,
        };
        let mut connections =
            FuturesUnordered::<Pin<Box<dyn Future<Output = io::Result<()>> + 'static>>>::new();

        loop {
            tokio::select! {
                _ = cancellation.cancelled() => break,
                Some(result) = connections.next(), if !connections.is_empty() => {
                    if let Some(otel) = otel.as_ref() {
                        otel.connection_completed();
                    }
                    if let Err(error) = result {
                        warn!(shard, error = %error, "shared-nothing connection failed");
                    }
                }
                accepted = listener.accept() => {
                    let (stream, peer) = accepted?;
                    if connections.len() >= config.max_connections_per_shard {
                        if let Some(otel) = otel.as_ref() {
                            otel.connection_rejected();
                        }
                        warn!(shard, %peer, "shared-nothing connection rejected at capacity");
                        drop(stream);
                        continue;
                    }
                    if let Some(otel) = otel.as_ref() {
                        otel.connection_accepted();
                    }
                    connections.push(Box::pin(handle_connection(
                        stream,
                        Rc::clone(&state),
                        connection_config,
                        otel.clone(),
                        connection_shutdown.clone(),
                    )));
                }
            }
        }

        connection_shutdown.cancel();
        let drain = async {
            while let Some(result) = connections.next().await {
                if let Some(otel) = otel.as_ref() {
                    otel.connection_completed();
                }
                if let Err(error) = result {
                    warn!(shard, error = %error, "shared-nothing connection failed during drain");
                }
            }
        };
        if timeout(config.shutdown_grace, drain).await.is_err() {
            if let Some(otel) = otel.as_ref() {
                otel.connections_cancelled(connections.len());
            }
            warn!(
                shard,
                "shared-nothing connection drain exceeded shutdown grace"
            );
        }
        info!(shard, "shared-nothing shard stopped");
        Ok(())
    }))
}

async fn handle_connection<E>(
    mut stream: TcpStream,
    state: Rc<RefCell<E>>,
    config: SharedNothingConnectionConfig,
    otel: Option<Rc<SharedNothingOtelMetrics>>,
    shutdown: CancellationToken,
) -> io::Result<()>
where
    E: LocalRamEngine + 'static,
{
    stream.set_nodelay(true)?;
    let mut read_buffer = BytesMut::with_capacity(8 * 1024);
    let mut write_buffer = BytesMut::with_capacity(8 * 1024);
    let mut request_sequence = 1_u64;

    loop {
        let Some(header) = read_shared_v2_frame(
            &mut stream,
            &mut read_buffer,
            config,
            otel.as_ref(),
            &shutdown,
        )
        .await?
        else {
            return Ok(());
        };
        if let Some(otel) = otel.as_ref() {
            otel.received(header.frame_len);
        }
        let payload = &read_buffer[V2_DIRECT_REQUEST_HEADER_BYTES..header.frame_len];
        write_buffer.clear();
        process_shared_v2_frame(
            &state,
            config,
            otel.as_ref(),
            header.opcode,
            request_sequence,
            payload,
            &mut write_buffer,
        )
        .await?;
        request_sequence = request_sequence.wrapping_add(1).max(1);
        read_buffer.advance(header.frame_len);
        let write_result = timeout(config.io_timeout, stream.write_all(&write_buffer))
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "response write timed out"))?;
        if let Some(otel) = otel.as_ref() {
            match &write_result {
                Ok(()) => otel.sent(write_buffer.len()),
                Err(error) => otel.failure(response_failure_kind(error)),
            }
        }
        write_result?;
    }
}

async fn read_shared_v2_frame(
    stream: &mut TcpStream,
    read_buffer: &mut BytesMut,
    config: SharedNothingConnectionConfig,
    otel: Option<&Rc<SharedNothingOtelMetrics>>,
    shutdown: &CancellationToken,
) -> io::Result<Option<crate::infrastructure::protocol::V2RequestHeader>> {
    loop {
        let header = try_decode_v2_request_header(read_buffer, V2RequestMode::Direct)
            .map_err(io::Error::other)?;
        if let Some(header) = header {
            if header.frame_len > config.max_frame_bytes {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "shared-nothing native v2 frame exceeds configured limit",
                ));
            }
            if header.frame_len <= read_buffer.len() {
                return Ok(Some(header));
            }
        }
        let read = tokio::select! {
            _ = shutdown.cancelled() => return Ok(None),
            result = timeout(config.idle_timeout, stream.read_buf(read_buffer)) => result,
        };
        match read {
            Err(_) => {
                if let Some(otel) = otel {
                    otel.failure(FAILURE_TIMEOUT);
                }
                return Ok(None);
            }
            Ok(Ok(0)) if read_buffer.is_empty() => return Ok(None),
            Ok(Ok(0)) => {
                if let Some(otel) = otel {
                    otel.failure(FAILURE_IO);
                }
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "shared-nothing connection closed with an incomplete native v2 frame",
                ));
            }
            Ok(Ok(_)) => {}
            Ok(Err(error)) => return Err(error),
        }
    }
}

async fn process_shared_v2_frame<E>(
    state: &Rc<RefCell<E>>,
    config: SharedNothingConnectionConfig,
    otel: Option<&Rc<SharedNothingOtelMetrics>>,
    opcode: V2Opcode,
    request_id: u64,
    payload: &[u8],
    output: &mut BytesMut,
) -> io::Result<()>
where
    E: LocalRamEngine + 'static,
{
    let operation_index = v2_operation_index(opcode);
    let operation = TCP_OPERATIONS[operation_index];
    let request_started = otel.map(|_| Instant::now());
    let span = config.external_telemetry_enabled.then(|| {
        info_span!(
            "shared_nothing.request",
            request_id,
            operation,
            result = tracing::field::Empty
        )
    });
    let execute = async {
        execute_shared_v2_request(
            &mut *state.borrow_mut(),
            opcode,
            payload,
            output,
            config.shard,
            config.shard_count,
        )
    };
    let response_failed = if let Some(span) = span.as_ref() {
        execute.instrument(span.clone()).await
    } else {
        execute.await
    }
    .map_err(io::Error::other)?;
    if let Some(otel) = otel {
        otel.observe_memory(state.borrow().memory_usage());
    }
    if let Some(span) = span {
        span.record("result", if response_failed { "error" } else { "success" });
    }
    if let (Some(otel), Some(started)) = (otel, request_started) {
        otel.observe(operation_index, started.elapsed(), response_failed);
    }
    Ok(())
}

fn execute_shared_v2_request(
    engine: &mut impl LocalRamEngine,
    opcode: V2Opcode,
    payload: &[u8],
    output: &mut BytesMut,
    shard: usize,
    shard_count: usize,
) -> KvResult<bool> {
    let set = if opcode == V2Opcode::Set {
        match parse_v2_set_payload(payload) {
            Ok(set) => Some(set),
            Err(error) => return append_shared_engine_error(output, &error),
        }
    } else {
        None
    };
    let request_key = match opcode {
        V2Opcode::Get | V2Opcode::Del | V2Opcode::Exists => Some(payload),
        V2Opcode::Set => set.as_ref().map(|set| set.key),
        V2Opcode::Ping
        | V2Opcode::Stats
        | V2Opcode::DetailedStats
        | V2Opcode::Auth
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
            if payload.is_empty() {
                None
            } else {
                return append_shared_engine_error(
                    output,
                    &KvError::Protocol("native v2 operation requires an empty payload"),
                );
            }
        }
    };
    if request_key
        .is_some_and(|key| stable_shard_index(key, shard_count).is_none_or(|owner| owner != shard))
    {
        append_v2_error_response(
            output,
            &KvError::InvalidRequest("key does not belong to this shared-nothing shard"),
        )?;
        return Ok(true);
    }
    let encoded = match opcode {
        V2Opcode::Ping => append_v2_empty_response(output, V2Status::Ok),
        V2Opcode::Get => match engine.get(payload, now_ms()) {
            Ok(Some(value)) => append_v2_response(output, V2Status::Value, &value),
            Ok(None) => append_v2_empty_response(output, V2Status::NotFound),
            Err(error) => return append_shared_engine_error(output, &error),
        },
        V2Opcode::Set => {
            let set = set.ok_or(KvError::Protocol("native v2 SET payload was not decoded"))?;
            match engine.set(set.key, set.value, set.ttl_ms, StorageClass::Hot, now_ms()) {
                Ok(()) => append_v2_empty_response(output, V2Status::Ok),
                Err(error) => return append_shared_engine_error(output, &error),
            }
        }
        V2Opcode::Del => match engine.delete(payload, now_ms()) {
            Ok(existed) => append_v2_empty_response(
                output,
                if existed {
                    V2Status::True
                } else {
                    V2Status::False
                },
            ),
            Err(error) => return append_shared_engine_error(output, &error),
        },
        V2Opcode::Exists => match engine.set_policy(payload, StorageClass::Hot, now_ms()) {
            Ok(exists) => append_v2_empty_response(
                output,
                if exists {
                    V2Status::True
                } else {
                    V2Status::False
                },
            ),
            Err(error) => return append_shared_engine_error(output, &error),
        },
        V2Opcode::Stats => {
            let stats = engine.stats(now_ms());
            append_v2_stats_response(output, stats.hits, stats.misses, stats.items)
        }
        V2Opcode::DetailedStats => {
            append_v2_detailed_stats_response(output, &detailed_stats(engine.stats(now_ms())))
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
        | V2Opcode::ClusterHeartbeat => append_v2_error_response(
            output,
            &KvError::RemoteEngine {
                code: EngineErrorCode::UNSUPPORTED_OPERATION.as_u16(),
                message: "gateway or cluster operation is not supported on direct endpoints"
                    .to_string(),
            },
        ),
    };
    encoded.map(|_| false)
}

fn append_shared_engine_error(output: &mut BytesMut, error: &KvError) -> KvResult<bool> {
    append_v2_error_response(output, error).map(|_| true)
}

fn v2_operation_index(opcode: V2Opcode) -> usize {
    match opcode {
        V2Opcode::Ping => 0,
        V2Opcode::Get => 1,
        V2Opcode::Set => 2,
        V2Opcode::Del => 3,
        V2Opcode::Exists => 4,
        V2Opcode::Stats => 6,
        V2Opcode::DetailedStats => 7,
        V2Opcode::Auth => 8,
        V2Opcode::Health => 9,
        V2Opcode::Ready => 10,
        V2Opcode::ClusterPing
        | V2Opcode::ClusterForwardGet
        | V2Opcode::ClusterForwardSet
        | V2Opcode::ClusterForwardDel
        | V2Opcode::ClusterForwardExists
        | V2Opcode::ClusterShardMapSync
        | V2Opcode::ClusterJoin
        | V2Opcode::ClusterHeartbeat => 0,
    }
}

fn response_failure_kind(error: &io::Error) -> usize {
    if error.kind() == io::ErrorKind::TimedOut {
        FAILURE_TIMEOUT
    } else {
        FAILURE_IO
    }
}

#[cfg(test)]
fn execute_engine_request(
    engine: &mut impl LocalRamEngine,
    request: BorrowedEngineRequest<'_>,
    shard: usize,
    shard_count: usize,
) -> EngineResponse {
    if engine_request_key(&request)
        .is_some_and(|key| stable_shard_index(key, shard_count).is_none_or(|owner| owner != shard))
    {
        return engine_error_response(KvError::InvalidRequest(
            "key does not belong to this shared-nothing shard",
        ));
    }
    match request {
        BorrowedEngineRequest::Ping => EngineResponse::Pong,
        BorrowedEngineRequest::Get { key } => match engine.get(key, now_ms()) {
            Ok(value) => EngineResponse::Value {
                value: value.map(Into::into),
            },
            Err(error) => engine_error_response(error),
        },
        BorrowedEngineRequest::Set { key, value, ttl_ms } => {
            match engine.set(key, value, ttl_ms, StorageClass::Hot, now_ms()) {
                Ok(()) => EngineResponse::Ack,
                Err(error) => engine_error_response(error),
            }
        }
        BorrowedEngineRequest::Del { key } => match engine.delete(key, now_ms()) {
            Ok(existed) => EngineResponse::Deleted { existed },
            Err(error) => engine_error_response(error),
        },
        BorrowedEngineRequest::Exists { key } => {
            match engine.set_policy(key, StorageClass::Hot, now_ms()) {
                Ok(exists) => EngineResponse::Exists { exists },
                Err(error) => engine_error_response(error),
            }
        }
        BorrowedEngineRequest::Stats => {
            let stats = engine.stats(now_ms());
            EngineResponse::Stats {
                hits: stats.hits,
                misses: stats.misses,
                items: stats.items,
            }
        }
        BorrowedEngineRequest::DetailedStats => EngineResponse::DetailedStats {
            stats: Box::new(detailed_stats(engine.stats(now_ms()))),
        },
    }
}

#[cfg(test)]
fn engine_request_key<'a>(request: &'a BorrowedEngineRequest<'a>) -> Option<&'a [u8]> {
    match request {
        BorrowedEngineRequest::Get { key }
        | BorrowedEngineRequest::Del { key }
        | BorrowedEngineRequest::Exists { key } => Some(key),
        BorrowedEngineRequest::Set { key, .. } => Some(key),
        BorrowedEngineRequest::Ping
        | BorrowedEngineRequest::Stats
        | BorrowedEngineRequest::DetailedStats => None,
    }
}

fn detailed_stats(stats: LocalRamEngineStats) -> DetailedEngineStats {
    DetailedEngineStats {
        hits: stats.hits,
        misses: stats.misses,
        ttl_sweep_removals: stats.ttl_sweep_removals,
        cache_items: stats.items,
        items: stats.items,
        ..DetailedEngineStats::default()
    }
}

#[cfg(test)]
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

fn now_ms() -> u64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(duration) => duration.as_millis().min(u128::from(u64::MAX)) as u64,
        Err(_) => 0,
    }
}

async fn wait_for_shutdown() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};

        match signal(SignalKind::terminate()) {
            Ok(mut terminate) => {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {}
                    _ = terminate.recv() => {}
                }
            }
            Err(error) => {
                warn!(error = %error, "failed to install SIGTERM listener");
                drop(tokio::signal::ctrl_c().await);
            }
        }
    }
    #[cfg(not(unix))]
    {
        drop(tokio::signal::ctrl_c().await);
    }
}

async fn wait_for_shutdown_or_worker_exit(server: &SharedNothingServer) {
    tokio::select! {
        _ = wait_for_shutdown() => {}
        _ = async {
            loop {
                if server.any_worker_finished() {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        } => {}
    }
}

fn required_env(name: &'static str) -> KvResult<String> {
    env::var(name).map_err(|_| KvError::InvalidConfig(name))
}

fn required_usize(name: &'static str) -> KvResult<usize> {
    required_env(name)?
        .parse::<usize>()
        .map_err(|_| KvError::InvalidConfig(name))
}

fn required_byte_u64(name: &'static str) -> KvResult<u64> {
    parse_byte_size(&required_env(name)?)
}

fn required_byte_usize(name: &'static str) -> KvResult<usize> {
    usize::try_from(required_byte_u64(name)?)
        .map_err(|_| KvError::InvalidConfig("byte size exceeds platform usize"))
}

fn required_entry_limit(name: &'static str) -> KvResult<usize> {
    let value = required_env(name)?;
    if value.trim().eq_ignore_ascii_case("auto") {
        return Ok(usize::MAX);
    }
    value
        .parse::<usize>()
        .map_err(|_| KvError::InvalidConfig("entry limit must be usize or auto"))
}

fn required_u64(name: &'static str) -> KvResult<u64> {
    required_env(name)?
        .parse::<u64>()
        .map_err(|_| KvError::InvalidConfig(name))
}

fn optional_bool(name: &'static str, default: bool) -> KvResult<bool> {
    match env::var(name) {
        Ok(value) => value
            .parse::<bool>()
            .map_err(|_| KvError::InvalidConfig(name)),
        Err(env::VarError::NotPresent) => Ok(default),
        Err(env::VarError::NotUnicode(_)) => Err(KvError::InvalidConfig(name)),
    }
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]

    use std::net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener as StdTcpListener};
    use std::time::Duration;

    use super::{
        SharedNothingOtelMetrics, SharedNothingServer, SharedNothingServerConfig, TCP_OPERATIONS,
        engine_error_response, engine_operation_index, engine_request_key, execute_engine_request,
        response_failure_kind,
    };
    use crate::domain::ports::local_ram_engine::{LocalRamEngineConfig, LocalRamMemoryUsage};
    use crate::infrastructure::memory::SharedNothingEngine;
    use crate::infrastructure::protocol::MAX_PROTOCOL_FRAME_BYTES;
    use crate::interfaces::dto::engine_messages::{
        BorrowedEngineRequest, EngineErrorCode, EngineResponse,
    };
    use crate::shared::error::KvError;
    use crate::shared::sharding::stable_shard_index;

    fn config(endpoint: SocketAddr) -> SharedNothingServerConfig {
        SharedNothingServerConfig {
            endpoints: vec![endpoint],
            max_key_bytes: 16,
            max_value_bytes: 32,
            max_ttl_ms: 1_000,
            max_connections_per_shard: 8,
            max_frame_bytes: 1_024,
            max_entries: 8,
            max_memory_bytes: 8 * 1_024,
            idle_timeout: Duration::from_secs(1),
            io_timeout: Duration::from_secs(1),
            shutdown_grace: Duration::from_secs(1),
            metrics_enabled: true,
            external_telemetry_enabled: false,
        }
    }

    fn engine() -> SharedNothingEngine {
        SharedNothingEngine::new(LocalRamEngineConfig {
            max_key_bytes: 16,
            max_value_bytes: 32,
            max_ttl_ms: 1_000,
            max_entries: 8,
            max_memory_bytes: 8 * 1_024,
            metrics_enabled: true,
        })
        .expect("valid engine")
    }

    #[test]
    fn targeted_dispatch_covers_every_operation_routing_and_error_code() {
        let mut engine = engine();
        assert_eq!(
            execute_engine_request(&mut engine, BorrowedEngineRequest::Ping, 0, 1),
            EngineResponse::Pong
        );
        assert_eq!(
            execute_engine_request(
                &mut engine,
                BorrowedEngineRequest::Set {
                    key: b"key",
                    value: b"value",
                    ttl_ms: None,
                },
                0,
                1,
            ),
            EngineResponse::Ack
        );
        assert!(matches!(
            execute_engine_request(
                &mut engine,
                BorrowedEngineRequest::Get { key: b"key" },
                0,
                1,
            ),
            EngineResponse::Value { value: Some(_) }
        ));
        assert_eq!(
            execute_engine_request(
                &mut engine,
                BorrowedEngineRequest::Exists { key: b"key" },
                0,
                1,
            ),
            EngineResponse::Exists { exists: true }
        );
        assert!(matches!(
            execute_engine_request(&mut engine, BorrowedEngineRequest::Stats, 0, 1),
            EngineResponse::Stats { items: 1, .. }
        ));
        assert!(matches!(
            execute_engine_request(&mut engine, BorrowedEngineRequest::DetailedStats, 0, 1),
            EngineResponse::DetailedStats { .. }
        ));
        assert_eq!(
            execute_engine_request(
                &mut engine,
                BorrowedEngineRequest::Del { key: b"key" },
                0,
                1,
            ),
            EngineResponse::Deleted { existed: true }
        );

        let operations = [
            BorrowedEngineRequest::Ping,
            BorrowedEngineRequest::Get { key: b"k" },
            BorrowedEngineRequest::Set {
                key: b"k",
                value: b"v",
                ttl_ms: None,
            },
            BorrowedEngineRequest::Del { key: b"k" },
            BorrowedEngineRequest::Exists { key: b"k" },
            BorrowedEngineRequest::Stats,
            BorrowedEngineRequest::DetailedStats,
        ];
        assert_eq!(
            operations
                .iter()
                .map(engine_operation_index)
                .collect::<Vec<_>>(),
            vec![0, 1, 2, 3, 4, 6, 7]
        );
        assert_eq!(engine_request_key(&BorrowedEngineRequest::Ping), None);

        let mismatched = (0_u64..)
            .map(|value| value.to_string())
            .find(|key| stable_shard_index(key.as_bytes(), 2) == Some(1))
            .expect("key for shard one");
        assert!(matches!(
            execute_engine_request(
                &mut engine,
                BorrowedEngineRequest::Get {
                    key: mismatched.as_bytes(),
                },
                0,
                2,
            ),
            EngineResponse::Error {
                code: EngineErrorCode::INVALID_REQUEST,
                ..
            }
        ));

        for (error, expected) in [
            (
                KvError::CacheCapacityExhausted { max_entries: 1 },
                EngineErrorCode::BACKPRESSURE,
            ),
            (KvError::Closed, EngineErrorCode::ENGINE_UNAVAILABLE),
            (
                KvError::Message("fixture".to_string()),
                EngineErrorCode::INTERNAL,
            ),
        ] {
            assert!(matches!(
                engine_error_response(error),
                EngineResponse::Error { code, .. } if code == expected
            ));
        }

        let otel = SharedNothingOtelMetrics::new();
        for operation in 0..TCP_OPERATIONS.len() {
            otel.observe(operation, Duration::from_nanos(1), operation % 2 == 0);
        }
        otel.connection_accepted();
        otel.connection_rejected();
        otel.connection_completed();
        otel.connection_accepted();
        otel.connections_cancelled(1);
        for kind in 0..3 {
            otel.failure(kind);
        }
        otel.received(1);
        otel.sent(1);
        otel.observe_memory(LocalRamMemoryUsage {
            resident_bytes: 1,
            limit_bytes: 2,
        });
        assert_eq!(
            response_failure_kind(&std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "timeout fixture"
            )),
            1
        );
        assert_eq!(
            response_failure_kind(&std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "I/O fixture"
            )),
            2
        );
    }

    #[test]
    fn config_and_error_mapping_fail_closed_at_every_boundary() {
        let endpoint = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
        let mut candidate = config(endpoint);
        candidate.endpoints.push(endpoint);
        assert!(candidate.validate().is_err());

        let mut candidate = config(endpoint);
        candidate.max_frame_bytes = MAX_PROTOCOL_FRAME_BYTES + 1;
        assert!(candidate.validate().is_err());

        let mut candidate = config(endpoint);
        candidate.max_entries = 0;
        assert!(candidate.validate().is_err());

        let valid = config(endpoint);
        for candidate in [
            SharedNothingServerConfig {
                endpoints: Vec::new(),
                ..valid.clone()
            },
            SharedNothingServerConfig {
                max_key_bytes: 0,
                ..valid.clone()
            },
            SharedNothingServerConfig {
                max_value_bytes: 0,
                ..valid.clone()
            },
            SharedNothingServerConfig {
                max_ttl_ms: 0,
                ..valid.clone()
            },
            SharedNothingServerConfig {
                max_connections_per_shard: 0,
                ..valid.clone()
            },
            SharedNothingServerConfig {
                max_frame_bytes: 0,
                ..valid.clone()
            },
            SharedNothingServerConfig {
                max_memory_bytes: 0,
                ..valid.clone()
            },
            SharedNothingServerConfig {
                idle_timeout: Duration::ZERO,
                ..valid.clone()
            },
            SharedNothingServerConfig {
                io_timeout: Duration::ZERO,
                ..valid.clone()
            },
            SharedNothingServerConfig {
                shutdown_grace: Duration::ZERO,
                ..valid
            },
        ] {
            assert!(candidate.validate().is_err());
        }
    }

    #[test]
    fn startup_failure_is_typed_and_successful_workers_shutdown_cleanly() {
        let occupied = StdTcpListener::bind("127.0.0.1:0").expect("occupied listener");
        let occupied_address = occupied.local_addr().expect("occupied address");
        assert!(
            SharedNothingServer::start(config(occupied_address), SharedNothingEngine::new).is_err()
        );
        drop(occupied);

        let reservation = StdTcpListener::bind("127.0.0.1:0").expect("port reservation");
        let address = reservation.local_addr().expect("reserved address");
        drop(reservation);
        assert!(
            SharedNothingServer::start(
                config(address),
                |_| -> crate::shared::error::KvResult<SharedNothingEngine> {
                    Err(KvError::InvalidConfig("engine factory fixture"))
                },
            )
            .is_err()
        );
        let server = SharedNothingServer::start(config(address), SharedNothingEngine::new)
            .expect("start server");
        assert_eq!(server.worker_count(), 1);
        assert!(!server.any_worker_finished());
        server.shutdown().expect("clean shutdown");
    }
}
