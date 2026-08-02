use std::env;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use opentelemetry::metrics::{Gauge, Meter, MeterProvider as _};
use opentelemetry::trace::TracerProvider as _;
use opentelemetry::{KeyValue, global};
use opentelemetry_otlp::WithExportConfig;
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::metrics::{PeriodicReader, SdkMeterProvider};
use opentelemetry_sdk::runtime;
use opentelemetry_sdk::trace::{RandomIdGenerator, Sampler, TracerProvider};
use pyroscope::backend::{BackendConfig, PprofConfig, pprof_backend};
use pyroscope::pyroscope::{PyroscopeAgent, PyroscopeAgentBuilder, PyroscopeAgentRunning};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing_appender::non_blocking::{ErrorCounter, WorkerGuard};
use tracing_subscriber::EnvFilter;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

use crate::application::use_cases::KvUseCase;
use crate::application::warm_pipeline::WarmPipelineMetricsSnapshot;
use crate::domain::entities::storage::StorageClass;
use crate::domain::entities::warm_write::WarmPipelineHealth;
use crate::interfaces::tcp::TcpServerTelemetry;
use crate::shared::error::{KvError, KvResult};

const SERVICE_NAME: &str = "ultra-kv";

#[derive(Debug, Clone, PartialEq)]
pub struct TelemetryConfig {
    pub enabled: bool,
    pub metrics_enabled: bool,
    pub logging_enabled: bool,
    pub endpoint: String,
    pub export_interval: Duration,
    pub export_timeout: Duration,
    pub trace_sample_ratio: f64,
    pub deployment_environment: String,
    pub log_directory: PathBuf,
    pub profiling_enabled: bool,
    pub profiling_endpoint: String,
    pub profiling_sample_rate_hz: u32,
}

impl TelemetryConfig {
    pub fn from_env() -> KvResult<Self> {
        let config = Self {
            enabled: optional_bool("ULTRA_KV_OTEL_ENABLED", false)?,
            metrics_enabled: optional_bool("ULTRA_KV_METRICS_ENABLED", false)?,
            logging_enabled: optional_bool("ULTRA_KV_LOGGING_ENABLED", false)?,
            endpoint: env_string_or("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:4317"),
            export_interval: Duration::from_millis(optional_parse(
                "ULTRA_KV_OTEL_EXPORT_INTERVAL_MS",
                5_000_u64,
            )?),
            export_timeout: Duration::from_millis(optional_parse(
                "ULTRA_KV_OTEL_EXPORT_TIMEOUT_MS",
                3_000_u64,
            )?),
            trace_sample_ratio: optional_parse("ULTRA_KV_OTEL_TRACE_SAMPLE_RATIO", 0.10_f64)?,
            deployment_environment: env_string_or("OTEL_DEPLOYMENT_ENVIRONMENT", "local"),
            log_directory: PathBuf::from(env_string_or(
                "ULTRA_KV_LOG_DIR",
                "./observability/runtime-logs",
            )),
            profiling_enabled: optional_bool("ULTRA_KV_PROFILING_ENABLED", false)?,
            profiling_endpoint: env_string_or(
                "ULTRA_KV_PROFILING_ENDPOINT",
                "http://127.0.0.1:4040",
            ),
            profiling_sample_rate_hz: optional_parse("ULTRA_KV_PROFILING_SAMPLE_RATE_HZ", 100_u32)?,
        };
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> KvResult<()> {
        if self.endpoint.trim().is_empty() {
            return Err(KvError::InvalidConfig(
                "OTEL_EXPORTER_OTLP_ENDPOINT must not be empty",
            ));
        }
        if self.export_interval.is_zero() || self.export_timeout.is_zero() {
            return Err(KvError::InvalidConfig(
                "OTEL export interval and timeout must be > 0",
            ));
        }
        if !(0.0..=1.0).contains(&self.trace_sample_ratio) {
            return Err(KvError::InvalidConfig(
                "ULTRA_KV_OTEL_TRACE_SAMPLE_RATIO must be within [0, 1]",
            ));
        }
        if self.deployment_environment.trim().is_empty() {
            return Err(KvError::InvalidConfig(
                "OTEL_DEPLOYMENT_ENVIRONMENT must not be empty",
            ));
        }
        if self.log_directory.as_os_str().is_empty() {
            return Err(KvError::InvalidConfig("ULTRA_KV_LOG_DIR must not be empty"));
        }
        if self.profiling_endpoint.trim().is_empty() {
            return Err(KvError::InvalidConfig(
                "ULTRA_KV_PROFILING_ENDPOINT must not be empty",
            ));
        }
        if !(1..=1_000).contains(&self.profiling_sample_rate_hz) {
            return Err(KvError::InvalidConfig(
                "ULTRA_KV_PROFILING_SAMPLE_RATE_HZ must be within [1, 1000]",
            ));
        }
        Ok(())
    }
}

pub struct TelemetryRuntime {
    config: TelemetryConfig,
    tracer_provider: Option<TracerProvider>,
    meter_provider: Option<SdkMeterProvider>,
    metrics_shutdown: CancellationToken,
    metrics_task: Option<JoinHandle<()>>,
    log_error_counter: Option<ErrorCounter>,
    profiler: Option<Box<dyn ProfilerControl>>,
    _log_guard: Option<WorkerGuard>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TelemetryStage {
    TraceExporter,
    MetricExporter,
    SubscriberWithTrace,
    SubscriberWithoutTrace,
    ProfilerBuild,
    ProfilerStart,
    MetricFlush,
    MetricShutdown,
    TraceFlush,
    TraceShutdown,
}

trait TelemetryFaults {
    fn check(&self, _stage: TelemetryStage) -> Result<()> {
        Ok(())
    }

    fn skip_subscriber(&self) -> bool {
        false
    }

    fn run<T>(&self, stage: TelemetryStage, operation: impl FnOnce() -> Result<T>) -> Result<T> {
        self.check(stage)?;
        operation()
    }
}

struct NoTelemetryFaults;

impl TelemetryFaults for NoTelemetryFaults {}

impl TelemetryRuntime {
    pub fn initialize(config: TelemetryConfig, rust_log: &str) -> Result<Self> {
        Self::initialize_with_faults(config, rust_log, &NoTelemetryFaults)
    }

    fn initialize_with_faults(
        config: TelemetryConfig,
        rust_log: &str,
        faults: &impl TelemetryFaults,
    ) -> Result<Self> {
        config.validate().map_err(anyhow::Error::from)?;
        let (file_writer, log_error_counter, log_guard) = if config.logging_enabled {
            std::fs::create_dir_all(&config.log_directory).with_context(|| {
                format!(
                    "failed to create structured log directory {}",
                    config.log_directory.display()
                )
            })?;
            let file_appender =
                tracing_appender::rolling::daily(&config.log_directory, "ultrakv.json");
            let (file_writer, log_guard) = tracing_appender::non_blocking(file_appender);
            let log_error_counter = file_writer.error_counter();
            (Some(file_writer), Some(log_error_counter), Some(log_guard))
        } else {
            (None, None, None)
        };

        let resource = || {
            Resource::new(vec![
                KeyValue::new("service.name", SERVICE_NAME),
                KeyValue::new("service.version", env!("CARGO_PKG_VERSION")),
                KeyValue::new(
                    "deployment.environment.name",
                    config.deployment_environment.clone(),
                ),
            ])
        };
        let trace_exporter = if config.enabled {
            let trace_result = faults.run(TelemetryStage::TraceExporter, || {
                opentelemetry_otlp::SpanExporter::builder()
                    .with_tonic()
                    .with_endpoint(config.endpoint.clone())
                    .with_timeout(config.export_timeout)
                    .build()
                    .context("failed to build OTLP trace exporter")
            });
            Some(trace_result?)
        } else {
            None
        };
        let metric_exporter = if config.enabled && config.metrics_enabled {
            let metric_result = faults.run(TelemetryStage::MetricExporter, || {
                opentelemetry_otlp::MetricExporter::builder()
                    .with_tonic()
                    .with_endpoint(config.endpoint.clone())
                    .with_timeout(config.export_timeout)
                    .build()
                    .context("failed to build OTLP metric exporter")
            });
            Some(metric_result?)
        } else {
            None
        };
        let tracer_provider = trace_exporter.map(|trace_exporter| {
            TracerProvider::builder()
                .with_sampler(Sampler::ParentBased(Box::new(Sampler::TraceIdRatioBased(
                    config.trace_sample_ratio,
                ))))
                .with_id_generator(RandomIdGenerator::default())
                .with_max_attributes_per_span(32)
                .with_max_events_per_span(32)
                .with_resource(resource())
                .with_batch_exporter(trace_exporter, runtime::Tokio)
                .build()
        });
        let meter_provider = metric_exporter.map(|metric_exporter| {
            let reader = PeriodicReader::builder(metric_exporter, runtime::Tokio)
                .with_interval(config.export_interval)
                .with_timeout(config.export_timeout)
                .build();
            SdkMeterProvider::builder()
                .with_reader(reader)
                .with_resource(resource())
                .build()
        });

        let subscriber_result = init_subscriber_with_faults(
            rust_log,
            file_writer,
            config.logging_enabled,
            tracer_provider
                .as_ref()
                .map(|provider| provider.tracer(SERVICE_NAME)),
            faults,
        );
        if let Err(error) = subscriber_result {
            shutdown_initializing_providers(&tracer_provider, &meter_provider);
            return Err(error);
        }
        let profiler = match start_profiler_with_faults(&config, faults) {
            Ok(profiler) => profiler,
            Err(error) => {
                shutdown_initializing_providers(&tracer_provider, &meter_provider);
                return Err(error);
            }
        };

        if let Some(provider) = &tracer_provider {
            global::set_tracer_provider(provider.clone());
        }
        if let Some(provider) = &meter_provider {
            global::set_meter_provider(provider.clone());
        }

        Ok(Self {
            config,
            tracer_provider,
            meter_provider,
            metrics_shutdown: CancellationToken::new(),
            metrics_task: None,
            log_error_counter,
            profiler,
            _log_guard: log_guard,
        })
    }

    pub fn start_runtime_metrics(&mut self, use_case: Arc<KvUseCase>, tcp: TcpServerTelemetry) {
        let Some(provider) = self.meter_provider.as_ref() else {
            return;
        };
        if self.metrics_task.is_some() {
            return;
        }

        let instruments = RuntimeInstruments::new(&provider.meter("ultra-kv-runtime"));
        let shutdown = self.metrics_shutdown.clone();
        let interval = self.config.export_interval;
        let log_error_counter = self.log_error_counter.clone();
        self.metrics_task = Some(tokio::spawn(async move {
            let process_started = Instant::now();
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = shutdown.cancelled() => break,
                    _ = ticker.tick() => {
                        instruments.record(
                            &use_case,
                            &tcp,
                            process_started,
                            log_error_counter
                                .as_ref()
                                .map_or(0, |counter| counter.dropped_lines() as u64),
                        );
                    }
                }
            }
        }));
    }

    pub fn start_process_metrics(&mut self) {
        let Some(provider) = self.meter_provider.as_ref() else {
            return;
        };
        if self.metrics_task.is_some() {
            return;
        }

        let instruments = ProcessInstruments::new(&provider.meter("ultra-kv-runtime"));
        let shutdown = self.metrics_shutdown.clone();
        let interval = self.config.export_interval;
        let log_error_counter = self.log_error_counter.clone();
        self.metrics_task = Some(tokio::spawn(async move {
            let process_started = Instant::now();
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = shutdown.cancelled() => break,
                    _ = ticker.tick() => {
                        instruments.record(
                            process_started,
                            log_error_counter
                                .as_ref()
                                .map_or(0, |counter| counter.dropped_lines() as u64),
                        );
                    }
                }
            }
        }));
    }

    pub async fn shutdown(self) -> Result<()> {
        self.shutdown_with_faults(&NoTelemetryFaults).await
    }

    async fn shutdown_with_faults(mut self, faults: &impl TelemetryFaults) -> Result<()> {
        self.metrics_shutdown.cancel();
        if let Some(task) = self.metrics_task.take() {
            task.await.context("runtime metrics task failed")?;
        }

        if let Some(provider) = &self.meter_provider {
            let flush_result = faults.run(TelemetryStage::MetricFlush, || {
                provider
                    .force_flush()
                    .context("failed to flush OTLP metrics")
            });
            flush_result?;
            let shutdown_result = faults.run(TelemetryStage::MetricShutdown, || {
                provider
                    .shutdown()
                    .context("failed to shutdown OTLP metrics")
            });
            shutdown_result?;
        }
        if let Some(provider) = &self.tracer_provider {
            let flush_result = faults.run(TelemetryStage::TraceFlush, || {
                validate_trace_flush_results(provider.force_flush())
            });
            flush_result?;
            let shutdown_result = faults.run(TelemetryStage::TraceShutdown, || {
                provider
                    .shutdown()
                    .context("failed to shutdown OTLP traces")
            });
            shutdown_result?;
        }
        if let Some(profiler) = self.profiler.take() {
            shutdown_profiler(profiler).await?;
        }
        Ok(())
    }
}

fn shutdown_initializing_providers(
    tracer_provider: &Option<TracerProvider>,
    meter_provider: &Option<SdkMeterProvider>,
) {
    let tracer_provider = tracer_provider.clone();
    let meter_provider = meter_provider.clone();
    std::thread::scope(|scope| {
        let _ = std::thread::Builder::new()
            .name("ultrakv-telemetry-rollback".into())
            .spawn_scoped(scope, move || {
                if let Some(provider) = meter_provider {
                    let _ = provider.shutdown();
                }
                if let Some(provider) = tracer_provider {
                    let _ = provider.shutdown();
                }
            })
            .map(|worker| worker.join());
    });
}

fn validate_trace_flush_results<E>(
    results: impl IntoIterator<Item = std::result::Result<(), E>>,
) -> Result<()>
where
    E: std::error::Error + Send + Sync + 'static,
{
    for result in results {
        result.context("failed to flush OTLP traces")?;
    }
    Ok(())
}

trait ProfilerControl: Send {
    fn stop(self: Box<Self>) -> Result<()>;
}

impl ProfilerControl for PyroscopeAgent<PyroscopeAgentRunning> {
    fn stop(self: Box<Self>) -> Result<()> {
        finalize_profiler_stop((*self).stop(), |ready| ready.shutdown())
    }
}

fn finalize_profiler_stop<T, E>(
    result: std::result::Result<T, E>,
    shutdown: impl FnOnce(T),
) -> Result<()>
where
    E: std::error::Error + Send + Sync + 'static,
{
    let ready = result.context("failed to stop Pyroscope profiler")?;
    shutdown(ready);
    Ok(())
}

async fn shutdown_profiler(profiler: Box<dyn ProfilerControl>) -> Result<()> {
    tokio::task::spawn_blocking(move || profiler.stop())
        .await
        .context("Pyroscope shutdown task failed")?
}

fn start_profiler_with_faults(
    config: &TelemetryConfig,
    faults: &impl TelemetryFaults,
) -> Result<Option<Box<dyn ProfilerControl>>> {
    if !config.profiling_enabled {
        return Ok(None);
    }

    let sample_rate = config.profiling_sample_rate_hz;
    let build_result = faults.run(TelemetryStage::ProfilerBuild, || {
        PyroscopeAgentBuilder::new(
            &config.profiling_endpoint,
            SERVICE_NAME,
            sample_rate,
            "pyroscope-rs",
            env!("CARGO_PKG_VERSION"),
            pprof_backend(PprofConfig { sample_rate }, BackendConfig::default()),
        )
        .tags(vec![(
            "deployment_environment",
            config.deployment_environment.as_str(),
        )])
        .build()
        .context("failed to build Pyroscope profiler")
    });
    let profiler = build_result?;
    let start_result = faults.run(TelemetryStage::ProfilerStart, || {
        profiler
            .start()
            .context("failed to start Pyroscope profiler")
    });
    let profiler = start_result?;

    Ok(Some(Box::new(profiler)))
}

fn init_subscriber_with_faults(
    rust_log: &str,
    file_writer: Option<tracing_appender::non_blocking::NonBlocking>,
    logging_enabled: bool,
    tracer: Option<opentelemetry_sdk::trace::Tracer>,
    faults: &impl TelemetryFaults,
) -> Result<()> {
    if faults.skip_subscriber() || (!logging_enabled && tracer.is_none()) {
        return Ok(());
    }
    let filter = EnvFilter::try_new(rust_log).context("invalid RUST_LOG filter")?;

    match (tracer, file_writer) {
        (Some(tracer), Some(file_writer)) => {
            let console = tracing_subscriber::fmt::layer();
            let json_file = tracing_subscriber::fmt::layer()
                .json()
                .flatten_event(true)
                .with_current_span(true)
                .with_span_list(true)
                .with_writer(file_writer);
            faults.run(TelemetryStage::SubscriberWithTrace, || {
                tracing_subscriber::registry()
                    .with(filter)
                    .with(console)
                    .with(json_file)
                    .with(tracing_opentelemetry::layer().with_tracer(tracer))
                    .try_init()
                    .context("failed to install tracing subscriber")
            })?;
        }
        (Some(tracer), None) => {
            faults.run(TelemetryStage::SubscriberWithTrace, || {
                tracing_subscriber::registry()
                    .with(filter)
                    .with(tracing_opentelemetry::layer().with_tracer(tracer))
                    .try_init()
                    .context("failed to install tracing subscriber")
            })?;
        }
        (None, Some(file_writer)) => {
            let console = tracing_subscriber::fmt::layer();
            let json_file = tracing_subscriber::fmt::layer()
                .json()
                .flatten_event(true)
                .with_current_span(true)
                .with_span_list(true)
                .with_writer(file_writer);
            faults.run(TelemetryStage::SubscriberWithoutTrace, || {
                tracing_subscriber::registry()
                    .with(filter)
                    .with(console)
                    .with(json_file)
                    .try_init()
                    .context("failed to install tracing subscriber")
            })?;
        }
        (None, None) => {}
    }
    Ok(())
}

struct RuntimeInstruments {
    tcp_connections: Gauge<u64>,
    tcp_active_connections: Gauge<u64>,
    tcp_peak_connections: Gauge<u64>,
    tcp_failures: Gauge<u64>,
    tcp_bytes: Gauge<u64>,
    cache_access: Gauge<u64>,
    cache_events: Gauge<u64>,
    cache_memory: Gauge<u64>,
    items: Gauge<u64>,
    ttl_removals: Gauge<u64>,
    disk_operations: Gauge<u64>,
    disk_bytes: Gauge<u64>,
    disk_queue_depth: Gauge<u64>,
    disk_resources: Gauge<u64>,
    wal_events: Gauge<u64>,
    wal_sync_failures: Gauge<u64>,
    wal_pending_writes: Gauge<u64>,
    wal_sync_duration: Gauge<f64>,
    warm_health: Gauge<u64>,
    warm_events: Gauge<u64>,
    warm_queue_depth: Gauge<u64>,
    warm_queue_capacity: Gauge<u64>,
    warm_queue_lag: Gauge<f64>,
    warm_duration: Gauge<f64>,
    policy_events: Gauge<u64>,
    policy_transition_events: Gauge<u64>,
    policy_duration: Gauge<f64>,
    direct_io_events: Gauge<u64>,
    direct_io_resources: Gauge<u64>,
    direct_io_duration: Gauge<f64>,
    telemetry_dropped_logs: Gauge<u64>,
    process_cpu_seconds: Gauge<f64>,
    process_resident_memory: Gauge<u64>,
    process_threads: Gauge<u64>,
    process_open_fds: Gauge<u64>,
    process_uptime: Gauge<f64>,
}

struct ProcessInstruments {
    cpu_seconds: Gauge<f64>,
    resident_memory: Gauge<u64>,
    threads: Gauge<u64>,
    open_fds: Gauge<u64>,
    uptime: Gauge<f64>,
    dropped_logs: Gauge<u64>,
}

impl ProcessInstruments {
    fn new(meter: &Meter) -> Self {
        Self {
            cpu_seconds: f64_gauge(
                meter,
                "process_cpu_seconds_total",
                "Process user and system CPU time",
            ),
            resident_memory: u64_gauge(
                meter,
                "process_resident_memory_bytes",
                "Resident process memory",
            ),
            threads: u64_gauge(meter, "process_threads", "Process thread count"),
            open_fds: u64_gauge(meter, "process_open_fds", "Open process file descriptors"),
            uptime: f64_gauge(meter, "process_uptime_seconds", "UltraKV process uptime"),
            dropped_logs: u64_gauge(
                meter,
                "ultrakv_observability_dropped_log_records_total",
                "Structured log records dropped by the bounded writer",
            ),
        }
    }

    fn record(&self, process_started: Instant, dropped_logs: u64) {
        if let Some(process) = process_snapshot() {
            self.cpu_seconds.record(process.cpu_seconds, &[]);
            self.resident_memory
                .record(process.resident_memory_bytes, &[]);
            self.threads.record(process.threads, &[]);
            self.open_fds.record(process.open_fds, &[]);
        }
        self.uptime
            .record(process_started.elapsed().as_secs_f64(), &[]);
        self.dropped_logs.record(dropped_logs, &[]);
    }
}

impl RuntimeInstruments {
    fn new(meter: &Meter) -> Self {
        Self {
            tcp_connections: u64_gauge(
                meter,
                "ultrakv_tcp_connections_total",
                "TCP connection lifecycle totals",
            ),
            tcp_active_connections: u64_gauge(
                meter,
                "ultrakv_tcp_active_connections",
                "Current active TCP connections",
            ),
            tcp_peak_connections: u64_gauge(
                meter,
                "ultrakv_tcp_peak_connections",
                "Peak active TCP connections",
            ),
            tcp_failures: u64_gauge(
                meter,
                "ultrakv_tcp_failures_total",
                "TCP protocol and timeout failures",
            ),
            tcp_bytes: u64_gauge(
                meter,
                "ultrakv_tcp_bytes_total",
                "TCP bytes received and sent",
            ),
            cache_access: u64_gauge(meter, "ultrakv_cache_access_total", "Cache access outcomes"),
            cache_events: u64_gauge(
                meter,
                "ultrakv_cache_events_total",
                "Cache promotion and eviction outcomes",
            ),
            cache_memory: u64_gauge(
                meter,
                "ultrakv_cache_memory_bytes",
                "Cache logical resident bytes and configured memory limit",
            ),
            items: u64_gauge(meter, "ultrakv_items", "Physical items by storage location"),
            ttl_removals: u64_gauge(
                meter,
                "ultrakv_ttl_removals_total",
                "Records removed by the TTL sweeper",
            ),
            disk_operations: u64_gauge(
                meter,
                "ultrakv_disk_operations_total",
                "Disk operation totals",
            ),
            disk_bytes: u64_gauge(
                meter,
                "ultrakv_disk_bytes_total",
                "Disk bytes read and written",
            ),
            disk_queue_depth: u64_gauge(
                meter,
                "ultrakv_disk_queue_depth",
                "Current and peak disk queue depth",
            ),
            disk_resources: u64_gauge(
                meter,
                "ultrakv_disk_resources",
                "Bitcask segment count and bytes",
            ),
            wal_events: u64_gauge(
                meter,
                "ultrakv_wal_events_total",
                "WAL flush, durable write and failure totals",
            ),
            wal_sync_failures: u64_gauge(
                meter,
                "ultrakv_wal_sync_failures_total",
                "WAL synchronization failures",
            ),
            wal_pending_writes: u64_gauge(
                meter,
                "ultrakv_wal_pending_writes",
                "Writes waiting for WAL synchronization",
            ),
            wal_sync_duration: f64_gauge(
                meter,
                "ultrakv_wal_sync_duration_seconds",
                "WAL synchronization tail latency",
            ),
            warm_health: u64_gauge(
                meter,
                "ultrakv_warm_pipeline_health",
                "WARM health: 0 healthy, 1 degraded, 2 closed",
            ),
            warm_events: u64_gauge(
                meter,
                "ultrakv_warm_events_total",
                "WARM admission, persistence, retry and failure totals",
            ),
            warm_queue_depth: u64_gauge(
                meter,
                "ultrakv_warm_queue_depth",
                "WARM queue depth by partition",
            ),
            warm_queue_capacity: u64_gauge(
                meter,
                "ultrakv_warm_queue_capacity",
                "WARM queue capacity by partition",
            ),
            warm_queue_lag: f64_gauge(
                meter,
                "ultrakv_warm_queue_lag_seconds",
                "WARM queue p99 lag by partition",
            ),
            warm_duration: f64_gauge(
                meter,
                "ultrakv_warm_duration_seconds",
                "WARM stage p99 latency",
            ),
            policy_events: u64_gauge(
                meter,
                "ultrakv_policy_events_total",
                "Storage policy outcomes by class",
            ),
            policy_transition_events: u64_gauge(
                meter,
                "ultrakv_policy_transitions_total",
                "Storage policy transition outcomes",
            ),
            policy_duration: f64_gauge(
                meter,
                "ultrakv_policy_duration_seconds",
                "Storage policy ACK and transition p99 latency",
            ),
            direct_io_events: u64_gauge(
                meter,
                "ultrakv_direct_io_events_total",
                "Direct I/O operation and error totals",
            ),
            direct_io_resources: u64_gauge(
                meter,
                "ultrakv_direct_io_resources",
                "Direct I/O bounded resource utilization",
            ),
            direct_io_duration: f64_gauge(
                meter,
                "ultrakv_direct_io_duration_seconds",
                "Direct I/O submit and completion p99 latency",
            ),
            telemetry_dropped_logs: u64_gauge(
                meter,
                "ultrakv_observability_dropped_log_records_total",
                "Structured log records dropped by the bounded writer",
            ),
            process_cpu_seconds: f64_gauge(
                meter,
                "process_cpu_seconds_total",
                "Process user and system CPU time",
            ),
            process_resident_memory: u64_gauge(
                meter,
                "process_resident_memory_bytes",
                "Resident process memory",
            ),
            process_threads: u64_gauge(meter, "process_threads", "Process thread count"),
            process_open_fds: u64_gauge(meter, "process_open_fds", "Open process file descriptors"),
            process_uptime: f64_gauge(meter, "process_uptime_seconds", "UltraKV process uptime"),
        }
    }

    fn record(
        &self,
        use_case: &KvUseCase,
        tcp: &TcpServerTelemetry,
        process_started: Instant,
        dropped_logs: u64,
    ) {
        let tcp = tcp.snapshot();
        self.tcp_connections.record(
            tcp.accepted_connections,
            &[KeyValue::new("state", "accepted")],
        );
        self.tcp_connections.record(
            tcp.rejected_connections,
            &[KeyValue::new("state", "rejected")],
        );
        self.tcp_connections.record(
            tcp.completed_connections,
            &[KeyValue::new("state", "completed")],
        );
        self.tcp_active_connections
            .record(tcp.active_connections, &[]);
        self.tcp_peak_connections.record(tcp.peak_connections, &[]);
        self.tcp_failures
            .record(tcp.protocol_errors, &[KeyValue::new("kind", "protocol")]);
        self.tcp_failures
            .record(tcp.timeouts, &[KeyValue::new("kind", "timeout")]);
        self.tcp_bytes.record(
            tcp.bytes_received,
            &[KeyValue::new("direction", "received")],
        );
        self.tcp_bytes
            .record(tcp.bytes_sent, &[KeyValue::new("direction", "sent")]);

        let runtime = use_case.runtime_metrics_snapshot();
        self.cache_access
            .record(runtime.hits, &[KeyValue::new("result", "hit")]);
        self.cache_access
            .record(runtime.misses, &[KeyValue::new("result", "miss")]);
        record_cache_event(
            &self.cache_events,
            "eviction",
            runtime.evictions,
            runtime.eviction_failures,
        );
        record_cache_event(
            &self.cache_events,
            "promotion",
            runtime.promotions,
            runtime.promotion_failures,
        );
        self.cache_memory
            .record(runtime.cache_memory_bytes, &[KeyValue::new("kind", "used")]);
        self.cache_memory.record(
            runtime.cache_memory_limit_bytes,
            &[KeyValue::new("kind", "limit")],
        );
        self.items.record(
            runtime.cache_items as u64,
            &[KeyValue::new("location", "cache")],
        );
        self.items.record(
            runtime.disk_items as u64,
            &[KeyValue::new("location", "disk")],
        );
        self.ttl_removals.record(runtime.ttl_sweep_removals, &[]);
        self.disk_operations
            .record(runtime.disk_reads, &[KeyValue::new("operation", "read")]);
        self.disk_operations
            .record(runtime.disk_writes, &[KeyValue::new("operation", "write")]);

        let observability = use_case.observability_snapshot();
        let disk = observability.disk;
        self.disk_bytes
            .record(disk.bytes_read, &[KeyValue::new("direction", "read")]);
        self.disk_bytes
            .record(disk.bytes_written, &[KeyValue::new("direction", "written")]);
        self.disk_queue_depth.record(
            disk.disk_queue_depth_current,
            &[KeyValue::new("kind", "current")],
        );
        self.disk_queue_depth
            .record(disk.disk_queue_depth_max, &[KeyValue::new("kind", "peak")]);
        self.disk_operations.record(
            disk.compaction_count,
            &[
                KeyValue::new("operation", "compaction"),
                KeyValue::new("result", "success"),
            ],
        );
        self.disk_operations.record(
            disk.compaction_failure_count,
            &[
                KeyValue::new("operation", "compaction"),
                KeyValue::new("result", "error"),
            ],
        );
        self.disk_operations.record(
            disk.recovery_truncation_count,
            &[KeyValue::new("operation", "recovery_truncation")],
        );
        self.disk_resources
            .record(disk.segment_count, &[KeyValue::new("resource", "segments")]);
        self.disk_resources.record(
            disk.segment_total_bytes,
            &[KeyValue::new("resource", "segment_bytes")],
        );
        self.wal_events
            .record(disk.wal_flush_count, &[KeyValue::new("event", "flush")]);
        self.wal_events.record(
            disk.durable_write_count,
            &[KeyValue::new("event", "durable_write")],
        );
        self.wal_events.record(
            disk.wal_sync_failure_count,
            &[KeyValue::new("event", "sync_failure")],
        );
        self.wal_sync_failures
            .record(disk.wal_sync_failure_count, &[]);
        self.wal_pending_writes.record(disk.wal_pending_writes, &[]);
        self.wal_sync_duration.record(
            nanos_to_seconds(disk.wal_flush_latency_ns.p99),
            &[KeyValue::new("quantile", "0.99")],
        );
        self.record_direct_io(&disk);
        self.record_policy(&observability.policy);

        if let Some(warm) = observability.warm_pipeline {
            self.record_warm(&warm);
        }

        self.record_process(process_snapshot());
        self.process_uptime
            .record(process_started.elapsed().as_secs_f64(), &[]);
        self.telemetry_dropped_logs.record(dropped_logs, &[]);
    }

    fn record_process(&self, process: Option<ProcessSnapshot>) {
        if let Some(process) = process {
            self.process_cpu_seconds.record(process.cpu_seconds, &[]);
            self.process_resident_memory
                .record(process.resident_memory_bytes, &[]);
            self.process_threads.record(process.threads, &[]);
            self.process_open_fds.record(process.open_fds, &[]);
        }
    }

    fn record_warm(&self, warm: &WarmPipelineMetricsSnapshot) {
        self.warm_health.record(warm_health_value(warm.health), &[]);
        for (event, value) in [
            ("enqueued", warm.enqueued),
            ("rejected", warm.rejected),
            ("timed_out", warm.timed_out),
            ("batches", warm.batches),
            ("persisted", warm.persisted_ops),
            ("retries", warm.retries),
            ("failed_batches", warm.failed_batches),
            ("failed_ops", warm.failed_ops),
            ("batched_ops", warm.batched_ops),
            ("batched_bytes", warm.batched_bytes),
            ("batch_immediate_flushes", warm.batch_immediate_flushes),
            ("batch_min_delay_flushes", warm.batch_min_delay_flushes),
            (
                "batch_sustained_load_flushes",
                warm.batch_sustained_load_flushes,
            ),
            ("persisted_bytes", warm.persisted_bytes),
            ("drains_completed", warm.drains_completed),
            ("worker_starts", warm.worker_starts),
            ("worker_stops", warm.worker_stops),
        ] {
            self.warm_events
                .record(value, &[KeyValue::new("event", event)]);
        }
        for partition in &warm.partitions {
            let labels = [KeyValue::new("partition", partition.partition as i64)];
            self.warm_queue_depth.record(partition.queue_depth, &labels);
            self.warm_queue_capacity
                .record(partition.queue_capacity as u64, &labels);
            self.warm_queue_lag
                .record(nanos_to_seconds(partition.queue_lag_ns.p99), &labels);
        }
        for (stage, latency_ns) in [
            ("enqueue", warm.enqueue_latency_ns.p99),
            ("batch_target", warm.batch_target_delay_ns.p99),
            ("persistence", warm.persistence_latency_ns.p99),
            ("end_to_end", warm.end_to_end_latency_ns.p99),
        ] {
            self.warm_duration.record(
                nanos_to_seconds(latency_ns),
                &[
                    KeyValue::new("stage", stage),
                    KeyValue::new("quantile", "0.99"),
                ],
            );
        }
    }

    fn record_policy(&self, policy: &crate::PolicyMetricsSnapshot) {
        for class in &policy.classes {
            let class_name = storage_class_name(class.class);
            for (event, value) in [
                ("accepted", class.accepted),
                ("rejected", class.rejected),
                ("queued", class.queued),
                ("persisted", class.persisted),
                ("promoted", class.promoted),
                ("demoted", class.demoted),
                ("deleted", class.deleted),
                ("expired", class.expired),
                ("durable_ack", class.durable_acks),
            ] {
                self.policy_events.record(
                    value,
                    &[
                        KeyValue::new("class", class_name),
                        KeyValue::new("event", event),
                    ],
                );
            }
            self.policy_duration.record(
                nanos_to_seconds(class.ack_latency_ns.p99),
                &[
                    KeyValue::new("kind", "ack"),
                    KeyValue::new("class", class_name),
                    KeyValue::new("quantile", "0.99"),
                ],
            );
        }
        for transition in &policy.transitions {
            for (result, value) in [
                ("success", transition.completed),
                ("error", transition.failed),
            ] {
                self.policy_transition_events.record(
                    value,
                    &[
                        KeyValue::new("source", storage_class_name(transition.source)),
                        KeyValue::new("target", storage_class_name(transition.target)),
                        KeyValue::new("result", result),
                    ],
                );
            }
            self.policy_duration.record(
                nanos_to_seconds(transition.latency_ns.p99),
                &[
                    KeyValue::new("kind", "transition"),
                    KeyValue::new("source", storage_class_name(transition.source)),
                    KeyValue::new("target", storage_class_name(transition.target)),
                    KeyValue::new("quantile", "0.99"),
                ],
            );
        }
    }

    fn record_direct_io(&self, disk: &crate::domain::ports::disk_repository::DiskTelemetry) {
        for (event, value) in [
            ("submissions", disk.direct_io_submissions),
            ("completions", disk.direct_io_completions),
            ("short_writes", disk.direct_io_short_writes),
            ("eagain_retries", disk.direct_io_eagain_retries),
            ("queue_full", disk.direct_io_queue_full),
            ("cqe_errors", disk.direct_io_cqe_errors),
            ("cancellations", disk.direct_io_cancellations),
            ("syncs", disk.direct_io_syncs),
            ("fallback_activations", disk.direct_io_fallback_activations),
            ("submitted_bytes", disk.direct_io_submitted_bytes),
            ("logical_bytes", disk.direct_io_logical_bytes),
        ] {
            self.direct_io_events
                .record(value, &[KeyValue::new("event", event)]);
        }
        for (resource, value) in [
            ("buffers_total", disk.direct_io_buffers_total),
            ("buffers_free", disk.direct_io_buffers_free),
            ("buffers_in_use_peak", disk.direct_io_buffers_in_use_max),
            ("in_flight", disk.direct_io_in_flight),
            ("in_flight_peak", disk.direct_io_in_flight_max),
        ] {
            self.direct_io_resources
                .record(value, &[KeyValue::new("resource", resource)]);
        }
        self.direct_io_duration.record(
            nanos_to_seconds(disk.direct_io_submit_latency_ns.p99),
            &[
                KeyValue::new("stage", "submit"),
                KeyValue::new("quantile", "0.99"),
            ],
        );
        self.direct_io_duration.record(
            nanos_to_seconds(disk.direct_io_completion_latency_ns.p99),
            &[
                KeyValue::new("stage", "completion"),
                KeyValue::new("quantile", "0.99"),
            ],
        );
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq)]
struct ProcessSnapshot {
    cpu_seconds: f64,
    resident_memory_bytes: u64,
    threads: u64,
    open_fds: u64,
}

fn process_snapshot() -> Option<ProcessSnapshot> {
    process_snapshot_from_paths(
        Path::new("/proc/self/stat"),
        Path::new("/proc/self/status"),
        Path::new("/proc/self/fd"),
    )
}

fn process_snapshot_from_paths(
    stat_path: &Path,
    status_path: &Path,
    fd_path: &Path,
) -> Option<ProcessSnapshot> {
    let stat = std::fs::read_to_string(stat_path).ok()?;
    let status = std::fs::read_to_string(status_path).ok()?;
    let open_fds = std::fs::read_dir(fd_path).ok()?.count() as u64;
    // SAFETY: sysconf only reads the immutable process-wide clock tick setting.
    let ticks_per_second = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
    process_snapshot_from(&stat, &status, open_fds, ticks_per_second)
}

fn process_snapshot_from(
    stat: &str,
    status: &str,
    open_fds: u64,
    ticks_per_second: libc::c_long,
) -> Option<ProcessSnapshot> {
    let (_, stat_fields) = stat.rsplit_once(')')?;
    let fields = stat_fields.split_whitespace().collect::<Vec<_>>();
    let user_ticks = fields.get(11)?.parse::<u64>().ok()?;
    let system_ticks = fields.get(12)?.parse::<u64>().ok()?;
    if ticks_per_second <= 0 {
        return None;
    }

    let resident_memory_bytes = status_value(status, "VmRSS:")?.saturating_mul(1_024);
    let threads = status_value(status, "Threads:")?;
    Some(ProcessSnapshot {
        cpu_seconds: (user_ticks.saturating_add(system_ticks)) as f64 / ticks_per_second as f64,
        resident_memory_bytes,
        threads,
        open_fds,
    })
}

fn status_value(status: &str, key: &str) -> Option<u64> {
    status
        .lines()
        .find(|line| line.starts_with(key))?
        .split_whitespace()
        .nth(1)?
        .parse()
        .ok()
}

fn record_cache_event(gauge: &Gauge<u64>, event: &'static str, succeeded: u64, failed: u64) {
    gauge.record(
        succeeded,
        &[
            KeyValue::new("event", event),
            KeyValue::new("result", "success"),
        ],
    );
    gauge.record(
        failed,
        &[
            KeyValue::new("event", event),
            KeyValue::new("result", "error"),
        ],
    );
}

fn u64_gauge(meter: &Meter, name: &'static str, description: &'static str) -> Gauge<u64> {
    meter.u64_gauge(name).with_description(description).build()
}

fn f64_gauge(meter: &Meter, name: &'static str, description: &'static str) -> Gauge<f64> {
    meter.f64_gauge(name).with_description(description).build()
}

fn nanos_to_seconds(value: u64) -> f64 {
    Duration::from_nanos(value).as_secs_f64()
}

fn warm_health_value(health: WarmPipelineHealth) -> u64 {
    match health {
        WarmPipelineHealth::Healthy => 0,
        WarmPipelineHealth::Degraded => 1,
        WarmPipelineHealth::Closed => 2,
    }
}

fn storage_class_name(class: StorageClass) -> &'static str {
    match class {
        StorageClass::Hot => "hot",
        StorageClass::Warm => "warm",
        StorageClass::Cold => "cold",
        StorageClass::Persistent => "persistent",
    }
}

fn optional_bool(name: &'static str, default: bool) -> KvResult<bool> {
    parse_optional_bool(name, env::var(name), default)
}

fn parse_optional_bool(
    name: &'static str,
    value: Result<String, env::VarError>,
    default: bool,
) -> KvResult<bool> {
    match value {
        Ok(value) => match value.trim().to_ascii_lowercase().as_str() {
            "1" | "true" | "yes" | "on" => Ok(true),
            "0" | "false" | "no" | "off" => Ok(false),
            _ => Err(KvError::Message(format!("{name} must be a boolean"))),
        },
        Err(env::VarError::NotPresent) => Ok(default),
        Err(env::VarError::NotUnicode(_)) => {
            Err(KvError::Message(format!("{name} must be valid UTF-8")))
        }
    }
}

fn env_string_or(name: &'static str, default: &'static str) -> String {
    match env::var(name) {
        Ok(value) => value,
        Err(_) => default.to_string(),
    }
}

fn optional_parse<T>(name: &'static str, default: T) -> KvResult<T>
where
    T: std::str::FromStr,
{
    match env::var(name) {
        Ok(value) => value
            .parse::<T>()
            .map_err(|_| KvError::Message(format!("{name} has an invalid value"))),
        Err(env::VarError::NotPresent) => Ok(default),
        Err(env::VarError::NotUnicode(_)) => {
            Err(KvError::Message(format!("{name} must be valid UTF-8")))
        }
    }
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]
    use std::ffi::OsString;
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, Instant};

    use anyhow::{Result, bail};
    use opentelemetry::metrics::MeterProvider as _;
    use opentelemetry::trace::TracerProvider as _;
    use opentelemetry_sdk::metrics::SdkMeterProvider;
    use opentelemetry_sdk::trace::TracerProvider;

    use super::{
        NoTelemetryFaults, ProfilerControl, RuntimeInstruments, TelemetryConfig, TelemetryFaults,
        TelemetryRuntime, TelemetryStage, env_string_or, finalize_profiler_stop,
        init_subscriber_with_faults, nanos_to_seconds, parse_optional_bool, process_snapshot,
        process_snapshot_from, process_snapshot_from_paths, shutdown_initializing_providers,
        shutdown_profiler, start_profiler_with_faults, status_value, storage_class_name,
        validate_trace_flush_results, warm_health_value,
    };
    use crate::KvUseCase;
    use crate::application::dashmap_engine::DashMapEngine;
    use crate::bootstrap::config::ServerConfig;
    use crate::bootstrap::wiring::build_app;
    use crate::domain::entities::storage::StorageClass;
    use crate::domain::entities::warm_write::WarmPipelineHealth;
    use crate::domain::services::DefaultStoragePolicy;
    use crate::infrastructure::disk::BitcaskDiskRepository;
    use crate::infrastructure::memory::DashMapCacheRepository;
    use crate::interfaces::tcp::TcpKvServer;
    use crate::shared::engine_target::EngineTarget;

    static TELEMETRY_RUNTIME_TEST_MUTEX: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    fn valid_config() -> TelemetryConfig {
        TelemetryConfig {
            enabled: false,
            metrics_enabled: false,
            logging_enabled: true,
            endpoint: "http://127.0.0.1:4317".to_string(),
            export_interval: Duration::from_secs(5),
            export_timeout: Duration::from_secs(3),
            trace_sample_ratio: 0.1,
            deployment_environment: "test".to_string(),
            log_directory: PathBuf::from("observability/runtime-logs"),
            profiling_enabled: false,
            profiling_endpoint: "http://127.0.0.1:4040".to_string(),
            profiling_sample_rate_hz: 100,
        }
    }

    struct InjectedTelemetryFault {
        stage: TelemetryStage,
        skip_subscriber: bool,
    }

    impl TelemetryFaults for InjectedTelemetryFault {
        fn check(&self, stage: TelemetryStage) -> Result<()> {
            if self.stage == stage {
                bail!("injected {stage:?} failure");
            }
            Ok(())
        }

        fn skip_subscriber(&self) -> bool {
            self.skip_subscriber
        }
    }

    fn server_config(data_path: PathBuf) -> ServerConfig {
        ServerConfig {
            bind_addr: "127.0.0.1:0".into(),
            data_path,
            ttl_sweep_interval_ms: 250,
            ttl_sweep_chunk_size: 64,
            max_key_bytes: 64 * 1024,
            max_value_bytes: 4 * 1024 * 1024,
            max_ttl_ms: 1_000,
            tcp_max_connections: 8,
            tcp_max_frame_bytes: 8 * 1024 * 1024,
            tcp_idle_timeout_ms: 1_000,
            tcp_io_timeout_ms: 1_000,
            shutdown_grace_ms: 1_000,
            tcp_v1_pipeline_max_ops: 64,
            tcp_v1_pipeline_max_bytes: 16 * 1024 * 1024,
            tcp_v1_pipeline_max_micros: 1_000,
            tcp_busy_poll_micros: 0,
            cache_max_entries: 32,
            cache_memory_limit_bytes: u64::MAX,
            cache_eviction_batch_size: 4,
            cache_eviction_sample_size: 8,
            cache_promotion_read_threshold: 2,
            warm_pipeline: crate::WarmPipelineConfig::default(),
            bitcask_write_backend: Default::default(),
            bitcask_max_segment_bytes: 4 * 1024 * 1024,
            bitcask_compaction_min_stale_ratio: 0.35,
            bitcask_compaction_min_stale_bytes: 64 * 1024,
            bitcask_compaction_check_interval_ms: 1_000,
            bitcask_wal_sync_every_n_writes: 1,
            bitcask_wal_sync_max_interval_ms: 1,
            bitcask_read_buffer_count: 8,
            bitcask_read_buffer_bytes: 4_268_032,
            bitcask_read_buffer_alignment: 4_096,
            bitcask_read_buffer_acquire_timeout_ms: 50,
            metrics_enabled: true,
            rust_log: "error".into(),
        }
    }

    #[test]
    fn telemetry_config_rejects_invalid_bounds() {
        let mut config = valid_config();
        config.trace_sample_ratio = 1.1;
        assert!(config.validate().is_err());
        config = valid_config();
        config.export_interval = Duration::ZERO;
        assert!(config.validate().is_err());
        config = valid_config();
        config.export_timeout = Duration::ZERO;
        assert!(config.validate().is_err());
        config = valid_config();
        config.endpoint.clear();
        assert!(config.validate().is_err());
        config = valid_config();
        config.deployment_environment.clear();
        assert!(config.validate().is_err());
        config = valid_config();
        config.log_directory = PathBuf::new();
        assert!(config.validate().is_err());
        config = valid_config();
        config.profiling_endpoint.clear();
        config.profiling_enabled = true;
        assert!(config.validate().is_err());
        config = valid_config();
        config.profiling_sample_rate_hz = 0;
        config.profiling_enabled = true;
        assert!(config.validate().is_err());
        config = valid_config();
        config.profiling_sample_rate_hz = 1_001;
        config.profiling_enabled = true;
        assert!(config.validate().is_err());
    }

    #[tokio::test]
    async fn fully_disabled_runtime_allocates_no_exporters_logs_or_background_tasks() {
        let temp = tempfile::tempdir().expect("disabled telemetry directory");
        let log_directory = temp.path().join("must-not-exist");
        let config = TelemetryConfig {
            enabled: false,
            metrics_enabled: false,
            logging_enabled: false,
            endpoint: "http://127.0.0.1:4317".into(),
            export_interval: Duration::from_secs(5),
            export_timeout: Duration::from_secs(3),
            trace_sample_ratio: 0.1,
            deployment_environment: "test".into(),
            log_directory: log_directory.clone(),
            profiling_enabled: false,
            profiling_endpoint: "http://127.0.0.1:4040".into(),
            profiling_sample_rate_hz: 100,
        };
        config
            .validate()
            .expect("disabled observability config remains syntactically valid");

        let runtime = TelemetryRuntime::initialize(config, "[")
            .expect("disabled telemetry must not parse filters or initialize resources");
        assert!(runtime.tracer_provider.is_none());
        assert!(runtime.meter_provider.is_none());
        assert!(runtime.metrics_task.is_none());
        assert!(runtime.log_error_counter.is_none());
        assert!(runtime._log_guard.is_none());
        assert!(runtime.profiler.is_none());
        assert!(!log_directory.exists());
        runtime
            .shutdown()
            .await
            .expect("disabled shutdown is a no-op");
    }

    #[test]
    fn environment_strings_use_present_values_and_safe_defaults() -> crate::KvResult<()> {
        assert_eq!(
            env_string_or("PATH", "missing"),
            std::env::var("PATH").expect("PATH")
        );
        assert_eq!(
            env_string_or("ULTRA_KV_TEST_VARIABLE_THAT_DOES_NOT_EXIST", "fallback"),
            "fallback"
        );

        for value in ["1", "true", "yes", "on", " TRUE "] {
            assert!(parse_optional_bool("BOOL", Ok(value.to_string()), false)?);
        }
        for value in ["0", "false", "no", "off", " FALSE "] {
            assert!(!parse_optional_bool("BOOL", Ok(value.to_string()), true)?);
        }
        assert!(parse_optional_bool(
            "BOOL",
            Err(std::env::VarError::NotPresent),
            true
        )?);
        assert!(
            parse_optional_bool(
                "BOOL",
                Err(std::env::VarError::NotUnicode(OsString::from("fixture"))),
                false,
            )
            .is_err()
        );
        assert!(parse_optional_bool("BOOL", Ok("invalid".to_string()), false).is_err());
        Ok(())
    }

    enum FakeProfilerOutcome {
        Success,
        Error,
        Panic,
    }

    struct FakeProfiler {
        stopped: Arc<AtomicBool>,
        outcome: FakeProfilerOutcome,
    }

    impl ProfilerControl for FakeProfiler {
        fn stop(self: Box<Self>) -> Result<()> {
            self.stopped.store(true, Ordering::Release);
            match self.outcome {
                FakeProfilerOutcome::Success => Ok(()),
                FakeProfilerOutcome::Error => bail!("profiler stop fixture failed"),
                FakeProfilerOutcome::Panic => panic!("profiler stop fixture panic"),
            }
        }
    }

    #[tokio::test]
    async fn profiler_shutdown_is_blocking_isolated_and_propagates_failures() {
        let stopped = Arc::new(AtomicBool::new(false));
        shutdown_profiler(Box::new(FakeProfiler {
            stopped: Arc::clone(&stopped),
            outcome: FakeProfilerOutcome::Success,
        }))
        .await
        .expect("profiler shutdown success");
        assert!(stopped.load(Ordering::Acquire));

        let error = shutdown_profiler(Box::new(FakeProfiler {
            stopped: Arc::new(AtomicBool::new(false)),
            outcome: FakeProfilerOutcome::Error,
        }))
        .await
        .expect_err("profiler stop error");
        assert!(error.to_string().contains("profiler stop fixture failed"));

        let error = shutdown_profiler(Box::new(FakeProfiler {
            stopped: Arc::new(AtomicBool::new(false)),
            outcome: FakeProfilerOutcome::Panic,
        }))
        .await
        .expect_err("profiler panic");
        assert!(error.to_string().contains("Pyroscope shutdown task failed"));

        let stopped = Arc::new(AtomicBool::new(false));
        let stopped_by_shutdown = Arc::clone(&stopped);
        finalize_profiler_stop(Ok::<_, std::io::Error>(()), move |()| {
            stopped_by_shutdown.store(true, Ordering::Release);
        })
        .expect("successful profiler transition");
        assert!(stopped.load(Ordering::Acquire));
        assert!(
            finalize_profiler_stop(
                Err::<(), _>(std::io::Error::other("injected transition failure")),
                |()| {},
            )
            .is_err()
        );
    }

    fn runtime_with_profiler(profiler: Option<Box<dyn ProfilerControl>>) -> TelemetryRuntime {
        let (writer, guard) = tracing_appender::non_blocking(std::io::sink());
        let log_error_counter = writer.error_counter();
        TelemetryRuntime {
            config: valid_config(),
            tracer_provider: None,
            meter_provider: None,
            metrics_shutdown: tokio_util::sync::CancellationToken::new(),
            metrics_task: None,
            log_error_counter: Some(log_error_counter),
            profiler,
            _log_guard: Some(guard),
        }
    }

    #[tokio::test]
    async fn runtime_shutdown_propagates_task_and_profiler_failures() {
        let mut runtime = runtime_with_profiler(None);
        runtime.metrics_task = Some(tokio::spawn(async {
            panic!("runtime metrics fixture panic");
        }));
        let error = runtime
            .shutdown()
            .await
            .expect_err("metrics task panic must fail shutdown");
        assert!(error.to_string().contains("runtime metrics task failed"));

        let runtime = runtime_with_profiler(Some(Box::new(FakeProfiler {
            stopped: Arc::new(AtomicBool::new(false)),
            outcome: FakeProfilerOutcome::Error,
        })));
        let error = runtime
            .shutdown()
            .await
            .expect_err("profiler error must fail runtime shutdown");
        assert!(error.to_string().contains("profiler stop fixture failed"));

        for stage in [
            TelemetryStage::MetricFlush,
            TelemetryStage::MetricShutdown,
            TelemetryStage::TraceFlush,
            TelemetryStage::TraceShutdown,
        ] {
            let mut runtime = runtime_with_profiler(None);
            if matches!(
                stage,
                TelemetryStage::MetricFlush | TelemetryStage::MetricShutdown
            ) {
                runtime.meter_provider = Some(SdkMeterProvider::builder().build());
            } else {
                runtime.tracer_provider = Some(TracerProvider::builder().build());
            }
            let error = runtime
                .shutdown_with_faults(&InjectedTelemetryFault {
                    stage,
                    skip_subscriber: false,
                })
                .await
                .expect_err("injected provider shutdown stage must propagate");
            assert!(error.to_string().contains(&format!("{stage:?}")));
        }
    }

    #[test]
    fn metric_labels_are_bounded_and_units_are_seconds() {
        assert_eq!(storage_class_name(StorageClass::Hot), "hot");
        assert_eq!(storage_class_name(StorageClass::Warm), "warm");
        assert_eq!(storage_class_name(StorageClass::Cold), "cold");
        assert_eq!(storage_class_name(StorageClass::Persistent), "persistent");
        assert_eq!(warm_health_value(WarmPipelineHealth::Healthy), 0);
        assert_eq!(warm_health_value(WarmPipelineHealth::Degraded), 1);
        assert_eq!(warm_health_value(WarmPipelineHealth::Closed), 2);
        assert_eq!(nanos_to_seconds(1_000_000_000), 1.0);
    }

    #[test]
    fn proc_status_parser_reads_numeric_values_without_units() {
        let status = "Name:\tultra-kv\nVmRSS:\t2048 kB\nThreads:\t7\n";
        assert_eq!(status_value(status, "VmRSS:"), Some(2_048));
        assert_eq!(status_value(status, "Threads:"), Some(7));
        assert_eq!(status_value(status, "Missing:"), None);
        assert_eq!(status_value("Threads:\n", "Threads:"), None);

        let stat = "1 (ultra-kv) R 1 2 3 4 5 6 7 8 9 10 11 12";
        let snapshot = process_snapshot_from(stat, status, 3, 100).expect("synthetic process");
        assert_eq!(snapshot.cpu_seconds, 0.23);
        assert_eq!(snapshot.resident_memory_bytes, 2_048 * 1_024);
        assert_eq!(snapshot.threads, 7);
        assert_eq!(snapshot.open_fds, 3);
        assert!(process_snapshot_from(stat, status, 0, 0).is_none());
        assert!(process_snapshot_from("malformed", status, 0, 100).is_none());
        assert!(process_snapshot_from("1 (x) R", status, 0, 100).is_none());
        assert!(
            process_snapshot_from("1 (x) R 1 2 3 4 5 6 7 8 9 10 invalid 12", status, 0, 100)
                .is_none()
        );
        assert!(
            process_snapshot_from("1 (x) R 1 2 3 4 5 6 7 8 9 10 11 invalid", status, 0, 100)
                .is_none()
        );
        assert!(process_snapshot_from("1 (x) R 1 2 3 4 5 6 7 8 9 10 11", status, 0, 100).is_none());
        assert!(process_snapshot_from(stat, "VmRSS:\tinvalid kB\nThreads:\t7\n", 0, 100).is_none());
        assert!(process_snapshot_from(stat, "VmRSS:\t1 kB\nThreads:\tinvalid\n", 0, 100).is_none());

        let temp = tempfile::tempdir().expect("temporary proc fixture");
        let stat_path = temp.path().join("stat");
        let status_path = temp.path().join("status");
        let fd_path = temp.path().join("fd");
        assert!(process_snapshot_from_paths(&stat_path, &status_path, &fd_path).is_none());
        std::fs::write(&stat_path, stat).expect("stat fixture");
        assert!(process_snapshot_from_paths(&stat_path, &status_path, &fd_path).is_none());
        std::fs::write(&status_path, status).expect("status fixture");
        assert!(process_snapshot_from_paths(&stat_path, &status_path, &fd_path).is_none());
        std::fs::create_dir(&fd_path).expect("fd fixture");
        assert!(process_snapshot_from_paths(&stat_path, &status_path, &fd_path).is_some());
    }

    #[tokio::test]
    async fn runtime_instruments_record_the_complete_local_snapshot()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp = tempfile::tempdir()?;
        let config = server_config(temp.path().join("telemetry.log"));
        let app = build_app(&config)?;
        let server = TcpKvServer::bind(
            "127.0.0.1:0",
            DashMapEngine::new(app.use_case.clone()),
            EngineTarget::Hot,
        )
        .await?;
        let provider = SdkMeterProvider::builder().build();
        let instruments = RuntimeInstruments::new(&provider.meter("coverage"));

        instruments.record(&app.use_case, &server.telemetry(), Instant::now(), 3);
        assert!(process_snapshot().is_some());
        instruments.record_process(None);

        let no_warm_disk = Arc::new(BitcaskDiskRepository::open(
            &temp.path().join("telemetry-no-warm.log"),
        )?);
        let no_warm = Arc::new(KvUseCase::new(
            Arc::new(DashMapCacheRepository::new()),
            no_warm_disk,
            Arc::new(DefaultStoragePolicy),
        )?);
        let no_warm_server = TcpKvServer::bind(
            "127.0.0.1:0",
            DashMapEngine::new(Arc::clone(&no_warm)),
            EngineTarget::Hot,
        )
        .await?;
        instruments.record(&no_warm, &no_warm_server.telemetry(), Instant::now(), 0);

        drop(no_warm_server);
        drop(server);
        app.shutdown().await?;
        provider.shutdown()?;
        Ok(())
    }

    #[test]
    fn telemetry_initialization_reports_an_unusable_log_directory() {
        let temp = tempfile::tempdir().expect("temporary telemetry directory");
        let occupied = temp.path().join("occupied");
        std::fs::write(&occupied, b"not a directory").expect("occupied path fixture");
        let mut config = valid_config();
        config.log_directory = occupied.join("logs");
        assert!(TelemetryRuntime::initialize(config, "error").is_err());

        let mut config = valid_config();
        config.log_directory = temp.path().join("invalid-filter-logs");
        assert!(TelemetryRuntime::initialize(config, "[").is_err());

        let mut config = valid_config();
        config.endpoint.clear();
        assert!(TelemetryRuntime::initialize(config, "error").is_err());
    }

    #[tokio::test]
    async fn telemetry_bootstrap_propagates_every_injected_stage_failure() {
        let _serial = TELEMETRY_RUNTIME_TEST_MUTEX.lock().await;
        let temp = tempfile::tempdir().expect("temporary telemetry fault directory");
        for stage in [
            TelemetryStage::TraceExporter,
            TelemetryStage::MetricExporter,
            TelemetryStage::ProfilerBuild,
            TelemetryStage::ProfilerStart,
        ] {
            let mut config = valid_config();
            config.log_directory = temp.path().join(format!("logs-{stage:?}"));
            config.enabled = matches!(
                stage,
                TelemetryStage::TraceExporter | TelemetryStage::MetricExporter
            );
            config.metrics_enabled = stage == TelemetryStage::MetricExporter;
            config.profiling_enabled = matches!(
                stage,
                TelemetryStage::ProfilerBuild | TelemetryStage::ProfilerStart
            );
            let skip_subscriber = matches!(
                stage,
                TelemetryStage::ProfilerBuild | TelemetryStage::ProfilerStart
            );
            let error = TelemetryRuntime::initialize_with_faults(
                config,
                "error",
                &InjectedTelemetryFault {
                    stage,
                    skip_subscriber,
                },
            )
            .err()
            .expect("injected telemetry bootstrap stage must propagate");
            assert!(
                error.to_string().contains(&format!("{stage:?}")),
                "unexpected {stage:?} error: {error}"
            );
        }

        let (writer, guard) = tracing_appender::non_blocking(std::io::sink());
        let provider = TracerProvider::builder().build();
        let tracer = provider.tracer("subscriber-fault");
        assert!(
            init_subscriber_with_faults(
                "error",
                Some(writer),
                true,
                Some(tracer),
                &InjectedTelemetryFault {
                    stage: TelemetryStage::SubscriberWithTrace,
                    skip_subscriber: false,
                },
            )
            .is_err()
        );
        drop(guard);

        let (writer, guard) = tracing_appender::non_blocking(std::io::sink());
        assert!(
            init_subscriber_with_faults(
                "error",
                Some(writer),
                true,
                None,
                &InjectedTelemetryFault {
                    stage: TelemetryStage::SubscriberWithoutTrace,
                    skip_subscriber: false,
                },
            )
            .is_err()
        );
        drop(guard);

        let mut config = valid_config();
        config.profiling_enabled = true;
        assert!(
            start_profiler_with_faults(
                &config,
                &InjectedTelemetryFault {
                    stage: TelemetryStage::ProfilerBuild,
                    skip_subscriber: true,
                },
            )
            .is_err()
        );
        assert!(
            NoTelemetryFaults
                .run(TelemetryStage::TraceExporter, || {
                    Err::<(), _>(anyhow::anyhow!("injected operation failure"))
                })
                .is_err()
        );

        shutdown_initializing_providers(
            &Some(TracerProvider::builder().build()),
            &Some(SdkMeterProvider::builder().build()),
        );
    }

    #[test]
    fn trace_flush_validation_propagates_each_exporter_result() {
        validate_trace_flush_results([Ok::<(), std::io::Error>(())])
            .expect("successful trace flush");
        let error =
            validate_trace_flush_results([Err(std::io::Error::other("trace flush fixture"))])
                .expect_err("failed trace flush");
        assert!(error.to_string().contains("failed to flush OTLP traces"));
    }

    #[tokio::test]
    async fn enabled_runtime_initializes_records_once_and_shuts_down_local_providers()
    -> Result<(), Box<dyn std::error::Error>> {
        let _serial = TELEMETRY_RUNTIME_TEST_MUTEX.lock().await;
        let temp = tempfile::tempdir()?;
        let mut telemetry_config = valid_config();
        telemetry_config.enabled = true;
        telemetry_config.endpoint = "http://127.0.0.1:1".into();
        telemetry_config.export_interval = Duration::from_secs(3_600);
        telemetry_config.export_timeout = Duration::from_millis(10);
        telemetry_config.log_directory = temp.path().join("logs");
        telemetry_config.profiling_enabled = true;
        telemetry_config.profiling_endpoint = "http://127.0.0.1:1".into();
        telemetry_config.profiling_sample_rate_hz = 10;

        let mut runtime = TelemetryRuntime::initialize(telemetry_config, "error")?;
        runtime.meter_provider = Some(SdkMeterProvider::builder().build());
        runtime.tracer_provider = Some(TracerProvider::builder().build());

        let app_config = server_config(temp.path().join("runtime.log"));
        let app = build_app(&app_config)?;
        let server = TcpKvServer::bind(
            "127.0.0.1:0",
            DashMapEngine::new(app.use_case.clone()),
            EngineTarget::Hot,
        )
        .await?;
        runtime.start_runtime_metrics(app.use_case.clone(), server.telemetry());
        runtime.start_runtime_metrics(app.use_case.clone(), server.telemetry());
        tokio::time::sleep(Duration::from_millis(5)).await;

        drop(server);
        app.shutdown().await?;
        runtime.shutdown().await?;
        Ok(())
    }
}
