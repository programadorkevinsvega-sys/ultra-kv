#![cfg_attr(coverage_nightly, feature(coverage_attribute))]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, mpsc};
use std::time::Duration;

use mimalloc::MiMalloc;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing::{error, info};
use ultra_kv::BitcaskEngineDurability;
use ultra_kv::benchmark_framework::metrics::embedded::EmbeddedMetricsEndpoint;
use ultra_kv::benchmark_framework::run_cache_path_diagnostic;
use ultra_kv::benchmark_framework::run_cli as run_benchmark_cli;
use ultra_kv::bootstrap::config::{
    HotServerConfig, RuntimeEngine, RuntimeEventInterval, RuntimeGlobalQueueInterval,
    RuntimeWorkerAffinity, RuntimeWorkerThreads, ServerConfig,
};
use ultra_kv::bootstrap::telemetry::{TelemetryConfig, TelemetryRuntime};
use ultra_kv::bootstrap::wiring::{
    build_bitcask_app, build_cold_app, build_persistent_app, build_warm_app,
};
use ultra_kv::infrastructure::memory::{HotEngine, SharedNothingEngine};
use ultra_kv::interfaces::tcp::{
    SharedNothingServer, SharedNothingServerConfig, TcpKvServer, TcpServerConfig, UnifiedGateway,
    UnifiedGatewayConfig, run_shared_nothing_server_from_env,
};
use ultra_kv::shared::cpu::{
    RuntimeTopology, TOKIO_BLOCKING_THREAD_PREFIX, TOKIO_WORKER_THREAD_PREFIX,
    allowed_logical_cpu_ids, format_cpu_set, pin_current_thread,
};
use ultra_kv::{EngineTarget, KvError, KvResult};

#[global_allocator]
static GLOBAL_ALLOCATOR: MiMalloc = MiMalloc;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    if args.get(1).map(String::as_str) == Some("shared-nothing-server") {
        run_shared_nothing_server_from_env(SharedNothingEngine::new)?;
        return Ok(());
    }
    if args.get(1).map(String::as_str) == Some("benchmark-bitcask-server") {
        multithread_runtime()?.block_on(run_bitcask_benchmark_runtime())?;
        return Ok(());
    }
    if args.get(1).map(|value| value.as_str()) == Some("benchmark") {
        let benchmark_args: Vec<String> = args.iter().skip(2).cloned().collect();
        benchmark_runtime()?.block_on(run_benchmark_cli(benchmark_args.as_slice()))?;
        return Ok(());
    }
    if args.get(1).map(|value| value.as_str()) == Some("diagnose-cache-path") {
        let diagnostic_args: Vec<String> = args.iter().skip(2).cloned().collect();
        benchmark_runtime()?.block_on(run_cache_path_diagnostic(diagnostic_args.as_slice()))?;
        return Ok(());
    }

    let engine = RuntimeEngine::from_env()?;
    let runtime = runtime_for_engine(engine)?;
    match engine {
        RuntimeEngine::SharedNothing => runtime.block_on(run_shared_nothing_runtime()),
        RuntimeEngine::Hot => runtime.block_on(run_hot_runtime()),
        RuntimeEngine::Warm => runtime.block_on(run_warm_runtime()),
        RuntimeEngine::Cold => runtime.block_on(run_cold_runtime()),
        RuntimeEngine::Persistent => runtime.block_on(run_persistent_runtime()),
        RuntimeEngine::Gateway => runtime.block_on(run_gateway_runtime()),
        RuntimeEngine::All => runtime.block_on(run_all_runtime()),
    }
}

async fn run_bitcask_benchmark_runtime() -> Result<(), Box<dyn std::error::Error>> {
    let config = ServerConfig::from_env()?;
    let durability = BitcaskEngineDurability::parse(
        &std::env::var("ULTRA_KV_BITCASK_ENGINE_DURABILITY").map_err(|_| {
            KvError::InvalidConfig("benchmark Bitcask durability requires eventual or durable")
        })?,
    )?;
    let app = build_bitcask_app(&config, durability)?;
    let target = match durability {
        BitcaskEngineDurability::Eventual => EngineTarget::Cold,
        BitcaskEngineDurability::Durable => EngineTarget::Persistent,
    };
    let server = TcpKvServer::bind_with_config(
        &config.bind_addr,
        app.engine.clone(),
        target,
        tcp_config(&config, false)?,
    )
    .await?;
    let server_result = server
        .run_until(async {
            report_shutdown_signal(shutdown_signal().await);
        })
        .await;
    let app_shutdown_result = app.shutdown().await;
    report_shutdown_complete();
    server_result?;
    app_shutdown_result?;
    Ok(())
}

fn multithread_runtime() -> KvResult<tokio::runtime::Runtime> {
    build_multithread_runtime(
        RuntimeWorkerAffinity::from_env()?,
        RuntimeGlobalQueueInterval::from_env()?,
        RuntimeEventInterval::from_env()?,
    )
}

fn benchmark_runtime() -> KvResult<tokio::runtime::Runtime> {
    build_multithread_runtime(
        RuntimeWorkerAffinity::from_benchmark_generator_env()?,
        RuntimeGlobalQueueInterval::from_benchmark_generator_env()?,
        RuntimeEventInterval::from_benchmark_generator_env()?,
    )
}

fn build_multithread_runtime(
    affinity: RuntimeWorkerAffinity,
    global_queue_interval: RuntimeGlobalQueueInterval,
    event_interval: RuntimeEventInterval,
) -> KvResult<tokio::runtime::Runtime> {
    let worker_selection = RuntimeWorkerThreads::from_env()?;
    let allowed_cpus = allowed_logical_cpu_ids().map_err(KvError::from)?;
    let worker_threads = worker_selection.resolve_for_allowed(&allowed_cpus)?;
    let worker_cpus = Arc::new(affinity.resolve_for_allowed(worker_threads, &allowed_cpus)?);
    let topology = RuntimeTopology::capture(
        worker_selection.config_value(),
        worker_threads,
        affinity.config_value(),
        worker_cpus.as_ref().clone(),
        allowed_cpus,
    )
    .map_err(KvError::from)?;
    let next_worker = Arc::new(AtomicUsize::new(0));
    let next_thread_name = Arc::new(AtomicUsize::new(0));
    let (startup_tx, startup_rx) = mpsc::sync_channel(worker_threads);
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    builder.worker_threads(worker_threads).enable_all();
    let name_sequence = Arc::clone(&next_thread_name);
    builder.thread_name_fn(move || {
        let index = name_sequence.fetch_add(1, Ordering::Relaxed);
        if index < worker_threads {
            format!("{TOKIO_WORKER_THREAD_PREFIX}{index}")
        } else {
            format!("{TOKIO_BLOCKING_THREAD_PREFIX}{}", index - worker_threads)
        }
    });
    if let RuntimeGlobalQueueInterval::Exact(interval) = global_queue_interval {
        builder.global_queue_interval(interval);
    }
    if let RuntimeEventInterval::Exact(interval) = event_interval {
        builder.event_interval(interval);
    }
    let callback_cpus = Arc::clone(&worker_cpus);
    let callback_index = Arc::clone(&next_worker);
    let callback_startup = startup_tx.clone();
    builder.on_thread_start(move || {
        // ORDEN: each runtime thread only needs a unique ticket; Relaxed is sufficient.
        let index = callback_index.fetch_add(1, Ordering::Relaxed);
        if index >= worker_threads {
            return;
        }
        let result = callback_cpus.get(index).map_or(Ok(()), |cpu| {
            pin_current_thread(*cpu)
                .map_err(|error| format!("pin Tokio worker {index} to CPU {cpu} failed: {error}"))
        });
        // Extra blocking threads can start after the receiver is intentionally dropped.
        drop(callback_startup.send(result));
    });
    drop(startup_tx);
    let runtime = builder.build().map_err(KvError::from)?;
    for worker_index in 0..worker_threads {
        match startup_rx.recv_timeout(Duration::from_secs(5)) {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                drop(runtime);
                return Err(KvError::Message(error));
            }
            Err(receive_error) => {
                drop(runtime);
                return Err(KvError::Message(format!(
                    "Tokio worker {worker_index} startup acknowledgement failed: {receive_error}"
                )));
            }
        }
    }
    println!(
        "UltraKV runtime configuration: workers_requested={} workers_created={} \
         affinity={} worker_cpus={} allowed_cpus={} topology_mode={} available_physical_cores={} \
         available_logical_cpus={} host_physical_cores={} host_logical_cpus={}",
        topology.workers_requested,
        topology.workers_created,
        topology.affinity_requested,
        format_cpu_set(&topology.worker_cpu_ids),
        format_cpu_set(&topology.allowed_cpu_ids),
        topology.cpu_topology_mode.as_str(),
        topology
            .available_physical_cores
            .map_or_else(|| String::from("unavailable"), |value| value.to_string()),
        topology.available_logical_cpus,
        topology
            .host_physical_cores
            .map_or_else(|| String::from("unavailable"), |value| value.to_string()),
        topology
            .host_logical_cpus
            .map_or_else(|| String::from("unavailable"), |value| value.to_string()),
    );
    Ok(runtime)
}

fn runtime_for_engine(engine: RuntimeEngine) -> KvResult<tokio::runtime::Runtime> {
    match engine {
        RuntimeEngine::Hot
        | RuntimeEngine::Warm
        | RuntimeEngine::Cold
        | RuntimeEngine::Persistent
        | RuntimeEngine::Gateway
        | RuntimeEngine::All => multithread_runtime(),
        RuntimeEngine::SharedNothing => tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(KvError::from),
    }
}

async fn run_hot_runtime() -> Result<(), Box<dyn std::error::Error>> {
    let config = HotServerConfig::from_env()?;
    let telemetry_config = TelemetryConfig::from_env()?;
    let external_telemetry_enabled = telemetry_config.enabled;
    let mut telemetry = TelemetryRuntime::initialize(telemetry_config, &config.rust_log)?;
    telemetry.start_process_metrics();

    let engine = HotEngine::new(config.engine_config())?;
    let tcp_config = TcpServerConfig {
        listener_count: runtime_listener_count()?,
        max_connections: config.tcp_max_connections,
        max_frame_bytes: config.tcp_max_frame_bytes,
        idle_timeout: Duration::from_millis(config.tcp_idle_timeout_ms),
        io_timeout: Duration::from_millis(config.tcp_io_timeout_ms),
        shutdown_grace: Duration::from_millis(config.shutdown_grace_ms),
        v2_pipeline_max_ops: config.tcp_v2_pipeline_max_ops,
        v2_pipeline_max_bytes: config.tcp_v2_pipeline_max_bytes,
        v2_pipeline_max_duration: Duration::from_micros(config.tcp_v2_pipeline_max_micros),
        busy_poll_duration: Duration::from_micros(config.tcp_busy_poll_micros),
        metrics_enabled: config.metrics_enabled,
        external_telemetry_enabled,
    };
    let server = match TcpKvServer::bind_with_config(
        &config.bind_addr,
        engine.clone(),
        EngineTarget::Hot,
        tcp_config,
    )
    .await
    {
        Ok(server) => server,
        Err(error) => {
            telemetry.shutdown().await?;
            return Err(Box::new(error));
        }
    };
    let embedded_metrics = match EmbeddedMetricsEndpoint::start_from_repository_env().await {
        Ok(endpoint) => endpoint,
        Err(error) => {
            telemetry.shutdown().await?;
            return Err(error.into());
        }
    };
    let sweeper_shutdown = CancellationToken::new();
    let sweeper_task = tokio::spawn(run_hot_ttl_sweeper(
        engine,
        Duration::from_millis(config.ttl_sweep_interval_ms),
        config.ttl_sweep_chunk_size,
        sweeper_shutdown.clone(),
    ));
    let server_result = server
        .run_until(async {
            report_shutdown_signal(shutdown_signal().await);
        })
        .await;
    sweeper_shutdown.cancel();
    let sweeper_result = sweeper_task.await.map_err(|error| {
        KvError::Message(format!("HOT TTL sweeper failed during shutdown: {error}"))
    });
    report_shutdown_complete();
    let embedded_metrics_shutdown_result = match embedded_metrics {
        Some(endpoint) => endpoint.shutdown().await,
        None => Ok(()),
    };
    let telemetry_shutdown_result = telemetry.shutdown().await;

    server_result?;
    sweeper_result?;
    embedded_metrics_shutdown_result?;
    telemetry_shutdown_result?;
    Ok(())
}

async fn run_warm_runtime() -> Result<(), Box<dyn std::error::Error>> {
    let config = ServerConfig::from_env_for_target(EngineTarget::Warm)?;
    let telemetry_config = TelemetryConfig::from_env()?;
    let external_telemetry_enabled = telemetry_config.enabled;
    let mut telemetry = TelemetryRuntime::initialize(telemetry_config, &config.rust_log)?;
    telemetry.start_process_metrics();

    let app = build_warm_app(&config)?;
    let server = TcpKvServer::bind_with_config(
        &config.bind_addr,
        app.engine.clone(),
        EngineTarget::Warm,
        tcp_config(&config, external_telemetry_enabled)?,
    )
    .await?;
    let server_result = server
        .run_until(async {
            report_shutdown_signal(shutdown_signal().await);
        })
        .await;
    let app_shutdown_result = app.shutdown().await;
    report_shutdown_complete();
    let telemetry_shutdown_result = telemetry.shutdown().await;
    finish_runtime_results(
        server_result,
        app_shutdown_result,
        telemetry_shutdown_result,
    )
}

async fn run_cold_runtime() -> Result<(), Box<dyn std::error::Error>> {
    let config = ServerConfig::from_env_for_target(EngineTarget::Cold)?;
    let telemetry_config = TelemetryConfig::from_env()?;
    let external_telemetry_enabled = telemetry_config.enabled;
    let mut telemetry = TelemetryRuntime::initialize(telemetry_config, &config.rust_log)?;
    telemetry.start_process_metrics();

    let app = build_cold_app(&config)?;
    let server = TcpKvServer::bind_with_config(
        &config.bind_addr,
        app.engine.clone(),
        EngineTarget::Cold,
        tcp_config(&config, external_telemetry_enabled)?,
    )
    .await?;
    let server_result = server
        .run_until(async {
            report_shutdown_signal(shutdown_signal().await);
        })
        .await;
    let app_shutdown_result = app.shutdown().await;
    report_shutdown_complete();
    let telemetry_shutdown_result = telemetry.shutdown().await;
    finish_runtime_results(
        server_result,
        app_shutdown_result,
        telemetry_shutdown_result,
    )
}

async fn run_persistent_runtime() -> Result<(), Box<dyn std::error::Error>> {
    let config = ServerConfig::from_env_for_target(EngineTarget::Persistent)?;
    let telemetry_config = TelemetryConfig::from_env()?;
    let external_telemetry_enabled = telemetry_config.enabled;
    let mut telemetry = TelemetryRuntime::initialize(telemetry_config, &config.rust_log)?;
    telemetry.start_process_metrics();

    let app = build_persistent_app(&config)?;
    let server = TcpKvServer::bind_with_config(
        &config.bind_addr,
        app.engine.clone(),
        EngineTarget::Persistent,
        tcp_config(&config, external_telemetry_enabled)?,
    )
    .await?;
    let server_result = server
        .run_until(async {
            report_shutdown_signal(shutdown_signal().await);
        })
        .await;
    let app_shutdown_result = app.shutdown().await;
    report_shutdown_complete();
    let telemetry_shutdown_result = telemetry.shutdown().await;
    finish_runtime_results(
        server_result,
        app_shutdown_result,
        telemetry_shutdown_result,
    )
}

async fn run_all_runtime() -> Result<(), Box<dyn std::error::Error>> {
    let hot_config = HotServerConfig::from_env()?;
    let warm_config = ServerConfig::from_env_for_target(EngineTarget::Warm)?;
    let cold_config = ServerConfig::from_env_for_target(EngineTarget::Cold)?;
    let persistent_config = ServerConfig::from_env_for_target(EngineTarget::Persistent)?;
    let shared_config = SharedNothingServerConfig::from_env()?;
    let telemetry_config = TelemetryConfig::from_env()?;
    let external_telemetry_enabled = telemetry_config.enabled;
    let mut telemetry = TelemetryRuntime::initialize(telemetry_config, &hot_config.rust_log)?;
    telemetry.start_process_metrics();

    let hot_engine = HotEngine::new(hot_config.engine_config())?;
    let warm_app = build_warm_app(&warm_config)?;
    let cold_app = build_cold_app(&cold_config)?;
    let persistent_app = build_persistent_app(&persistent_config)?;
    let shared_server = SharedNothingServer::start(shared_config, SharedNothingEngine::new)?;

    let hot_server = TcpKvServer::bind_with_config(
        &hot_config.bind_addr,
        hot_engine.clone(),
        EngineTarget::Hot,
        hot_tcp_config(&hot_config, external_telemetry_enabled)?,
    )
    .await?;
    let warm_server = TcpKvServer::bind_with_config(
        &warm_config.bind_addr,
        warm_app.engine.clone(),
        EngineTarget::Warm,
        tcp_config(&warm_config, external_telemetry_enabled)?,
    )
    .await?;
    let cold_server = TcpKvServer::bind_with_config(
        &cold_config.bind_addr,
        cold_app.engine.clone(),
        EngineTarget::Cold,
        tcp_config(&cold_config, external_telemetry_enabled)?,
    )
    .await?;
    let persistent_server = TcpKvServer::bind_with_config(
        &persistent_config.bind_addr,
        persistent_app.engine.clone(),
        EngineTarget::Persistent,
        tcp_config(&persistent_config, external_telemetry_enabled)?,
    )
    .await?;
    let gateway = UnifiedGateway::bind(UnifiedGatewayConfig::from_env()?).await?;
    let embedded_metrics = EmbeddedMetricsEndpoint::start_from_repository_env().await?;

    let server_shutdown = CancellationToken::new();
    let hot_sweeper_shutdown = CancellationToken::new();
    let hot_sweeper = tokio::spawn(run_hot_ttl_sweeper(
        hot_engine,
        Duration::from_millis(hot_config.ttl_sweep_interval_ms),
        hot_config.ttl_sweep_chunk_size,
        hot_sweeper_shutdown.clone(),
    ));
    let mut servers = JoinSet::new();
    spawn_server(&mut servers, hot_server, server_shutdown.clone());
    spawn_server(&mut servers, warm_server, server_shutdown.clone());
    spawn_server(&mut servers, cold_server, server_shutdown.clone());
    spawn_server(&mut servers, persistent_server, server_shutdown.clone());
    let gateway_shutdown = server_shutdown.clone();
    servers.spawn(async move {
        gateway
            .run_until(async move {
                gateway_shutdown.cancelled().await;
            })
            .await
    });

    let runtime_result = supervise_servers(&mut servers, server_shutdown.clone()).await;
    hot_sweeper_shutdown.cancel();
    let hot_sweeper_result = hot_sweeper.await.map_err(|error| {
        KvError::Message(format!("HOT TTL sweeper failed during shutdown: {error}"))
    });
    let shared_shutdown_result = tokio::task::spawn_blocking(move || shared_server.shutdown())
        .await
        .map_err(|error| {
            KvError::Message(format!("Shared-Nothing shutdown task failed: {error}"))
        })?;
    let (warm_shutdown, cold_shutdown, persistent_shutdown) = tokio::join!(
        warm_app.shutdown(),
        cold_app.shutdown(),
        persistent_app.shutdown()
    );
    let telemetry_shutdown = telemetry.shutdown().await;
    let embedded_metrics_shutdown = match embedded_metrics {
        Some(endpoint) => endpoint.shutdown().await,
        None => Ok(()),
    };

    runtime_result?;
    hot_sweeper_result?;
    shared_shutdown_result?;
    warm_shutdown?;
    cold_shutdown?;
    persistent_shutdown?;
    embedded_metrics_shutdown?;
    telemetry_shutdown?;
    report_shutdown_complete();
    Ok(())
}

async fn run_gateway_runtime() -> Result<(), Box<dyn std::error::Error>> {
    let gateway = UnifiedGateway::bind(UnifiedGatewayConfig::from_env()?).await?;
    gateway
        .run_until(async {
            report_shutdown_signal(shutdown_signal().await);
        })
        .await?;
    report_shutdown_complete();
    Ok(())
}

fn spawn_server<E>(
    servers: &mut JoinSet<std::io::Result<()>>,
    server: TcpKvServer<E>,
    shutdown: CancellationToken,
) where
    E: ultra_kv::KvEngine + Clone + Send + 'static,
{
    servers.spawn(async move {
        server
            .run_until(async move {
                shutdown.cancelled().await;
            })
            .await
    });
}

async fn supervise_servers(
    servers: &mut JoinSet<std::io::Result<()>>,
    shutdown: CancellationToken,
) -> KvResult<()> {
    let first_result = tokio::select! {
        signal_result = shutdown_signal() => {
            report_shutdown_signal(signal_result);
            Ok(())
        }
        joined = servers.join_next() => match joined {
            Some(Ok(Ok(()))) => Err(KvError::Closed),
            Some(Ok(Err(error))) => Err(KvError::Io(error)),
            Some(Err(error)) => Err(KvError::Message(format!("engine server task failed: {error}"))),
            None => Err(KvError::Closed),
        },
    };
    shutdown.cancel();
    while let Some(joined) = servers.join_next().await {
        match joined {
            Ok(Ok(())) => {}
            Ok(Err(error)) if first_result.is_ok() => return Err(KvError::Io(error)),
            Ok(Err(error)) => error!(error = %error, "engine server stopped after peer failure"),
            Err(error) if first_result.is_ok() => {
                return Err(KvError::Message(format!(
                    "engine server task failed: {error}"
                )));
            }
            Err(error) => {
                error!(error = %error, "engine server task join failed after peer failure")
            }
        }
    }
    first_result
}

fn tcp_config(
    config: &ServerConfig,
    external_telemetry_enabled: bool,
) -> KvResult<TcpServerConfig> {
    Ok(TcpServerConfig {
        listener_count: runtime_listener_count()?,
        max_connections: config.tcp_max_connections,
        max_frame_bytes: config.tcp_max_frame_bytes,
        idle_timeout: Duration::from_millis(config.tcp_idle_timeout_ms),
        io_timeout: Duration::from_millis(config.tcp_io_timeout_ms),
        shutdown_grace: Duration::from_millis(config.shutdown_grace_ms),
        v2_pipeline_max_ops: config.tcp_v2_pipeline_max_ops,
        v2_pipeline_max_bytes: config.tcp_v2_pipeline_max_bytes,
        v2_pipeline_max_duration: Duration::from_micros(config.tcp_v2_pipeline_max_micros),
        busy_poll_duration: Duration::from_micros(config.tcp_busy_poll_micros),
        metrics_enabled: config.metrics_enabled,
        external_telemetry_enabled,
    })
}

fn hot_tcp_config(
    config: &HotServerConfig,
    external_telemetry_enabled: bool,
) -> KvResult<TcpServerConfig> {
    Ok(TcpServerConfig {
        listener_count: runtime_listener_count()?,
        max_connections: config.tcp_max_connections,
        max_frame_bytes: config.tcp_max_frame_bytes,
        idle_timeout: Duration::from_millis(config.tcp_idle_timeout_ms),
        io_timeout: Duration::from_millis(config.tcp_io_timeout_ms),
        shutdown_grace: Duration::from_millis(config.shutdown_grace_ms),
        v2_pipeline_max_ops: config.tcp_v2_pipeline_max_ops,
        v2_pipeline_max_bytes: config.tcp_v2_pipeline_max_bytes,
        v2_pipeline_max_duration: Duration::from_micros(config.tcp_v2_pipeline_max_micros),
        busy_poll_duration: Duration::from_micros(config.tcp_busy_poll_micros),
        metrics_enabled: config.metrics_enabled,
        external_telemetry_enabled,
    })
}

fn runtime_listener_count() -> KvResult<usize> {
    let allowed_cpus = allowed_logical_cpu_ids().map_err(KvError::from)?;
    RuntimeWorkerThreads::from_env()?.resolve_for_allowed(&allowed_cpus)
}

async fn run_hot_ttl_sweeper(
    engine: HotEngine,
    interval: Duration,
    chunk_size: usize,
    shutdown: CancellationToken,
) {
    let mut ticker = tokio::time::interval(interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    ticker.tick().await;
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => return,
            _ = ticker.tick() => {
                let removed = engine.sweep_expired(chunk_size);
                if removed > 0 {
                    tracing::debug!(removed, "HOT TTL sweep removed expired records");
                }
            }
        }
    }
}

async fn run_shared_nothing_runtime() -> Result<(), Box<dyn std::error::Error>> {
    let config = SharedNothingServerConfig::from_env()?;
    let telemetry_config = TelemetryConfig::from_env()?;
    let rust_log =
        std::env::var("RUST_LOG").map_err(|_| KvError::InvalidConfig("RUST_LOG is required"))?;
    let mut telemetry = TelemetryRuntime::initialize(telemetry_config, &rust_log)?;
    telemetry.start_process_metrics();

    let server = match SharedNothingServer::start(config, SharedNothingEngine::new) {
        Ok(server) => server,
        Err(error) => {
            telemetry.shutdown().await?;
            return Err(Box::new(error));
        }
    };
    report_shutdown_signal(shutdown_signal().await);
    let server_shutdown_result = tokio::task::spawn_blocking(move || server.shutdown())
        .await
        .map_err(|error| {
            KvError::Message(format!("shared-nothing shutdown task failed: {error}"))
        })?;
    report_shutdown_complete();
    let telemetry_shutdown_result = telemetry.shutdown().await;
    finish_shared_runtime_results(server_shutdown_result, telemetry_shutdown_result)
}

fn finish_runtime_results(
    server_result: std::io::Result<()>,
    app_shutdown_result: KvResult<()>,
    telemetry_shutdown_result: anyhow::Result<()>,
) -> Result<(), Box<dyn std::error::Error>> {
    server_result?;
    app_shutdown_result?;
    telemetry_shutdown_result?;
    Ok(())
}

fn finish_shared_runtime_results(
    server_shutdown_result: KvResult<()>,
    telemetry_shutdown_result: anyhow::Result<()>,
) -> Result<(), Box<dyn std::error::Error>> {
    server_shutdown_result?;
    telemetry_shutdown_result?;
    Ok(())
}

fn report_shutdown_signal(result: std::io::Result<()>) {
    if let Err(error) = result {
        error!(error = %error, "failed to listen for shutdown signal");
    }
}

fn report_shutdown_complete() {
    info!("ultra-kv shutdown complete");
}

#[cfg(unix)]
async fn shutdown_signal() -> std::io::Result<()> {
    use tokio::signal::unix::{SignalKind, signal};

    wait_for_unix_shutdown(signal(SignalKind::terminate()), tokio::signal::ctrl_c()).await
}

#[cfg(unix)]
async fn wait_for_unix_shutdown<F>(
    terminate: std::io::Result<tokio::signal::unix::Signal>,
    ctrl_c: F,
) -> std::io::Result<()>
where
    F: std::future::Future<Output = std::io::Result<()>>,
{
    let mut terminate = require_signal_listener(terminate)?;
    select_shutdown(
        ctrl_c,
        async move { sigterm_result(terminate.recv().await) },
    )
    .await
}

#[cfg(unix)]
async fn select_shutdown<C, T>(ctrl_c: C, sigterm: T) -> std::io::Result<()>
where
    C: std::future::Future<Output = std::io::Result<()>>,
    T: std::future::Future<Output = std::io::Result<()>>,
{
    tokio::select! {
        result = ctrl_c => ctrl_c_result(result),
        result = sigterm => result,
    }
}

#[cfg(unix)]
fn require_signal_listener<T>(result: std::io::Result<T>) -> std::io::Result<T> {
    result
}

#[cfg(unix)]
fn ctrl_c_result(result: std::io::Result<()>) -> std::io::Result<()> {
    result
}

#[cfg(unix)]
fn sigterm_result(signal: Option<()>) -> std::io::Result<()> {
    match signal {
        Some(()) => Ok(()),
        None => Err(std::io::Error::other("SIGTERM listener closed")),
    }
}

#[cfg(not(unix))]
async fn shutdown_signal() -> std::io::Result<()> {
    tokio::signal::ctrl_c().await
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]

    use super::{
        build_multithread_runtime, finish_runtime_results, report_shutdown_complete,
        report_shutdown_signal, runtime_for_engine,
    };
    #[cfg(unix)]
    use super::{
        ctrl_c_result, require_signal_listener, select_shutdown, sigterm_result,
        wait_for_unix_shutdown,
    };
    use tokio::runtime::RuntimeFlavor;
    use ultra_kv::KvError;
    use ultra_kv::RuntimeEngine;
    use ultra_kv::bootstrap::config::{
        RuntimeEventInterval, RuntimeGlobalQueueInterval, RuntimeWorkerAffinity,
    };

    #[tokio::test]
    async fn shutdown_signal_results_are_reported_without_changing_shutdown_progress() {
        let subscriber = tracing_subscriber::fmt()
            .with_test_writer()
            .with_max_level(tracing::Level::TRACE)
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            report_shutdown_complete();
            report_shutdown_signal(Ok(()));
            report_shutdown_signal(Err(std::io::Error::other("signal fixture")));
        });

        assert!(finish_runtime_results(Ok(()), Ok(()), Ok(())).is_ok());
        assert!(
            finish_runtime_results(Err(std::io::Error::other("server fixture")), Ok(()), Ok(()),)
                .is_err()
        );
        assert!(
            finish_runtime_results(
                Ok(()),
                Err(KvError::Message("application fixture".into())),
                Ok(()),
            )
            .is_err()
        );
        assert!(
            finish_runtime_results(Ok(()), Ok(()), Err(anyhow::anyhow!("telemetry fixture")),)
                .is_err()
        );

        #[cfg(unix)]
        {
            assert!(sigterm_result(Some(())).is_ok());
            assert!(sigterm_result(None).is_err());
            assert!(ctrl_c_result(Ok(())).is_ok());
            assert!(ctrl_c_result(Err(std::io::Error::other("ctrl-c fixture"))).is_err());
            let listener =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate());
            assert!(require_signal_listener(listener).is_ok());
            assert!(
                require_signal_listener::<tokio::signal::unix::Signal>(Err(std::io::Error::other(
                    "signal listener fixture"
                ),))
                .is_err()
            );
            assert!(
                wait_for_unix_shutdown(
                    Err(std::io::Error::other("listener setup fixture")),
                    std::future::pending(),
                )
                .await
                .is_err()
            );
            assert!(
                select_shutdown(
                    std::future::ready(Ok(())),
                    std::future::pending::<std::io::Result<()>>(),
                )
                .await
                .is_ok()
            );
            assert!(
                select_shutdown(
                    std::future::pending::<std::io::Result<()>>(),
                    std::future::ready(Ok(())),
                )
                .await
                .is_ok()
            );
        }
    }

    #[test]
    fn selected_engine_uses_the_declared_tokio_runtime_topology() {
        let shared =
            runtime_for_engine(RuntimeEngine::SharedNothing).expect("shared-nothing runtime");
        assert_eq!(
            shared.block_on(async { tokio::runtime::Handle::current().runtime_flavor() }),
            RuntimeFlavor::CurrentThread
        );

        let hot = runtime_for_engine(RuntimeEngine::Hot).expect("HOT runtime");
        assert_eq!(
            hot.block_on(async { tokio::runtime::Handle::current().runtime_flavor() }),
            RuntimeFlavor::MultiThread
        );

        for engine in [
            RuntimeEngine::Warm,
            RuntimeEngine::Cold,
            RuntimeEngine::Persistent,
            RuntimeEngine::Gateway,
            RuntimeEngine::All,
        ] {
            let runtime = runtime_for_engine(engine).expect("multi-thread engine runtime");
            assert_eq!(
                runtime.block_on(async { tokio::runtime::Handle::current().runtime_flavor() }),
                RuntimeFlavor::MultiThread
            );
        }

        let tuned = build_multithread_runtime(
            RuntimeWorkerAffinity::None,
            RuntimeGlobalQueueInterval::Exact(31),
            RuntimeEventInterval::Exact(15),
        )
        .expect("explicit Tokio polling intervals");
        assert_eq!(
            tuned.block_on(async { tokio::runtime::Handle::current().runtime_flavor() }),
            RuntimeFlavor::MultiThread
        );
    }
}
