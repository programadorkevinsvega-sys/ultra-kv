use std::process::Stdio;
use std::time::Duration;

use bytes::Bytes;
use tokio::io::AsyncReadExt;
use tokio::process::{Child, Command};
use tokio::time::{sleep, timeout};
use ultra_kv::benchmark_framework::metrics::remote_agent::RemoteMetricsClient;
use ultra_kv::{
    EngineTarget, KvClient, SdkRoutingMode, ShardedKvClient, UltraKvClient, UltraKvClientConfig,
};

const SERVER_WAIT_ATTEMPTS: usize = 100;
const FIVE_ENGINE_WAIT_ATTEMPTS: usize = 400;

#[tokio::test]
async fn main_binary_dispatches_benchmark_errors() -> Result<(), Box<dyn std::error::Error>> {
    let output = Command::new(env!("CARGO_BIN_EXE_ultra-kv"))
        .arg("benchmark")
        .arg("--unknown-test-option")
        .output()
        .await?;

    assert!(!output.status.success());
    let stderr = String::from_utf8(output.stderr)?;
    assert!(stderr.contains("unknown benchmark arg"));
    Ok(())
}

#[tokio::test]
async fn main_binary_prints_benchmark_help_and_exits_successfully()
-> Result<(), Box<dyn std::error::Error>> {
    let output = Command::new(env!("CARGO_BIN_EXE_ultra-kv"))
        .arg("benchmark")
        .arg("--help")
        .output()
        .await?;

    assert!(output.status.success());
    let stdout = String::from_utf8(output.stdout)?;
    assert!(stdout.contains("benchmark framework"));
    assert!(stdout.contains("--ultrakv-ram-metrics-endpoint"));
    assert!(stdout.contains("--dragonfly-endpoint"));

    for (name, value) in [
        ("ULTRA_KV_BENCH_GENERATOR_WORKER_AFFINITY", "invalid"),
        ("ULTRA_KV_BENCH_GENERATOR_GLOBAL_QUEUE_INTERVAL", "invalid"),
        ("ULTRA_KV_BENCH_GENERATOR_GLOBAL_QUEUE_INTERVAL", "0"),
        ("ULTRA_KV_BENCH_GENERATOR_EVENT_INTERVAL", "invalid"),
        ("ULTRA_KV_BENCH_GENERATOR_EVENT_INTERVAL", "0"),
    ] {
        let invalid = Command::new(env!("CARGO_BIN_EXE_ultra-kv"))
            .arg("benchmark")
            .arg("--help")
            .env(name, value)
            .output()
            .await?;
        assert!(
            !invalid.status.success(),
            "{name}={value:?} was unexpectedly accepted"
        );
    }
    Ok(())
}

#[tokio::test]
async fn main_binary_prints_cache_path_diagnostic_help() -> Result<(), Box<dyn std::error::Error>> {
    let output = Command::new(env!("CARGO_BIN_EXE_ultra-kv"))
        .arg("diagnose-cache-path")
        .arg("--help")
        .output()
        .await?;

    assert!(output.status.success());
    let stdout = String::from_utf8(output.stdout)?;
    assert!(stdout.contains("cache path diagnostic"));
    assert!(stdout.contains("--concurrency"));
    Ok(())
}

#[tokio::test]
async fn main_binary_rejects_every_invalid_environment_boundary()
-> Result<(), Box<dyn std::error::Error>> {
    let temp = tempfile::tempdir()?;
    let invalid_values = [
        ("ULTRA_KV_ENGINE", "invalid"),
        ("ULTRA_KV_RUNTIME_WORKER_THREADS", "invalid"),
        ("ULTRA_KV_RUNTIME_WORKER_THREADS", "0"),
        ("ULTRA_KV_RUNTIME_WORKER_THREADS", "1025"),
        ("ULTRA_KV_RUNTIME_WORKER_AFFINITY", "invalid"),
        ("ULTRA_KV_RUNTIME_GLOBAL_QUEUE_INTERVAL", "invalid"),
        ("ULTRA_KV_RUNTIME_GLOBAL_QUEUE_INTERVAL", "0"),
        ("ULTRA_KV_RUNTIME_EVENT_INTERVAL", "invalid"),
        ("ULTRA_KV_RUNTIME_EVENT_INTERVAL", "0"),
        ("ULTRA_KV_SWEEP_INTERVAL_MS", "x"),
        ("ULTRA_KV_SWEEP_INTERVAL_MS", "0"),
        ("ULTRA_KV_SWEEP_CHUNK_SIZE", "x"),
        ("ULTRA_KV_SWEEP_CHUNK_SIZE", "0"),
        ("ULTRA_KV_MAX_KEY_BYTES", "x"),
        ("ULTRA_KV_MAX_KEY_BYTES", "0"),
        ("ULTRA_KV_MAX_VALUE_BYTES", "x"),
        ("ULTRA_KV_MAX_VALUE_BYTES", "0"),
        ("ULTRA_KV_MAX_TTL_MS", "x"),
        ("ULTRA_KV_MAX_TTL_MS", "0"),
        ("ULTRA_KV_TCP_MAX_CONNECTIONS", "x"),
        ("ULTRA_KV_TCP_MAX_CONNECTIONS", "0"),
        ("ULTRA_KV_TCP_MAX_FRAME_BYTES", "x"),
        ("ULTRA_KV_TCP_MAX_FRAME_BYTES", "0"),
        ("ULTRA_KV_TCP_IDLE_TIMEOUT_MS", "x"),
        ("ULTRA_KV_TCP_IDLE_TIMEOUT_MS", "0"),
        ("ULTRA_KV_TCP_IO_TIMEOUT_MS", "x"),
        ("ULTRA_KV_TCP_IO_TIMEOUT_MS", "0"),
        ("ULTRA_KV_TCP_BUSY_POLL_MICROS", "invalid"),
        ("ULTRA_KV_TCP_BUSY_POLL_MICROS", "1000001"),
        ("ULTRA_KV_SHUTDOWN_GRACE_MS", "x"),
        ("ULTRA_KV_SHUTDOWN_GRACE_MS", "0"),
        ("ULTRA_KV_CACHE_MAX_ENTRIES", "x"),
        ("ULTRA_KV_CACHE_MAX_ENTRIES", "0"),
        ("ULTRA_KV_CACHE_EVICTION_BATCH_SIZE", "x"),
        ("ULTRA_KV_CACHE_EVICTION_BATCH_SIZE", "0"),
        ("ULTRA_KV_CACHE_EVICTION_SAMPLE_SIZE", "x"),
        ("ULTRA_KV_CACHE_EVICTION_SAMPLE_SIZE", "0"),
        ("ULTRA_KV_CACHE_PROMOTION_READ_THRESHOLD", "x"),
        ("ULTRA_KV_CACHE_PROMOTION_READ_THRESHOLD", "0"),
        ("ULTRA_KV_WARM_WORKER_THREADS", "x"),
        ("ULTRA_KV_WARM_QUEUE_CAPACITY", "x"),
        ("ULTRA_KV_WARM_ENQUEUE_TIMEOUT_MS", "x"),
        ("ULTRA_KV_WARM_PERSISTENCE_TIMEOUT_MS", "x"),
        ("ULTRA_KV_WAL_BATCH_MAX_OPS", "x"),
        ("ULTRA_KV_WAL_BATCH_MAX_BYTES", "x"),
        ("ULTRA_KV_WAL_BATCH_MIN_MS", "x"),
        ("ULTRA_KV_WAL_BATCH_MAX_MS", "x"),
        ("ULTRA_KV_WARM_MAX_RETRIES", "x"),
        ("ULTRA_KV_WARM_RETRY_BASE_MS", "x"),
        ("ULTRA_KV_WARM_RETRY_MAX_MS", "x"),
        ("ULTRA_KV_IO_URING_QUEUE_DEPTH", "x"),
        ("ULTRA_KV_DIRECT_IO_ALIGNMENT", "x"),
        ("ULTRA_KV_DIRECT_IO_BUFFER_COUNT", "x"),
        ("ULTRA_KV_DIRECT_IO_BUFFER_BYTES", "x"),
        ("ULTRA_KV_IO_URING_EAGAIN_RETRIES", "x"),
        ("ULTRA_KV_DIRECT_IO_FALLBACK", "invalid"),
        ("ULTRA_KV_ALLOW_BUFFERED_STORAGE", "invalid"),
        ("ULTRA_KV_WARM_STORAGE_BACKEND", "invalid"),
        ("ULTRA_KV_SEGMENT_MAX_BYTES", "x"),
        ("ULTRA_KV_SEGMENT_MAX_BYTES", "0"),
        ("ULTRA_KV_COMPACTION_MIN_STALE_RATIO", "x"),
        ("ULTRA_KV_COMPACTION_MIN_STALE_RATIO", "1.1"),
        ("ULTRA_KV_COMPACTION_MIN_STALE_BYTES", "x"),
        ("ULTRA_KV_COMPACTION_CHECK_INTERVAL_MS", "x"),
        ("ULTRA_KV_COMPACTION_CHECK_INTERVAL_MS", "0"),
        ("ULTRA_KV_COMPACTION_CHECK_INTERVAL_MS", "60001"),
        ("ULTRA_KV_WAL_SYNC_EVERY_N_WRITES", "x"),
        ("ULTRA_KV_WAL_SYNC_EVERY_N_WRITES", "0"),
        ("ULTRA_KV_WAL_SYNC_MAX_INTERVAL_MS", "x"),
        ("ULTRA_KV_WAL_SYNC_MAX_INTERVAL_MS", "0"),
        ("ULTRA_KV_BITCASK_READ_BUFFER_COUNT", "x"),
        ("ULTRA_KV_BITCASK_READ_BUFFER_COUNT", "0"),
        ("ULTRA_KV_BITCASK_READ_BUFFER_BYTES", "x"),
        ("ULTRA_KV_BITCASK_READ_BUFFER_BYTES", "0"),
        ("ULTRA_KV_BITCASK_READ_BUFFER_ACQUIRE_TIMEOUT_MS", "x"),
        ("ULTRA_KV_BITCASK_READ_BUFFER_ACQUIRE_TIMEOUT_MS", "0"),
        ("ULTRA_KV_BITCASK_READ_BUFFER_ACQUIRE_TIMEOUT_MS", "60001"),
        ("ULTRA_KV_METRICS_ENABLED", "invalid"),
        ("ULTRA_KV_LOGGING_ENABLED", "invalid"),
        ("RUST_LOG", " "),
        ("ULTRA_KV_OTEL_ENABLED", "invalid"),
        ("OTEL_EXPORTER_OTLP_ENDPOINT", " "),
        ("ULTRA_KV_OTEL_EXPORT_INTERVAL_MS", "x"),
        ("ULTRA_KV_OTEL_EXPORT_INTERVAL_MS", "0"),
        ("ULTRA_KV_OTEL_EXPORT_TIMEOUT_MS", "x"),
        ("ULTRA_KV_OTEL_EXPORT_TIMEOUT_MS", "0"),
        ("ULTRA_KV_OTEL_TRACE_SAMPLE_RATIO", "x"),
        ("ULTRA_KV_OTEL_TRACE_SAMPLE_RATIO", "1.1"),
        ("OTEL_DEPLOYMENT_ENVIRONMENT", " "),
        ("ULTRA_KV_LOG_DIR", ""),
        ("ULTRA_KV_PROFILING_ENABLED", "invalid"),
        ("ULTRA_KV_PROFILING_ENDPOINT", " "),
        ("ULTRA_KV_PROFILING_SAMPLE_RATE_HZ", "x"),
        ("ULTRA_KV_PROFILING_SAMPLE_RATE_HZ", "0"),
        ("ULTRA_KV_PROFILING_SAMPLE_RATE_HZ", "1001"),
    ];

    for (name, value) in invalid_values {
        let mut command = isolated_server_command(temp.path())?;
        let output = command
            .env("ULTRA_KV_ENGINE", "all")
            .env(name, value)
            .output()
            .await?;
        assert!(
            !output.status.success(),
            "{name}={value:?} was unexpectedly accepted"
        );
    }

    for name in [
        "ULTRA_KV_SWEEP_INTERVAL_MS",
        "ULTRA_KV_SWEEP_CHUNK_SIZE",
        "ULTRA_KV_MAX_KEY_BYTES",
        "ULTRA_KV_MAX_VALUE_BYTES",
        "ULTRA_KV_MAX_TTL_MS",
        "ULTRA_KV_TCP_MAX_CONNECTIONS",
        "ULTRA_KV_TCP_MAX_FRAME_BYTES",
        "ULTRA_KV_TCP_IDLE_TIMEOUT_MS",
        "ULTRA_KV_TCP_IO_TIMEOUT_MS",
        "ULTRA_KV_SHUTDOWN_GRACE_MS",
        "ULTRA_KV_CACHE_MAX_ENTRIES",
        "ULTRA_KV_CACHE_EVICTION_BATCH_SIZE",
        "ULTRA_KV_CACHE_EVICTION_SAMPLE_SIZE",
        "ULTRA_KV_WARM_WORKER_THREADS",
        "ULTRA_KV_CACHE_PROMOTION_READ_THRESHOLD",
        "ULTRA_KV_WAL_BATCH_MIN_MS",
        "ULTRA_KV_DIRECT_IO_FALLBACK",
        "ULTRA_KV_ALLOW_BUFFERED_STORAGE",
        "ULTRA_KV_WARM_STORAGE_BACKEND",
        "ULTRA_KV_SEGMENT_MAX_BYTES",
        "ULTRA_KV_COMPACTION_MIN_STALE_RATIO",
        "ULTRA_KV_COMPACTION_MIN_STALE_BYTES",
        "ULTRA_KV_COMPACTION_CHECK_INTERVAL_MS",
        "ULTRA_KV_WAL_SYNC_EVERY_N_WRITES",
        "ULTRA_KV_WAL_SYNC_MAX_INTERVAL_MS",
        "ULTRA_KV_BITCASK_READ_BUFFER_COUNT",
        "ULTRA_KV_BITCASK_READ_BUFFER_BYTES",
        "ULTRA_KV_BITCASK_READ_BUFFER_ACQUIRE_TIMEOUT_MS",
    ] {
        let mut missing = isolated_server_command(temp.path())?;
        missing.env("ULTRA_KV_ENGINE", "all").env_remove(name);
        assert!(!missing.output().await?.status.success());
    }

    let mut invalid_direct = isolated_server_command(temp.path())?;
    invalid_direct
        .env("ULTRA_KV_ENGINE", "cold")
        .env("ULTRA_KV_IO_URING_QUEUE_DEPTH", "0")
        .env("ULTRA_KV_WARM_STORAGE_BACKEND", "io_uring");
    assert!(!invalid_direct.output().await?.status.success());

    let mut buffered_storage_denied = isolated_server_command(temp.path())?;
    buffered_storage_denied
        .env("ULTRA_KV_ENGINE", "cold")
        .env("ULTRA_KV_WARM_STORAGE_BACKEND", "posix")
        .env("ULTRA_KV_ALLOW_BUFFERED_STORAGE", "false");
    assert!(!buffered_storage_denied.output().await?.status.success());

    let mut buffered_storage_explicit = isolated_server_command(temp.path())?;
    buffered_storage_explicit
        .env("ULTRA_KV_ENGINE", "cold")
        .env("ULTRA_KV_WARM_STORAGE_BACKEND", "posix")
        .env("ULTRA_KV_ALLOW_BUFFERED_STORAGE", "true")
        .env("ULTRA_KV_SEGMENT_MAX_BYTES", "0");
    let buffered_storage_output = buffered_storage_explicit.output().await?;
    assert!(!buffered_storage_output.status.success());
    assert!(
        !String::from_utf8(buffered_storage_output.stderr)?
            .contains("POSIX buffered storage requires")
    );

    let mut buffered_fallback_denied = isolated_server_command(temp.path())?;
    buffered_fallback_denied
        .env("ULTRA_KV_ENGINE", "cold")
        .env("ULTRA_KV_WARM_STORAGE_BACKEND", "io_uring")
        .env("ULTRA_KV_DIRECT_IO_FALLBACK", "unsupported-only")
        .env("ULTRA_KV_ALLOW_BUFFERED_STORAGE", "false");
    assert!(!buffered_fallback_denied.output().await?.status.success());

    let mut io_uring_selected = isolated_server_command(temp.path())?;
    io_uring_selected
        .env("ULTRA_KV_ENGINE", "cold")
        .env("ULTRA_KV_WARM_STORAGE_BACKEND", "io_uring")
        .env("ULTRA_KV_SEGMENT_MAX_BYTES", "0");
    assert!(!io_uring_selected.output().await?.status.success());

    let mut defaults = isolated_server_command(temp.path())?;
    for name in [
        "ULTRA_KV_METRICS_ENABLED",
        "ULTRA_KV_LOGGING_ENABLED",
        "ULTRA_KV_OTEL_ENABLED",
        "ULTRA_KV_OTEL_EXPORT_INTERVAL_MS",
        "ULTRA_KV_OTEL_EXPORT_TIMEOUT_MS",
        "ULTRA_KV_OTEL_TRACE_SAMPLE_RATIO",
        "OTEL_DEPLOYMENT_ENVIRONMENT",
        "ULTRA_KV_LOG_DIR",
        "ULTRA_KV_PROFILING_ENABLED",
        "ULTRA_KV_PROFILING_ENDPOINT",
        "ULTRA_KV_PROFILING_SAMPLE_RATE_HZ",
    ] {
        defaults.env_remove(name);
    }
    defaults.env("OTEL_EXPORTER_OTLP_ENDPOINT", " ");
    assert!(!defaults.output().await?.status.success());

    #[cfg(unix)]
    {
        use std::ffi::OsString;
        use std::os::unix::ffi::OsStringExt;

        for name in [
            "ULTRA_KV_METRICS_ENABLED",
            "ULTRA_KV_LOGGING_ENABLED",
            "ULTRA_KV_OTEL_ENABLED",
            "ULTRA_KV_OTEL_TRACE_SAMPLE_RATIO",
        ] {
            let mut non_unicode = isolated_server_command(temp.path())?;
            non_unicode.env(name, OsString::from_vec(vec![0xff]));
            assert!(!non_unicode.output().await?.status.success());
        }
    }
    Ok(())
}

#[tokio::test]
async fn main_binary_rejects_unreadable_and_malformed_dotenv()
-> Result<(), Box<dyn std::error::Error>> {
    let unreadable = tempfile::tempdir()?;
    let unreadable_env = unreadable.path().join(".env");
    std::fs::write(&unreadable_env, b"KEY=value\n")?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&unreadable_env, std::fs::Permissions::from_mode(0o000))?;
    }
    assert!(command_exits_with_failure(isolated_server_command(unreadable.path())?).await?);

    let malformed = tempfile::tempdir()?;
    std::fs::write(
        malformed.path().join(".env"),
        b"ULTRA_KV_BIND_ADDR='unterminated\n",
    )?;
    assert!(command_exits_with_failure(isolated_server_command(malformed.path())?).await?);
    Ok(())
}

#[tokio::test]
async fn main_binary_propagates_telemetry_storage_and_bind_failures()
-> Result<(), Box<dyn std::error::Error>> {
    let temp = tempfile::tempdir()?;

    let mut telemetry = isolated_server_command(temp.path())?;
    telemetry
        .env("ULTRA_KV_LOGGING_ENABLED", "true")
        .env("RUST_LOG", "[")
        .env("ULTRA_KV_LOG_DIR", temp.path().join("telemetry-logs"));
    assert!(command_exits_with_failure(telemetry).await?);

    let occupied = temp.path().join("occupied");
    std::fs::write(&occupied, b"not a directory")?;
    let mut storage = isolated_server_command(temp.path())?;
    storage
        .env("ULTRA_KV_ENGINE", "cold")
        .env("ULTRA_KV_COLD_DATA_DIR", &occupied)
        .env("ULTRA_KV_LOG_DIR", temp.path().join("storage-logs"));
    assert!(command_exits_with_failure(storage).await?);

    let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    let endpoint = listener.local_addr()?.to_string();
    let mut bind = isolated_server_command(temp.path())?;
    bind.env("ULTRA_KV_ENGINE", "hot")
        .env("ULTRA_KV_HOT_ENDPOINT", endpoint)
        .env("ULTRA_KV_DATA_DIR", temp.path().join("bind-data"))
        .env("ULTRA_KV_DATA_FILE", "data.log")
        .env("ULTRA_KV_LOG_DIR", temp.path().join("bind-logs"));
    assert!(command_exits_with_failure(bind).await?);
    drop(listener);
    Ok(())
}

#[tokio::test]
async fn main_binary_rejects_missing_or_invalid_embedded_metrics_config()
-> Result<(), Box<dyn std::error::Error>> {
    let temp = tempfile::tempdir()?;
    let valid_token = "embedded-metrics-test-token-0000000000000000";
    let missing_env = temp.path().join("missing-embedded-metrics.env");
    std::fs::write(&missing_env, "ULTRA_KV_ENGINE=hot\n")?;

    let mut missing = isolated_server_command(temp.path())?;
    missing
        .env("ULTRA_KV_ENGINE", "hot")
        .env("ULTRA_KV_HOT_ENDPOINT", reserve_endpoint()?)
        .env("ULTRA_KV_ENV_FILE", missing_env)
        .env_remove("ULTRA_KV_BENCH_EMBEDDED_METRICS_ENABLED");
    assert!(command_exits_with_failure(missing).await?);

    for (name, value) in [
        ("ULTRA_KV_BENCH_EMBEDDED_METRICS_ENABLED", "invalid"),
        ("ULTRA_KV_BENCH_EMBEDDED_METRICS_BIND_ADDR", "invalid"),
        ("ULTRA_KV_BENCH_EMBEDDED_METRICS_BIND_ADDR", "127.0.0.1:0"),
        ("ULTRA_KV_BENCH_EMBEDDED_METRICS_TOKEN", "short"),
        ("ULTRA_KV_BENCH_EMBEDDED_METRICS_MAX_CONNECTIONS", "0"),
        ("ULTRA_KV_BENCH_EMBEDDED_METRICS_SESSION_TIMEOUT_SECS", "0"),
    ] {
        let mut invalid = isolated_server_command(temp.path())?;
        invalid
            .env("ULTRA_KV_ENGINE", "hot")
            .env("ULTRA_KV_HOT_ENDPOINT", reserve_endpoint()?)
            .env("ULTRA_KV_BENCH_EMBEDDED_METRICS_ENABLED", "true")
            .env(
                "ULTRA_KV_BENCH_EMBEDDED_METRICS_BIND_ADDR",
                reserve_endpoint()?,
            )
            .env("ULTRA_KV_BENCH_EMBEDDED_METRICS_TOKEN", valid_token)
            .env(name, value);
        assert!(command_exits_with_failure(invalid).await?, "{name}={value}");
    }
    Ok(())
}

#[tokio::test]
async fn main_binary_serves_requests_and_shuts_down_on_sigterm()
-> Result<(), Box<dyn std::error::Error>> {
    let temp = tempfile::tempdir()?;
    let endpoint = reserve_endpoint()?;
    let embedded_metrics_listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    let embedded_metrics_endpoint = embedded_metrics_listener.local_addr()?.to_string();
    let mut command = Command::new(env!("CARGO_BIN_EXE_ultra-kv"));
    for item in dotenvy::from_path_iter(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(".env.example"),
    )? {
        let (name, value) = item?;
        command.env(name, value);
    }
    command
        .current_dir(temp.path())
        .env("ULTRA_KV_ENGINE", "hot")
        .env("ULTRA_KV_HOT_ENDPOINT", endpoint.as_str())
        .env(
            "ULTRA_KV_BENCH_EMBEDDED_METRICS_BIND_ADDR",
            embedded_metrics_endpoint,
        )
        .env("ULTRA_KV_LOG_DIR", temp.path().join("logs"))
        .env_remove("ULTRA_KV_LOGGING_ENABLED")
        .env_remove("ULTRA_KV_METRICS_ENABLED")
        .env_remove("ULTRA_KV_OTEL_ENABLED")
        .env_remove("ULTRA_KV_PROFILING_ENABLED")
        .env_remove("RUST_LOG")
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let mut child = command.spawn()?;

    let interaction = async {
        let mut client = wait_for_engine_client(endpoint.as_str(), EngineTarget::Hot).await?;
        client.ping().await?;
        client
            .set(
                Bytes::from_static(b"main-binary"),
                Bytes::from_static(b"value"),
                None,
            )
            .await?;
        assert_eq!(
            client.get(Bytes::from_static(b"main-binary")).await?,
            Some(Bytes::from_static(b"value"))
        );
        Ok::<(), Box<dyn std::error::Error>>(())
    }
    .await;

    let status = terminate(&mut child).await?;
    interaction?;
    assert!(status.success(), "server exited with {status}");
    drop(embedded_metrics_listener);
    Ok(())
}

#[tokio::test]
async fn main_binary_serves_authenticated_metrics_without_sidecar()
-> Result<(), Box<dyn std::error::Error>> {
    let temp = tempfile::tempdir()?;
    let endpoint = reserve_endpoint()?;
    let metrics_endpoint = reserve_endpoint()?;
    let token = "embedded-metrics-test-token-0000000000000000";
    let mut command = isolated_server_command(temp.path())?;
    command
        .env("ULTRA_KV_ENGINE", "hot")
        .env("ULTRA_KV_HOT_ENDPOINT", endpoint.as_str())
        .env("ULTRA_KV_BENCH_EMBEDDED_METRICS_ENABLED", "true")
        .env(
            "ULTRA_KV_BENCH_EMBEDDED_METRICS_BIND_ADDR",
            metrics_endpoint.as_str(),
        )
        .env("ULTRA_KV_BENCH_EMBEDDED_METRICS_TOKEN", token)
        .env("ULTRA_KV_LOG_DIR", temp.path().join("embedded-logs"))
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let mut child = command.spawn()?;
    let child_pid = child.id().expect("spawned UltraKV PID");

    let interaction = async {
        let mut engine = wait_for_engine_client(endpoint.as_str(), EngineTarget::Hot).await?;
        engine.ping().await?;
        let metrics = RemoteMetricsClient::new(metrics_endpoint, token, 1_000)?;
        let mut probe = None;
        for _ in 0..SERVER_WAIT_ATTEMPTS {
            match metrics.probe().await {
                Ok(value) => {
                    probe = Some(value);
                    break;
                }
                Err(_) => sleep(Duration::from_millis(10)).await,
            }
        }
        let probe = probe.ok_or("embedded metrics endpoint did not become ready")?;
        assert_eq!(probe.target_pid, child_pid);
        assert!(probe.runtime_topology.is_some());
        assert!(metrics.snapshot().await?.rss_bytes > 0);
        Ok::<(), Box<dyn std::error::Error>>(())
    }
    .await;

    let status = terminate(&mut child).await?;
    interaction?;
    assert!(status.success(), "server exited with {status}");
    Ok(())
}

#[tokio::test]
async fn main_binary_exposes_shared_nothing_through_native_v2()
-> Result<(), Box<dyn std::error::Error>> {
    let temp = tempfile::tempdir()?;
    let endpoints = vec![reserve_endpoint()?, reserve_endpoint()?];
    let mut command = isolated_server_command(temp.path())?;
    command
        .env("ULTRA_KV_ENGINE", "shared_nothing")
        .env(
            "ULTRA_KV_SHARED_NOTHING_SHARDS",
            endpoints.len().to_string(),
        )
        .env("ULTRA_KV_SHARED_NOTHING_ENDPOINTS", endpoints.join(","))
        .env("ULTRA_KV_LOGGING_ENABLED", "false")
        .env("ULTRA_KV_METRICS_ENABLED", "false")
        .env("ULTRA_KV_OTEL_ENABLED", "false")
        .env("ULTRA_KV_PROFILING_ENABLED", "false")
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let mut child = command.spawn()?;

    let interaction = async {
        let mut client = wait_for_sharded_client(&endpoints, EngineTarget::SharedNothing).await?;
        client
            .set(
                Bytes::from_static(b"shared-v2-main"),
                Bytes::from_static(b"value"),
                None,
            )
            .await?;
        assert_eq!(
            client.get(Bytes::from_static(b"shared-v2-main")).await?,
            Some(Bytes::from_static(b"value"))
        );
        Ok::<(), Box<dyn std::error::Error>>(())
    }
    .await;

    let status = terminate(&mut child).await?;
    interaction?;
    assert!(
        status.success(),
        "shared-nothing v2 server exited with {status}"
    );
    Ok(())
}

#[tokio::test]
async fn main_binary_defaults_to_the_independent_hot_service()
-> Result<(), Box<dyn std::error::Error>> {
    let temp = tempfile::tempdir()?;
    let endpoint = reserve_endpoint()?;
    let mut command = isolated_server_command(temp.path())?;
    command
        .env_remove("ULTRA_KV_ENGINE")
        .env("ULTRA_KV_HOT_ENDPOINT", endpoint.as_str())
        .env("ULTRA_KV_DATA_DIR", temp.path().join("must-not-be-created"))
        .env("ULTRA_KV_DATA_FILE", "")
        .env("ULTRA_KV_WARM_STORAGE_BACKEND", "invalid-for-hot")
        .env("ULTRA_KV_DIRECT_IO_FALLBACK", "invalid-for-hot")
        .env("ULTRA_KV_LOGGING_ENABLED", "false")
        .env("ULTRA_KV_METRICS_ENABLED", "false")
        .env("ULTRA_KV_OTEL_ENABLED", "false")
        .env("ULTRA_KV_PROFILING_ENABLED", "false")
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let mut child = command.spawn()?;

    let interaction = async {
        let mut client = wait_for_engine_client(&endpoint, EngineTarget::Hot).await?;
        client
            .set(
                Bytes::from_static(b"independent-hot"),
                Bytes::from_static(b"value"),
                None,
            )
            .await?;
        assert!(
            client
                .exists(Bytes::from_static(b"independent-hot"))
                .await?
        );
        assert_eq!(
            client.get(Bytes::from_static(b"independent-hot")).await?,
            Some(Bytes::from_static(b"value"))
        );
        Ok::<(), Box<dyn std::error::Error>>(())
    }
    .await;

    let status = terminate(&mut child).await?;
    interaction?;
    assert!(status.success(), "HOT service exited with {status}");
    assert!(
        !temp.path().join("must-not-be-created").exists(),
        "HOT service touched the configured disk path"
    );
    Ok(())
}

#[tokio::test]
async fn main_binary_all_runs_five_independent_engines_and_the_unified_gateway()
-> Result<(), Box<dyn std::error::Error>> {
    let temp = tempfile::tempdir()?;
    let hot_endpoint = reserve_endpoint()?;
    let shared_endpoints = vec![reserve_endpoint()?, reserve_endpoint()?];
    let warm_endpoint = reserve_endpoint()?;
    let cold_endpoint = reserve_endpoint()?;
    let persistent_endpoint = reserve_endpoint()?;
    let unified_endpoint = reserve_endpoint()?;
    let mut command = isolated_server_command(temp.path())?;
    command
        .env("ULTRA_KV_ENGINE", "all")
        .env("ULTRA_KV_HOT_ENDPOINT", &hot_endpoint)
        .env("ULTRA_KV_SHARED_NOTHING_SHARDS", "2")
        .env(
            "ULTRA_KV_SHARED_NOTHING_ENDPOINTS",
            shared_endpoints.join(","),
        )
        .env("ULTRA_KV_WARM_ENDPOINT", &warm_endpoint)
        .env("ULTRA_KV_COLD_ENDPOINT", &cold_endpoint)
        .env("ULTRA_KV_PERSISTENT_ENDPOINT", &persistent_endpoint)
        .env("ULTRA_KV_UNIFIED_ENDPOINT", &unified_endpoint)
        .env("ULTRA_KV_WARM_DATA_DIR", temp.path().join("warm"))
        .env("ULTRA_KV_COLD_DATA_DIR", temp.path().join("cold"))
        .env(
            "ULTRA_KV_PERSISTENT_DATA_DIR",
            temp.path().join("persistent"),
        )
        .env("ULTRA_KV_WARM_STORAGE_BACKEND", "posix")
        .env("ULTRA_KV_ALLOW_BUFFERED_STORAGE", "true")
        .env("ULTRA_KV_SDK_POOL_SIZE_PER_TARGET", "1")
        .env("ULTRA_KV_GATEWAY_POOL_SIZE_PER_TARGET", "1")
        .env("ULTRA_KV_GATEWAY_PUBLIC_MODE", "false")
        .env("ULTRA_KV_GATEWAY_TLS_MODE", "off")
        .env("ULTRA_KV_GATEWAY_AUTH_REQUIRED", "false")
        .env("ULTRA_KV_GATEWAY_AUTH_TOKEN", "")
        .env("ULTRA_KV_GATEWAY_RATE_LIMIT_REQUESTS_PER_WINDOW", "0")
        .env("ULTRA_KV_GATEWAY_RATE_LIMIT_WINDOW_MS", "1000")
        .env("ULTRA_KV_LOGGING_ENABLED", "false")
        .env("ULTRA_KV_METRICS_ENABLED", "false")
        .env("ULTRA_KV_OTEL_ENABLED", "false")
        .env("ULTRA_KV_PROFILING_ENABLED", "false")
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    let mut child = command.spawn()?;

    let direct_config = UltraKvClientConfig {
        routing_mode: SdkRoutingMode::Direct,
        hot_endpoint,
        shared_nothing_endpoints: shared_endpoints,
        warm_endpoint,
        cold_endpoint,
        persistent_endpoint,
        unified_endpoint: unified_endpoint.clone(),
        gateway_auth_token: None,
        pool_size_per_target: 1,
        pool_acquire_timeout: Duration::from_millis(100),
    };
    let interaction = async {
        let direct = wait_for_ultra_client(direct_config.clone()).await?;
        let key = Bytes::from_static(b"same-key");
        direct
            .hot
            .set(key.clone(), Bytes::from_static(b"hot"), None)
            .await?;
        direct
            .shared_nothing
            .set(key.clone(), Bytes::from_static(b"shared"), None)
            .await?;
        direct
            .warm
            .set(key.clone(), Bytes::from_static(b"warm"), None)
            .await?;
        direct
            .cold
            .set(key.clone(), Bytes::from_static(b"cold"), None)
            .await?;
        direct
            .persistent
            .set(key.clone(), Bytes::from_static(b"persistent"), None)
            .await?;

        let unified = wait_for_ultra_client(UltraKvClientConfig {
            routing_mode: SdkRoutingMode::Unified,
            ..direct_config
        })
        .await?;
        for (engine, expected) in [
            (&unified.hot, Bytes::from_static(b"hot")),
            (&unified.shared_nothing, Bytes::from_static(b"shared")),
            (&unified.warm, Bytes::from_static(b"warm")),
            (&unified.cold, Bytes::from_static(b"cold")),
            (&unified.persistent, Bytes::from_static(b"persistent")),
        ] {
            assert_eq!(engine.get(key.clone()).await?, Some(expected));
        }
        Ok::<(), Box<dyn std::error::Error>>(())
    }
    .await;

    let status = terminate(&mut child).await?;
    let mut child_stderr = String::new();
    if let Some(mut stderr) = child.stderr.take() {
        stderr.read_to_string(&mut child_stderr).await?;
    }
    if let Err(error) = interaction {
        return Err(format!(
            "five-engine interaction failed: {error}; child stderr: {child_stderr}"
        )
        .into());
    }
    assert!(
        status.success(),
        "all-engine runtime exited with {status}; stderr: {child_stderr}"
    );
    Ok(())
}

async fn wait_for_engine_client(
    addr: &str,
    target: EngineTarget,
) -> Result<KvClient, Box<dyn std::error::Error>> {
    let mut last_error = None;
    for _ in 0..SERVER_WAIT_ATTEMPTS {
        match KvClient::connect(addr, target).await {
            Ok(mut client) => match client.ping().await {
                Ok(()) => return Ok(client),
                Err(error) => last_error = Some(error.to_string()),
            },
            Err(error) => last_error = Some(error.to_string()),
        }
        sleep(Duration::from_millis(25)).await;
    }
    Err(format!(
        "targeted server did not become ready: {}",
        last_error.unwrap_or_else(|| "no connection attempt completed".to_string())
    )
    .into())
}

async fn wait_for_sharded_client(
    endpoints: &[String],
    target: EngineTarget,
) -> Result<ShardedKvClient, Box<dyn std::error::Error>> {
    let mut last_error = None;
    for _ in 0..SERVER_WAIT_ATTEMPTS {
        match ShardedKvClient::connect(endpoints, target).await {
            Ok(mut client) => match client.ping().await {
                Ok(()) => return Ok(client),
                Err(error) => last_error = Some(error.to_string()),
            },
            Err(error) => last_error = Some(error.to_string()),
        }
        sleep(Duration::from_millis(25)).await;
    }
    Err(format!(
        "targeted shared-nothing server did not become ready: {}",
        last_error.unwrap_or_else(|| "no connection attempt completed".to_string())
    )
    .into())
}

async fn wait_for_ultra_client(
    config: UltraKvClientConfig,
) -> Result<UltraKvClient, Box<dyn std::error::Error>> {
    let mut last_error = None;
    for attempt in 0..FIVE_ENGINE_WAIT_ATTEMPTS {
        match UltraKvClient::connect(config.clone()).await {
            Ok(client) => {
                let ready = tokio::try_join!(
                    client.hot.ping(),
                    client.shared_nothing.ping(),
                    client.warm.ping(),
                    client.cold.ping(),
                    client.persistent.ping(),
                );
                match ready {
                    Ok(_) => return Ok(client),
                    Err(error) => last_error = Some(error.to_string()),
                }
            }
            Err(error) => last_error = Some(error.to_string()),
        }
        if attempt + 1 < FIVE_ENGINE_WAIT_ATTEMPTS {
            sleep(Duration::from_millis(25)).await;
        }
    }
    Err(format!(
        "five-engine runtime did not become ready: {}",
        last_error.unwrap_or_else(|| "no connection attempt completed".to_string())
    )
    .into())
}

async fn terminate(
    child: &mut Child,
) -> Result<std::process::ExitStatus, Box<dyn std::error::Error>> {
    let pid = child.id().ok_or("server child has no PID")?;
    let signal_status = Command::new("kill")
        .arg("-TERM")
        .arg(pid.to_string())
        .status()
        .await?;
    if !signal_status.success() {
        child.start_kill()?;
    }
    match timeout(Duration::from_secs(10), child.wait()).await {
        Ok(status) => Ok(status?),
        Err(_) => {
            child.start_kill()?;
            child.wait().await.map_err(Into::into)
        }
    }
}

fn reserve_endpoint() -> Result<String, Box<dyn std::error::Error>> {
    let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    let port = listener.local_addr()?.port();
    drop(listener);
    Ok(format!("127.0.0.1:{port}"))
}

fn isolated_server_command(
    current_dir: &std::path::Path,
) -> Result<Command, Box<dyn std::error::Error>> {
    let mut command = Command::new(env!("CARGO_BIN_EXE_ultra-kv"));
    let coverage_profile = std::env::var_os("LLVM_PROFILE_FILE");
    command.env_clear().current_dir(current_dir);
    if let Some(coverage_profile) = coverage_profile {
        command.env("LLVM_PROFILE_FILE", coverage_profile);
    }
    for item in dotenvy::from_path_iter(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(".env.example"),
    )? {
        let (name, value) = item?;
        command.env(name, value);
    }
    Ok(command)
}

async fn command_exits_with_failure(
    mut command: Command,
) -> Result<bool, Box<dyn std::error::Error>> {
    command.stdout(Stdio::null()).stderr(Stdio::null());
    let mut child = command.spawn()?;
    match timeout(Duration::from_secs(2), child.wait()).await {
        Ok(status) => Ok(!status?.success()),
        Err(_) => {
            child.start_kill()?;
            child.wait().await?;
            Ok(false)
        }
    }
}
