use std::path::{Path, PathBuf};

use anyhow::{Context, Result, anyhow, bail};
use tokio::process::Command;

pub(crate) fn load_repository_dotenv() -> Result<PathBuf> {
    load_repository_dotenv_from(repository_env_path())
}

fn load_repository_dotenv_from(path: Result<PathBuf>) -> Result<PathBuf> {
    let path = path?;
    load_dotenv_path(&path)?;
    Ok(path)
}

pub(crate) fn apply_repository_environment(command: &mut Command) -> Result<()> {
    apply_repository_environment_from(command, repository_env_path())
}

fn apply_repository_environment_from(command: &mut Command, path: Result<PathBuf>) -> Result<()> {
    let path = path?;
    apply_environment_from_path(command, &path)
}

fn load_dotenv_path(path: &Path) -> Result<()> {
    match dotenvy::from_path(path) {
        Ok(()) => Ok(()),
        Err(error) => Err(anyhow!(
            "load benchmark env file {}: {error}",
            path.display()
        )),
    }
}

fn apply_environment_from_path(command: &mut Command, path: &Path) -> Result<()> {
    let items = match dotenvy::from_path_iter(path) {
        Ok(items) => items,
        Err(error) => {
            return Err(anyhow!(
                "open benchmark env file {}: {error}",
                path.display()
            ));
        }
    };
    for item in items {
        let (name, value) = match item {
            Ok(item) => item,
            Err(error) => {
                return Err(anyhow!(
                    "parse benchmark env file {}: {error}",
                    path.display()
                ));
            }
        };
        let value = match std::env::var_os(name.as_str()) {
            Some(value) => value,
            None => value.into(),
        };
        command.env(name, value);
    }
    Ok(())
}

fn repository_env_path() -> Result<PathBuf> {
    let explicit = std::env::var_os("ULTRA_KV_ENV_FILE").map(PathBuf::from);
    let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".env");
    repository_env_path_from(
        explicit,
        std::env::current_dir().context("resolve current directory for .env"),
        &manifest,
    )
}

fn repository_env_path_from(
    explicit: Option<PathBuf>,
    current_directory: Result<PathBuf>,
    manifest: &Path,
) -> Result<PathBuf> {
    let current = current_directory?.join(".env");
    resolve_repository_env_path(explicit.as_deref(), &current, manifest)
}

fn resolve_repository_env_path(
    explicit: Option<&Path>,
    current: &Path,
    manifest: &Path,
) -> Result<PathBuf> {
    if let Some(path) = explicit {
        if path.is_file() {
            return Ok(path.to_path_buf());
        }
        bail!("ULTRA_KV_ENV_FILE does not exist: {}", path.display());
    }

    if current.is_file() {
        return Ok(current.to_path_buf());
    }

    if manifest.is_file() {
        return Ok(manifest.to_path_buf());
    }
    bail!("benchmark requires .env in the working directory or ULTRA_KV_ENV_FILE")
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]
    use tokio::process::Command;

    use super::{
        apply_environment_from_path, apply_repository_environment,
        apply_repository_environment_from, load_dotenv_path, load_repository_dotenv_from,
        repository_env_path, repository_env_path_from, resolve_repository_env_path,
    };

    #[test]
    fn dotenv_resolution_obeys_explicit_current_manifest_and_missing_order() {
        let temp = tempfile::tempdir().expect("tempdir");
        let explicit = temp.path().join("explicit.env");
        let current = temp.path().join("current.env");
        let manifest = temp.path().join("manifest.env");
        std::fs::write(&explicit, "KEY=explicit\n").expect("explicit env");
        std::fs::write(&current, "KEY=current\n").expect("current env");
        std::fs::write(&manifest, "KEY=manifest\n").expect("manifest env");

        assert_eq!(
            resolve_repository_env_path(Some(&explicit), &current, &manifest)
                .expect("explicit path"),
            explicit
        );
        assert!(
            resolve_repository_env_path(
                Some(&temp.path().join("missing.env")),
                &current,
                &manifest
            )
            .expect_err("missing explicit path")
            .to_string()
            .contains("ULTRA_KV_ENV_FILE does not exist")
        );

        std::fs::remove_file(&explicit).expect("remove explicit");
        assert_eq!(
            resolve_repository_env_path(None, &current, &manifest).expect("current path"),
            current
        );
        std::fs::remove_file(&current).expect("remove current");
        assert_eq!(
            resolve_repository_env_path(None, &current, &manifest).expect("manifest path"),
            manifest
        );
        std::fs::remove_file(&manifest).expect("remove manifest");
        assert!(
            resolve_repository_env_path(None, &current, &manifest)
                .expect_err("missing repository env")
                .to_string()
                .contains("benchmark requires .env")
        );
    }

    #[test]
    fn repository_dotenv_is_complete_and_applied_to_children() {
        let path = repository_env_path().expect("repository .env");
        assert_eq!(
            path.file_name().and_then(|name| name.to_str()),
            Some(".env")
        );
        let keys = dotenvy::from_path_iter(path)
            .expect("open .env")
            .collect::<Result<Vec<_>, _>>()
            .expect("parse .env")
            .into_iter()
            .map(|(name, _)| name)
            .collect::<std::collections::HashSet<_>>();
        for required in [
            "ULTRA_KV_ENGINE",
            "ULTRA_KV_SDK_ROUTING_MODE",
            "ULTRA_KV_HOT_ENDPOINT",
            "ULTRA_KV_WARM_ENDPOINT",
            "ULTRA_KV_COLD_ENDPOINT",
            "ULTRA_KV_PERSISTENT_ENDPOINT",
            "ULTRA_KV_UNIFIED_ENDPOINT",
            "ULTRA_KV_MAX_KEY_BYTES",
            "ULTRA_KV_MEMORY_LIMIT",
            "ULTRA_KV_MEMORY_RESERVE",
            "ULTRA_KV_SHARED_NOTHING_SHARDS",
            "ULTRA_KV_SHARED_NOTHING_ENDPOINTS",
            "ULTRA_KV_SDK_POOL_SIZE_PER_TARGET",
            "ULTRA_KV_SDK_POOL_ACQUIRE_TIMEOUT_MS",
            "ULTRA_KV_GATEWAY_POOL_SIZE_PER_TARGET",
            "ULTRA_KV_GATEWAY_POOL_ACQUIRE_TIMEOUT_MS",
            "ULTRA_KV_WARM_STORAGE_BACKEND",
            "ULTRA_KV_COMPACTION_CHECK_INTERVAL_MS",
            "ULTRA_KV_BITCASK_READ_BUFFER_COUNT",
            "ULTRA_KV_BITCASK_READ_BUFFER_BYTES",
            "ULTRA_KV_BITCASK_READ_BUFFER_ACQUIRE_TIMEOUT_MS",
            "ULTRA_KV_METRICS_ENABLED",
            "ULTRA_KV_LOGGING_ENABLED",
            "OTEL_EXPORTER_OTLP_ENDPOINT",
            "ULTRA_KV_PROFILING_ENABLED",
            "ULTRA_KV_BENCH_REDIS_ENDPOINT",
            "ULTRA_KV_BENCH_REDIS_AOF_ENDPOINT",
            "ULTRA_KV_BENCH_REDIS_AOF_DATA_DIR",
            "ULTRA_KV_BENCH_REDIS_RDB_ENDPOINT",
            "ULTRA_KV_BENCH_REDIS_RDB_DATA_DIR",
            "ULTRA_KV_BENCH_VALKEY_ENDPOINT",
            "ULTRA_KV_BENCH_DRAGONFLY_ENDPOINT",
            "ULTRA_KV_BENCH_CASE_ORDER",
            "ULTRA_KV_BENCH_PREFILL_CONCURRENCY",
            "ULTRA_KV_BENCH_REUSE_PREPARED_DATASET",
            "ULTRA_KV_RUNTIME_WORKER_THREADS",
            "ULTRA_KV_RUNTIME_WORKER_AFFINITY",
            "ULTRA_KV_RUNTIME_GLOBAL_QUEUE_INTERVAL",
            "ULTRA_KV_RUNTIME_EVENT_INTERVAL",
            "ULTRA_KV_TCP_BUSY_POLL_MICROS",
            "ULTRA_KV_BENCH_GENERATOR_WORKER_AFFINITY",
            "ULTRA_KV_BENCH_GENERATOR_GLOBAL_QUEUE_INTERVAL",
            "ULTRA_KV_BENCH_GENERATOR_EVENT_INTERVAL",
            "ULTRA_KV_MI1_FUZZ_SECONDS",
            "ULTRA_KV_MI_BENCH_DATASET",
            "ULTRA_KV_MI_BENCH_VALUE_SIZE",
            "ULTRA_KV_MI_BENCH_CONCURRENCY",
            "ULTRA_KV_MI_BENCH_WARMUP_SECS",
            "ULTRA_KV_MI_BENCH_DURATION_SECS",
            "ULTRA_KV_MI_BENCH_REPEATS",
            "ULTRA_KV_MI_BENCH_COOLDOWN_SECS",
            "ULTRA_KV_BENCH_MEMORY_TARGET",
            "ULTRA_KV_BENCH_MEMORY_ENTRY_ESTIMATE",
            "ULTRA_KV_BENCH_MEMORY_VALUE_SIZE",
            "ULTRA_KV_BENCH_GENERATOR_CPUSET",
            "ULTRA_KV_BENCH_ENGINE_CPUSET",
            "ULTRA_KV_BENCH_PERF_MODE",
            "ULTRA_KV_BENCH_PERF_L2_REFERENCES_EVENT",
            "ULTRA_KV_BENCH_PERF_L2_MISSES_EVENT",
            "ULTRA_KV_BENCH_ULTRAKV_RAM_METRICS_ENDPOINT",
            "ULTRA_KV_BENCH_EMBEDDED_METRICS_ENABLED",
            "ULTRA_KV_BENCH_EMBEDDED_METRICS_BIND_ADDR",
            "ULTRA_KV_BENCH_EMBEDDED_METRICS_TOKEN",
            "ULTRA_KV_BENCH_EMBEDDED_METRICS_DISK_DEVICE",
            "ULTRA_KV_BENCH_EMBEDDED_METRICS_MAX_CONNECTIONS",
            "ULTRA_KV_BENCH_EMBEDDED_METRICS_SESSION_TIMEOUT_SECS",
            "ULTRA_KV_BENCH_CACHE_DIAG_DATASET",
            "ULTRA_KV_BENCH_CACHE_DIAG_VALUE_SIZE",
            "ULTRA_KV_BENCH_CACHE_DIAG_CONCURRENCY",
            "ULTRA_KV_BENCH_CACHE_DIAG_WARMUP_SECS",
            "ULTRA_KV_BENCH_CACHE_DIAG_DURATION_SECS",
            "ULTRA_KV_BENCH_CACHE_DIAG_REPEATS",
            "ULTRA_KV_BENCH_CACHE_DIAG_OUTPUT",
        ] {
            assert!(keys.contains(required), "missing {required} in .env");
        }

        let mut command = Command::new("true");
        apply_repository_environment(&mut command).expect("apply .env to child");
        let explicit = command
            .as_std()
            .get_envs()
            .filter_map(|(name, value)| value.map(|_| name.to_string_lossy().to_string()))
            .collect::<std::collections::HashSet<_>>();
        for required in keys {
            assert!(
                std::env::var_os(required.as_str()).is_some() || explicit.contains(&required),
                "{required} is absent from the effective child environment"
            );
        }
    }

    #[test]
    fn dotenv_io_errors_and_child_precedence_are_explicit() {
        let temp = tempfile::tempdir().expect("tempdir");
        let missing = temp.path().join("missing.env");
        assert!(
            load_dotenv_path(&missing)
                .expect_err("missing dotenv")
                .to_string()
                .contains("load benchmark env file")
        );
        assert!(
            load_repository_dotenv_from(Err(anyhow::anyhow!("path resolution fixture"))).is_err()
        );
        assert!(load_repository_dotenv_from(Ok(missing.clone())).is_err());

        let mut command = Command::new("true");
        assert!(
            apply_environment_from_path(&mut command, &missing)
                .expect_err("missing child dotenv")
                .to_string()
                .contains("open benchmark env file")
        );
        assert!(
            apply_repository_environment_from(
                &mut command,
                Err(anyhow::anyhow!("child path fixture")),
            )
            .is_err()
        );
        assert!(apply_repository_environment_from(&mut command, Ok(missing.clone())).is_err());
        assert!(
            repository_env_path_from(
                None,
                Err(anyhow::anyhow!("current directory fixture")),
                &missing,
            )
            .is_err()
        );

        let malformed = temp.path().join("malformed.env");
        std::fs::write(&malformed, "BROKEN='unterminated\n").expect("malformed fixture");
        assert!(
            apply_environment_from_path(&mut command, &malformed)
                .expect_err("malformed child dotenv")
                .to_string()
                .contains("parse benchmark env file")
        );

        let child = temp.path().join("child.env");
        std::fs::write(
            &child,
            "PATH=must-not-override-parent\nULTRA_KV_TEST_CHILD_ONLY=from-file\n",
        )
        .expect("child fixture");
        apply_environment_from_path(&mut command, &child).expect("apply child dotenv");
        let child_env = command
            .as_std()
            .get_envs()
            .filter_map(|(name, value)| {
                value.map(|value| {
                    (
                        name.to_string_lossy().to_string(),
                        value.to_string_lossy().to_string(),
                    )
                })
            })
            .collect::<std::collections::HashMap<_, _>>();
        assert_eq!(
            child_env.get("PATH").map(String::as_str),
            std::env::var("PATH").ok().as_deref()
        );
        assert_eq!(
            child_env
                .get("ULTRA_KV_TEST_CHILD_ONLY")
                .map(String::as_str),
            Some("from-file")
        );
    }
}
