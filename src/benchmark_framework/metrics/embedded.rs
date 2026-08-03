use std::env;
use std::net::SocketAddr;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::benchmark_framework::environment::load_repository_dotenv;
use crate::benchmark_framework::metrics::remote_agent::{
    MetricsAgentConfig, MetricsAgentCpuAffinity, RemoteMetricsClient, run_metrics_agent,
};

const STARTUP_TIMEOUT: Duration = Duration::from_secs(2);
const STARTUP_RETRY_INTERVAL: Duration = Duration::from_millis(10);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EmbeddedMetricsConfig {
    pub bind_addr: String,
    pub token: String,
    pub disk_device: String,
    pub max_connections: usize,
    pub session_timeout: Duration,
}

pub struct EmbeddedMetricsEndpoint {
    shutdown: CancellationToken,
    task: Option<JoinHandle<Result<()>>>,
}

impl EmbeddedMetricsConfig {
    pub fn from_repository_env() -> Result<Option<Self>> {
        load_repository_dotenv()?;
        Self::from_loaded_env()
    }

    fn from_loaded_env() -> Result<Option<Self>> {
        let enabled = required_env("ULTRA_KV_BENCH_EMBEDDED_METRICS_ENABLED")?
            .parse::<bool>()
            .context("ULTRA_KV_BENCH_EMBEDDED_METRICS_ENABLED must be true or false")?;
        if !enabled {
            return Ok(None);
        }

        let bind_addr = required_env("ULTRA_KV_BENCH_EMBEDDED_METRICS_BIND_ADDR")?;
        let socket_addr = bind_addr
            .parse::<SocketAddr>()
            .context("ULTRA_KV_BENCH_EMBEDDED_METRICS_BIND_ADDR must be a socket address")?;
        if socket_addr.port() == 0 {
            bail!("ULTRA_KV_BENCH_EMBEDDED_METRICS_BIND_ADDR must use an explicit nonzero port");
        }
        let token = required_env("ULTRA_KV_BENCH_EMBEDDED_METRICS_TOKEN")?;
        RemoteMetricsClient::new(bind_addr.clone(), token.clone(), 1)?;
        let disk_device = env::var("ULTRA_KV_BENCH_EMBEDDED_METRICS_DISK_DEVICE")
            .unwrap_or_default()
            .trim()
            .to_string();
        let max_connections = parse_positive::<usize>(
            "ULTRA_KV_BENCH_EMBEDDED_METRICS_MAX_CONNECTIONS",
            required_env("ULTRA_KV_BENCH_EMBEDDED_METRICS_MAX_CONNECTIONS")?.as_str(),
        )?;
        let session_timeout_secs = parse_positive::<u64>(
            "ULTRA_KV_BENCH_EMBEDDED_METRICS_SESSION_TIMEOUT_SECS",
            required_env("ULTRA_KV_BENCH_EMBEDDED_METRICS_SESSION_TIMEOUT_SECS")?.as_str(),
        )?;

        Ok(Some(Self {
            bind_addr,
            token,
            disk_device,
            max_connections,
            session_timeout: Duration::from_secs(session_timeout_secs),
        }))
    }

    fn into_runtime_config(self) -> Result<MetricsAgentConfig> {
        let expected_executable = std::fs::read_link("/proc/self/exe")
            .or_else(|_| env::current_exe())
            .context("resolve UltraKV executable for embedded metrics endpoint")?
            .to_string_lossy()
            .into_owned();
        Ok(MetricsAgentConfig {
            enabled: true,
            bind_addr: self.bind_addr,
            token: self.token,
            target_pid: std::process::id(),
            expected_executable,
            disk_device: self.disk_device,
            cpu_affinity: MetricsAgentCpuAffinity::None,
            max_connections: self.max_connections,
            session_timeout: self.session_timeout,
        })
    }
}

impl EmbeddedMetricsEndpoint {
    pub async fn start_from_repository_env() -> Result<Option<Self>> {
        let Some(config) = EmbeddedMetricsConfig::from_repository_env()? else {
            return Ok(None);
        };
        Self::start(config).await.map(Some)
    }

    async fn start(config: EmbeddedMetricsConfig) -> Result<Self> {
        let endpoint = config.bind_addr.clone();
        let token = config.token.clone();
        let runtime_config = config.into_runtime_config()?;
        let shutdown = CancellationToken::new();
        let server_shutdown = shutdown.clone();
        let mut task = tokio::spawn(run_metrics_agent(runtime_config, server_shutdown));
        let client = RemoteMetricsClient::new(endpoint.clone(), token, 250)?;
        let deadline = tokio::time::Instant::now() + STARTUP_TIMEOUT;

        loop {
            tokio::select! {
                joined = &mut task => {
                    let result = joined.context("embedded metrics endpoint task failed during startup")?;
                    result.context("embedded metrics endpoint stopped during startup")?;
                    bail!("embedded metrics endpoint stopped during startup");
                }
                _ = tokio::time::sleep(STARTUP_RETRY_INTERVAL) => {
                    let startup_error = match client.probe().await {
                        Ok(probe) if probe.target_pid == std::process::id() => {
                            return Ok(Self {
                                shutdown,
                                task: Some(task),
                            });
                        }
                        Ok(probe) => anyhow::anyhow!(
                                "embedded metrics endpoint targets PID {}, expected {}",
                                probe.target_pid,
                                std::process::id()
                            ),
                        Err(error) => error,
                    };
                    if tokio::time::Instant::now() >= deadline {
                        shutdown.cancel();
                        let _ = task.await;
                        return Err(startup_error).with_context(|| {
                            format!("embedded metrics endpoint `{endpoint}` did not become ready")
                        });
                    }
                }
            }
        }
    }

    pub async fn shutdown(mut self) -> Result<()> {
        self.shutdown.cancel();
        let task = self
            .task
            .take()
            .context("embedded metrics endpoint task is unavailable")?;
        task.await
            .context("embedded metrics endpoint task failed during shutdown")?
    }
}

impl Drop for EmbeddedMetricsEndpoint {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}

fn required_env(name: &str) -> Result<String> {
    let value = env::var(name).with_context(|| format!("{name} is required"))?;
    if value.trim().is_empty() {
        bail!("{name} must not be empty");
    }
    Ok(value)
}

fn parse_positive<T>(name: &str, raw: &str) -> Result<T>
where
    T: std::str::FromStr + Default + PartialEq,
    T::Err: std::error::Error + Send + Sync + 'static,
{
    let value = raw
        .parse::<T>()
        .with_context(|| format!("{name} has an invalid integer"))?;
    if value == T::default() {
        bail!("{name} must be greater than zero");
    }
    Ok(value)
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]

    use super::{EmbeddedMetricsConfig, EmbeddedMetricsEndpoint};
    use crate::benchmark_framework::metrics::remote_agent::RemoteMetricsClient;
    use std::time::Duration;

    #[tokio::test]
    async fn embedded_endpoint_measures_its_own_process_without_reserved_cpu() {
        let reservation = std::net::TcpListener::bind("127.0.0.1:0").expect("reserve port");
        let endpoint = reservation
            .local_addr()
            .expect("reserved address")
            .to_string();
        drop(reservation);
        let token = "e".repeat(32);
        let server = EmbeddedMetricsEndpoint::start(EmbeddedMetricsConfig {
            bind_addr: endpoint.clone(),
            token: token.clone(),
            disk_device: String::new(),
            max_connections: 4,
            session_timeout: Duration::from_secs(5),
        })
        .await
        .expect("start embedded endpoint");
        let probe = RemoteMetricsClient::new(endpoint, token, 1_000)
            .expect("client")
            .probe()
            .await
            .expect("probe embedded endpoint");
        assert_eq!(probe.target_pid, std::process::id());
        assert_eq!(probe.cpu_affinity, probe.agent_cpu_affinity);
        server.shutdown().await.expect("shutdown embedded endpoint");
    }
}
