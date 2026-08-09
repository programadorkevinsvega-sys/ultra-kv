use std::collections::{BTreeMap, HashSet};
use std::env;
use std::fmt;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, Semaphore};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{MissedTickBehavior, timeout};
use tokio_util::sync::CancellationToken;

use crate::benchmark_framework::environment::load_repository_dotenv;
use crate::benchmark_framework::metrics::affinity::ProcessAffinityGuard;
use crate::benchmark_framework::metrics::build_system_stats;
use crate::benchmark_framework::metrics::perf::PerfStatMonitor;
use crate::benchmark_framework::metrics::process::{
    DiskStats, ProcSamples, ProcSnapshot, cpu_affinity, process_start_time_ticks, read_diskstats,
    snapshot, start_sampling,
};
use crate::benchmark_framework::model::{CpuEfficiencyStats, HardwareCounterMode, SystemStats};
use crate::bootstrap::config::{RuntimeWorkerAffinity, RuntimeWorkerThreads};
use crate::shared::cpu::{
    RuntimeTopology, TOKIO_WORKER_THREAD_PREFIX, allowed_logical_cpu_ids, format_cpu_set,
    parse_cpu_set,
};

const MAX_CONTROL_FRAME_BYTES: usize = 64 * 1024;
const MIN_TOKEN_BYTES: usize = 32;
const REAPER_INTERVAL: Duration = Duration::from_secs(1);
const CPU_LOAD_SAMPLE_INTERVAL: Duration = Duration::from_millis(100);
static SESSION_SEQUENCE: AtomicU64 = AtomicU64::new(0);

#[derive(Clone)]
pub struct RemoteMetricsClient {
    endpoint: Arc<str>,
    token: Arc<str>,
    request_timeout: Duration,
}

impl fmt::Debug for RemoteMetricsClient {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RemoteMetricsClient")
            .field("endpoint", &self.endpoint)
            .field("token", &"[redacted]")
            .field("request_timeout", &self.request_timeout)
            .finish()
    }
}

#[derive(Debug, Clone)]
pub struct MetricsAgentConfig {
    pub enabled: bool,
    pub bind_addr: String,
    pub token: String,
    pub target_pid: u32,
    pub expected_executable: String,
    pub disk_device: String,
    pub cpu_affinity: MetricsAgentCpuAffinity,
    pub max_connections: usize,
    pub session_timeout: Duration,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MetricsAgentCpuAffinity {
    None,
    Auto,
    Explicit(usize),
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RemoteAgentProbe {
    pub target_pid: u32,
    pub process_start_time_ticks: u64,
    pub executable: String,
    pub cpu_affinity: String,
    pub agent_cpu_affinity: String,
    pub disk_device: String,
    #[serde(default)]
    pub runtime_topology: Option<RuntimeTopology>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RemoteMeasurement {
    pub target_pid: u32,
    pub cpu_affinity: String,
    pub agent_cpu_affinity: String,
    pub disk_device: String,
    pub elapsed_secs: f64,
    #[serde(default)]
    pub runtime_topology: Option<RuntimeTopology>,
    pub system: SystemStats,
    pub cpu_efficiency: CpuEfficiencyStats,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RemotePerfPlan {
    pub mode: HardwareCounterMode,
    pub l2_references_event: Option<String>,
    pub l2_misses_event: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "command", rename_all = "snake_case")]
enum AgentRequest {
    Probe {
        token: String,
    },
    Snapshot {
        token: String,
    },
    Start {
        token: String,
        session_id: String,
        perf: RemotePerfPlan,
    },
    Stop {
        token: String,
        session_id: String,
        successful_operations: u64,
    },
    Abort {
        token: String,
        session_id: String,
    },
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "status", content = "payload", rename_all = "snake_case")]
enum AgentResponse {
    Probe(RemoteAgentProbe),
    Snapshot(ProcSnapshot),
    Started,
    Measurement(Box<RemoteMeasurement>),
    Aborted,
    Error(String),
}

struct AgentState {
    target: ProcessTarget,
    token: Arc<str>,
    disk_device: String,
    agent_cpu_affinity: String,
    reserved_cpu: Option<usize>,
    reserved_cpu_group: Vec<usize>,
    runtime_topology: Option<RuntimeTopology>,
    session_timeout: Duration,
    active: Mutex<Option<ActiveSession>>,
}

struct ProcessTarget {
    pid: u32,
    start_time_ticks: u64,
    executable: String,
}

struct ActiveSession {
    id: String,
    started_at: Instant,
    process_before: ProcSnapshot,
    disk_before: DiskStats,
    stop_sampler: tokio::sync::watch::Sender<bool>,
    sampler: JoinHandle<ProcSamples>,
    perf: PerfStatMonitor,
}

struct AgentAffinityBinding {
    _guard: ProcessAffinityGuard,
    cpu: usize,
    isolation_group: Vec<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct CpuCandidate {
    cpu: usize,
    isolation_group: Vec<usize>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CpuTopologyMode {
    Physical,
    LogicalVcpu,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct CpuTimeSample {
    total: u64,
    idle: u64,
}

impl MetricsAgentConfig {
    pub fn from_repository_env() -> Result<Self> {
        load_repository_dotenv()?;
        Self::from_loaded_env()
    }

    fn from_loaded_env() -> Result<Self> {
        let enabled = required_env("ULTRA_KV_BENCH_METRICS_AGENT_ENABLED")?
            .parse::<bool>()
            .context("ULTRA_KV_BENCH_METRICS_AGENT_ENABLED must be true or false")?;
        if !enabled {
            return Ok(Self {
                enabled,
                bind_addr: String::new(),
                token: String::new(),
                target_pid: 0,
                expected_executable: String::new(),
                disk_device: String::new(),
                cpu_affinity: MetricsAgentCpuAffinity::None,
                max_connections: 0,
                session_timeout: Duration::ZERO,
            });
        }

        let bind_addr = required_env("ULTRA_KV_BENCH_METRICS_AGENT_BIND_ADDR")?;
        bind_addr
            .parse::<std::net::SocketAddr>()
            .context("ULTRA_KV_BENCH_METRICS_AGENT_BIND_ADDR must be a socket address")?;
        let token = required_env("ULTRA_KV_BENCH_METRICS_AGENT_TOKEN")?;
        validate_token(token.as_str())?;
        let target_pid = parse_positive::<u32>(
            "ULTRA_KV_BENCH_METRICS_AGENT_TARGET_PID",
            required_env("ULTRA_KV_BENCH_METRICS_AGENT_TARGET_PID")?.as_str(),
        )?;
        let expected_executable = required_env("ULTRA_KV_BENCH_METRICS_AGENT_EXPECTED_EXECUTABLE")?;
        let disk_device = env::var("ULTRA_KV_BENCH_METRICS_AGENT_DISK_DEVICE")
            .unwrap_or_default()
            .trim()
            .to_string();
        let cpu_affinity = MetricsAgentCpuAffinity::parse(
            required_env("ULTRA_KV_BENCH_METRICS_AGENT_CPUSET")?.as_str(),
        )?;
        let max_connections = parse_positive::<usize>(
            "ULTRA_KV_BENCH_METRICS_AGENT_MAX_CONNECTIONS",
            required_env("ULTRA_KV_BENCH_METRICS_AGENT_MAX_CONNECTIONS")?.as_str(),
        )?;
        let session_timeout_secs = parse_positive::<u64>(
            "ULTRA_KV_BENCH_METRICS_AGENT_SESSION_TIMEOUT_SECS",
            required_env("ULTRA_KV_BENCH_METRICS_AGENT_SESSION_TIMEOUT_SECS")?.as_str(),
        )?;

        Ok(Self {
            enabled,
            bind_addr,
            token,
            target_pid,
            expected_executable,
            disk_device,
            cpu_affinity,
            max_connections,
            session_timeout: Duration::from_secs(session_timeout_secs),
        })
    }
}

impl MetricsAgentCpuAffinity {
    fn parse(raw: &str) -> Result<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "none" => Ok(Self::None),
            "auto" => Ok(Self::Auto),
            specification => {
                let cpus = parse_cpu_set(specification)
                    .context("ULTRA_KV_BENCH_METRICS_AGENT_CPUSET is invalid")?;
                if cpus.len() != 1 {
                    bail!(
                        "ULTRA_KV_BENCH_METRICS_AGENT_CPUSET must be `auto`, `none`, or exactly one CPU"
                    );
                }
                Ok(Self::Explicit(cpus[0]))
            }
        }
    }
}

impl RemoteMetricsClient {
    pub fn new(
        endpoint: impl Into<String>,
        token: impl Into<String>,
        timeout_ms: u64,
    ) -> Result<Self> {
        let endpoint = endpoint.into();
        endpoint
            .parse::<std::net::SocketAddr>()
            .with_context(|| format!("invalid remote metrics endpoint `{endpoint}`"))?;
        let token = token.into();
        validate_token(token.as_str())?;
        if timeout_ms == 0 {
            bail!("remote metrics request timeout must be greater than zero");
        }
        Ok(Self {
            endpoint: endpoint.into(),
            token: token.into(),
            request_timeout: Duration::from_millis(timeout_ms),
        })
    }

    pub async fn probe(&self) -> Result<RemoteAgentProbe> {
        match self
            .request(AgentRequest::Probe {
                token: self.token.to_string(),
            })
            .await?
        {
            AgentResponse::Probe(probe) => Ok(probe),
            response => unexpected_response("probe", response),
        }
    }

    pub async fn snapshot(&self) -> Result<ProcSnapshot> {
        match self
            .request(AgentRequest::Snapshot {
                token: self.token.to_string(),
            })
            .await?
        {
            AgentResponse::Snapshot(snapshot) => Ok(snapshot),
            response => unexpected_response("snapshot", response),
        }
    }

    pub async fn start(&self, perf: RemotePerfPlan) -> Result<String> {
        let session_id = new_session_id();
        match self
            .request(AgentRequest::Start {
                token: self.token.to_string(),
                session_id: session_id.clone(),
                perf,
            })
            .await?
        {
            AgentResponse::Started => Ok(session_id),
            response => unexpected_response("start", response),
        }
    }

    pub async fn stop(
        &self,
        session_id: String,
        successful_operations: u64,
    ) -> Result<RemoteMeasurement> {
        match self
            .request(AgentRequest::Stop {
                token: self.token.to_string(),
                session_id,
                successful_operations,
            })
            .await?
        {
            AgentResponse::Measurement(measurement) => Ok(*measurement),
            response => unexpected_response("stop", response),
        }
    }

    pub async fn abort(&self, session_id: String) -> Result<()> {
        match self
            .request(AgentRequest::Abort {
                token: self.token.to_string(),
                session_id,
            })
            .await?
        {
            AgentResponse::Aborted => Ok(()),
            response => unexpected_response("abort", response),
        }
    }

    async fn request(&self, request: AgentRequest) -> Result<AgentResponse> {
        timeout(self.request_timeout, async {
            let mut stream = TcpStream::connect(self.endpoint.as_ref())
                .await
                .with_context(|| format!("connect remote metrics endpoint {}", self.endpoint))?;
            write_frame(&mut stream, &request).await?;
            let response = read_frame::<AgentResponse>(&mut stream).await?;
            match response {
                AgentResponse::Error(message) => {
                    bail!("remote metrics endpoint rejected request: {message}")
                }
                response => Ok(response),
            }
        })
        .await
        .with_context(|| {
            format!(
                "remote metrics endpoint {} request timed out",
                self.endpoint
            )
        })?
    }
}

impl AgentState {
    fn new(config: &MetricsAgentConfig, affinity: Option<&AgentAffinityBinding>) -> Result<Self> {
        let executable = resolve_executable(config.target_pid)?;
        validate_expected_executable(executable.as_str(), config.expected_executable.as_str())?;
        let start_time_ticks = process_start_time_ticks(config.target_pid)?;
        let runtime_topology = target_runtime_topology(config.target_pid, executable.as_str())?;
        if !config.disk_device.is_empty() {
            read_diskstats(config.disk_device.as_str())
                .with_context(|| format!("validate disk device `{}`", config.disk_device))?;
        }
        Ok(Self {
            target: ProcessTarget {
                pid: config.target_pid,
                start_time_ticks,
                executable,
            },
            token: Arc::from(config.token.as_str()),
            disk_device: config.disk_device.clone(),
            agent_cpu_affinity: cpu_affinity(std::process::id())?,
            reserved_cpu: affinity.map(|binding| binding.cpu),
            reserved_cpu_group: affinity
                .map(|binding| binding.isolation_group.clone())
                .unwrap_or_default(),
            runtime_topology,
            session_timeout: config.session_timeout,
            active: Mutex::new(None),
        })
    }

    async fn handle(&self, request: AgentRequest) -> Result<AgentResponse> {
        let supplied_token = request.token();
        if !constant_time_eq(supplied_token.as_bytes(), self.token.as_bytes()) {
            bail!("authentication failed");
        }
        self.validate_target()?;
        match request {
            AgentRequest::Probe { .. } => Ok(AgentResponse::Probe(self.probe()?)),
            AgentRequest::Snapshot { .. } => {
                Ok(AgentResponse::Snapshot(snapshot(self.target.pid)?))
            }
            AgentRequest::Start {
                session_id, perf, ..
            } => {
                self.start(session_id, perf).await?;
                Ok(AgentResponse::Started)
            }
            AgentRequest::Stop {
                session_id,
                successful_operations,
                ..
            } => Ok(AgentResponse::Measurement(Box::new(
                self.stop(session_id.as_str(), successful_operations)
                    .await?,
            ))),
            AgentRequest::Abort { session_id, .. } => {
                self.abort(Some(session_id.as_str())).await?;
                Ok(AgentResponse::Aborted)
            }
        }
    }

    fn validate_target(&self) -> Result<()> {
        let observed = process_start_time_ticks(self.target.pid)?;
        if observed != self.target.start_time_ticks {
            bail!(
                "target PID {} was reused; restart the metrics agent",
                self.target.pid
            );
        }
        if let Some(reserved_cpu) = self.reserved_cpu {
            let agent_cpus = parse_cpu_set(cpu_affinity(std::process::id())?.as_str())?;
            if agent_cpus.as_slice() != [reserved_cpu] {
                bail!("metrics agent lost its reserved CPU {reserved_cpu}; restart the agent");
            }
            let target_cpus = parse_cpu_set(cpu_affinity(self.target.pid)?.as_str())?
                .into_iter()
                .collect::<HashSet<_>>();
            if self
                .reserved_cpu_group
                .iter()
                .any(|cpu| target_cpus.contains(cpu))
            {
                bail!(
                    "target PID {} now overlaps reserved CPU isolation group {}; restore its cpuset before benchmarking",
                    self.target.pid,
                    format_cpu_set(self.reserved_cpu_group.as_slice())
                );
            }
        }
        Ok(())
    }

    fn probe(&self) -> Result<RemoteAgentProbe> {
        Ok(RemoteAgentProbe {
            target_pid: self.target.pid,
            process_start_time_ticks: self.target.start_time_ticks,
            executable: self.target.executable.clone(),
            cpu_affinity: cpu_affinity(self.target.pid)?,
            agent_cpu_affinity: self.agent_cpu_affinity.clone(),
            disk_device: self.disk_device.clone(),
            runtime_topology: self.runtime_topology.clone(),
        })
    }

    async fn start(&self, session_id: String, plan: RemotePerfPlan) -> Result<()> {
        if session_id.is_empty() || session_id.len() > 128 {
            bail!("invalid metrics session identifier");
        }
        let mut active = self.active.lock().await;
        if active.is_some() {
            bail!("a metrics session is already active");
        }
        validate_perf_plan(&plan)?;
        let process_before = snapshot(self.target.pid)?;
        let disk_before = sample_disk(self.disk_device.as_str());
        let mut perf = PerfStatMonitor::start(
            plan.mode,
            Some(self.target.pid),
            plan.l2_references_event.as_deref(),
            plan.l2_misses_event.as_deref(),
        )?;
        let (stop_sampler, sampler) = start_sampling(self.target.pid);
        if let Err(error) = perf.enable().await {
            let _ = stop_sampler.send(true);
            let _ = sampler.await;
            return Err(error).context("enable remote engine hardware counters");
        }
        *active = Some(ActiveSession {
            id: session_id,
            started_at: Instant::now(),
            process_before,
            disk_before,
            stop_sampler,
            sampler,
            perf,
        });
        Ok(())
    }

    async fn stop(
        &self,
        session_id: &str,
        successful_operations: u64,
    ) -> Result<RemoteMeasurement> {
        let session = self.take_session(Some(session_id)).await?;
        let elapsed_secs = session.started_at.elapsed().as_secs_f64().max(1e-6);
        let _ = session.stop_sampler.send(true);
        let sampled = session.sampler.await.unwrap_or_default();
        let process_after = snapshot(self.target.pid)?;
        let disk_after = sample_disk(self.disk_device.as_str());
        let system = build_system_stats(
            session.process_before,
            process_after,
            sampled,
            session.disk_before,
            disk_after,
            elapsed_secs,
        );
        let cpu_efficiency = session
            .perf
            .finish(successful_operations, &system)
            .await
            .context("collect remote engine hardware counters")?;
        Ok(RemoteMeasurement {
            target_pid: self.target.pid,
            cpu_affinity: cpu_affinity(self.target.pid)?,
            agent_cpu_affinity: self.agent_cpu_affinity.clone(),
            disk_device: self.disk_device.clone(),
            elapsed_secs,
            runtime_topology: self.runtime_topology.clone(),
            system,
            cpu_efficiency,
        })
    }

    async fn take_session(&self, expected_id: Option<&str>) -> Result<ActiveSession> {
        let mut active = self.active.lock().await;
        let session = active.take().context("no metrics session is active")?;
        if expected_id.is_some_and(|expected| expected != session.id) {
            *active = Some(session);
            bail!("metrics session identifier does not match the active session");
        }
        Ok(session)
    }

    async fn abort(&self, expected_id: Option<&str>) -> Result<()> {
        let session = self.take_session(expected_id).await?;
        let _ = session.stop_sampler.send(true);
        let _ = session.sampler.await;
        drop(session.perf);
        Ok(())
    }

    async fn expire_session(&self) {
        let expired = {
            let active = self.active.lock().await;
            active
                .as_ref()
                .is_some_and(|session| session.started_at.elapsed() >= self.session_timeout)
        };
        if expired {
            let _ = self.abort(None).await;
        }
    }
}

impl AgentRequest {
    fn token(&self) -> &str {
        match self {
            Self::Probe { token }
            | Self::Snapshot { token }
            | Self::Start { token, .. }
            | Self::Stop { token, .. }
            | Self::Abort { token, .. } => token,
        }
    }
}

pub async fn run_metrics_agent_from_env() -> Result<()> {
    let config = MetricsAgentConfig::from_repository_env()?;
    if !config.enabled {
        println!("benchmark metrics agent disabled by ULTRA_KV_BENCH_METRICS_AGENT_ENABLED=false");
        return Ok(());
    }
    let shutdown = CancellationToken::new();
    let signal = shutdown.clone();
    tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            signal.cancel();
        }
    });
    run_metrics_agent(config, shutdown).await
}

pub async fn run_metrics_agent(
    config: MetricsAgentConfig,
    shutdown: CancellationToken,
) -> Result<()> {
    if !config.enabled {
        return Ok(());
    }
    validate_runtime_config(&config)?;
    let affinity = apply_metrics_agent_affinity(&config).await?;
    let state = Arc::new(AgentState::new(&config, affinity.as_ref())?);
    let listener = TcpListener::bind(config.bind_addr.as_str())
        .await
        .with_context(|| format!("bind metrics endpoint {}", config.bind_addr))?;
    let permits = Arc::new(Semaphore::new(config.max_connections));
    let mut reaper = tokio::time::interval(REAPER_INTERVAL);
    reaper.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut handlers = JoinSet::new();
    println!(
        "benchmark metrics endpoint listening on {} target_pid={} executable={} target_cpuset={} endpoint_cpuset={}{}",
        listener
            .local_addr()
            .context("resolve metrics endpoint address")?,
        state.target.pid,
        state.target.executable,
        cpu_affinity(state.target.pid)?,
        state.agent_cpu_affinity,
        state
            .runtime_topology
            .as_ref()
            .map_or_else(String::new, |topology| {
                format!(
                    " runtime_workers={} workers_requested={} worker_affinity={} worker_cpus={} \
                 topology_mode={} available_physical_cores={} available_logical_cpus={}",
                    topology.workers_created,
                    topology.workers_requested,
                    topology.affinity_requested,
                    format_cpu_set(&topology.worker_cpu_ids),
                    topology.cpu_topology_mode.as_str(),
                    topology
                        .available_physical_cores
                        .map_or_else(|| String::from("unavailable"), |value| value.to_string()),
                    topology.available_logical_cpus,
                )
            })
    );

    loop {
        tokio::select! {
            _ = shutdown.cancelled() => break,
            _ = reaper.tick() => state.expire_session().await,
            completed = handlers.join_next(), if !handlers.is_empty() => {
                if let Some(Err(error)) = completed {
                    eprintln!("warning: metrics endpoint connection task failed: {error}");
                }
            }
            accepted = listener.accept() => {
                let (mut stream, _) = accepted.context("accept metrics-agent connection")?;
                let Ok(permit) = Arc::clone(&permits).try_acquire_owned() else {
                    drop(stream);
                    continue;
                };
                let state = Arc::clone(&state);
                handlers.spawn(async move {
                    let _permit = permit;
                    let response = match read_frame::<AgentRequest>(&mut stream).await {
                        Ok(request) => state.handle(request).await.unwrap_or_else(|error| {
                            AgentResponse::Error(format!("{error:#}"))
                        }),
                        Err(error) => AgentResponse::Error(format!("invalid request: {error:#}")),
                    };
                    let _ = write_frame(&mut stream, &response).await;
                });
            }
        }
    }
    handlers.abort_all();
    while handlers.join_next().await.is_some() {}
    if state.active.lock().await.is_some() {
        let _ = state.abort(None).await;
    }
    Ok(())
}

async fn apply_metrics_agent_affinity(
    config: &MetricsAgentConfig,
) -> Result<Option<AgentAffinityBinding>> {
    if config.cpu_affinity == MetricsAgentCpuAffinity::None {
        return Ok(None);
    }

    let affinity_allowed = allowed_logical_cpu_ids().context("read metrics-agent CPU affinity")?;
    let cpu_samples = read_cpu_time_samples(Path::new("/proc/stat"))?;
    let active_cpus = cpu_samples.keys().copied().collect::<HashSet<_>>();
    let allowed = affinity_allowed
        .into_iter()
        .filter(|cpu| active_cpus.contains(cpu))
        .collect::<Vec<_>>();
    if allowed.is_empty() {
        bail!("metrics-agent affinity contains no online CPU reported by /proc/stat");
    }
    let target_affinity = cpu_affinity(config.target_pid)?;
    let target_cpus = parse_cpu_set(target_affinity.as_str())?
        .into_iter()
        .collect::<HashSet<_>>();
    let (isolation_groups, topology_mode) =
        resolve_cpu_isolation_groups(allowed.as_slice(), &active_cpus, |cpu| {
            physical_thread_siblings(cpu)
        });
    if topology_mode == CpuTopologyMode::LogicalVcpu {
        eprintln!(
            "warning: physical CPU topology is unavailable; metrics-agent isolation is using online logical CPUs/vCPUs"
        );
    }
    let candidates = exclusive_cpu_candidates(allowed.as_slice(), &target_cpus, |cpu| {
        isolation_groups
            .get(&cpu)
            .cloned()
            .with_context(|| format!("resolve CPU isolation group for logical CPU {cpu}"))
    })?;

    let selected = match config.cpu_affinity {
        MetricsAgentCpuAffinity::None => unreachable!("disabled affinity returned above"),
        MetricsAgentCpuAffinity::Auto => {
            if candidates.is_empty() {
                bail!(
                    "metrics-agent CPU isolation requires an online CPU group outside target cpuset `{target_affinity}`; reserve one with the combined launcher or taskset/cgroup and restart the agent"
                );
            }
            let candidate_cpus = candidates
                .iter()
                .map(|candidate| candidate.cpu)
                .collect::<Vec<_>>();
            let cpu = select_least_loaded_cpu(candidate_cpus.as_slice()).await?;
            candidates
                .into_iter()
                .find(|candidate| candidate.cpu == cpu)
                .context("selected metrics-agent CPU disappeared")?
        }
        MetricsAgentCpuAffinity::Explicit(cpu) => {
            if !allowed.contains(&cpu) {
                bail!(
                    "metrics-agent CPU {cpu} is outside its process/cgroup affinity `{}`",
                    format_cpu_set(allowed.as_slice())
                );
            }
            candidates
                .into_iter()
                .find(|candidate| candidate.cpu == cpu)
                .with_context(|| {
                    format!(
                        "metrics-agent CPU {cpu} shares its isolation group with target cpuset `{target_affinity}`; reserve the complete group"
                    )
                })?
        }
    };

    let guard = ProcessAffinityGuard::apply(std::process::id(), selected.cpu.to_string().as_str())
        .with_context(|| format!("pin metrics agent to CPU {}", selected.cpu))?;
    let observed = parse_cpu_set(cpu_affinity(std::process::id())?.as_str())?;
    if observed.as_slice() != [selected.cpu] {
        bail!(
            "metrics-agent CPU pinning was not acknowledged: requested={} observed={}",
            selected.cpu,
            format_cpu_set(observed.as_slice())
        );
    }
    Ok(Some(AgentAffinityBinding {
        _guard: guard,
        cpu: selected.cpu,
        isolation_group: selected.isolation_group,
    }))
}

fn exclusive_cpu_candidates<F>(
    allowed: &[usize],
    target_cpus: &HashSet<usize>,
    mut siblings_for: F,
) -> Result<Vec<CpuCandidate>>
where
    F: FnMut(usize) -> Result<Vec<usize>>,
{
    let mut candidates = Vec::new();
    for cpu in allowed.iter().copied() {
        if target_cpus.contains(&cpu) {
            continue;
        }
        let isolation_group = siblings_for(cpu)?;
        if isolation_group.is_empty() || !isolation_group.contains(&cpu) {
            bail!("invalid CPU isolation group for logical CPU {cpu}");
        }
        if isolation_group
            .iter()
            .all(|sibling| !target_cpus.contains(sibling))
        {
            candidates.push(CpuCandidate {
                cpu,
                isolation_group,
            });
        }
    }
    Ok(candidates)
}

fn resolve_cpu_isolation_groups<F>(
    allowed: &[usize],
    active_cpus: &HashSet<usize>,
    mut physical_siblings_for: F,
) -> (BTreeMap<usize, Vec<usize>>, CpuTopologyMode)
where
    F: FnMut(usize) -> Result<Vec<usize>>,
{
    let logical_groups = || {
        allowed
            .iter()
            .copied()
            .map(|cpu| (cpu, vec![cpu]))
            .collect::<BTreeMap<_, _>>()
    };
    let mut groups = BTreeMap::new();
    for cpu in allowed.iter().copied() {
        let Ok(mut siblings) = physical_siblings_for(cpu) else {
            return (logical_groups(), CpuTopologyMode::LogicalVcpu);
        };
        siblings.retain(|sibling| active_cpus.contains(sibling));
        siblings.sort_unstable();
        siblings.dedup();
        if siblings.is_empty() || !siblings.contains(&cpu) {
            return (logical_groups(), CpuTopologyMode::LogicalVcpu);
        }
        groups.insert(cpu, siblings);
    }
    (groups, CpuTopologyMode::Physical)
}

fn physical_thread_siblings(cpu: usize) -> Result<Vec<usize>> {
    let path = format!("/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list");
    let raw = std::fs::read_to_string(&path)
        .with_context(|| format!("read physical CPU topology from {path}"))?;
    parse_cpu_set(raw.trim()).with_context(|| format!("parse physical CPU topology from {path}"))
}

async fn select_least_loaded_cpu(candidates: &[usize]) -> Result<usize> {
    let before = read_cpu_time_samples(Path::new("/proc/stat"))?;
    tokio::time::sleep(CPU_LOAD_SAMPLE_INTERVAL).await;
    let after = read_cpu_time_samples(Path::new("/proc/stat"))?;
    select_least_loaded_cpu_from_samples(candidates, &before, &after)
}

fn read_cpu_time_samples(path: &Path) -> Result<BTreeMap<usize, CpuTimeSample>> {
    let raw = std::fs::read_to_string(path)
        .with_context(|| format!("read per-CPU utilization from {}", path.display()))?;
    parse_cpu_time_samples(raw.as_str())
}

fn parse_cpu_time_samples(raw: &str) -> Result<BTreeMap<usize, CpuTimeSample>> {
    let mut samples = BTreeMap::new();
    for line in raw.lines() {
        let mut fields = line.split_whitespace();
        let Some(label) = fields.next() else {
            continue;
        };
        let Some(cpu) = label
            .strip_prefix("cpu")
            .filter(|suffix| !suffix.is_empty())
            .and_then(|suffix| suffix.parse::<usize>().ok())
        else {
            continue;
        };
        let values = fields
            .map(|field| field.parse::<u64>().unwrap_or(0))
            .collect::<Vec<_>>();
        if values.len() < 4 {
            bail!("unexpected /proc/stat row for CPU {cpu}");
        }
        samples.insert(
            cpu,
            CpuTimeSample {
                total: values.iter().copied().fold(0u64, u64::saturating_add),
                idle: values[3].saturating_add(values.get(4).copied().unwrap_or(0)),
            },
        );
    }
    if samples.is_empty() {
        bail!("no per-CPU utilization rows found in /proc/stat");
    }
    Ok(samples)
}

fn select_least_loaded_cpu_from_samples(
    candidates: &[usize],
    before: &BTreeMap<usize, CpuTimeSample>,
    after: &BTreeMap<usize, CpuTimeSample>,
) -> Result<usize> {
    let mut best = None::<(usize, u64, u64)>;
    for cpu in candidates.iter().copied() {
        let start = before
            .get(&cpu)
            .with_context(|| format!("CPU {cpu} missing from initial /proc/stat sample"))?;
        let end = after
            .get(&cpu)
            .with_context(|| format!("CPU {cpu} missing from final /proc/stat sample"))?;
        let total = end.total.saturating_sub(start.total).max(1);
        let idle = end.idle.saturating_sub(start.idle).min(total);
        let busy = total.saturating_sub(idle);
        let replace = best.is_none_or(|(best_cpu, best_busy, best_total)| {
            let ordering = u128::from(busy) * u128::from(best_total);
            let best_ordering = u128::from(best_busy) * u128::from(total);
            ordering < best_ordering || (ordering == best_ordering && cpu < best_cpu)
        });
        if replace {
            best = Some((cpu, busy, total));
        }
    }
    best.map(|(cpu, _, _)| cpu)
        .context("metrics-agent CPU candidate set is empty")
}

async fn write_frame<T: Serialize>(stream: &mut TcpStream, value: &T) -> Result<()> {
    let payload = serde_json::to_vec(value).context("serialize metrics-agent frame")?;
    if payload.len() > MAX_CONTROL_FRAME_BYTES {
        bail!("metrics-agent frame exceeds {MAX_CONTROL_FRAME_BYTES} bytes");
    }
    let length = u32::try_from(payload.len()).context("metrics-agent frame length overflow")?;
    stream
        .write_u32(length)
        .await
        .context("write metrics-agent frame length")?;
    stream
        .write_all(payload.as_slice())
        .await
        .context("write metrics-agent frame payload")?;
    stream.flush().await.context("flush metrics-agent frame")
}

async fn read_frame<T: DeserializeOwned>(stream: &mut TcpStream) -> Result<T> {
    let length = stream
        .read_u32()
        .await
        .context("read metrics-agent frame length")? as usize;
    if length == 0 || length > MAX_CONTROL_FRAME_BYTES {
        bail!("invalid metrics-agent frame length {length}");
    }
    let mut payload = vec![0u8; length];
    stream
        .read_exact(payload.as_mut_slice())
        .await
        .context("read metrics-agent frame payload")?;
    serde_json::from_slice(payload.as_slice()).context("decode metrics-agent frame")
}

fn required_env(name: &str) -> Result<String> {
    env::var(name)
        .with_context(|| format!("{name} is required"))
        .and_then(|value| {
            let value = value.trim().to_string();
            if value.is_empty() {
                bail!("{name} must not be empty");
            }
            Ok(value)
        })
}

fn parse_positive<T>(name: &str, raw: &str) -> Result<T>
where
    T: std::str::FromStr + PartialEq + Default,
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

fn validate_token(token: &str) -> Result<()> {
    if token.len() < MIN_TOKEN_BYTES {
        bail!("remote metrics token must contain at least {MIN_TOKEN_BYTES} bytes");
    }
    Ok(())
}

fn validate_runtime_config(config: &MetricsAgentConfig) -> Result<()> {
    validate_token(config.token.as_str())?;
    if config.max_connections == 0 {
        bail!("metrics-agent max connections must be greater than zero");
    }
    if config.session_timeout.is_zero() {
        bail!("metrics-agent session timeout must be greater than zero");
    }
    if config.expected_executable.trim().is_empty() {
        bail!("metrics-agent expected executable must not be empty");
    }
    Ok(())
}

fn validate_perf_plan(plan: &RemotePerfPlan) -> Result<()> {
    if plan.l2_references_event.is_some() != plan.l2_misses_event.is_some() {
        bail!("remote L2 reference and miss events must be configured together");
    }
    for event in [
        plan.l2_references_event.as_deref(),
        plan.l2_misses_event.as_deref(),
    ]
    .into_iter()
    .flatten()
    {
        if event.is_empty()
            || !event.chars().all(|character| {
                character.is_ascii_alphanumeric()
                    || matches!(character, '_' | '-' | '.' | '/' | '=' | ':' | ',')
            })
        {
            bail!("remote perf event contains an unsupported character");
        }
    }
    Ok(())
}

fn resolve_executable(pid: u32) -> Result<String> {
    let path = std::fs::read_link(format!("/proc/{pid}/exe"))
        .with_context(|| format!("read executable for PID {pid}"))?;
    Ok(path.to_string_lossy().into_owned())
}

fn target_runtime_topology(pid: u32, executable: &str) -> Result<Option<RuntimeTopology>> {
    if !is_ultrakv_executable(executable) {
        return Ok(None);
    }

    let worker_selection =
        RuntimeWorkerThreads::parse(required_env("ULTRA_KV_RUNTIME_WORKER_THREADS")?.as_str())
            .context("parse target runtime worker count")?;
    let affinity =
        RuntimeWorkerAffinity::parse(required_env("ULTRA_KV_RUNTIME_WORKER_AFFINITY")?.as_str())
            .context("parse target runtime worker affinity")?;
    let allowed_cpus = parse_cpu_set(cpu_affinity(pid)?.as_str())?;
    let configured_workers = worker_selection
        .resolve_for_allowed(&allowed_cpus)
        .context("resolve target runtime worker count")?;
    let observed_workers = count_named_threads(pid, TOKIO_WORKER_THREAD_PREFIX)?;
    validate_runtime_worker_count(configured_workers, observed_workers)?;
    let worker_cpus = affinity
        .resolve_for_allowed(configured_workers, &allowed_cpus)
        .context("resolve target runtime worker affinity")?;
    Ok(Some(RuntimeTopology::capture(
        worker_selection.config_value(),
        observed_workers,
        affinity.config_value(),
        worker_cpus,
        allowed_cpus,
    )?))
}

fn validate_runtime_worker_count(configured: usize, observed: usize) -> Result<()> {
    if observed != configured {
        bail!(
            "target runtime worker mismatch: configured={configured} observed={observed}; restart the target and metrics agent with the same environment"
        );
    }
    Ok(())
}

fn is_ultrakv_executable(executable: &str) -> bool {
    Path::new(executable)
        .file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| name == "ultra-kv")
}

fn count_named_threads(pid: u32, prefix: &str) -> Result<usize> {
    let task_dir = format!("/proc/{pid}/task");
    let mut count = 0usize;
    for entry in std::fs::read_dir(task_dir.as_str())
        .with_context(|| format!("read thread list for PID {pid}"))?
    {
        let entry = entry.with_context(|| format!("read thread entry for PID {pid}"))?;
        let name = match std::fs::read_to_string(entry.path().join("comm")) {
            Ok(name) => name,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => {
                return Err(error).with_context(|| format!("read thread name for PID {pid}"));
            }
        };
        if name.trim_end().starts_with(prefix) {
            count = count.saturating_add(1);
        }
    }
    Ok(count)
}

fn validate_expected_executable(observed: &str, expected: &str) -> Result<()> {
    let matches = if expected.contains('/') {
        Path::new(observed) == Path::new(expected)
    } else {
        Path::new(observed)
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name == expected)
    };
    if !matches {
        bail!("target executable `{observed}` does not match expected `{expected}`");
    }
    Ok(())
}

fn sample_disk(device: &str) -> DiskStats {
    if device.is_empty() {
        DiskStats::default()
    } else {
        read_diskstats(device).unwrap_or_default()
    }
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    let mut difference = left.len() ^ right.len();
    let length = left.len().max(right.len());
    for index in 0..length {
        let left_byte = left.get(index).copied().unwrap_or(0);
        let right_byte = right.get(index).copied().unwrap_or(0);
        difference |= usize::from(left_byte ^ right_byte);
    }
    difference == 0
}

fn new_session_id() -> String {
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let sequence = SESSION_SEQUENCE.fetch_add(1, Ordering::Relaxed);
    format!("{:x}-{:x}-{:x}", std::process::id(), timestamp, sequence)
}

fn unexpected_response<T>(operation: &str, response: AgentResponse) -> Result<T> {
    bail!("unexpected remote metrics response for {operation}: {response:?}")
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]

    use super::{
        CpuTimeSample, CpuTopologyMode, MIN_TOKEN_BYTES, MetricsAgentConfig,
        MetricsAgentCpuAffinity, RemoteMetricsClient, RemotePerfPlan, TOKIO_WORKER_THREAD_PREFIX,
        constant_time_eq, count_named_threads, exclusive_cpu_candidates, is_ultrakv_executable,
        new_session_id, parse_cpu_time_samples, resolve_cpu_isolation_groups, run_metrics_agent,
        select_least_loaded_cpu_from_samples, validate_expected_executable, validate_perf_plan,
        validate_runtime_worker_count, validate_token,
    };
    use crate::benchmark_framework::model::HardwareCounterMode;
    use std::collections::{BTreeMap, HashSet};
    use std::time::Duration;
    use tokio_util::sync::CancellationToken;

    #[test]
    fn tokens_and_executable_names_are_validated_without_prefix_matches() {
        assert!(validate_token("short").is_err());
        assert!(validate_token(&"a".repeat(MIN_TOKEN_BYTES)).is_ok());
        assert!(constant_time_eq(b"same", b"same"));
        assert!(!constant_time_eq(b"same", b"different"));
        assert!(validate_expected_executable("/usr/bin/redis-server", "redis-server").is_ok());
        assert!(
            validate_expected_executable("/usr/bin/redis-server", "/usr/bin/redis-server").is_ok()
        );
        assert!(validate_expected_executable("/usr/bin/redis-server", "redis").is_err());
    }

    #[test]
    fn generated_session_identifiers_are_nonempty_and_unique() {
        let first = new_session_id();
        let second = new_session_id();
        assert!(!first.is_empty());
        assert_ne!(first, second);
        assert!(
            validate_perf_plan(&RemotePerfPlan {
                mode: HardwareCounterMode::Required,
                l2_references_event: Some("l2_rqsts.references".to_string()),
                l2_misses_event: Some("l2_rqsts.miss".to_string()),
            })
            .is_ok()
        );
        assert!(
            validate_perf_plan(&RemotePerfPlan {
                mode: HardwareCounterMode::Auto,
                l2_references_event: Some("bad event".to_string()),
                l2_misses_event: None,
            })
            .is_err()
        );
    }

    #[test]
    fn ultrakv_identity_and_named_worker_count_are_exact() {
        assert!(is_ultrakv_executable("/opt/ultrakv/ultra-kv"));
        assert!(!is_ultrakv_executable("/opt/ultrakv/ultra-kv-old"));
        assert!(!is_ultrakv_executable(
            "/opt/ultrakv/benchmark_metrics_agent"
        ));
        assert!(validate_runtime_worker_count(3, 3).is_ok());
        assert!(validate_runtime_worker_count(3, 2).is_err());

        let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel(1);
        let (release_tx, release_rx) = std::sync::mpsc::sync_channel(1);
        let worker = std::thread::Builder::new()
            .name(format!("{TOKIO_WORKER_THREAD_PREFIX}test"))
            .spawn(move || {
                ready_tx.send(()).expect("announce named worker");
                release_rx.recv().expect("release named worker");
            })
            .expect("spawn named worker");
        ready_rx.recv().expect("named worker ready");
        assert!(
            count_named_threads(std::process::id(), TOKIO_WORKER_THREAD_PREFIX)
                .expect("count named workers")
                >= 1
        );
        release_tx.send(()).expect("release worker");
        worker.join().expect("join named worker");
    }

    #[test]
    fn agent_cpu_policy_requires_one_exclusive_cpu_and_selects_the_least_busy() {
        assert_eq!(
            MetricsAgentCpuAffinity::parse("auto").expect("automatic affinity"),
            MetricsAgentCpuAffinity::Auto
        );
        assert_eq!(
            MetricsAgentCpuAffinity::parse("none").expect("disabled affinity"),
            MetricsAgentCpuAffinity::None
        );
        assert_eq!(
            MetricsAgentCpuAffinity::parse("3").expect("explicit affinity"),
            MetricsAgentCpuAffinity::Explicit(3)
        );
        assert!(MetricsAgentCpuAffinity::parse("1,2").is_err());

        let target = HashSet::from([0, 2]);
        let candidates = exclusive_cpu_candidates(&[0, 1, 2, 3], &target, |cpu| {
            Ok(if cpu % 2 == 0 { vec![0, 2] } else { vec![1, 3] })
        })
        .expect("physical topology");
        assert_eq!(
            candidates
                .iter()
                .map(|candidate| candidate.cpu)
                .collect::<Vec<_>>(),
            vec![1, 3]
        );

        let active_cpus = HashSet::from([0, 1, 4, 5]);
        let (physical_groups, topology_mode) =
            resolve_cpu_isolation_groups(&[0, 1, 4, 5], &active_cpus, |cpu| {
                Ok(if cpu % 2 == 0 {
                    vec![0, 4, 8]
                } else {
                    vec![1, 5, 9]
                })
            });
        assert_eq!(topology_mode, CpuTopologyMode::Physical);
        assert_eq!(physical_groups[&0], [0, 4]);
        assert_eq!(physical_groups[&5], [1, 5]);

        let (logical_groups, topology_mode) =
            resolve_cpu_isolation_groups(&[0, 1], &HashSet::from([0, 1]), |cpu| {
                if cpu == 0 {
                    Ok(vec![0])
                } else {
                    Err(anyhow::anyhow!("virtual topology unavailable"))
                }
            });
        assert_eq!(topology_mode, CpuTopologyMode::LogicalVcpu);
        assert_eq!(logical_groups[&0], [0]);
        assert_eq!(logical_groups[&1], [1]);

        let before = BTreeMap::from([
            (
                1,
                CpuTimeSample {
                    total: 100,
                    idle: 50,
                },
            ),
            (
                3,
                CpuTimeSample {
                    total: 100,
                    idle: 50,
                },
            ),
        ]);
        let after = BTreeMap::from([
            (
                1,
                CpuTimeSample {
                    total: 200,
                    idle: 140,
                },
            ),
            (
                3,
                CpuTimeSample {
                    total: 200,
                    idle: 100,
                },
            ),
        ]);
        assert_eq!(
            select_least_loaded_cpu_from_samples(&[1, 3], &before, &after)
                .expect("least-loaded CPU"),
            1
        );

        let parsed = parse_cpu_time_samples(
            "cpu  1 2 3 4\ncpu0 10 0 5 80 5 0 0 0\ncpu1 20 0 5 60 10 0 0 0\n",
        )
        .expect("per-CPU samples");
        assert_eq!(parsed[&0].total, 100);
        assert_eq!(parsed[&0].idle, 85);
        assert_eq!(parsed[&1].total, 95);
        assert_eq!(parsed[&1].idle, 70);
    }

    #[tokio::test]
    async fn authenticated_agent_samples_one_fixed_process_and_rejects_bad_tokens() {
        let reservation = std::net::TcpListener::bind("127.0.0.1:0").expect("reserve port");
        let endpoint = reservation
            .local_addr()
            .expect("reserved address")
            .to_string();
        drop(reservation);
        let executable = std::env::current_exe()
            .expect("current executable")
            .file_name()
            .and_then(|name| name.to_str())
            .expect("executable name")
            .to_string();
        let token = "a".repeat(MIN_TOKEN_BYTES);
        let shutdown = CancellationToken::new();
        let server_shutdown = shutdown.clone();
        let server = tokio::spawn(run_metrics_agent(
            MetricsAgentConfig {
                enabled: true,
                bind_addr: endpoint.clone(),
                token: token.clone(),
                target_pid: std::process::id(),
                expected_executable: executable,
                disk_device: String::new(),
                cpu_affinity: MetricsAgentCpuAffinity::None,
                max_connections: 4,
                session_timeout: Duration::from_secs(5),
            },
            server_shutdown,
        ));
        let client =
            RemoteMetricsClient::new(endpoint.clone(), token, 1_000).expect("valid client");
        let mut probe = None;
        for _ in 0..20 {
            match client.probe().await {
                Ok(value) => {
                    probe = Some(value);
                    break;
                }
                Err(_) => tokio::time::sleep(Duration::from_millis(10)).await,
            }
        }
        let probe = probe.expect("agent becomes ready");
        assert_eq!(probe.target_pid, std::process::id());
        assert!(!probe.agent_cpu_affinity.is_empty());
        assert!(probe.runtime_topology.is_none());
        assert!(client.snapshot().await.expect("snapshot").rss_bytes > 0);
        let session = client
            .start(RemotePerfPlan {
                mode: HardwareCounterMode::Off,
                l2_references_event: None,
                l2_misses_event: None,
            })
            .await
            .expect("start session");
        tokio::time::sleep(Duration::from_millis(120)).await;
        let measurement = client.stop(session, 1_000).await.expect("stop session");
        assert_eq!(measurement.target_pid, std::process::id());
        assert_eq!(measurement.agent_cpu_affinity, probe.agent_cpu_affinity);
        assert!(measurement.runtime_topology.is_none());
        assert!(measurement.system.ram_max_bytes > 0);

        let bad_client = RemoteMetricsClient::new(endpoint, "b".repeat(MIN_TOKEN_BYTES), 1_000)
            .expect("bad-token client is structurally valid");
        assert!(bad_client.probe().await.is_err());
        shutdown.cancel();
        server.await.expect("agent task").expect("agent shutdown");
    }
}
