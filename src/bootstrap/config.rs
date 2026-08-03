use std::env;
use std::net::SocketAddr;
use std::path::PathBuf;

use crate::application::warm_pipeline::WarmPipelineConfig;
use crate::domain::ports::local_ram_engine::LocalRamEngineConfig;
use crate::infrastructure::disk::{
    BitcaskOptions, BitcaskWriteBackend, DirectIoConfig, DirectIoFallbackPolicy,
};
use crate::infrastructure::protocol::{
    MAX_PROTOCOL_FRAME_BYTES, V2_DIRECT_REQUEST_HEADER_BYTES, V2_MAX_PIPELINE_BYTES,
    V2_MAX_PIPELINE_OPS, V2_SET_PREFIX_BYTES,
};
use crate::shared::capacity::{detect_memory_capacity, parse_byte_size, parse_memory_limit};
use crate::shared::cpu::{
    allowed_logical_cpu_ids, detected_physical_core_count, detected_physical_cpu_ids,
    format_cpu_set, logical_cpu_count, parse_cpu_set, physical_cpu_ids_for_allowed,
};
use crate::shared::environment::load_dotenv;
use crate::shared::error::{KvError, KvResult};
use crate::shared::network::TCP_BUSY_POLL_MAX_MICROS;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeEngine {
    SharedNothing,
    Hot,
    Warm,
    Cold,
    Persistent,
    Gateway,
    All,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeWorkerThreads {
    Auto,
    Logical,
    Exact(usize),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeGlobalQueueInterval {
    Auto,
    Exact(u32),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeEventInterval {
    Auto,
    Exact(u32),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RuntimeWorkerAffinity {
    None,
    Physical,
    Logical,
    Explicit(Vec<usize>),
}

impl RuntimeWorkerAffinity {
    pub fn config_value(&self) -> String {
        match self {
            Self::None => String::from("none"),
            Self::Physical => String::from("physical"),
            Self::Logical => String::from("logical"),
            Self::Explicit(cpus) => format_cpu_set(cpus),
        }
    }

    pub fn from_env() -> KvResult<Self> {
        Self::from_env_key("ULTRA_KV_RUNTIME_WORKER_AFFINITY")
    }

    pub fn from_benchmark_generator_env() -> KvResult<Self> {
        Self::from_env_key("ULTRA_KV_BENCH_GENERATOR_WORKER_AFFINITY")
    }

    fn from_env_key(key: &'static str) -> KvResult<Self> {
        load_dotenv()?;
        Self::from_env_value(key, env::var(key))
    }

    fn from_env_value(key: &'static str, value: Result<String, env::VarError>) -> KvResult<Self> {
        let value = match value {
            Ok(value) => value,
            Err(env::VarError::NotPresent) => {
                return Err(KvError::Message(format!("{key} is required")));
            }
            Err(env::VarError::NotUnicode(_)) => {
                return Err(KvError::InvalidConfig(
                    "runtime worker affinity must be valid UTF-8",
                ));
            }
        };
        Self::parse(&value)
    }

    pub fn parse(value: &str) -> KvResult<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "none" => Ok(Self::None),
            "physical" => Ok(Self::Physical),
            "logical" => Ok(Self::Logical),
            specification => parse_cpu_set(specification)
                .map(Self::Explicit)
                .map_err(|_| {
                    KvError::InvalidConfig(
                        "runtime worker affinity must be none, physical, logical or a CPU set",
                    )
                }),
        }
    }

    pub fn resolve(&self, worker_threads: usize) -> KvResult<Vec<usize>> {
        let allowed = allowed_logical_cpu_ids().map_err(KvError::from)?;
        self.resolve_for_allowed(worker_threads, &allowed)
    }

    pub fn resolve_for_allowed(
        &self,
        worker_threads: usize,
        allowed: &[usize],
    ) -> KvResult<Vec<usize>> {
        if worker_threads == 0 || allowed.is_empty() {
            return Err(KvError::InvalidConfig(
                "runtime affinity requires workers and allowed CPUs",
            ));
        }
        let selected = match self {
            Self::None => return Ok(Vec::new()),
            Self::Physical => physical_cpu_ids_for_allowed(allowed).map_err(KvError::from)?,
            Self::Logical => allowed.to_vec(),
            Self::Explicit(cpus) => {
                if cpus.iter().any(|cpu| !allowed.contains(cpu)) {
                    return Err(KvError::InvalidConfig(
                        "runtime worker CPU set is outside the process/cgroup affinity",
                    ));
                }
                cpus.clone()
            }
        };
        if selected.len() < worker_threads {
            return Err(KvError::InvalidConfig(
                "runtime worker affinity provides fewer CPUs than worker threads",
            ));
        }
        Ok(selected.into_iter().take(worker_threads).collect())
    }
}

impl RuntimeWorkerThreads {
    const MAX_EXPLICIT_WORKERS: usize = 1_024;

    pub fn from_env() -> KvResult<Self> {
        load_dotenv()?;
        Self::from_env_value(env::var("ULTRA_KV_RUNTIME_WORKER_THREADS"))
    }

    fn from_env_value(value: Result<String, env::VarError>) -> KvResult<Self> {
        let value = match value {
            Ok(value) => value,
            Err(env::VarError::NotPresent) => {
                return Err(KvError::Message(String::from(
                    "ULTRA_KV_RUNTIME_WORKER_THREADS is required",
                )));
            }
            Err(env::VarError::NotUnicode(_)) => {
                return Err(KvError::InvalidConfig(
                    "ULTRA_KV_RUNTIME_WORKER_THREADS must be valid UTF-8",
                ));
            }
        };
        Self::parse(&value)
    }

    pub fn parse(value: &str) -> KvResult<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "auto" => Ok(Self::Auto),
            "logical" => Ok(Self::Logical),
            raw => {
                let workers = raw.parse::<usize>().map_err(|_| {
                    KvError::InvalidConfig(
                        "ULTRA_KV_RUNTIME_WORKER_THREADS must be auto, logical or an integer",
                    )
                })?;
                if workers == 0 || workers > Self::MAX_EXPLICIT_WORKERS {
                    return Err(KvError::InvalidConfig(
                        "ULTRA_KV_RUNTIME_WORKER_THREADS integer is outside 1..=1024",
                    ));
                }
                Ok(Self::Exact(workers))
            }
        }
    }

    pub fn config_value(self) -> String {
        match self {
            Self::Auto => String::from("auto"),
            Self::Logical => String::from("logical"),
            Self::Exact(workers) => workers.to_string(),
        }
    }

    pub fn resolve(self) -> usize {
        match self {
            Self::Auto => detected_physical_cpu_ids()
                .map_or_else(|_| detected_physical_core_count(), |cpus| cpus.len())
                .max(1),
            Self::Logical => logical_cpu_count(),
            Self::Exact(workers) => workers,
        }
    }

    pub fn resolve_for_allowed(self, allowed: &[usize]) -> KvResult<usize> {
        if allowed.is_empty() {
            return Err(KvError::InvalidConfig(
                "runtime workers require at least one allowed CPU",
            ));
        }
        Ok(match self {
            Self::Auto => physical_cpu_ids_for_allowed(allowed)
                .map_err(KvError::from)?
                .len()
                .max(1),
            Self::Logical => allowed.len(),
            Self::Exact(workers) => workers,
        })
    }
}

impl RuntimeGlobalQueueInterval {
    pub fn from_env() -> KvResult<Self> {
        Self::from_env_key("ULTRA_KV_RUNTIME_GLOBAL_QUEUE_INTERVAL")
    }

    pub fn from_benchmark_generator_env() -> KvResult<Self> {
        Self::from_env_key("ULTRA_KV_BENCH_GENERATOR_GLOBAL_QUEUE_INTERVAL")
    }

    fn from_env_key(key: &'static str) -> KvResult<Self> {
        load_dotenv()?;
        let value = match env::var(key) {
            Ok(value) => value,
            Err(env::VarError::NotPresent) => String::from("auto"),
            Err(env::VarError::NotUnicode(_)) => {
                return Err(KvError::InvalidConfig(
                    "runtime global-queue interval must be valid UTF-8",
                ));
            }
        };
        Self::parse(&value)
    }

    pub fn parse(value: &str) -> KvResult<Self> {
        if value.trim().eq_ignore_ascii_case("auto") {
            return Ok(Self::Auto);
        }
        let interval = value.trim().parse::<u32>().map_err(|_| {
            KvError::InvalidConfig(
                "ULTRA_KV_RUNTIME_GLOBAL_QUEUE_INTERVAL must be auto or a positive u32",
            )
        })?;
        if interval == 0 {
            return Err(KvError::InvalidConfig(
                "ULTRA_KV_RUNTIME_GLOBAL_QUEUE_INTERVAL must be greater than zero",
            ));
        }
        Ok(Self::Exact(interval))
    }
}

impl RuntimeEventInterval {
    pub fn from_env() -> KvResult<Self> {
        Self::from_env_key("ULTRA_KV_RUNTIME_EVENT_INTERVAL")
    }

    pub fn from_benchmark_generator_env() -> KvResult<Self> {
        Self::from_env_key("ULTRA_KV_BENCH_GENERATOR_EVENT_INTERVAL")
    }

    fn from_env_key(key: &'static str) -> KvResult<Self> {
        load_dotenv()?;
        let value = match env::var(key) {
            Ok(value) => value,
            Err(env::VarError::NotPresent) => String::from("auto"),
            Err(env::VarError::NotUnicode(_)) => {
                return Err(KvError::InvalidConfig(
                    "runtime event interval must be valid UTF-8",
                ));
            }
        };
        Self::parse(&value)
    }

    pub fn parse(value: &str) -> KvResult<Self> {
        if value.trim().eq_ignore_ascii_case("auto") {
            return Ok(Self::Auto);
        }
        let interval = value.trim().parse::<u32>().map_err(|_| {
            KvError::InvalidConfig("ULTRA_KV_RUNTIME_EVENT_INTERVAL must be auto or a positive u32")
        })?;
        if interval == 0 {
            return Err(KvError::InvalidConfig(
                "ULTRA_KV_RUNTIME_EVENT_INTERVAL must be greater than zero",
            ));
        }
        Ok(Self::Exact(interval))
    }
}

impl RuntimeEngine {
    pub fn from_env() -> KvResult<Self> {
        load_dotenv()?;
        Self::from_env_value(env::var("ULTRA_KV_ENGINE"))
    }

    fn from_env_value(value: Result<String, env::VarError>) -> KvResult<Self> {
        match value {
            Ok(value) => Self::parse(&value),
            Err(env::VarError::NotPresent) => Ok(Self::Hot),
            Err(env::VarError::NotUnicode(_)) => Err(KvError::InvalidConfig(
                "ULTRA_KV_ENGINE must be valid UTF-8",
            )),
        }
    }

    pub fn parse(value: &str) -> KvResult<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "shared_nothing" => Ok(Self::SharedNothing),
            "hot" => Ok(Self::Hot),
            "warm" => Ok(Self::Warm),
            "cold" => Ok(Self::Cold),
            "persistent" => Ok(Self::Persistent),
            "gateway" => Ok(Self::Gateway),
            "all" => Ok(Self::All),
            _ => Err(KvError::InvalidConfig(
                "ULTRA_KV_ENGINE must select hot, shared_nothing, warm, cold, persistent, gateway or all",
            )),
        }
    }
}

#[derive(Debug, Clone)]
pub struct HotServerConfig {
    pub bind_addr: String,
    pub ttl_sweep_interval_ms: u64,
    pub ttl_sweep_chunk_size: usize,
    pub max_key_bytes: usize,
    pub max_value_bytes: usize,
    pub max_ttl_ms: u64,
    pub tcp_max_connections: usize,
    pub tcp_max_frame_bytes: usize,
    pub tcp_idle_timeout_ms: u64,
    pub tcp_io_timeout_ms: u64,
    pub shutdown_grace_ms: u64,
    pub tcp_v2_pipeline_max_ops: usize,
    pub tcp_v2_pipeline_max_bytes: usize,
    pub tcp_v2_pipeline_max_micros: u64,
    pub tcp_busy_poll_micros: u64,
    pub cache_max_entries: usize,
    pub cache_memory_limit_bytes: u64,
    pub metrics_enabled: bool,
    pub rust_log: String,
}

impl HotServerConfig {
    pub fn from_env() -> KvResult<Self> {
        load_dotenv()?;
        let memory_limit = parse_memory_limit(&required_env("ULTRA_KV_MEMORY_LIMIT")?)?;
        let memory_reserve_bytes = required_byte_u64("ULTRA_KV_MEMORY_RESERVE")?;
        let config = Self {
            bind_addr: required_env("ULTRA_KV_HOT_ENDPOINT")?,
            ttl_sweep_interval_ms: required_env_parse(
                "ULTRA_KV_SWEEP_INTERVAL_MS",
                "ULTRA_KV_SWEEP_INTERVAL_MS must be u64",
            )?,
            ttl_sweep_chunk_size: required_env_parse(
                "ULTRA_KV_SWEEP_CHUNK_SIZE",
                "ULTRA_KV_SWEEP_CHUNK_SIZE must be usize",
            )?,
            max_key_bytes: required_byte_usize("ULTRA_KV_MAX_KEY_BYTES")?,
            max_value_bytes: required_byte_usize("ULTRA_KV_MAX_VALUE_BYTES")?,
            max_ttl_ms: required_env_parse(
                "ULTRA_KV_MAX_TTL_MS",
                "ULTRA_KV_MAX_TTL_MS must be u64",
            )?,
            tcp_max_connections: required_env_parse(
                "ULTRA_KV_TCP_MAX_CONNECTIONS",
                "ULTRA_KV_TCP_MAX_CONNECTIONS must be usize",
            )?,
            tcp_max_frame_bytes: required_byte_usize("ULTRA_KV_TCP_MAX_FRAME_BYTES")?,
            tcp_idle_timeout_ms: required_env_parse(
                "ULTRA_KV_TCP_IDLE_TIMEOUT_MS",
                "ULTRA_KV_TCP_IDLE_TIMEOUT_MS must be u64",
            )?,
            tcp_io_timeout_ms: required_env_parse(
                "ULTRA_KV_TCP_IO_TIMEOUT_MS",
                "ULTRA_KV_TCP_IO_TIMEOUT_MS must be u64",
            )?,
            shutdown_grace_ms: required_env_parse(
                "ULTRA_KV_SHUTDOWN_GRACE_MS",
                "ULTRA_KV_SHUTDOWN_GRACE_MS must be u64",
            )?,
            tcp_v2_pipeline_max_ops: required_env_parse_with_alias(
                "ULTRA_KV_TCP_V2_PIPELINE_MAX_OPS",
                "ULTRA_KV_TCP_V1_PIPELINE_MAX_OPS",
                "ULTRA_KV_TCP_V2_PIPELINE_MAX_OPS must be usize",
            )?,
            tcp_v2_pipeline_max_bytes: required_byte_usize_with_alias(
                "ULTRA_KV_TCP_V2_PIPELINE_MAX_BYTES",
                "ULTRA_KV_TCP_V1_PIPELINE_MAX_BYTES",
            )?,
            tcp_v2_pipeline_max_micros: required_env_parse_with_alias(
                "ULTRA_KV_TCP_V2_PIPELINE_MAX_MICROS",
                "ULTRA_KV_TCP_V1_PIPELINE_MAX_MICROS",
                "ULTRA_KV_TCP_V2_PIPELINE_MAX_MICROS must be u64",
            )?,
            tcp_busy_poll_micros: required_env_parse(
                "ULTRA_KV_TCP_BUSY_POLL_MICROS",
                "ULTRA_KV_TCP_BUSY_POLL_MICROS must be u64",
            )?,
            cache_max_entries: required_entry_limit("ULTRA_KV_CACHE_MAX_ENTRIES")?,
            cache_memory_limit_bytes: detect_memory_capacity(memory_limit, memory_reserve_bytes)?
                .limit_bytes,
            metrics_enabled: optional_bool("ULTRA_KV_METRICS_ENABLED", false)?,
            rust_log: env::var("RUST_LOG").unwrap_or_else(|_| "info".to_string()),
        };
        config.validate()?;
        Ok(config)
    }

    pub fn engine_config(&self) -> LocalRamEngineConfig {
        LocalRamEngineConfig {
            max_key_bytes: self.max_key_bytes,
            max_value_bytes: self.max_value_bytes,
            max_ttl_ms: self.max_ttl_ms,
            max_entries: self.cache_max_entries,
            max_memory_bytes: self.cache_memory_limit_bytes,
            metrics_enabled: self.metrics_enabled,
        }
    }

    pub fn validate(&self) -> KvResult<()> {
        self.bind_addr
            .parse::<SocketAddr>()
            .map_err(|_| KvError::InvalidConfig("HOT endpoint must be a socket address"))?;
        self.engine_config().validate()?;
        if self.ttl_sweep_interval_ms == 0 || self.ttl_sweep_chunk_size == 0 {
            return Err(KvError::InvalidConfig(
                "HOT sweep interval and chunk size must be greater than zero",
            ));
        }
        if self.tcp_max_connections == 0
            || self.tcp_idle_timeout_ms == 0
            || self.tcp_io_timeout_ms == 0
            || self.shutdown_grace_ms == 0
        {
            return Err(KvError::InvalidConfig(
                "HOT TCP limits and timeouts must be greater than zero",
            ));
        }
        if self.tcp_v2_pipeline_max_ops == 0
            || self.tcp_v2_pipeline_max_bytes == 0
            || self.tcp_v2_pipeline_max_micros == 0
        {
            return Err(KvError::InvalidConfig(
                "HOT v2 pipeline limits must be greater than zero",
            ));
        }
        validate_v2_pipeline_limits(
            self.tcp_max_frame_bytes,
            self.tcp_io_timeout_ms,
            self.tcp_v2_pipeline_max_ops,
            self.tcp_v2_pipeline_max_bytes,
            self.tcp_v2_pipeline_max_micros,
        )?;
        validate_tcp_busy_poll(self.tcp_busy_poll_micros)?;
        if self.tcp_max_frame_bytes == 0 || self.tcp_max_frame_bytes > MAX_PROTOCOL_FRAME_BYTES {
            return Err(KvError::InvalidConfig(
                "HOT TCP frame size exceeds protocol bounds",
            ));
        }
        validate_v2_request_sizes(
            self.tcp_max_frame_bytes,
            self.max_key_bytes,
            self.max_value_bytes,
        )?;
        if self.rust_log.trim().is_empty() {
            return Err(KvError::InvalidConfig("rust_log must not be empty"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub bind_addr: String,
    pub data_path: PathBuf,
    pub ttl_sweep_interval_ms: u64,
    pub ttl_sweep_chunk_size: usize,
    pub max_key_bytes: usize,
    pub max_value_bytes: usize,
    pub max_ttl_ms: u64,
    pub tcp_max_connections: usize,
    pub tcp_max_frame_bytes: usize,
    pub tcp_idle_timeout_ms: u64,
    pub tcp_io_timeout_ms: u64,
    pub shutdown_grace_ms: u64,
    pub tcp_v2_pipeline_max_ops: usize,
    pub tcp_v2_pipeline_max_bytes: usize,
    pub tcp_v2_pipeline_max_micros: u64,
    pub tcp_busy_poll_micros: u64,
    pub cache_max_entries: usize,
    pub cache_memory_limit_bytes: u64,
    pub cache_eviction_batch_size: usize,
    pub cache_eviction_sample_size: usize,
    pub cache_promotion_read_threshold: u32,
    pub warm_pipeline: WarmPipelineConfig,
    pub bitcask_write_backend: BitcaskWriteBackend,
    pub bitcask_max_segment_bytes: u64,
    pub bitcask_compaction_min_stale_ratio: f64,
    pub bitcask_compaction_min_stale_bytes: u64,
    pub bitcask_compaction_check_interval_ms: u64,
    pub bitcask_wal_sync_every_n_writes: u64,
    pub bitcask_wal_sync_max_interval_ms: u64,
    pub bitcask_read_buffer_count: usize,
    pub bitcask_read_buffer_bytes: usize,
    pub bitcask_read_buffer_alignment: usize,
    pub bitcask_read_buffer_acquire_timeout_ms: u64,
    pub metrics_enabled: bool,
    pub rust_log: String,
}

impl ServerConfig {
    pub fn from_env() -> KvResult<Self> {
        Self::from_env_with_paths(
            "ULTRA_KV_BIND_ADDR",
            "ULTRA_KV_DATA_DIR",
            "ULTRA_KV_DATA_FILE",
        )
    }

    pub fn from_env_for_target(
        target: crate::shared::engine_target::EngineTarget,
    ) -> KvResult<Self> {
        let (endpoint_name, data_dir_name) = match target {
            crate::shared::engine_target::EngineTarget::Warm => {
                ("ULTRA_KV_WARM_ENDPOINT", "ULTRA_KV_WARM_DATA_DIR")
            }
            crate::shared::engine_target::EngineTarget::Cold => {
                ("ULTRA_KV_COLD_ENDPOINT", "ULTRA_KV_COLD_DATA_DIR")
            }
            crate::shared::engine_target::EngineTarget::Persistent => (
                "ULTRA_KV_PERSISTENT_ENDPOINT",
                "ULTRA_KV_PERSISTENT_DATA_DIR",
            ),
            crate::shared::engine_target::EngineTarget::Hot
            | crate::shared::engine_target::EngineTarget::SharedNothing => {
                return Err(KvError::InvalidConfig(
                    "RAM-only targets do not use ServerConfig disk paths",
                ));
            }
        };
        Self::from_env_with_paths(endpoint_name, data_dir_name, "ULTRA_KV_DATA_FILE")
    }

    fn from_env_with_paths(
        endpoint_name: &'static str,
        data_dir_name: &'static str,
        data_file_name: &'static str,
    ) -> KvResult<Self> {
        load_dotenv()?;

        let bind_addr = env::var(endpoint_name)
            .map_err(|_| KvError::Message(format!("{endpoint_name} is required")))?;
        bind_addr
            .parse::<SocketAddr>()
            .map_err(|_| KvError::Message(format!("{endpoint_name} must be a socket address")))?;
        let data_dir = env::var(data_dir_name)
            .map_err(|_| KvError::Message(format!("{data_dir_name} is required")))?;
        let data_file = env::var(data_file_name)
            .map_err(|_| KvError::Message(format!("{data_file_name} is required")))?;
        if data_dir.trim().is_empty() {
            return Err(KvError::InvalidConfig(
                "ULTRA_KV_DATA_DIR must not be empty",
            ));
        }
        if data_file.trim().is_empty() {
            return Err(KvError::InvalidConfig(
                "ULTRA_KV_DATA_FILE must not be empty",
            ));
        }

        let ttl_sweep_interval_ms = env::var("ULTRA_KV_SWEEP_INTERVAL_MS")
            .map_err(|_| KvError::InvalidConfig("ULTRA_KV_SWEEP_INTERVAL_MS is required"))?
            .parse::<u64>()
            .map_err(|_| KvError::InvalidConfig("ULTRA_KV_SWEEP_INTERVAL_MS must be u64"))?;
        if ttl_sweep_interval_ms == 0 {
            return Err(KvError::InvalidConfig(
                "ULTRA_KV_SWEEP_INTERVAL_MS must be > 0",
            ));
        }

        let ttl_sweep_chunk_size = env::var("ULTRA_KV_SWEEP_CHUNK_SIZE")
            .map_err(|_| KvError::InvalidConfig("ULTRA_KV_SWEEP_CHUNK_SIZE is required"))?
            .parse::<usize>()
            .map_err(|_| KvError::InvalidConfig("ULTRA_KV_SWEEP_CHUNK_SIZE must be usize"))?;
        if ttl_sweep_chunk_size == 0 {
            return Err(KvError::InvalidConfig(
                "ULTRA_KV_SWEEP_CHUNK_SIZE must be > 0",
            ));
        }

        let max_key_bytes = required_byte_usize("ULTRA_KV_MAX_KEY_BYTES")?;
        if max_key_bytes == 0 {
            return Err(KvError::InvalidConfig("ULTRA_KV_MAX_KEY_BYTES must be > 0"));
        }
        let max_value_bytes = required_byte_usize("ULTRA_KV_MAX_VALUE_BYTES")?;
        if max_value_bytes == 0 {
            return Err(KvError::InvalidConfig(
                "ULTRA_KV_MAX_VALUE_BYTES must be > 0",
            ));
        }
        let max_ttl_ms = env::var("ULTRA_KV_MAX_TTL_MS")
            .map_err(|_| KvError::InvalidConfig("ULTRA_KV_MAX_TTL_MS is required"))?
            .parse::<u64>()
            .map_err(|_| KvError::InvalidConfig("ULTRA_KV_MAX_TTL_MS must be u64"))?;
        if max_ttl_ms == 0 {
            return Err(KvError::InvalidConfig("ULTRA_KV_MAX_TTL_MS must be > 0"));
        }
        let tcp_max_connections = env::var("ULTRA_KV_TCP_MAX_CONNECTIONS")
            .map_err(|_| KvError::InvalidConfig("ULTRA_KV_TCP_MAX_CONNECTIONS is required"))?
            .parse::<usize>()
            .map_err(|_| KvError::InvalidConfig("ULTRA_KV_TCP_MAX_CONNECTIONS must be usize"))?;
        if tcp_max_connections == 0 {
            return Err(KvError::InvalidConfig(
                "ULTRA_KV_TCP_MAX_CONNECTIONS must be > 0",
            ));
        }
        let tcp_max_frame_bytes = required_byte_usize("ULTRA_KV_TCP_MAX_FRAME_BYTES")?;
        if tcp_max_frame_bytes == 0 {
            return Err(KvError::InvalidConfig(
                "ULTRA_KV_TCP_MAX_FRAME_BYTES must be > 0",
            ));
        }
        let tcp_idle_timeout_ms = env::var("ULTRA_KV_TCP_IDLE_TIMEOUT_MS")
            .map_err(|_| KvError::InvalidConfig("ULTRA_KV_TCP_IDLE_TIMEOUT_MS is required"))?
            .parse::<u64>()
            .map_err(|_| KvError::InvalidConfig("ULTRA_KV_TCP_IDLE_TIMEOUT_MS must be u64"))?;
        if tcp_idle_timeout_ms == 0 {
            return Err(KvError::InvalidConfig(
                "ULTRA_KV_TCP_IDLE_TIMEOUT_MS must be > 0",
            ));
        }
        let tcp_io_timeout_ms = env::var("ULTRA_KV_TCP_IO_TIMEOUT_MS")
            .map_err(|_| KvError::InvalidConfig("ULTRA_KV_TCP_IO_TIMEOUT_MS is required"))?
            .parse::<u64>()
            .map_err(|_| KvError::InvalidConfig("ULTRA_KV_TCP_IO_TIMEOUT_MS must be u64"))?;
        if tcp_io_timeout_ms == 0 {
            return Err(KvError::InvalidConfig(
                "ULTRA_KV_TCP_IO_TIMEOUT_MS must be > 0",
            ));
        }
        let shutdown_grace_ms = env::var("ULTRA_KV_SHUTDOWN_GRACE_MS")
            .map_err(|_| KvError::InvalidConfig("ULTRA_KV_SHUTDOWN_GRACE_MS is required"))?
            .parse::<u64>()
            .map_err(|_| KvError::InvalidConfig("ULTRA_KV_SHUTDOWN_GRACE_MS must be u64"))?;
        if shutdown_grace_ms == 0 {
            return Err(KvError::InvalidConfig(
                "ULTRA_KV_SHUTDOWN_GRACE_MS must be > 0",
            ));
        }
        let tcp_v2_pipeline_max_ops = required_env_parse_with_alias(
            "ULTRA_KV_TCP_V2_PIPELINE_MAX_OPS",
            "ULTRA_KV_TCP_V1_PIPELINE_MAX_OPS",
            "ULTRA_KV_TCP_V2_PIPELINE_MAX_OPS must be usize",
        )?;
        let tcp_v2_pipeline_max_bytes = required_byte_usize_with_alias(
            "ULTRA_KV_TCP_V2_PIPELINE_MAX_BYTES",
            "ULTRA_KV_TCP_V1_PIPELINE_MAX_BYTES",
        )?;
        let tcp_v2_pipeline_max_micros = required_env_parse_with_alias(
            "ULTRA_KV_TCP_V2_PIPELINE_MAX_MICROS",
            "ULTRA_KV_TCP_V1_PIPELINE_MAX_MICROS",
            "ULTRA_KV_TCP_V2_PIPELINE_MAX_MICROS must be u64",
        )?;
        let tcp_busy_poll_micros = required_env_parse(
            "ULTRA_KV_TCP_BUSY_POLL_MICROS",
            "ULTRA_KV_TCP_BUSY_POLL_MICROS must be u64",
        )?;
        if tcp_v2_pipeline_max_ops == 0
            || tcp_v2_pipeline_max_bytes == 0
            || tcp_v2_pipeline_max_micros == 0
        {
            return Err(KvError::InvalidConfig(
                "v2 pipeline limits must be greater than zero",
            ));
        }
        validate_tcp_busy_poll(tcp_busy_poll_micros)?;
        let cache_max_entries = required_entry_limit("ULTRA_KV_CACHE_MAX_ENTRIES")?;
        if cache_max_entries == 0 {
            return Err(KvError::InvalidConfig(
                "ULTRA_KV_CACHE_MAX_ENTRIES must be > 0",
            ));
        }
        let memory_limit = parse_memory_limit(&required_env("ULTRA_KV_MEMORY_LIMIT")?)?;
        let memory_reserve_bytes = required_byte_u64("ULTRA_KV_MEMORY_RESERVE")?;
        let cache_memory_limit_bytes =
            detect_memory_capacity(memory_limit, memory_reserve_bytes)?.limit_bytes;
        let cache_eviction_batch_size = env::var("ULTRA_KV_CACHE_EVICTION_BATCH_SIZE")
            .map_err(|_| KvError::InvalidConfig("ULTRA_KV_CACHE_EVICTION_BATCH_SIZE is required"))?
            .parse::<usize>()
            .map_err(|_| {
                KvError::InvalidConfig("ULTRA_KV_CACHE_EVICTION_BATCH_SIZE must be usize")
            })?;
        if cache_eviction_batch_size == 0 {
            return Err(KvError::InvalidConfig(
                "ULTRA_KV_CACHE_EVICTION_BATCH_SIZE must be > 0",
            ));
        }
        let cache_eviction_sample_size = env::var("ULTRA_KV_CACHE_EVICTION_SAMPLE_SIZE")
            .map_err(|_| KvError::InvalidConfig("ULTRA_KV_CACHE_EVICTION_SAMPLE_SIZE is required"))?
            .parse::<usize>()
            .map_err(|_| {
                KvError::InvalidConfig("ULTRA_KV_CACHE_EVICTION_SAMPLE_SIZE must be usize")
            })?;
        if cache_eviction_sample_size == 0 {
            return Err(KvError::InvalidConfig(
                "ULTRA_KV_CACHE_EVICTION_SAMPLE_SIZE must be > 0",
            ));
        }
        let cache_promotion_read_threshold = env::var("ULTRA_KV_CACHE_PROMOTION_READ_THRESHOLD")
            .map_err(|_| {
                KvError::InvalidConfig("ULTRA_KV_CACHE_PROMOTION_READ_THRESHOLD is required")
            })?
            .parse::<u32>()
            .map_err(|_| {
                KvError::InvalidConfig("ULTRA_KV_CACHE_PROMOTION_READ_THRESHOLD must be u32")
            })?;
        if cache_promotion_read_threshold == 0 {
            return Err(KvError::InvalidConfig(
                "ULTRA_KV_CACHE_PROMOTION_READ_THRESHOLD must be > 0",
            ));
        }
        let warm_pipeline = WarmPipelineConfig {
            worker_threads: required_env_parse(
                "ULTRA_KV_WARM_WORKER_THREADS",
                "ULTRA_KV_WARM_WORKER_THREADS must be usize",
            )?,
            queue_capacity: required_env_parse(
                "ULTRA_KV_WARM_QUEUE_CAPACITY",
                "ULTRA_KV_WARM_QUEUE_CAPACITY must be usize",
            )?,
            enqueue_timeout_ms: required_env_parse(
                "ULTRA_KV_WARM_ENQUEUE_TIMEOUT_MS",
                "ULTRA_KV_WARM_ENQUEUE_TIMEOUT_MS must be u64",
            )?,
            persistence_timeout_ms: required_env_parse(
                "ULTRA_KV_WARM_PERSISTENCE_TIMEOUT_MS",
                "ULTRA_KV_WARM_PERSISTENCE_TIMEOUT_MS must be u64",
            )?,
            batch_max_ops: required_env_parse(
                "ULTRA_KV_WAL_BATCH_MAX_OPS",
                "ULTRA_KV_WAL_BATCH_MAX_OPS must be usize",
            )?,
            batch_max_bytes: required_byte_usize("ULTRA_KV_WAL_BATCH_MAX_BYTES")?,
            batch_min_ms: required_env_parse(
                "ULTRA_KV_WAL_BATCH_MIN_MS",
                "ULTRA_KV_WAL_BATCH_MIN_MS must be u64",
            )?,
            batch_max_ms: required_env_parse(
                "ULTRA_KV_WAL_BATCH_MAX_MS",
                "ULTRA_KV_WAL_BATCH_MAX_MS must be u64",
            )?,
            max_retries: required_env_parse(
                "ULTRA_KV_WARM_MAX_RETRIES",
                "ULTRA_KV_WARM_MAX_RETRIES must be usize",
            )?,
            retry_base_ms: required_env_parse(
                "ULTRA_KV_WARM_RETRY_BASE_MS",
                "ULTRA_KV_WARM_RETRY_BASE_MS must be u64",
            )?,
            retry_max_ms: required_env_parse(
                "ULTRA_KV_WARM_RETRY_MAX_MS",
                "ULTRA_KV_WARM_RETRY_MAX_MS must be u64",
            )?,
        };
        let direct_io = DirectIoConfig {
            queue_depth: required_env_parse(
                "ULTRA_KV_IO_URING_QUEUE_DEPTH",
                "ULTRA_KV_IO_URING_QUEUE_DEPTH must be u32",
            )?,
            alignment: required_byte_usize("ULTRA_KV_DIRECT_IO_ALIGNMENT")?,
            buffer_count: required_env_parse(
                "ULTRA_KV_DIRECT_IO_BUFFER_COUNT",
                "ULTRA_KV_DIRECT_IO_BUFFER_COUNT must be usize",
            )?,
            buffer_bytes: required_byte_usize("ULTRA_KV_DIRECT_IO_BUFFER_BYTES")?,
            max_eagain_retries: required_env_parse(
                "ULTRA_KV_IO_URING_EAGAIN_RETRIES",
                "ULTRA_KV_IO_URING_EAGAIN_RETRIES must be usize",
            )?,
            fallback: DirectIoFallbackPolicy::parse(
                &env::var("ULTRA_KV_DIRECT_IO_FALLBACK").map_err(|_| {
                    KvError::InvalidConfig("ULTRA_KV_DIRECT_IO_FALLBACK is required")
                })?,
            )?,
        }
        .validate(warm_pipeline.batch_max_bytes)?;
        let allow_buffered_storage: bool = required_env_parse(
            "ULTRA_KV_ALLOW_BUFFERED_STORAGE",
            "ULTRA_KV_ALLOW_BUFFERED_STORAGE must be true or false",
        )?;
        if !allow_buffered_storage && direct_io.fallback != DirectIoFallbackPolicy::Deny {
            return Err(KvError::InvalidConfig(
                "buffered storage fallback requires ULTRA_KV_ALLOW_BUFFERED_STORAGE=true",
            ));
        }
        let bitcask_write_backend = match env::var("ULTRA_KV_WARM_STORAGE_BACKEND")
            .map_err(|_| KvError::InvalidConfig("ULTRA_KV_WARM_STORAGE_BACKEND is required"))?
            .as_str()
        {
            "posix" if allow_buffered_storage => BitcaskWriteBackend::Posix,
            "posix" => {
                return Err(KvError::InvalidConfig(
                    "POSIX buffered storage requires ULTRA_KV_ALLOW_BUFFERED_STORAGE=true",
                ));
            }
            "io_uring" => BitcaskWriteBackend::IoUring(direct_io),
            _ => {
                return Err(KvError::InvalidConfig(
                    "ULTRA_KV_WARM_STORAGE_BACKEND must be posix or io_uring",
                ));
            }
        };
        let bitcask_max_segment_bytes = required_byte_u64("ULTRA_KV_SEGMENT_MAX_BYTES")?;
        let bitcask_compaction_min_stale_ratio = env::var("ULTRA_KV_COMPACTION_MIN_STALE_RATIO")
            .map_err(|_| KvError::InvalidConfig("ULTRA_KV_COMPACTION_MIN_STALE_RATIO is required"))?
            .parse::<f64>()
            .map_err(|_| {
                KvError::InvalidConfig("ULTRA_KV_COMPACTION_MIN_STALE_RATIO must be f64")
            })?;
        if !(0.0..=1.0).contains(&bitcask_compaction_min_stale_ratio) {
            return Err(KvError::InvalidConfig(
                "ULTRA_KV_COMPACTION_MIN_STALE_RATIO must be within [0, 1]",
            ));
        }
        let bitcask_compaction_min_stale_bytes =
            required_byte_u64("ULTRA_KV_COMPACTION_MIN_STALE_BYTES")?;
        let bitcask_compaction_check_interval_ms = required_env_parse(
            "ULTRA_KV_COMPACTION_CHECK_INTERVAL_MS",
            "ULTRA_KV_COMPACTION_CHECK_INTERVAL_MS must be u64",
        )?;
        let bitcask_wal_sync_every_n_writes = env::var("ULTRA_KV_WAL_SYNC_EVERY_N_WRITES")
            .map_err(|_| KvError::InvalidConfig("ULTRA_KV_WAL_SYNC_EVERY_N_WRITES is required"))?
            .parse::<u64>()
            .map_err(|_| KvError::InvalidConfig("ULTRA_KV_WAL_SYNC_EVERY_N_WRITES must be u64"))?;
        if bitcask_wal_sync_every_n_writes == 0 {
            return Err(KvError::InvalidConfig(
                "ULTRA_KV_WAL_SYNC_EVERY_N_WRITES must be > 0",
            ));
        }
        let bitcask_wal_sync_max_interval_ms = env::var("ULTRA_KV_WAL_SYNC_MAX_INTERVAL_MS")
            .map_err(|_| KvError::InvalidConfig("ULTRA_KV_WAL_SYNC_MAX_INTERVAL_MS is required"))?
            .parse::<u64>()
            .map_err(|_| KvError::InvalidConfig("ULTRA_KV_WAL_SYNC_MAX_INTERVAL_MS must be u64"))?;
        if bitcask_wal_sync_max_interval_ms == 0 {
            return Err(KvError::InvalidConfig(
                "ULTRA_KV_WAL_SYNC_MAX_INTERVAL_MS must be > 0",
            ));
        }
        let bitcask_read_buffer_count = required_env_parse(
            "ULTRA_KV_BITCASK_READ_BUFFER_COUNT",
            "ULTRA_KV_BITCASK_READ_BUFFER_COUNT must be usize",
        )?;
        let bitcask_read_buffer_bytes = required_byte_usize("ULTRA_KV_BITCASK_READ_BUFFER_BYTES")?;
        let bitcask_read_buffer_acquire_timeout_ms = required_env_parse(
            "ULTRA_KV_BITCASK_READ_BUFFER_ACQUIRE_TIMEOUT_MS",
            "ULTRA_KV_BITCASK_READ_BUFFER_ACQUIRE_TIMEOUT_MS must be u64",
        )?;
        let metrics_enabled = optional_bool("ULTRA_KV_METRICS_ENABLED", false)?;
        let rust_log = env::var("RUST_LOG").unwrap_or_else(|_| "info".to_string());

        let config = Self {
            bind_addr,
            data_path: PathBuf::from(data_dir).join(data_file),
            ttl_sweep_interval_ms,
            ttl_sweep_chunk_size,
            max_key_bytes,
            max_value_bytes,
            max_ttl_ms,
            tcp_max_connections,
            tcp_max_frame_bytes,
            tcp_idle_timeout_ms,
            tcp_io_timeout_ms,
            shutdown_grace_ms,
            tcp_v2_pipeline_max_ops,
            tcp_v2_pipeline_max_bytes,
            tcp_v2_pipeline_max_micros,
            tcp_busy_poll_micros,
            cache_max_entries,
            cache_memory_limit_bytes,
            cache_eviction_batch_size,
            cache_eviction_sample_size,
            cache_promotion_read_threshold,
            warm_pipeline,
            bitcask_write_backend,
            bitcask_max_segment_bytes,
            bitcask_compaction_min_stale_ratio,
            bitcask_compaction_min_stale_bytes,
            bitcask_compaction_check_interval_ms,
            bitcask_wal_sync_every_n_writes,
            bitcask_wal_sync_max_interval_ms,
            bitcask_read_buffer_count,
            bitcask_read_buffer_bytes,
            bitcask_read_buffer_alignment: direct_io.alignment,
            bitcask_read_buffer_acquire_timeout_ms,
            metrics_enabled,
            rust_log,
        };
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> KvResult<()> {
        self.bind_addr
            .parse::<SocketAddr>()
            .map_err(|_| KvError::InvalidConfig("bind_addr must be a socket address"))?;
        if self.data_path.as_os_str().is_empty() {
            return Err(KvError::InvalidConfig("data_path must not be empty"));
        }
        if self.ttl_sweep_interval_ms == 0 {
            return Err(KvError::InvalidConfig("ttl_sweep_interval_ms must be > 0"));
        }
        if self.ttl_sweep_chunk_size == 0 {
            return Err(KvError::InvalidConfig("ttl_sweep_chunk_size must be > 0"));
        }
        if self.max_key_bytes == 0 || self.max_value_bytes == 0 || self.max_ttl_ms == 0 {
            return Err(KvError::InvalidConfig("request limits must all be > 0"));
        }
        if self.tcp_max_connections == 0 {
            return Err(KvError::InvalidConfig("tcp_max_connections must be > 0"));
        }
        if self.tcp_max_frame_bytes == 0 || self.tcp_max_frame_bytes > MAX_PROTOCOL_FRAME_BYTES {
            return Err(KvError::InvalidConfig(
                "tcp_max_frame_bytes exceeds protocol bounds",
            ));
        }
        validate_v2_request_sizes(
            self.tcp_max_frame_bytes,
            self.max_key_bytes,
            self.max_value_bytes,
        )?;
        if self.tcp_idle_timeout_ms == 0
            || self.tcp_io_timeout_ms == 0
            || self.shutdown_grace_ms == 0
        {
            return Err(KvError::InvalidConfig(
                "tcp timeouts and shutdown grace must all be > 0",
            ));
        }
        validate_v2_pipeline_limits(
            self.tcp_max_frame_bytes,
            self.tcp_io_timeout_ms,
            self.tcp_v2_pipeline_max_ops,
            self.tcp_v2_pipeline_max_bytes,
            self.tcp_v2_pipeline_max_micros,
        )?;
        validate_tcp_busy_poll(self.tcp_busy_poll_micros)?;
        if self.cache_max_entries == 0
            || self.cache_memory_limit_bytes == 0
            || self.cache_eviction_batch_size == 0
            || self.cache_eviction_sample_size == 0
            || self.cache_promotion_read_threshold == 0
        {
            return Err(KvError::InvalidConfig("cache controls must all be > 0"));
        }
        self.warm_pipeline
            .validate(self.max_key_bytes, self.max_value_bytes)?;
        if let BitcaskWriteBackend::IoUring(config) = self.bitcask_write_backend {
            config.validate(self.warm_pipeline.batch_max_bytes)?;
        }
        if self.bitcask_max_segment_bytes == 0
            || self.bitcask_compaction_check_interval_ms == 0
            || self.bitcask_wal_sync_every_n_writes == 0
            || self.bitcask_wal_sync_max_interval_ms == 0
            || self.bitcask_read_buffer_count == 0
            || self.bitcask_read_buffer_bytes == 0
            || self.bitcask_read_buffer_acquire_timeout_ms == 0
        {
            return Err(KvError::InvalidConfig(
                "bitcask size, read, compaction and sync controls must all be > 0",
            ));
        }
        if self.bitcask_compaction_check_interval_ms > 60_000
            || self.bitcask_read_buffer_acquire_timeout_ms > 60_000
        {
            return Err(KvError::InvalidConfig(
                "bitcask read and compaction intervals must not exceed 60000 ms",
            ));
        }
        if !(0.0..=1.0).contains(&self.bitcask_compaction_min_stale_ratio) {
            return Err(KvError::InvalidConfig(
                "compaction stale ratio must be within [0, 1]",
            ));
        }
        BitcaskOptions {
            max_segment_bytes: self.bitcask_max_segment_bytes,
            compaction_min_stale_ratio: self.bitcask_compaction_min_stale_ratio,
            compaction_min_stale_bytes: self.bitcask_compaction_min_stale_bytes,
            wal_sync_every_n_writes: self.bitcask_wal_sync_every_n_writes,
            wal_sync_max_interval_ms: self.bitcask_wal_sync_max_interval_ms,
            max_key_bytes: self.max_key_bytes,
            max_value_bytes: self.max_value_bytes,
            read_buffer_count: self.bitcask_read_buffer_count,
            read_buffer_bytes: self.bitcask_read_buffer_bytes,
            read_buffer_alignment: self.bitcask_read_buffer_alignment,
            read_buffer_acquire_timeout_ms: self.bitcask_read_buffer_acquire_timeout_ms,
        }
        .validate()?;
        if self.rust_log.trim().is_empty() {
            return Err(KvError::InvalidConfig("rust_log must not be empty"));
        }
        Ok(())
    }
}

fn required_env_parse<T>(name: &'static str, invalid_message: &'static str) -> KvResult<T>
where
    T: std::str::FromStr,
{
    env::var(name)
        .map_err(|_| KvError::Message(format!("{name} is required")))?
        .parse::<T>()
        .map_err(|_| KvError::InvalidConfig(invalid_message))
}

fn required_env_parse_with_alias<T>(
    name: &'static str,
    legacy_name: &'static str,
    invalid_message: &'static str,
) -> KvResult<T>
where
    T: std::str::FromStr,
{
    required_env_with_alias(name, legacy_name)?
        .parse::<T>()
        .map_err(|_| KvError::InvalidConfig(invalid_message))
}

fn required_env(name: &'static str) -> KvResult<String> {
    env::var(name).map_err(|_| KvError::InvalidConfig(name))
}

fn required_byte_u64(name: &'static str) -> KvResult<u64> {
    parse_byte_size(&required_env(name)?)
}

fn required_byte_usize(name: &'static str) -> KvResult<usize> {
    usize::try_from(required_byte_u64(name)?)
        .map_err(|_| KvError::InvalidConfig("byte size exceeds platform usize"))
}

fn required_byte_usize_with_alias(
    name: &'static str,
    legacy_name: &'static str,
) -> KvResult<usize> {
    usize::try_from(parse_byte_size(&required_env_with_alias(
        name,
        legacy_name,
    )?)?)
    .map_err(|_| KvError::InvalidConfig("byte size exceeds platform usize"))
}

fn required_env_with_alias(name: &'static str, legacy_name: &'static str) -> KvResult<String> {
    match env::var(name) {
        Ok(value) => Ok(value),
        Err(env::VarError::NotPresent) => {
            env::var(legacy_name).map_err(|_| KvError::Message(format!("{name} is required")))
        }
        Err(env::VarError::NotUnicode(_)) => {
            Err(KvError::Message(format!("{name} must contain valid UTF-8")))
        }
    }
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

fn optional_bool(name: &'static str, default: bool) -> KvResult<bool> {
    match env::var(name) {
        Ok(value) => value
            .parse::<bool>()
            .map_err(|_| KvError::InvalidConfig("observability flags must be true or false")),
        Err(env::VarError::NotPresent) => Ok(default),
        Err(env::VarError::NotUnicode(_)) => Err(KvError::InvalidConfig(
            "observability flags must contain valid UTF-8",
        )),
    }
}

fn validate_v2_pipeline_limits(
    max_frame_bytes: usize,
    io_timeout_ms: u64,
    max_ops: usize,
    max_bytes: usize,
    max_micros: u64,
) -> KvResult<()> {
    if max_ops == 0 || max_ops > V2_MAX_PIPELINE_OPS {
        return Err(KvError::InvalidConfig(
            "v2 pipeline operation limit is outside protocol bounds",
        ));
    }
    if max_bytes < max_frame_bytes || max_bytes > V2_MAX_PIPELINE_BYTES {
        return Err(KvError::InvalidConfig(
            "v2 pipeline byte limit is outside protocol bounds",
        ));
    }
    if max_micros == 0 || max_micros > io_timeout_ms.saturating_mul(1_000) {
        return Err(KvError::InvalidConfig(
            "v2 pipeline time limit must fit inside the TCP I/O timeout",
        ));
    }
    Ok(())
}

fn validate_v2_request_sizes(
    max_frame_bytes: usize,
    max_key_bytes: usize,
    max_value_bytes: usize,
) -> KvResult<()> {
    let maximum_set_frame = V2_DIRECT_REQUEST_HEADER_BYTES
        .checked_add(V2_SET_PREFIX_BYTES)
        .and_then(|bytes| bytes.checked_add(max_key_bytes))
        .and_then(|bytes| bytes.checked_add(max_value_bytes))
        .ok_or(KvError::InvalidConfig(
            "native v2 request limits overflow usize",
        ))?;
    if maximum_set_frame > max_frame_bytes {
        return Err(KvError::InvalidConfig(
            "key/value limits must fit together inside one native v2 SET frame",
        ));
    }
    Ok(())
}

fn validate_tcp_busy_poll(micros: u64) -> KvResult<()> {
    if micros > TCP_BUSY_POLL_MAX_MICROS {
        return Err(KvError::InvalidConfig(
            "TCP busy-poll duration must not exceed 1000000 microseconds",
        ));
    }
    #[cfg(not(target_os = "linux"))]
    if micros != 0 {
        return Err(KvError::InvalidConfig(
            "TCP busy polling is supported only on Linux",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]

    use std::env;

    use super::{
        HotServerConfig, RuntimeEngine, RuntimeEventInterval, RuntimeGlobalQueueInterval,
        RuntimeWorkerAffinity, RuntimeWorkerThreads, TCP_BUSY_POLL_MAX_MICROS,
    };
    use crate::infrastructure::protocol::{
        MAX_PROTOCOL_FRAME_BYTES, V2_MAX_PIPELINE_BYTES, V2_MAX_PIPELINE_OPS,
    };

    fn hot_config() -> HotServerConfig {
        HotServerConfig {
            bind_addr: "127.0.0.1:0".to_string(),
            ttl_sweep_interval_ms: 250,
            ttl_sweep_chunk_size: 64,
            max_key_bytes: 64,
            max_value_bytes: 1_024,
            max_ttl_ms: 60_000,
            tcp_max_connections: 128,
            tcp_max_frame_bytes: 8 * 1024,
            tcp_idle_timeout_ms: 5_000,
            tcp_io_timeout_ms: 5_000,
            shutdown_grace_ms: 5_000,
            tcp_v2_pipeline_max_ops: 64,
            tcp_v2_pipeline_max_bytes: 16 * 1024 * 1024,
            tcp_v2_pipeline_max_micros: 1_000,
            tcp_busy_poll_micros: 0,
            cache_max_entries: 1_024,
            cache_memory_limit_bytes: 1024 * 1024,
            metrics_enabled: false,
            rust_log: "info".to_string(),
        }
    }

    #[test]
    fn runtime_engine_selection_is_explicit_and_total() {
        assert_eq!(
            RuntimeEngine::parse(" SHARED_NOTHING ").expect("shared-nothing engine"),
            RuntimeEngine::SharedNothing
        );
        assert_eq!(
            RuntimeEngine::parse("hot").expect("HOT engine"),
            RuntimeEngine::Hot
        );
        assert_eq!(
            RuntimeEngine::parse("warm").expect("WARM engine"),
            RuntimeEngine::Warm
        );
        assert_eq!(
            RuntimeEngine::parse("cold").expect("COLD engine"),
            RuntimeEngine::Cold
        );
        assert_eq!(
            RuntimeEngine::parse("persistent").expect("PERSISTENT engine"),
            RuntimeEngine::Persistent
        );
        assert_eq!(
            RuntimeEngine::parse("gateway").expect("gateway runtime"),
            RuntimeEngine::Gateway
        );
        assert_eq!(
            RuntimeEngine::parse("all").expect("all engines runtime"),
            RuntimeEngine::All
        );
        assert!(RuntimeEngine::parse("dashmap").is_err());
        assert!(RuntimeEngine::parse("bitcask").is_err());
        assert!(RuntimeEngine::parse("hot_dashmap").is_err());
        assert!(RuntimeEngine::parse("").is_err());
        assert!(RuntimeEngine::parse("automatic").is_err());
    }

    #[test]
    fn runtime_engine_defaults_to_hot_when_the_selector_is_absent() {
        assert_eq!(
            RuntimeEngine::from_env_value(Err(env::VarError::NotPresent))
                .expect("missing selector must default to HOT"),
            RuntimeEngine::Hot
        );
    }

    #[cfg(unix)]
    #[test]
    fn runtime_engine_rejects_a_non_utf8_selector() {
        use std::ffi::OsString;
        use std::os::unix::ffi::OsStringExt;

        assert!(matches!(
            RuntimeEngine::from_env_value(Err(env::VarError::NotUnicode(OsString::from_vec(
                vec![0xff]
            )))),
            Err(crate::shared::error::KvError::InvalidConfig(
                "ULTRA_KV_ENGINE must be valid UTF-8"
            ))
        ));
    }

    #[test]
    fn runtime_worker_selection_is_explicit_bounded_and_resolvable() {
        assert!(matches!(
            RuntimeWorkerThreads::from_env_value(Err(env::VarError::NotPresent)),
            Err(crate::shared::error::KvError::Message(message))
                if message == "ULTRA_KV_RUNTIME_WORKER_THREADS is required"
        ));
        assert_eq!(
            RuntimeWorkerThreads::parse(" auto ").expect("automatic physical workers"),
            RuntimeWorkerThreads::Auto
        );
        assert_eq!(
            RuntimeWorkerThreads::parse("logical").expect("logical workers"),
            RuntimeWorkerThreads::Logical
        );
        assert_eq!(
            RuntimeWorkerThreads::parse("4").expect("four workers"),
            RuntimeWorkerThreads::Exact(4)
        );
        assert!(RuntimeWorkerThreads::parse("0").is_err());
        assert!(RuntimeWorkerThreads::parse("1025").is_err());
        assert!(RuntimeWorkerThreads::parse("physical").is_err());
        assert!(RuntimeWorkerThreads::Auto.resolve() > 0);
        assert!(RuntimeWorkerThreads::Logical.resolve() > 0);
        assert_eq!(RuntimeWorkerThreads::Exact(4).resolve(), 4);
        assert_eq!(
            RuntimeGlobalQueueInterval::parse(" auto ").expect("automatic interval"),
            RuntimeGlobalQueueInterval::Auto
        );
        assert_eq!(
            RuntimeGlobalQueueInterval::parse("61").expect("exact interval"),
            RuntimeGlobalQueueInterval::Exact(61)
        );
        assert!(RuntimeGlobalQueueInterval::parse("0").is_err());
        assert!(RuntimeGlobalQueueInterval::parse("invalid").is_err());
        assert_eq!(
            RuntimeEventInterval::parse(" auto ").expect("automatic event interval"),
            RuntimeEventInterval::Auto
        );
        assert_eq!(
            RuntimeEventInterval::parse("61").expect("exact event interval"),
            RuntimeEventInterval::Exact(61)
        );
        assert!(RuntimeEventInterval::parse("0").is_err());
        assert!(RuntimeEventInterval::parse("invalid").is_err());
    }

    #[test]
    fn runtime_worker_affinity_is_explicit_and_cgroup_bounded() {
        assert!(matches!(
            RuntimeWorkerAffinity::from_env_value(
                "ULTRA_KV_RUNTIME_WORKER_AFFINITY",
                Err(env::VarError::NotPresent),
            ),
            Err(crate::shared::error::KvError::Message(message))
                if message == "ULTRA_KV_RUNTIME_WORKER_AFFINITY is required"
        ));
        assert_eq!(
            RuntimeWorkerAffinity::parse(" none ").expect("disabled affinity"),
            RuntimeWorkerAffinity::None
        );
        assert_eq!(
            RuntimeWorkerAffinity::parse("physical").expect("physical affinity"),
            RuntimeWorkerAffinity::Physical
        );
        assert_eq!(
            RuntimeWorkerAffinity::parse("logical").expect("logical affinity"),
            RuntimeWorkerAffinity::Logical
        );
        assert_eq!(
            RuntimeWorkerAffinity::parse("0,2-3").expect("explicit affinity"),
            RuntimeWorkerAffinity::Explicit(vec![0, 2, 3])
        );
        assert!(RuntimeWorkerAffinity::parse("").is_err());
        assert!(RuntimeWorkerAffinity::parse("invalid").is_err());
        assert!(RuntimeWorkerAffinity::None.resolve(1).is_ok());
        assert!(RuntimeWorkerAffinity::None.resolve(0).is_err());

        let logical = RuntimeWorkerAffinity::Logical
            .resolve(1)
            .expect("one allowed logical CPU");
        assert_eq!(logical.len(), 1);
        let outside = libc::CPU_SETSIZE as usize - 1;
        if !logical.contains(&outside) {
            assert!(
                RuntimeWorkerAffinity::Explicit(vec![outside])
                    .resolve(1)
                    .is_err()
            );
        }
    }

    #[test]
    fn hot_server_config_accepts_valid_ram_only_settings() {
        let config = hot_config();
        config.validate().expect("valid HOT config");
        let engine = config.engine_config();
        assert_eq!(engine.max_key_bytes, config.max_key_bytes);
        assert_eq!(engine.max_value_bytes, config.max_value_bytes);
        assert_eq!(engine.max_ttl_ms, config.max_ttl_ms);
        assert_eq!(engine.max_entries, config.cache_max_entries);
        assert_eq!(engine.max_memory_bytes, config.cache_memory_limit_bytes);
        assert_eq!(engine.metrics_enabled, config.metrics_enabled);
    }

    #[test]
    fn hot_server_config_rejects_every_runtime_boundary() {
        let valid = hot_config();
        let mut invalid = valid.clone();
        invalid.bind_addr = "not-an-address".to_string();
        assert!(invalid.validate().is_err());

        for invalid in [
            HotServerConfig {
                max_key_bytes: 0,
                ..valid.clone()
            },
            HotServerConfig {
                ttl_sweep_interval_ms: 0,
                ..valid.clone()
            },
            HotServerConfig {
                ttl_sweep_chunk_size: 0,
                ..valid.clone()
            },
            HotServerConfig {
                tcp_max_connections: 0,
                ..valid.clone()
            },
            HotServerConfig {
                tcp_idle_timeout_ms: 0,
                ..valid.clone()
            },
            HotServerConfig {
                tcp_io_timeout_ms: 0,
                ..valid.clone()
            },
            HotServerConfig {
                shutdown_grace_ms: 0,
                ..valid.clone()
            },
            HotServerConfig {
                tcp_max_frame_bytes: 0,
                ..valid.clone()
            },
            HotServerConfig {
                tcp_max_frame_bytes: MAX_PROTOCOL_FRAME_BYTES + 1,
                ..valid.clone()
            },
            HotServerConfig {
                tcp_v2_pipeline_max_ops: V2_MAX_PIPELINE_OPS + 1,
                ..valid.clone()
            },
            HotServerConfig {
                tcp_v2_pipeline_max_bytes: valid.tcp_max_frame_bytes - 1,
                ..valid.clone()
            },
            HotServerConfig {
                tcp_v2_pipeline_max_bytes: V2_MAX_PIPELINE_BYTES + 1,
                ..valid.clone()
            },
            HotServerConfig {
                tcp_v2_pipeline_max_micros: valid.tcp_io_timeout_ms * 1_000 + 1,
                ..valid.clone()
            },
            HotServerConfig {
                tcp_busy_poll_micros: TCP_BUSY_POLL_MAX_MICROS + 1,
                ..valid.clone()
            },
            HotServerConfig {
                max_value_bytes: 8 * 1024,
                ..valid.clone()
            },
            HotServerConfig {
                rust_log: String::new(),
                ..valid.clone()
            },
        ] {
            assert!(invalid.validate().is_err());
        }
    }
}
