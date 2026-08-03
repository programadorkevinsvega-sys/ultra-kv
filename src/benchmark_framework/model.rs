use serde::{Deserialize, Serialize};

use crate::shared::cpu::RuntimeTopology;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ScenarioKind {
    Get,
    Put,
    Mixed70_30,
    Mixed50_50,
    Mixed90_10,
    Eviction,
    Promotion,
    BulkLoad,
    RandomReads,
    SequentialReads,
    RandomWrites,
    Updates,
    Delete,
    Ttl,
}

impl ScenarioKind {
    pub fn all() -> Vec<Self> {
        vec![
            Self::Get,
            Self::Put,
            Self::Mixed70_30,
            Self::Mixed50_50,
            Self::Mixed90_10,
            Self::Eviction,
            Self::Promotion,
            Self::BulkLoad,
            Self::RandomReads,
            Self::SequentialReads,
            Self::RandomWrites,
            Self::Updates,
            Self::Delete,
            Self::Ttl,
        ]
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Get => "get",
            Self::Put => "put",
            Self::Mixed70_30 => "mixed_70_30",
            Self::Mixed50_50 => "mixed_50_50",
            Self::Mixed90_10 => "mixed_90_10",
            Self::Eviction => "eviction",
            Self::Promotion => "promotion",
            Self::BulkLoad => "bulk_load",
            Self::RandomReads => "random_reads",
            Self::SequentialReads => "sequential_reads",
            Self::RandomWrites => "random_writes",
            Self::Updates => "updates",
            Self::Delete => "delete",
            Self::Ttl => "ttl",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "get" => Some(Self::Get),
            "put" => Some(Self::Put),
            "mixed" | "mixed_70_30" | "mixed70_30" | "70_30" => Some(Self::Mixed70_30),
            "mixed_50_50" | "mixed50_50" | "50_50" => Some(Self::Mixed50_50),
            "mixed_90_10" | "mixed90_10" | "90_10" => Some(Self::Mixed90_10),
            "eviction" => Some(Self::Eviction),
            "promotion" => Some(Self::Promotion),
            "bulk_load" | "bulkload" => Some(Self::BulkLoad),
            "random_reads" | "rand_reads" => Some(Self::RandomReads),
            "sequential_reads" | "seq_reads" => Some(Self::SequentialReads),
            "random_writes" | "rand_writes" => Some(Self::RandomWrites),
            "updates" | "update" => Some(Self::Updates),
            "delete" | "del" => Some(Self::Delete),
            "ttl" => Some(Self::Ttl),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum EngineKind {
    UltraKvRam,
    UltraKvRamSharedNothing,
    UltraKvBitcask,
    UltraKvBitcaskPersistent,
    UltraKvDisk,
    UltraKvHybrid,
    UltraKvPersistent,
    RedisMemory,
    RedisAof,
    Dragonfly,
    Keydb,
    Valkey,
}

impl EngineKind {
    pub fn id(self) -> &'static str {
        match self {
            Self::UltraKvRam => "ultrakv_ram",
            Self::UltraKvRamSharedNothing => "ultrakv_ram_shared_nothing",
            Self::UltraKvBitcask => "ultrakv_bitcask",
            Self::UltraKvBitcaskPersistent => "ultrakv_bitcask_persistent",
            Self::UltraKvDisk => "ultrakv_disk",
            Self::UltraKvHybrid => "ultrakv_hybrid",
            Self::UltraKvPersistent => "ultrakv_persistent",
            Self::RedisMemory => "redis_memory",
            Self::RedisAof => "redis_aof",
            Self::Dragonfly => "dragonfly",
            Self::Keydb => "keydb",
            Self::Valkey => "valkey",
        }
    }

    pub fn display(self) -> &'static str {
        match self {
            Self::UltraKvRam => "UltraKV (RAM)",
            Self::UltraKvRamSharedNothing => "UltraKV (RAM, shared-nothing)",
            Self::UltraKvBitcask => "UltraKV (BitcaskEngine, eventual)",
            Self::UltraKvBitcaskPersistent => "UltraKV (BitcaskEngine, durable)",
            Self::UltraKvDisk => "UltraKV (Disk)",
            Self::UltraKvHybrid => "UltraKV (Hybrid)",
            Self::UltraKvPersistent => "UltraKV (Persistent)",
            Self::RedisMemory => "Redis (Memory)",
            Self::RedisAof => "Redis (AOF, fsync always)",
            Self::Dragonfly => "Dragonfly",
            Self::Keydb => "KeyDB",
            Self::Valkey => "Valkey",
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BenchmarkCaseOrder {
    Fixed,
    #[default]
    Balanced,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HardwareCounterMode {
    #[default]
    Off,
    Auto,
    Required,
}

impl HardwareCounterMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Auto => "auto",
            Self::Required => "required",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "off" | "false" | "disabled" => Some(Self::Off),
            "auto" => Some(Self::Auto),
            "required" | "true" | "enabled" => Some(Self::Required),
            _ => None,
        }
    }

    pub fn is_required(self) -> bool {
        matches!(self, Self::Required)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HardwareCounterStatus {
    #[default]
    Disabled,
    Available,
    Partial,
    Unavailable,
}

impl HardwareCounterStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::Available => "available",
            Self::Partial => "partial",
            Self::Unavailable => "unavailable",
        }
    }
}

impl BenchmarkCaseOrder {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Fixed => "fixed",
            Self::Balanced => "balanced",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "fixed" => Some(Self::Fixed),
            "balanced" | "rotating" => Some(Self::Balanced),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BenchmarkConfig {
    pub engines: Vec<EngineKind>,
    pub scenarios: Vec<ScenarioKind>,
    pub datasets: Vec<usize>,
    pub value_sizes: Vec<usize>,
    #[serde(default, alias = "threads")]
    pub concurrency_levels: Vec<usize>,
    #[serde(default = "default_pipeline_depth")]
    pub pipeline_depth: usize,
    #[serde(default)]
    pub prefill_concurrency: usize,
    #[serde(default)]
    pub reuse_prepared_dataset: bool,
    pub duration_secs: u64,
    pub warmup_secs: u64,
    pub repeats: usize,
    pub slow_op_threshold_ms: u64,
    pub slow_op_max_samples: usize,
    #[serde(default)]
    pub case_order: BenchmarkCaseOrder,
    #[serde(default)]
    pub generator_cpuset: Option<String>,
    #[serde(default)]
    pub engine_cpuset: Option<String>,
    #[serde(default)]
    pub hardware_counter_mode: HardwareCounterMode,
    #[serde(default)]
    pub perf_l2_references_event: Option<String>,
    #[serde(default)]
    pub perf_l2_misses_event: Option<String>,
    #[serde(default)]
    pub data_root: String,
    #[serde(default)]
    pub ultrakv_ram_endpoint: Option<String>,
    #[serde(default)]
    pub redis_endpoint: Option<String>,
    #[serde(default)]
    pub redis_pid: Option<u32>,
    #[serde(default)]
    pub redis_aof_endpoint: Option<String>,
    #[serde(default)]
    pub redis_aof_pid: Option<u32>,
    #[serde(default)]
    pub redis_aof_data_dir: Option<String>,
    #[serde(default)]
    pub valkey_endpoint: Option<String>,
    #[serde(default)]
    pub valkey_pid: Option<u32>,
    #[serde(default)]
    pub dragonfly_endpoint: Option<String>,
    #[serde(default)]
    pub dragonfly_pid: Option<u32>,
    #[serde(default)]
    pub metrics_agents: BenchmarkMetricsAgents,
    pub output_dir: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BenchmarkMetricsAgents {
    #[serde(default)]
    pub ultrakv_ram_endpoint: Option<String>,
    #[serde(default)]
    pub redis_memory_endpoint: Option<String>,
    #[serde(default)]
    pub redis_aof_endpoint: Option<String>,
    #[serde(default)]
    pub valkey_endpoint: Option<String>,
    #[serde(default)]
    pub dragonfly_endpoint: Option<String>,
    #[serde(default = "default_metrics_agent_request_timeout_ms")]
    pub request_timeout_ms: u64,
    #[serde(skip)]
    pub ultrakv_token: Option<String>,
    #[serde(skip)]
    pub external_agent_token: Option<String>,
}

impl Default for BenchmarkMetricsAgents {
    fn default() -> Self {
        Self {
            ultrakv_ram_endpoint: None,
            redis_memory_endpoint: None,
            redis_aof_endpoint: None,
            valkey_endpoint: None,
            dragonfly_endpoint: None,
            request_timeout_ms: default_metrics_agent_request_timeout_ms(),
            ultrakv_token: None,
            external_agent_token: None,
        }
    }
}

const fn default_metrics_agent_request_timeout_ms() -> u64 {
    10_000
}

const fn default_pipeline_depth() -> usize {
    1
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BenchmarkReport {
    pub schema_version: u32,
    pub generated_at_unix_ms: u64,
    pub config: BenchmarkConfig,
    pub machine: MachineProfile,
    #[serde(default)]
    pub methodology: BenchmarkMethodology,
    pub runs: Vec<RunResult>,
    pub summary: SummaryReport,
    pub analysis: AnalysisReport,
    pub artifacts: ArtifactPaths,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct BenchmarkMethodology {
    pub load_generator: String,
    pub concurrency_semantics: String,
    pub workload_scope: String,
    pub oversubscription_scope: String,
    pub pipelining_enabled: bool,
    pub max_in_flight_per_connection: usize,
    pub throughput_variance: String,
    #[serde(default)]
    pub correctness_validation: String,
    #[serde(default)]
    pub preparation_lifecycle: String,
    #[serde(default)]
    pub observability_mode: String,
    #[serde(default)]
    pub storage_profile: String,
    #[serde(default)]
    pub case_order: String,
    #[serde(default)]
    pub process_measurement: String,
    #[serde(default)]
    pub cpu_affinity: String,
    #[serde(default)]
    pub hardware_counters: String,
    pub comparison_scope: String,
    pub generalization_limits: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MachineProfile {
    pub hostname: String,
    pub cpu_model: String,
    #[serde(default)]
    pub host_logical_cpus: Option<usize>,
    #[serde(default)]
    pub host_physical_cores: Option<usize>,
    #[serde(default)]
    pub host_smt_enabled: Option<bool>,
    pub available_logical_cpus: usize,
    #[serde(default)]
    pub available_physical_cores: Option<usize>,
    #[serde(default)]
    pub available_smt_enabled: Option<bool>,
    pub ram_total_bytes: u64,
    pub os: String,
    pub kernel: String,
    pub allocator: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunResult {
    pub engine: String,
    pub engine_kind: EngineKind,
    #[serde(default)]
    pub engine_version: String,
    #[serde(default)]
    pub protocol: String,
    pub scenario: ScenarioKind,
    pub dataset_size: usize,
    pub value_size_bytes: usize,
    pub concurrency: usize,
    pub repeat_index: usize,
    #[serde(default)]
    pub case_sequence: usize,
    pub elapsed_ms: u128,
    pub successful_ops: u64,
    pub failed_ops: u64,
    pub throughput_ops_per_sec: f64,
    pub latency_us: LatencyStats,
    #[serde(default)]
    pub monitored_pid: Option<u32>,
    #[serde(default)]
    pub monitored_cpu_affinity: String,
    #[serde(default)]
    pub engine_runtime: Option<RuntimeTopology>,
    #[serde(default)]
    pub load_generator_pid: Option<u32>,
    #[serde(default)]
    pub load_generator_cpu_affinity: String,
    #[serde(default)]
    pub disk_device: String,
    #[serde(default)]
    pub memory_footprint: MemoryFootprint,
    pub system: SystemStats,
    #[serde(default)]
    pub load_generator_system: SystemStats,
    #[serde(default)]
    pub engine_cpu_efficiency: CpuEfficiencyStats,
    #[serde(default)]
    pub load_generator_cpu_efficiency: CpuEfficiencyStats,
    pub engine_counters: EngineCounters,
    #[serde(default)]
    pub workload: WorkloadMetrics,
    #[serde(default)]
    pub storage: StorageMetrics,
    pub slow_operations: Vec<SlowOperationSample>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, Default, PartialEq)]
pub struct MemoryFootprint {
    /// Median process-tree RSS after the engine has been reset and settled.
    pub empty_rss_bytes: u64,
    /// Median process-tree RSS after prefill and byte-for-byte verification.
    pub loaded_rss_bytes: u64,
    pub incremental_rss_bytes: u64,
    pub loaded_keys: usize,
    pub incremental_bytes_per_key: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LatencyStats {
    pub p50: u64,
    pub p90: u64,
    pub p95: u64,
    pub p99: u64,
    pub p99_9: u64,
    pub p99_99: u64,
    pub max: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct SystemStats {
    /// Share of total logical host CPU capacity. A single saturated logical CPU
    /// is approximately `100 / host_logical_cpus`.
    pub cpu_percent: f64,
    #[serde(default)]
    pub user_cpu_percent: f64,
    #[serde(default)]
    pub system_cpu_percent: f64,
    /// Average logical CPUs consumed during the measurement window.
    #[serde(default)]
    pub cpu_core_equivalents: f64,
    #[serde(default)]
    pub user_cpu_core_equivalents: f64,
    #[serde(default)]
    pub system_cpu_core_equivalents: f64,
    pub ram_max_bytes: u64,
    pub ram_avg_bytes: u64,
    pub iops: f64,
    pub bytes_read: u64,
    pub bytes_written: u64,
    pub disk_read_mb_s: f64,
    pub disk_write_mb_s: f64,
    pub context_switches: u64,
    #[serde(default)]
    pub voluntary_context_switches: u64,
    #[serde(default)]
    pub involuntary_context_switches: u64,
    #[serde(default)]
    pub cpu_migrations: u64,
    #[serde(default)]
    pub thread_count_start: u64,
    #[serde(default)]
    pub thread_count_end: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq)]
pub struct CpuEfficiencyStats {
    pub hardware_counter_status: HardwareCounterStatus,
    #[serde(default)]
    pub hardware_counter_reason: String,
    #[serde(default)]
    pub cycles: Option<u64>,
    #[serde(default)]
    pub instructions: Option<u64>,
    #[serde(default)]
    pub branches: Option<u64>,
    #[serde(default)]
    pub branch_misses: Option<u64>,
    #[serde(default)]
    pub l1d_references: Option<u64>,
    #[serde(default)]
    pub l1d_misses: Option<u64>,
    #[serde(default)]
    pub l2_references: Option<u64>,
    #[serde(default)]
    pub l2_misses: Option<u64>,
    #[serde(default)]
    pub llc_references: Option<u64>,
    #[serde(default)]
    pub llc_misses: Option<u64>,
    #[serde(default)]
    pub minimum_running_percent: Option<f64>,
    #[serde(default)]
    pub cycles_per_operation: Option<f64>,
    #[serde(default)]
    pub instructions_per_operation: Option<f64>,
    #[serde(default)]
    pub instructions_per_cycle: Option<f64>,
    #[serde(default)]
    pub branch_miss_percent: Option<f64>,
    #[serde(default)]
    pub l1d_miss_percent: Option<f64>,
    #[serde(default)]
    pub l2_miss_percent: Option<f64>,
    #[serde(default)]
    pub llc_miss_percent: Option<f64>,
    #[serde(default)]
    pub context_switches_per_million_operations: f64,
    #[serde(default)]
    pub user_cpu_time_percent: f64,
    #[serde(default)]
    pub kernel_cpu_time_percent: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct EngineCounters {
    pub cache_hits: u64,
    pub cache_misses: u64,
    pub evictions: u64,
    pub promotions: u64,
    pub eviction_failures: u64,
    pub promotion_failures: u64,
    pub ttl_sweep_removals: u64,
    pub disk_reads: u64,
    pub disk_writes: u64,
    pub bytes_read: u64,
    pub bytes_written: u64,
    pub disk_queue_depth_max: u64,
    pub wal_flush_count: u64,
    pub wal_flush_time_total_us: u64,
    pub wal_flush_time_max_us: u64,
    pub wal_pending_writes: u64,
    pub durable_write_count: u64,
    pub wal_sync_failure_count: u64,
    pub recovery_truncation_count: u64,
    pub compaction_count: u64,
    pub compaction_failure_count: u64,
    pub segment_count: u64,
    pub segment_total_bytes: u64,
    pub promotion_latency_count: u64,
    pub promotion_latency_total_us: u64,
    pub promotion_latency_max_us: u64,
    pub eviction_latency_count: u64,
    pub eviction_latency_total_us: u64,
    pub eviction_latency_max_us: u64,
    pub cache_items: usize,
    pub disk_items: usize,
    pub items: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct WorkloadMetrics {
    pub get_ops: u64,
    pub put_ops: u64,
    pub delete_ops: u64,
    pub logical_write_bytes: u64,
    pub get_per_sec: f64,
    pub put_per_sec: f64,
    pub delete_per_sec: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct StorageMetrics {
    pub cache_hit_ratio: f64,
    pub promotion_ratio: f64,
    pub eviction_ratio: f64,
    pub disk_queue_depth: u64,
    pub wal_flush_time_us: f64,
    pub bytes_written: u64,
    pub bytes_read: u64,
    pub average_segment_size_bytes: u64,
    pub promotion_latency_us: f64,
    pub eviction_latency_us: f64,
    pub write_amplification: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SlowOperationSample {
    pub worker_id: usize,
    pub op_index: u64,
    pub operation: String,
    pub elapsed_us: u64,
    pub success: bool,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SummaryEntry {
    pub engine: String,
    pub scenario: ScenarioKind,
    pub dataset_size: usize,
    pub value_size_bytes: usize,
    pub concurrency: usize,
    pub runs: usize,
    pub avg_ops_per_sec: f64,
    #[serde(default)]
    pub avg_ops_per_engine_core: f64,
    #[serde(default)]
    pub avg_ops_per_total_core: f64,
    #[serde(default)]
    pub avg_cycles_per_operation: Option<f64>,
    #[serde(default)]
    pub avg_instructions_per_operation: Option<f64>,
    #[serde(default)]
    pub avg_instructions_per_cycle: Option<f64>,
    #[serde(default)]
    pub avg_context_switches_per_million_operations: f64,
    #[serde(default)]
    pub avg_user_cpu_time_percent: f64,
    #[serde(default)]
    pub avg_kernel_cpu_time_percent: f64,
    #[serde(default)]
    pub avg_branch_miss_percent: Option<f64>,
    #[serde(default)]
    pub avg_l1d_miss_percent: Option<f64>,
    #[serde(default)]
    pub avg_l2_miss_percent: Option<f64>,
    #[serde(default)]
    pub avg_llc_miss_percent: Option<f64>,
    pub avg_p99_us: f64,
    pub avg_cpu_percent: f64,
    pub avg_ram_bytes: f64,
    pub avg_iops: f64,
    pub stability_cv_ops: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SummaryReport {
    pub entries: Vec<SummaryEntry>,
    pub winners: Vec<WinnerEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WinnerEntry {
    pub scenario: ScenarioKind,
    pub dataset_size: usize,
    pub value_size_bytes: usize,
    pub concurrency: usize,
    pub winner_engine: String,
    pub winner_ops_per_sec: f64,
    pub second_engine: String,
    pub second_ops_per_sec: f64,
    pub diff_percent: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AnalysisReport {
    pub winners: Vec<String>,
    pub bottlenecks: Vec<String>,
    pub recommendations: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArtifactPaths {
    pub json: String,
    pub csv: String,
    pub markdown: String,
    pub html: String,
    pub graphs: Vec<String>,
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]
    use std::collections::HashSet;

    use super::{
        BenchmarkMetricsAgents, EngineKind, HardwareCounterMode, HardwareCounterStatus,
        ScenarioKind,
    };

    #[test]
    fn hardware_counter_modes_and_status_names_are_stable() {
        for (raw, mode) in [
            ("off", HardwareCounterMode::Off),
            ("auto", HardwareCounterMode::Auto),
            ("required", HardwareCounterMode::Required),
        ] {
            assert_eq!(HardwareCounterMode::parse(raw), Some(mode));
            assert_eq!(mode.as_str(), raw);
        }
        assert_eq!(HardwareCounterMode::parse("unknown"), None);
        assert!(!HardwareCounterMode::Auto.is_required());
        assert!(HardwareCounterMode::Required.is_required());
        assert_eq!(HardwareCounterStatus::Disabled.as_str(), "disabled");
        assert_eq!(HardwareCounterStatus::Available.as_str(), "available");
        assert_eq!(HardwareCounterStatus::Partial.as_str(), "partial");
        assert_eq!(HardwareCounterStatus::Unavailable.as_str(), "unavailable");
    }

    #[test]
    fn scenario_names_aliases_and_unknown_values_are_total() {
        for scenario in ScenarioKind::all() {
            assert_eq!(ScenarioKind::parse(scenario.as_str()), Some(scenario));
        }

        for (alias, expected) in [
            (" MIXED ", ScenarioKind::Mixed70_30),
            ("mixed70_30", ScenarioKind::Mixed70_30),
            ("70_30", ScenarioKind::Mixed70_30),
            ("mixed50_50", ScenarioKind::Mixed50_50),
            ("50_50", ScenarioKind::Mixed50_50),
            ("mixed90_10", ScenarioKind::Mixed90_10),
            ("90_10", ScenarioKind::Mixed90_10),
            ("bulkload", ScenarioKind::BulkLoad),
            ("rand_reads", ScenarioKind::RandomReads),
            ("seq_reads", ScenarioKind::SequentialReads),
            ("rand_writes", ScenarioKind::RandomWrites),
            ("update", ScenarioKind::Updates),
            ("del", ScenarioKind::Delete),
        ] {
            assert_eq!(ScenarioKind::parse(alias), Some(expected), "{alias}");
        }
        assert_eq!(ScenarioKind::parse("unknown"), None);
    }

    #[test]
    fn every_engine_has_unique_machine_and_display_names() {
        let engines = [
            EngineKind::UltraKvRam,
            EngineKind::UltraKvRamSharedNothing,
            EngineKind::UltraKvBitcask,
            EngineKind::UltraKvBitcaskPersistent,
            EngineKind::UltraKvDisk,
            EngineKind::UltraKvHybrid,
            EngineKind::UltraKvPersistent,
            EngineKind::RedisMemory,
            EngineKind::RedisAof,
            EngineKind::Dragonfly,
            EngineKind::Keydb,
            EngineKind::Valkey,
        ];
        let ids = engines
            .iter()
            .map(|engine| engine.id())
            .collect::<HashSet<_>>();
        let names = engines
            .iter()
            .map(|engine| engine.display())
            .collect::<HashSet<_>>();

        assert_eq!(ids.len(), engines.len());
        assert_eq!(names.len(), engines.len());
        assert!(ids.iter().all(|id| !id.is_empty()));
        assert!(names.iter().all(|name| !name.is_empty()));
    }

    #[test]
    fn metrics_agent_token_is_never_serialized_into_reports() {
        let agents = BenchmarkMetricsAgents {
            ultrakv_ram_endpoint: Some("10.0.0.1:6410".to_string()),
            ultrakv_token: Some("embedded-secret-that-must-never-reach-a-report".to_string()),
            external_agent_token: Some("agent-secret-that-must-never-reach-a-report".to_string()),
            ..BenchmarkMetricsAgents::default()
        };
        let encoded = serde_json::to_string(&agents).expect("serialize agent configuration");
        assert!(encoded.contains("10.0.0.1:6410"));
        assert!(!encoded.contains("embedded-secret-that-must-never-reach-a-report"));
        assert!(!encoded.contains("agent-secret-that-must-never-reach-a-report"));
        assert!(!encoded.contains("token"));
    }
}
