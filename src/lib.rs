#![cfg_attr(coverage_nightly, feature(coverage_attribute))]

pub mod application;
pub mod benchmark_framework;
pub mod bootstrap;
pub mod domain;
pub mod infrastructure;
pub mod interfaces;
pub mod sdk;
pub mod shared;

pub use application::bitcask_engine::{
    BitcaskEngine, BitcaskEngineConfig, BitcaskEngineDurability,
};
pub use application::cold_engine::{ColdEngine, ColdEngineConfig};
pub use application::dashmap_engine::DashMapEngine;
pub use application::engine::{EngineValue, KvEngine};
pub use application::observability::{
    EngineObservabilitySnapshot, OperationalAlert, OperationalAlertThresholds, PolicyAlert,
    PolicyAlertThresholds, PolicyMetricsSnapshot, StorageClassMetricsSnapshot,
    TransitionMetricsSnapshot,
};
pub use application::persistent_engine::{PersistentEngine, PersistentEngineConfig};
pub use application::use_cases::{
    EngineRuntimeMetricsSnapshot, EngineStats, HybridCacheConfig, KvLimits, KvUseCase,
};
pub use application::warm_engine::{WarmEngine, WarmEngineConfig};
pub use application::warm_pipeline::{
    WarmBatchAdmission, WarmBatchBudget, WarmPartitionMetricsSnapshot, WarmPipeline,
    WarmPipelineConfig, WarmPipelineHealthState, WarmPipelineMetricsSnapshot, WarmQueuePermit,
    WarmReplayCursor, WarmWriteSequencer, stable_warm_partition, warm_retry_delay,
};
pub use bootstrap::config::{HotServerConfig, RuntimeEngine, ServerConfig};
pub use domain::entities::policy::{
    Acknowledgement, DeletePolicy, EvictionPolicy, PromotionPolicy, StoragePolicyDecision,
    WritePath,
};
pub use domain::entities::storage::{StorageClass, StoragePlacement};
pub use domain::entities::warm_write::{
    WarmAdmission, WarmAdmissionStage, WarmPipelineHealth, WarmWriteCommand, WarmWriteOperation,
    WarmWriteResult, WarmWriteSequence,
};
pub use domain::services::{DefaultStoragePolicy, StoragePolicy};
pub use infrastructure::memory::HotEngine;
pub use interfaces::dto::engine_messages::{
    BorrowedEngineRequest, EngineErrorCode, EngineRequest, EngineResponse,
};
pub use interfaces::dto::messages::{DetailedEngineStats, Request, Response};
pub use interfaces::tcp::{UnifiedGateway, UnifiedGatewayConfig};
pub use sdk::{
    EngineClient, EngineClientPool, EngineKvClient, EngineStatsResponse, KvClient, SdkRoutingMode,
    ShardedEngineKvClient, ShardedKvClient, UltraKvClient, UltraKvClientConfig,
};
pub use shared::engine_target::EngineTarget;
pub use shared::error::{KvError, KvResult};
pub use shared::metrics::PercentileSnapshot;
