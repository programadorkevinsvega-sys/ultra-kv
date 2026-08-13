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
pub use application::cluster_router::{ClusterRouter, RouteDecision};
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
pub use bootstrap::cluster_config::ClusterConfig;
pub use bootstrap::config::{HotServerConfig, RuntimeEngine, ServerConfig};
pub use domain::entities::node::{NodeId, NodeIdentity, NodeState};
pub use domain::entities::policy::{
    Acknowledgement, DeletePolicy, EvictionPolicy, PromotionPolicy, StoragePolicyDecision,
    WritePath,
};
pub use domain::entities::shard::{HASH_SLOT_COUNT, ShardMap, SlotAssignment, SlotState};
pub use domain::entities::storage::{StorageClass, StoragePlacement};
pub use domain::entities::warm_write::{
    WarmAdmission, WarmAdmissionStage, WarmPipelineHealth, WarmWriteCommand, WarmWriteOperation,
    WarmWriteResult, WarmWriteSequence,
};
pub use domain::entities::memory_fabric::{GlobalKeySpace, HotKeyReadEntry};
pub use domain::ports::cluster_membership::ClusterMembership;
pub use domain::ports::cluster_rpc::{
    ClusterRpcClient, ClusterRpcRequest, ClusterRpcResponse, RpcOpcode,
};
pub use domain::ports::shard_router::ShardRouter;
pub use domain::services::{DefaultStoragePolicy, StoragePolicy};
pub use infrastructure::cluster::migration::{
    RedirectionDecision, SlotMigrationChunk, SlotMigrationManager,
};
pub use infrastructure::cluster::replication::{ReplicationLogEntry, ReplicationManager};
pub use infrastructure::cluster::rpc_pool::RpcConnectionPool;
pub use infrastructure::cluster::rpc_server::{ClusterRpcServer, EngineProvider};
pub use infrastructure::cluster::shard_map_store::ShardMapStore;
pub use infrastructure::cluster::slot_hash::key_to_slot;
pub use infrastructure::memory::HotEngine;

pub use application::document_service::DocumentService;
pub use application::realtime_service::RealtimeService;
pub use domain::entities::document::{
    Document, DocumentFilter, DocumentQuery, DocumentStorageMode, QueryOperator,
};
pub use infrastructure::document::document_engine::DocumentEngine;
pub use infrastructure::document::index_engine::{IndexRegistry, IndexType, SecondaryIndex};
pub use infrastructure::document::query_optimizer::{ExecutionPlan, QueryOptimizer};


pub use domain::entities::realtime::{
    RealtimeEvent, RealtimeOpcode, SessionPresence, SessionState, SubscriptionTarget,
};
pub use infrastructure::realtime::event_bus::RealtimeEventBus;
pub use infrastructure::realtime::event_log::DurableEventLog;
pub use infrastructure::realtime::session_manager::SessionManager;
pub use infrastructure::realtime::stream_codec::{
    RealtimeFrame, decode_realtime_frame, encode_realtime_frame,
};
pub use infrastructure::realtime::subscription_engine::SubscriptionEngine;

pub use interfaces::dto::engine_messages::{
    BorrowedEngineRequest, EngineErrorCode, EngineRequest, EngineResponse,
};
pub use interfaces::dto::messages::DetailedEngineStats;
pub use interfaces::tcp::{GatewayTlsMode, UnifiedGateway, UnifiedGatewayConfig};
pub use sdk::{
    EngineClient, EngineClientPool, EngineStatsResponse, KvClient, SdkRoutingMode, ShardedKvClient,
    UltraKvClient, UltraKvClientConfig,
};
pub use shared::engine_target::EngineTarget;
pub use shared::error::{KvError, KvResult};
pub use shared::metrics::PercentileSnapshot;
