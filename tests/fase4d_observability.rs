use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use tempfile::TempDir;
use tracing::field::{Field, Visit};
use tracing::{Event, Id, Instrument, Subscriber, info_span};
use tracing_subscriber::layer::Context;
use tracing_subscriber::prelude::*;
use tracing_subscriber::{Layer, Registry};
use ultra_kv::application::use_cases::HybridCacheConfig;
use ultra_kv::domain::entities::storage::StorageClass;
use ultra_kv::domain::ports::cache_repository::CacheRepository;
use ultra_kv::domain::ports::disk_repository::DiskRepository;
use ultra_kv::domain::services::{DefaultStoragePolicy, StoragePolicy};
use ultra_kv::infrastructure::disk::{BitcaskDiskRepository, DiskWarmBatchSink};
use ultra_kv::infrastructure::memory::DashMapCacheRepository;
use ultra_kv::{
    KvResult, KvUseCase, OperationalAlert, OperationalAlertThresholds, PolicyAlertThresholds,
    WarmPipeline, WarmPipelineConfig,
};

const CLASSES: [StorageClass; 4] = [
    StorageClass::Hot,
    StorageClass::Warm,
    StorageClass::Cold,
    StorageClass::Persistent,
];

struct Components {
    _directory: TempDir,
    use_case: Arc<KvUseCase>,
    pipeline: Arc<WarmPipeline>,
}

fn pipeline_config() -> WarmPipelineConfig {
    WarmPipelineConfig {
        worker_threads: 2,
        queue_capacity: 64,
        enqueue_timeout_ms: 100,
        persistence_timeout_ms: 2_000,
        batch_max_ops: 4,
        batch_max_bytes: 16 * 1024,
        batch_min_ms: 1,
        batch_max_ms: 1,
        max_retries: 1,
        retry_base_ms: 1,
        retry_max_ms: 2,
    }
}

fn build() -> KvResult<Components> {
    let directory = tempfile::tempdir()?;
    let cache: Arc<dyn CacheRepository> = Arc::new(DashMapCacheRepository::new());
    let disk = Arc::new(BitcaskDiskRepository::open(
        &directory.path().join("observability.data"),
    )?);
    let disk_port: Arc<dyn DiskRepository> = disk;
    let pipeline = Arc::new(WarmPipeline::start(
        pipeline_config(),
        Arc::new(DiskWarmBatchSink::new(Arc::clone(&disk_port))),
    )?);
    let policy: Arc<dyn StoragePolicy> = Arc::new(DefaultStoragePolicy);
    let use_case = Arc::new(KvUseCase::new_with_config_and_pipeline(
        Arc::clone(&cache),
        disk_port,
        policy,
        HybridCacheConfig {
            cache_max_entries: 256,
            cache_memory_limit_bytes: u64::MAX,
            eviction_batch_size: 32,
            eviction_sample_size: 64,
            promotion_read_threshold: 1,
        },
        Arc::clone(&pipeline),
    )?);
    Ok(Components {
        _directory: directory,
        use_case,
        pipeline,
    })
}

fn assert_percentiles_are_monotonic(snapshot: ultra_kv::PercentileSnapshot) {
    assert!(snapshot.samples > 0);
    assert!(snapshot.p50 <= snapshot.p90);
    assert!(snapshot.p90 <= snapshot.p99);
    assert!(snapshot.p99 <= snapshot.p99_9);
    assert!(snapshot.p99_9 <= snapshot.p99_99);
    assert!(snapshot.p99_99 <= snapshot.max);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn all_classes_and_transition_cells_expose_bounded_cardinality_metrics() -> KvResult<()> {
    let components = build()?;

    for source in CLASSES {
        for target in CLASSES {
            let key = Bytes::from(format!("metric-{source:?}-{target:?}"));
            components
                .use_case
                .set(key.clone(), Bytes::from_static(b"value"), None, source)
                .await?;
            assert!(components.use_case.set_policy(&key, target).await?);
        }
    }
    components
        .pipeline
        .wait_until_idle(Duration::from_secs(2))
        .await?;

    let snapshot = components.use_case.observability_snapshot();
    assert_eq!(snapshot.policy.classes.len(), 4);
    assert_eq!(snapshot.policy.transitions.len(), 16);
    for class in CLASSES {
        let class_metrics = snapshot.policy.class(class);
        assert!(class_metrics.accepted >= 4);
        assert_eq!(class_metrics.rejected, 0);
        assert_percentiles_are_monotonic(class_metrics.ack_latency_ns);
    }
    for source in CLASSES {
        for target in CLASSES {
            let transition = snapshot.policy.transition(source, target);
            assert_eq!(transition.completed, 1);
            assert_eq!(transition.failed, 0);
            assert_percentiles_are_monotonic(transition.latency_ns);
        }
    }
    let warm = snapshot.warm_pipeline.expect("WARM metrics");
    assert!(snapshot.policy.class(StorageClass::Warm).queued > 0);
    assert_eq!(
        snapshot.policy.class(StorageClass::Warm).persisted,
        warm.persisted_ops
    );
    assert_percentiles_are_monotonic(warm.enqueue_latency_ns);
    assert_percentiles_are_monotonic(warm.batch_operations);
    assert_percentiles_are_monotonic(warm.batch_size_bytes);
    assert_percentiles_are_monotonic(warm.batch_target_delay_ns);
    assert_percentiles_are_monotonic(warm.persistence_latency_ns);
    assert_percentiles_are_monotonic(warm.end_to_end_latency_ns);
    assert_eq!(
        warm.batch_immediate_flushes
            + warm.batch_min_delay_flushes
            + warm.batch_sustained_load_flushes,
        warm.batches
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_expiration_persistence_and_durable_ack_are_class_aware() -> KvResult<()> {
    let components = build()?;

    for class in CLASSES {
        let deleted_key = Bytes::from(format!("deleted-{class:?}"));
        components
            .use_case
            .set(
                deleted_key.clone(),
                Bytes::from_static(b"deleted"),
                None,
                class,
            )
            .await?;
        assert!(components.use_case.delete(&deleted_key).await?);

        let expired_key = Bytes::from(format!("expired-{class:?}"));
        components
            .use_case
            .set(expired_key, Bytes::from_static(b"expired"), Some(1), class)
            .await?;
    }
    assert_eq!(
        components
            .use_case
            .sweep_expired_once(u64::MAX, CLASSES.len())
            .await,
        CLASSES.len()
    );
    components
        .pipeline
        .wait_until_idle(Duration::from_secs(2))
        .await?;

    let policy = components.use_case.policy_metrics();
    for class in CLASSES {
        assert_eq!(policy.class(class).deleted, 1);
        assert_eq!(policy.class(class).expired, 1);
    }
    assert_eq!(policy.class(StorageClass::Hot).persisted, 0);
    assert!(policy.class(StorageClass::Cold).persisted >= 4);
    assert!(policy.class(StorageClass::Persistent).persisted >= 4);
    assert!(policy.class(StorageClass::Cold).durable_acks >= 1);
    assert!(policy.class(StorageClass::Persistent).durable_acks >= 3);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_thresholds_turn_tail_latency_into_actionable_alerts() -> KvResult<()> {
    let components = build()?;
    components
        .use_case
        .set(
            Bytes::from_static(b"durable-alert"),
            Bytes::from_static(b"value"),
            None,
            StorageClass::Persistent,
        )
        .await?;

    let mut snapshot = components.use_case.observability_snapshot();
    snapshot.disk.direct_io_cancellations = 1;
    let alerts = snapshot.evaluate_alerts(OperationalAlertThresholds {
        policy: PolicyAlertThresholds {
            ack_p99_ns: [1; 4],
            transition_p99_ns: 1,
        },
        warm_queue_saturation_basis_points: 9_000,
        warm_queue_lag_p99_ns: 1,
        wal_sync_p99_ns: 1,
    })?;
    assert!(alerts.iter().any(|alert| {
        matches!(
            alert,
            OperationalAlert::Policy(ultra_kv::PolicyAlert::AckP99Exceeded {
                class: StorageClass::Persistent,
                ..
            })
        )
    }));
    assert!(
        alerts
            .iter()
            .any(|alert| matches!(alert, OperationalAlert::WalSyncP99Exceeded { .. }))
    );
    assert!(
        alerts
            .iter()
            .any(|alert| { matches!(alert, OperationalAlert::DirectIoCancellations { count: 1 }) })
    );
    Ok(())
}

#[tokio::test]
async fn rejected_admission_and_failed_transition_never_look_successful() -> KvResult<()> {
    let directory = tempfile::tempdir()?;
    let cache = Arc::new(DashMapCacheRepository::new());
    let disk: Arc<dyn DiskRepository> = Arc::new(BitcaskDiskRepository::open(
        &directory.path().join("rejected.data"),
    )?);
    let policy: Arc<dyn StoragePolicy> = Arc::new(DefaultStoragePolicy);
    let use_case = KvUseCase::new(cache, disk, policy)?;

    use_case
        .set(
            Bytes::from_static(b"hot-source"),
            Bytes::from_static(b"value"),
            None,
            StorageClass::Hot,
        )
        .await?;
    assert!(
        use_case
            .set_policy(b"hot-source", StorageClass::Warm)
            .await
            .is_err()
    );
    assert!(
        use_case
            .set(
                Bytes::from_static(b"rejected-warm"),
                Bytes::from_static(b"value"),
                None,
                StorageClass::Warm,
            )
            .await
            .is_err()
    );

    let policy = use_case.policy_metrics();
    assert_eq!(policy.class(StorageClass::Warm).accepted, 0);
    assert_eq!(policy.class(StorageClass::Warm).rejected, 2);
    assert_eq!(policy.class(StorageClass::Warm).ack_latency_ns.samples, 0);
    let failed = policy.transition(StorageClass::Hot, StorageClass::Warm);
    assert_eq!(failed.completed, 0);
    assert_eq!(failed.failed, 1);
    assert_percentiles_are_monotonic(failed.latency_ns);
    Ok(())
}

#[derive(Default)]
struct Captured {
    spans: Vec<String>,
    indexes: HashMap<Id, usize>,
}

#[derive(Clone, Default)]
struct CaptureLayer {
    captured: Arc<Mutex<Captured>>,
}

impl CaptureLayer {
    fn lines(&self) -> Vec<String> {
        self.captured
            .lock()
            .map(|captured| captured.spans.clone())
            .unwrap_or_default()
    }
}

#[derive(Default)]
struct FieldVisitor {
    fields: String,
}

impl Visit for FieldVisitor {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        use fmt::Write;

        let _ = write!(&mut self.fields, " {}={value:?}", field.name());
    }
}

impl<S> Layer<S> for CaptureLayer
where
    S: Subscriber,
{
    fn on_new_span(
        &self,
        attributes: &tracing::span::Attributes<'_>,
        id: &Id,
        _context: Context<'_, S>,
    ) {
        let mut visitor = FieldVisitor::default();
        attributes.record(&mut visitor);
        if let Ok(mut captured) = self.captured.lock() {
            let index = captured.spans.len();
            captured.spans.push(format!(
                "{}{}",
                attributes.metadata().name(),
                visitor.fields
            ));
            captured.indexes.insert(id.clone(), index);
        }
    }

    fn on_record(&self, id: &Id, values: &tracing::span::Record<'_>, _context: Context<'_, S>) {
        let mut visitor = FieldVisitor::default();
        values.record(&mut visitor);
        if let Ok(mut captured) = self.captured.lock()
            && let Some(index) = captured.indexes.get(id).copied()
        {
            captured.spans[index].push_str(&visitor.fields);
        }
    }

    fn on_event(&self, _event: &Event<'_>, _context: Context<'_, S>) {}
}

#[tokio::test(flavor = "current_thread")]
async fn spans_correlate_request_enqueue_batch_and_wal_without_key_material() -> KvResult<()> {
    let layer = CaptureLayer::default();
    let subscriber = Registry::default().with(layer.clone());
    tracing::subscriber::set_global_default(subscriber)
        .expect("trace contract test owns this integration-test process");
    let components = build()?;

    let request = info_span!("tcp.request", request_id = 42_u64, operation = "set");
    components
        .use_case
        .set(
            Bytes::from_static(b"secret-key-material"),
            Bytes::from_static(b"secret-value-material"),
            None,
            StorageClass::Warm,
        )
        .instrument(request)
        .await?;
    components
        .pipeline
        .wait_until_idle(Duration::from_secs(2))
        .await?;

    let lines = layer.lines();
    for expected in [
        "tcp.request",
        "kv.set",
        "kv.policy.put_record",
        "kv.policy.apply",
        "kv.warm.enqueue",
        "kv.cache.upsert",
        "warm.batch.persist",
        "warm.disk.persist_batch",
        "wal.batch",
    ] {
        assert!(
            lines.iter().any(|line| line.starts_with(expected)),
            "missing span {expected}: {lines:?}"
        );
    }
    for span in ["kv.warm.enqueue", "warm.batch.persist"] {
        assert!(
            lines
                .iter()
                .any(|line| line.starts_with(span) && line.contains("sequence")),
            "missing sequence correlation field on {span}: {lines:?}"
        );
    }
    assert!(
        lines.iter().any(|line| {
            line.starts_with("warm.batch.persist")
                && line.contains("batch_target_ms")
                && line.contains("batch_load_basis_points")
                && line.contains("batch_flush_mode")
        }),
        "missing adaptive batch fields: {lines:?}"
    );
    let rendered = lines.join("\n");
    assert!(!rendered.contains("secret-key-material"));
    assert!(!rendered.contains("secret-value-material"));
    Ok(())
}
