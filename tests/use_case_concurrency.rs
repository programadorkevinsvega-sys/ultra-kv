use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use bytes::Bytes;
use ultra_kv::application::use_cases::KvUseCase;
use ultra_kv::application::warm_pipeline::{WarmPipeline, WarmPipelineConfig};
use ultra_kv::domain::entities::storage::StorageClass;
use ultra_kv::domain::ports::disk_repository::DiskRepository;
use ultra_kv::domain::services::{DefaultStoragePolicy, StoragePolicy};
use ultra_kv::infrastructure::disk::{BitcaskDiskRepository, DiskWarmBatchSink};
use ultra_kv::infrastructure::memory::DashMapCacheRepository;
use ultra_kv::shared::error::KvResult;

fn cleanup_bitcask_artifacts(path: &Path) -> Result<(), Box<dyn std::error::Error>> {
    let parent = path
        .parent()
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("."));
    let base_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or("invalid path filename")?
        .to_string();
    let segment_prefix = format!("{base_name}.segment.");

    for entry in std::fs::read_dir(parent)? {
        let entry = entry?;
        let file_name = match entry.file_name().into_string() {
            Ok(name) => name,
            Err(_) => continue,
        };
        if (file_name == base_name || file_name.starts_with(&segment_prefix))
            && let Err(err) = std::fs::remove_file(entry.path())
            && err.kind() != ErrorKind::NotFound
        {
            return Err(err.into());
        }
    }

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_set_get_is_consistent_under_contention()
-> Result<(), Box<dyn std::error::Error>> {
    let path = std::env::temp_dir().join("ultra_kv_concurrency.log");
    cleanup_bitcask_artifacts(&path)?;

    let cache = Arc::new(DashMapCacheRepository::new());
    let disk = Arc::new(BitcaskDiskRepository::open(&path)?);
    let policy: Arc<dyn StoragePolicy> = Arc::new(DefaultStoragePolicy);
    let disk_port = disk as Arc<dyn DiskRepository>;
    let pipeline = Arc::new(WarmPipeline::start(
        WarmPipelineConfig {
            queue_capacity: 16_384,
            batch_max_ops: 128,
            ..WarmPipelineConfig::default()
        },
        Arc::new(DiskWarmBatchSink::new(Arc::clone(&disk_port))),
    )?);
    let use_case = Arc::new(KvUseCase::new_with_warm_pipeline(
        cache, disk_port, policy, pipeline,
    )?);

    let mut tasks = Vec::new();

    for worker in 0..32u8 {
        let use_case = use_case.clone();
        tasks.push(tokio::spawn(async move {
            for iter in 0..200u16 {
                let key = Bytes::from(format!("key:{}", worker % 8));
                let value = Bytes::from(format!("{}:{}", worker, iter));

                use_case
                    .set(key.clone(), value, Some(30_000), StorageClass::Warm)
                    .await?;

                drop(use_case.get(&key).await?);
            }
            Ok::<(), ultra_kv::shared::error::KvError>(())
        }));
    }

    for task in tasks {
        let worker_result: KvResult<()> = task.await?;
        worker_result?;
    }

    for key_idx in 0..8u8 {
        let key = Bytes::from(format!("key:{}", key_idx));
        let value = use_case.get(&key).await?;
        assert!(value.is_some());
    }

    Ok(())
}
