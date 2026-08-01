use std::fs::{OpenOptions, copy, read_dir};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use bytes::Bytes;
use tempfile::tempdir;
use ultra_kv::domain::entities::record::ValueRecord;
use ultra_kv::domain::entities::storage::StorageClass;
use ultra_kv::domain::ports::disk_repository::DiskRepository;
use ultra_kv::infrastructure::disk::{BitcaskDiskRepository, BitcaskOptions};

fn durable_options(max_segment_bytes: u64) -> BitcaskOptions {
    BitcaskOptions {
        max_segment_bytes,
        compaction_min_stale_ratio: 1.0,
        compaction_min_stale_bytes: u64::MAX / 2,
        wal_sync_every_n_writes: 1,
        wal_sync_max_interval_ms: 1,
        ..BitcaskOptions::default()
    }
}

fn record(value: &'static [u8]) -> ValueRecord {
    ValueRecord {
        value: Bytes::from_static(value),
        class: StorageClass::Persistent,
        expires_at_ms: None,
    }
}

fn segment_paths(dir: &Path) -> Result<Vec<PathBuf>, Box<dyn std::error::Error>> {
    let mut paths = read_dir(dir)?
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.contains(".segment."))
        })
        .collect::<Vec<_>>();
    paths.sort();
    Ok(paths)
}

#[tokio::test]
async fn duplicate_set_and_delete_replay_are_idempotent() -> Result<(), Box<dyn std::error::Error>>
{
    let dir = tempdir()?;
    let path = dir.path().join("replay.log");
    let options = durable_options(4 * 1024 * 1024);
    let repo = BitcaskDiskRepository::open_with_options(&path, options)?;

    for _ in 0..8 {
        repo.set(Bytes::from_static(b"key"), record(b"value"))
            .await?;
    }
    assert_eq!(repo.len(), 1);

    for _ in 0..8 {
        repo.delete(b"key").await?;
    }
    assert!(repo.is_empty());
    drop(repo);

    let reopened = BitcaskDiskRepository::open_with_options(&path, options)?;
    assert!(reopened.is_empty());
    assert!(reopened.get(b"key", 0).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn append_after_runtime_compaction_preserves_existing_keys()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let path = dir.path().join("post-compaction.log");
    let options = BitcaskOptions {
        max_segment_bytes: 512,
        compaction_min_stale_ratio: 0.35,
        compaction_min_stale_bytes: 32,
        wal_sync_every_n_writes: 1,
        wal_sync_max_interval_ms: 1,
        ..BitcaskOptions::default()
    };
    let repo = BitcaskDiskRepository::open_with_options(&path, options)?;

    repo.set(Bytes::from_static(b"a"), record(b"original"))
        .await?;
    repo.set(Bytes::from_static(b"stale"), record(b"obsolete"))
        .await?;
    repo.delete(b"stale").await?;
    assert!(repo.compact_if_needed().await?);
    repo.set(
        Bytes::from_static(b"b"),
        ValueRecord {
            value: Bytes::from(vec![7; 96]),
            class: StorageClass::Persistent,
            expires_at_ms: None,
        },
    )
    .await?;
    drop(repo);

    let reopened = BitcaskDiskRepository::open_with_options(&path, options)?;
    assert_eq!(
        reopened.get(b"a", 0).await?.ok_or("missing a")?.value,
        Bytes::from_static(b"original")
    );
    assert_eq!(
        reopened.get(b"b", 0).await?.ok_or("missing b")?.value,
        Bytes::from(vec![7; 96])
    );
    assert_eq!(reopened.len(), 2);
    Ok(())
}

#[tokio::test]
async fn restore_drill_recovers_checksum_identical_dataset()
-> Result<(), Box<dyn std::error::Error>> {
    let source = tempdir()?;
    let backup = tempdir()?;
    let source_path = source.path().join("restore.log");
    let backup_path = backup.path().join("restore.log");
    let options = durable_options(320);
    let repo = BitcaskDiskRepository::open_with_options(&source_path, options)?;

    for key in 0u8..32 {
        repo.set(
            Bytes::from(vec![key]),
            ValueRecord {
                value: Bytes::from(vec![key; usize::from(key) + 1]),
                class: StorageClass::Persistent,
                expires_at_ms: None,
            },
        )
        .await?;
    }
    drop(repo);

    for segment in segment_paths(source.path())? {
        let name = segment.file_name().ok_or("segment without filename")?;
        copy(&segment, backup.path().join(name))?;
    }

    let restored = BitcaskDiskRepository::open_with_options(&backup_path, options)?;
    let mut source_checksum = crc32fast::Hasher::new();
    let mut restored_checksum = crc32fast::Hasher::new();

    for key in 0u8..32 {
        let expected = vec![key; usize::from(key) + 1];
        source_checksum.update(&[key]);
        source_checksum.update(&expected);

        let actual = restored
            .get(&[key], 0)
            .await?
            .ok_or("missing restored key")?;
        restored_checksum.update(&[key]);
        restored_checksum.update(&actual.value);
        assert_eq!(actual.value.as_ref(), expected.as_slice());
    }

    assert_eq!(restored.len(), 32);
    assert_eq!(restored_checksum.finalize(), source_checksum.finalize());
    Ok(())
}

#[tokio::test]
async fn corrupt_historical_segment_is_rejected() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let path = dir.path().join("corrupt.log");
    let options = durable_options(96);
    let repo = BitcaskDiskRepository::open_with_options(&path, options)?;

    for key in 0u8..12 {
        repo.set(
            Bytes::from(vec![key]),
            ValueRecord {
                value: Bytes::from(vec![key; 48]),
                class: StorageClass::Persistent,
                expires_at_ms: None,
            },
        )
        .await?;
    }
    drop(repo);

    let segments = segment_paths(dir.path())?;
    assert!(segments.len() > 1);
    let historical = &segments[0];
    let mut file = OpenOptions::new().read(true).write(true).open(historical)?;
    file.seek(SeekFrom::Start(30))?;
    let mut byte = [0u8; 1];
    file.read_exact(&mut byte)?;
    file.seek(SeekFrom::Start(30))?;
    file.write_all(&[byte[0] ^ 0xFF])?;
    file.sync_data()?;

    assert!(BitcaskDiskRepository::open_with_options(&path, options).is_err());
    Ok(())
}

#[tokio::test]
async fn garbage_tail_is_truncated_without_losing_committed_records()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let path = dir.path().join("tail.log");
    let options = durable_options(4 * 1024 * 1024);
    let repo = BitcaskDiskRepository::open_with_options(&path, options)?;
    repo.set(Bytes::from_static(b"stable"), record(b"committed"))
        .await?;
    drop(repo);

    let segment = segment_paths(dir.path())?
        .into_iter()
        .next()
        .ok_or("missing segment")?;
    let committed_len = std::fs::metadata(&segment)?.len();
    let mut file = OpenOptions::new().append(true).open(&segment)?;
    file.write_all(&[0xFF; 37])?;
    file.sync_data()?;

    let reopened = BitcaskDiskRepository::open_with_options(&path, options)?;
    let stable = reopened
        .get(b"stable", 0)
        .await?
        .ok_or("stable record lost")?;
    assert_eq!(stable.value, Bytes::from_static(b"committed"));
    assert_eq!(std::fs::metadata(segment)?.len(), committed_len);
    Ok(())
}
