#![cfg_attr(coverage_nightly, feature(coverage_attribute))]
#![cfg_attr(coverage_nightly, allow(unused_features))]

use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use bytes::Bytes;
use serde::Serialize;
use ultra_kv::domain::entities::record::ValueRecord;
use ultra_kv::domain::entities::storage::StorageClass;
use ultra_kv::domain::entities::warm_write::{
    WarmWriteCommand, WarmWriteOperation, WarmWriteSequence,
};
use ultra_kv::domain::ports::disk_repository::DiskRepository;
use ultra_kv::infrastructure::disk::{
    BitcaskDiskRepository, BitcaskOptions, BitcaskWriteBackend, DirectIoConfig,
    DirectIoFallbackPolicy,
};
use ultra_kv::shared::capacity::parse_byte_size;

#[derive(Debug)]
struct Config {
    root: PathBuf,
    output: PathBuf,
    dataset_bytes: u64,
    value_bytes: usize,
    batch_ops: usize,
    sync_every_batches: usize,
}

#[derive(Serialize)]
struct SoakReport {
    schema_version: u8,
    generated_at_unix_ms: u128,
    backend: &'static str,
    dataset_bytes: u64,
    value_bytes: usize,
    batch_ops: usize,
    records_written: u64,
    elapsed_ms: u128,
    verified_samples: usize,
    telemetry: SoakTelemetry,
}

#[derive(Serialize)]
struct SoakTelemetry {
    bytes_written: u64,
    disk_queue_depth_current: u64,
    disk_queue_depth_max: u64,
    wal_sync_failures: u64,
    segment_count: u64,
    segment_total_bytes: u64,
    direct_io_submissions: u64,
    direct_io_completions: u64,
    direct_io_cqe_errors: u64,
    direct_io_cancellations: u64,
    direct_io_in_flight: u64,
    direct_io_in_flight_max: u64,
    direct_io_buffers_total: u64,
    direct_io_buffers_free: u64,
    fallback_activations: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SoakStage {
    Commands,
    Persist,
    PeriodicSync,
    FinalSync,
    LiveGet,
    LiveVerify,
    Reopen,
    RecoveredGet,
    RecoveredVerify,
    Serialize,
}

trait SoakFaults {
    fn check(&self, _stage: SoakStage) -> Result<()> {
        Ok(())
    }

    fn resolve<T>(&self, stage: SoakStage, result: Result<T>) -> Result<T> {
        let value = result?;
        self.check(stage)?;
        Ok(value)
    }
}

struct NoSoakFaults;

impl SoakFaults for NoSoakFaults {}

fn parse_args_from(args: impl IntoIterator<Item = String>) -> Result<Config> {
    let mut root = None;
    let mut output = None;
    let mut dataset_bytes = None;
    let mut value_bytes = 64 * 1024usize;
    let mut batch_ops = 16usize;
    let mut sync_every_batches = 256usize;
    let mut args = args.into_iter();
    while let Some(argument) = args.next() {
        let value = args
            .next()
            .with_context(|| format!("missing value for {argument}"))?;
        match argument.as_str() {
            "--root" => root = Some(PathBuf::from(value)),
            "--output" => output = Some(PathBuf::from(value)),
            "--dataset-bytes" => dataset_bytes = Some(parse_byte_size(&value)?),
            "--value-bytes" => {
                value_bytes = usize::try_from(parse_byte_size(&value)?)
                    .context("value-bytes exceeds platform usize")?
            }
            "--batch-ops" => batch_ops = value.parse()?,
            "--sync-every-batches" => sync_every_batches = value.parse()?,
            _ => bail!("unknown argument: {argument}"),
        }
    }
    if value_bytes == 0 || value_bytes > 1024 * 1024 {
        bail!("value-bytes must be within 1..=1048576");
    }
    if batch_ops == 0 || batch_ops > 1_024 {
        bail!("batch-ops must be within 1..=1024");
    }
    if sync_every_batches == 0 {
        bail!("sync-every-batches must be > 0");
    }
    // Both operands were bounded above, so this product is at most ~1 GiB.
    let maximum_batch_bytes = (value_bytes + 128) * batch_ops;
    if maximum_batch_bytes > 64 * 1024 * 1024 - 4_096 {
        bail!("batch does not fit the bounded 64 MiB direct-I/O buffer");
    }
    Ok(Config {
        root: root.context("--root is required")?,
        output: output.context("--output is required")?,
        dataset_bytes: dataset_bytes.context("--dataset-bytes is required")?,
        value_bytes,
        batch_ops,
        sync_every_batches,
    })
}

fn options(dataset_bytes: u64, value_bytes: usize) -> BitcaskOptions {
    BitcaskOptions {
        max_segment_bytes: dataset_bytes.clamp(64 * 1024 * 1024, 1024 * 1024 * 1024),
        compaction_min_stale_ratio: 1.0,
        compaction_min_stale_bytes: u64::MAX / 2,
        wal_sync_every_n_writes: u64::MAX / 2,
        wal_sync_max_interval_ms: 60_000,
        max_key_bytes: 128,
        max_value_bytes: value_bytes,
        ..BitcaskOptions::default()
    }
}

fn direct_config(value_bytes: usize, batch_ops: usize) -> Result<DirectIoConfig> {
    let logical_bytes = value_bytes
        .checked_add(128)
        .and_then(|bytes| bytes.checked_mul(batch_ops))
        .context("direct buffer size overflow")?;
    let aligned_bytes = logical_bytes
        .checked_add(4_095)
        .map(|bytes| bytes / 4_096 * 4_096)
        .context("aligned direct buffer size overflow")?;
    Ok(DirectIoConfig {
        queue_depth: 256,
        alignment: 4_096,
        buffer_count: 4,
        buffer_bytes: aligned_bytes.max(2 * 1024 * 1024),
        max_eagain_retries: 8,
        fallback: DirectIoFallbackPolicy::Deny,
    })
}

fn command(sequence: u64, value: &Bytes) -> Result<WarmWriteCommand> {
    let key = Bytes::from(format!("soak-{sequence:020}"));
    Ok(WarmWriteCommand {
        sequence: WarmWriteSequence::new(sequence).context("sequence must be non-zero")?,
        key,
        operation: WarmWriteOperation::Upsert(ValueRecord {
            value: value.clone(),
            class: StorageClass::Warm,
            expires_at_ms: None,
        }),
    })
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    run_from_args(env::args().skip(1)).await
}

async fn run_from_args(args: impl IntoIterator<Item = String>) -> Result<()> {
    let config = parse_args_from(args)?;
    run_soak(config).await
}

async fn run_soak(config: Config) -> Result<()> {
    run_soak_with_faults(config, &NoSoakFaults).await
}

async fn run_soak_with_faults(config: Config, faults: &impl SoakFaults) -> Result<()> {
    if config.dataset_bytes < config.value_bytes as u64 {
        bail!("dataset must contain at least one value");
    }
    fs::create_dir_all(&config.root)?;
    create_output_parent(&config.output)?;
    let data_path = config.root.join("soak.log");
    let repository_options = options(config.dataset_bytes, config.value_bytes);
    let repository = Arc::new(BitcaskDiskRepository::open_with_options_and_backend(
        &data_path,
        repository_options,
        BitcaskWriteBackend::IoUring(direct_config(config.value_bytes, config.batch_ops)?),
    )?);
    let value = Bytes::from(vec![0xa5; config.value_bytes]);
    let target_records = config.dataset_bytes.div_ceil(config.value_bytes as u64);
    let started = Instant::now();
    let mut next_sequence = 1u64;
    let mut batch_number = 0usize;

    while next_sequence <= target_records {
        let remaining = (target_records - next_sequence + 1) as usize;
        let count = remaining.min(config.batch_ops);
        let commands = (0..count)
            .map(|offset| command(next_sequence + offset as u64, &value))
            .collect::<Result<Vec<_>>>();
        let commands = faults.resolve(SoakStage::Commands, commands)?;
        let persist_result = repository
            .persist_warm_batch(0, &commands)
            .await
            .map_err(Into::into);
        faults.resolve(SoakStage::Persist, persist_result)?;
        next_sequence += count as u64;
        batch_number += 1;
        if batch_number.is_multiple_of(config.sync_every_batches) {
            let sync_result = repository.sync().await.map_err(Into::into);
            faults.resolve(SoakStage::PeriodicSync, sync_result)?;
        }
    }
    let sync_result = repository.sync().await.map_err(Into::into);
    faults.resolve(SoakStage::FinalSync, sync_result)?;

    let sample_sequences = [1, target_records / 2 + 1, target_records];
    for sequence in sample_sequences {
        let key = format!("soak-{sequence:020}");
        let get_result = repository.get(key.as_bytes(), 0).await.map_err(Into::into);
        let recovered = faults.resolve(SoakStage::LiveGet, get_result)?;
        let verify_result = verify_record_contents(recovered, sequence, false, config.value_bytes);
        faults.resolve(SoakStage::LiveVerify, verify_result)?;
    }

    let telemetry = repository.telemetry();
    let backend = repository.backend_name();
    drop(repository);
    let reopen_result = BitcaskDiskRepository::open_with_options(&data_path, repository_options)
        .map_err(Into::into);
    let reopened = faults.resolve(SoakStage::Reopen, reopen_result)?;
    for sequence in sample_sequences {
        let key = format!("soak-{sequence:020}");
        let get_result = reopened.get(key.as_bytes(), 0).await.map_err(Into::into);
        let recovered = faults.resolve(SoakStage::RecoveredGet, get_result)?;
        let verify_result = verify_record_contents(recovered, sequence, true, config.value_bytes);
        faults.resolve(SoakStage::RecoveredVerify, verify_result)?;
    }
    drop(reopened);

    let report = SoakReport {
        schema_version: 1,
        generated_at_unix_ms: unix_time_ms(SystemTime::now()),
        backend,
        dataset_bytes: target_records.saturating_mul(config.value_bytes as u64),
        value_bytes: config.value_bytes,
        batch_ops: config.batch_ops,
        records_written: target_records,
        elapsed_ms: started.elapsed().as_millis(),
        verified_samples: sample_sequences.len(),
        telemetry: SoakTelemetry {
            bytes_written: telemetry.bytes_written,
            disk_queue_depth_current: telemetry.disk_queue_depth_current,
            disk_queue_depth_max: telemetry.disk_queue_depth_max,
            wal_sync_failures: telemetry.wal_sync_failure_count,
            segment_count: telemetry.segment_count,
            segment_total_bytes: telemetry.segment_total_bytes,
            direct_io_submissions: telemetry.direct_io_submissions,
            direct_io_completions: telemetry.direct_io_completions,
            direct_io_cqe_errors: telemetry.direct_io_cqe_errors,
            direct_io_cancellations: telemetry.direct_io_cancellations,
            direct_io_in_flight: telemetry.direct_io_in_flight,
            direct_io_in_flight_max: telemetry.direct_io_in_flight_max,
            direct_io_buffers_total: telemetry.direct_io_buffers_total,
            direct_io_buffers_free: telemetry.direct_io_buffers_free,
            fallback_activations: telemetry.direct_io_fallback_activations,
        },
    };
    let serialize_result = serde_json::to_vec_pretty(&report).map_err(Into::into);
    let encoded = faults.resolve(SoakStage::Serialize, serialize_result)?;
    fs::write(&config.output, encoded).map_err(Into::into)
}

fn unix_time_ms(time: SystemTime) -> u128 {
    time.duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis())
        .unwrap_or(0)
}

fn create_output_parent(output: &Path) -> Result<()> {
    if let Some(parent) = output.parent() {
        fs::create_dir_all(parent)?;
    }
    Ok(())
}

fn require_verification_record(
    record: Option<ValueRecord>,
    sequence: u64,
    recovered: bool,
) -> Result<ValueRecord> {
    match record {
        Some(record) => Ok(record),
        None if recovered => bail!("missing recovered verification key {sequence}"),
        None => bail!("missing verification key {sequence}"),
    }
}

fn verify_record_contents(
    record: Option<ValueRecord>,
    sequence: u64,
    recovered: bool,
    expected_value_bytes: usize,
) -> Result<()> {
    let record = require_verification_record(record, sequence, recovered)?;
    if record.value.len() == expected_value_bytes
        && record.value.first().copied() == Some(0xa5)
        && record.value.last().copied() == Some(0xa5)
    {
        return Ok(());
    }
    if recovered {
        bail!("recovery verification failed for sequence {sequence}");
    }
    bail!("verification failed for sequence {sequence}");
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]
    use bytes::Bytes;

    use super::{
        Config, NoSoakFaults, SoakFaults, SoakStage, command, create_output_parent, direct_config,
        options, parse_args_from, require_verification_record, run_from_args, run_soak,
        run_soak_with_faults, unix_time_ms, verify_record_contents,
    };
    use ultra_kv::domain::entities::record::ValueRecord;
    use ultra_kv::domain::entities::storage::StorageClass;

    struct InjectedSoakFault(SoakStage);

    impl SoakFaults for InjectedSoakFault {
        fn check(&self, stage: SoakStage) -> anyhow::Result<()> {
            if self.0 == stage {
                anyhow::bail!("injected {stage:?} failure");
            }
            Ok(())
        }
    }

    #[test]
    fn verification_record_distinguishes_live_recovery_and_missing_states() {
        create_output_parent(std::path::Path::new("/")).expect("root has no parent");
        let record = ValueRecord {
            value: Bytes::from_static(b"value"),
            class: StorageClass::Persistent,
            expires_at_ms: None,
        };
        assert_eq!(
            require_verification_record(Some(record.clone()), 1, false).expect("present record"),
            record
        );
        assert!(
            require_verification_record(None, 2, false)
                .expect_err("missing live record")
                .to_string()
                .contains("missing verification key 2")
        );
        assert!(
            require_verification_record(None, 3, true)
                .expect_err("missing recovered record")
                .to_string()
                .contains("missing recovered verification key 3")
        );

        assert!(verify_record_contents(Some(record.clone()), 1, false, 5).is_err());
        assert!(verify_record_contents(Some(record.clone()), 1, false, 4).is_err());
        let wrong_first = ValueRecord {
            value: Bytes::from_static(&[0, 0xa5, 0xa5, 0xa5, 0xa5]),
            ..record.clone()
        };
        assert!(verify_record_contents(Some(wrong_first), 1, false, 5).is_err());
        let wrong_last = ValueRecord {
            value: Bytes::from_static(&[0xa5, 0xa5, 0xa5, 0xa5, 0]),
            ..record.clone()
        };
        assert!(verify_record_contents(Some(wrong_last), 1, false, 5).is_err());
        assert!(
            verify_record_contents(Some(record.clone()), 1, true, 5)
                .expect_err("invalid recovered value")
                .to_string()
                .contains("recovery verification failed")
        );
        assert!(verify_record_contents(None, 2, false, 5).is_err());
        let valid = ValueRecord {
            value: Bytes::from_static(&[0xa5; 5]),
            ..record
        };
        verify_record_contents(Some(valid), 1, false, 5).expect("valid value");
        assert_eq!(
            unix_time_ms(std::time::UNIX_EPOCH + std::time::Duration::from_millis(7)),
            7
        );
        assert_eq!(
            unix_time_ms(std::time::UNIX_EPOCH - std::time::Duration::from_millis(1)),
            0
        );
    }

    #[test]
    fn arguments_parse_defaults_and_every_explicit_setting() {
        let config = parse(&[
            "--root",
            "/tmp/root",
            "--output",
            "/tmp/report.json",
            "--dataset-bytes",
            "8192",
        ])
        .expect("default options");
        assert_eq!(config.root, std::path::Path::new("/tmp/root"));
        assert_eq!(config.output, std::path::Path::new("/tmp/report.json"));
        assert_eq!(config.dataset_bytes, 8_192);
        assert_eq!(config.value_bytes, 64 * 1_024);
        assert_eq!(config.batch_ops, 16);
        assert_eq!(config.sync_every_batches, 256);

        let config = parse(&[
            "--root",
            "/tmp/root",
            "--output",
            "/tmp/report.json",
            "--dataset-bytes",
            "16KiB",
            "--value-bytes",
            "4KiB",
            "--batch-ops",
            "2",
            "--sync-every-batches",
            "1",
        ])
        .expect("explicit options");
        assert_eq!(config.value_bytes, 4_096);
        assert_eq!(config.batch_ops, 2);
        assert_eq!(config.sync_every_batches, 1);
    }

    #[test]
    fn arguments_reject_missing_unknown_and_unbounded_values() {
        for args in [
            vec!["--root"],
            vec!["--unknown", "value"],
            vec!["--output", "/tmp/out", "--dataset-bytes", "1"],
            vec!["--root", "/tmp/root", "--dataset-bytes", "1"],
            vec!["--root", "/tmp/root", "--output", "/tmp/out"],
        ] {
            assert!(parse(&args).is_err(), "args must fail: {args:?}");
        }

        for (option, value) in [
            ("--value-bytes", "0"),
            ("--value-bytes", "1048577"),
            ("--batch-ops", "0"),
            ("--batch-ops", "1025"),
            ("--sync-every-batches", "0"),
        ] {
            let args = [
                "--root",
                "/tmp/root",
                "--output",
                "/tmp/out",
                "--dataset-bytes",
                "1",
                option,
                value,
            ];
            assert!(parse(&args).is_err(), "{option}={value} must fail");
        }

        assert!(
            parse(&[
                "--root",
                "/tmp/root",
                "--output",
                "/tmp/out",
                "--dataset-bytes",
                "1",
                "--value-bytes",
                "1048576",
                "--batch-ops",
                "1024",
            ])
            .is_err()
        );
        for option in ["--value-bytes", "--batch-ops", "--sync-every-batches"] {
            assert!(
                parse(&[
                    "--root",
                    "/tmp/root",
                    "--output",
                    "/tmp/out",
                    "--dataset-bytes",
                    "1",
                    option,
                    "not-a-number",
                ])
                .is_err()
            );
        }
        assert!(
            parse(&[
                "--root",
                "/tmp/root",
                "--output",
                "/tmp/out",
                "--dataset-bytes",
                "not-a-number",
            ])
            .is_err()
        );
    }

    #[test]
    fn storage_options_direct_buffers_and_commands_enforce_boundaries() {
        let minimum = options(1, 4_096);
        assert_eq!(minimum.max_segment_bytes, 64 * 1_024 * 1_024);
        assert_eq!(minimum.max_value_bytes, 4_096);
        let maximum = options(u64::MAX, 8_192);
        assert_eq!(maximum.max_segment_bytes, 1_024 * 1_024 * 1_024);

        let direct = direct_config(4_096, 2).expect("direct config");
        assert_eq!(direct.alignment, 4_096);
        assert_eq!(direct.buffer_bytes, 2 * 1_024 * 1_024);
        assert!(direct_config(usize::MAX, 2).is_err());
        assert!(direct_config(usize::MAX - 128, usize::MAX).is_err());
        assert!(direct_config(usize::MAX - 128, 1).is_err());

        let value = Bytes::from_static(b"value");
        let write = command(1, &value).expect("valid command");
        assert_eq!(write.sequence.get(), 1);
        assert_eq!(write.key.as_ref(), b"soak-00000000000000000001");
        assert!(command(0, &value).is_err());
    }

    #[tokio::test]
    async fn minimal_direct_io_soak_persists_recovers_and_writes_report()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp = tempfile::tempdir()?;
        let output = temp.path().join("report.json");
        run_from_args([
            "--root".to_string(),
            temp.path().join("data").to_string_lossy().into_owned(),
            "--output".to_string(),
            output.to_string_lossy().into_owned(),
            "--dataset-bytes".to_string(),
            "8192".to_string(),
            "--value-bytes".to_string(),
            "4096".to_string(),
            "--batch-ops".to_string(),
            "1".to_string(),
            "--sync-every-batches".to_string(),
            "2".to_string(),
        ])
        .await?;

        let report: serde_json::Value = serde_json::from_slice(std::fs::read(output)?.as_slice())?;
        assert_eq!(report["schema_version"], 1);
        assert_eq!(report["records_written"], 2);
        assert_eq!(report["verified_samples"], 3);
        assert_eq!(report["value_bytes"], 4_096);
        assert!(
            report["telemetry"]["direct_io_submissions"]
                .as_u64()
                .unwrap_or(0)
                > 0
        );
        Ok(())
    }

    #[tokio::test]
    async fn soak_rejects_a_dataset_smaller_than_one_value() {
        let temp = tempfile::tempdir().expect("temporary soak directory");
        let error = run_soak(Config {
            root: temp.path().join("data"),
            output: temp.path().join("report.json"),
            dataset_bytes: 4_095,
            value_bytes: 4_096,
            batch_ops: 1,
            sync_every_batches: 1,
        })
        .await
        .expect_err("undersized dataset");
        assert!(error.to_string().contains("at least one value"));

        assert!(
            run_from_args(["--root".to_string()])
                .await
                .expect_err("entrypoint must propagate argument errors")
                .to_string()
                .contains("missing value")
        );
    }

    #[tokio::test]
    async fn soak_reports_output_directory_and_repository_open_failures() {
        let temp = tempfile::tempdir().expect("temporary soak directory");
        let occupied = temp.path().join("occupied");
        std::fs::write(&occupied, b"file").expect("occupied output parent");
        let error = run_soak(Config {
            root: temp.path().join("output-parent-data"),
            output: occupied.join("report.json"),
            dataset_bytes: 4_096,
            value_bytes: 4_096,
            batch_ops: 1,
            sync_every_batches: 1,
        })
        .await
        .expect_err("output parent must fail");
        assert_eq!(
            error
                .downcast_ref::<std::io::Error>()
                .map(std::io::Error::kind),
            Some(std::io::ErrorKind::AlreadyExists)
        );

        let root = temp.path().join("repository-open-data");
        std::fs::create_dir_all(root.join("soak.log.segment.00000000000000000001"))
            .expect("occupied segment path");
        let error = run_soak(Config {
            root,
            output: temp.path().join("repository-open-report.json"),
            dataset_bytes: 4_096,
            value_bytes: 4_096,
            batch_ops: 1,
            sync_every_batches: 1,
        })
        .await
        .expect_err("repository data path must fail");
        assert!(error.to_string().contains("directory") || error.to_string().contains("Directory"));

        let root_file = temp.path().join("root-file");
        std::fs::write(&root_file, b"occupied root").expect("root file fixture");
        let error = run_soak(Config {
            root: root_file,
            output: temp.path().join("root-file-report.json"),
            dataset_bytes: 4_096,
            value_bytes: 4_096,
            batch_ops: 1,
            sync_every_batches: 1,
        })
        .await
        .expect_err("root directory creation must fail");
        assert_eq!(
            error
                .downcast_ref::<std::io::Error>()
                .map(std::io::Error::kind),
            Some(std::io::ErrorKind::AlreadyExists)
        );

        let error = run_soak(Config {
            root: temp.path().join("direct-config-error-data"),
            output: temp.path().join("direct-config-error.json"),
            dataset_bytes: u64::MAX,
            value_bytes: usize::MAX,
            batch_ops: 2,
            sync_every_batches: 1,
        })
        .await
        .expect_err("direct buffer overflow must fail before repository open");
        assert!(error.to_string().contains("direct buffer size overflow"));
    }

    #[tokio::test]
    async fn soak_propagates_every_operational_stage_failure() {
        assert!(
            NoSoakFaults
                .resolve::<()>(
                    SoakStage::Commands,
                    Err(anyhow::anyhow!("underlying soak failure")),
                )
                .is_err()
        );
        for stage in [
            SoakStage::Commands,
            SoakStage::Persist,
            SoakStage::PeriodicSync,
            SoakStage::FinalSync,
            SoakStage::LiveGet,
            SoakStage::LiveVerify,
            SoakStage::Reopen,
            SoakStage::RecoveredGet,
            SoakStage::RecoveredVerify,
            SoakStage::Serialize,
        ] {
            let temp = tempfile::tempdir().expect("temporary staged soak directory");
            let error = run_soak_with_faults(
                Config {
                    root: temp.path().join("data"),
                    output: temp.path().join("report.json"),
                    dataset_bytes: 4_096,
                    value_bytes: 4_096,
                    batch_ops: 1,
                    sync_every_batches: 1,
                },
                &InjectedSoakFault(stage),
            )
            .await
            .expect_err("injected soak stage must propagate");
            assert!(
                error.to_string().contains(&format!("{stage:?}")),
                "unexpected {stage:?} error: {error}"
            );
        }
    }

    fn parse(args: &[&str]) -> anyhow::Result<Config> {
        parse_args_from(args.iter().map(|value| (*value).to_string()))
    }
}
