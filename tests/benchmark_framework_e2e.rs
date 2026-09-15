use std::fs;

use tokio::process::Command;
use ultra_kv::benchmark_framework::run_cli;

#[tokio::test]
async fn benchmark_cli_runs_isolated_ultrakv_cases_and_writes_every_artifact()
-> Result<(), Box<dyn std::error::Error>> {
    let temp = tempfile::tempdir()?;
    let data_root = temp.path().join("data");
    let output_root = temp.path().join("reports");
    fs::create_dir_all(&data_root)?;
    fs::create_dir_all(&output_root)?;

    run_cli(&[
        "--engines".into(),
        "ultrakv_ram".into(),
        "--ultrakv-ram-local".into(),
        "--scenarios".into(),
        "ttl,delete".into(),
        "--dataset".into(),
        "2".into(),
        "--value-size".into(),
        "8".into(),
        "--concurrency".into(),
        "1".into(),
        "--warmup-secs".into(),
        "0".into(),
        "--duration-secs".into(),
        "1".into(),
        "--repeats".into(),
        "1".into(),
        "--slow-op-threshold-ms".into(),
        "1".into(),
        "--slow-op-max-samples".into(),
        "4".into(),
        "--data-root".into(),
        data_root.to_string_lossy().into_owned(),
        "--output".into(),
        output_root.to_string_lossy().into_owned(),
    ])
    .await?;

    let run_dir = fs::read_dir(&output_root)?
        .next()
        .transpose()?
        .expect("timestamped report directory")
        .path();
    for artifact in ["report.json", "report.csv", "report.md", "report.html"] {
        assert!(run_dir.join(artifact).is_file(), "missing {artifact}");
    }
    let graph_dir = run_dir.join("graphs");
    assert_eq!(fs::read_dir(&graph_dir)?.count(), 12);
    for scenario in ["ttl", "delete"] {
        for metric in [
            "throughput",
            "latency_p99",
            "cpu",
            "ram",
            "iops",
            "scalability",
        ] {
            let name = format!("{metric}_{scenario}_ds2_v8.svg");
            assert!(graph_dir.join(&name).is_file(), "missing {name}");
        }
    }
    let markdown = fs::read_to_string(run_dir.join("report.md"))?;
    let html = fs::read_to_string(run_dir.join("report.html"))?;
    for name in ["throughput_ttl_ds2_v8.svg", "throughput_delete_ds2_v8.svg"] {
        assert!(markdown.contains(format!("(graphs/{name})").as_str()));
        assert!(html.contains(format!("src=\"graphs/{name}\"").as_str()));
    }
    assert_eq!(fs::read_dir(&data_root)?.count(), 0);

    let report: serde_json::Value =
        serde_json::from_slice(fs::read(run_dir.join("report.json"))?.as_slice())?;
    assert_eq!(report["schema_version"], 13);
    assert_eq!(report["runs"].as_array().map(Vec::len), Some(2));
    assert!(report["runs"][0]["monitored_pid"].as_u64().is_some());
    assert!(
        report["runs"][0]["memory_footprint"]["loaded_rss_bytes"]
            .as_u64()
            .is_some_and(|value| value > 0)
    );
    assert!(
        report["methodology"]["correctness_validation"]
            .as_str()
            .is_some_and(|value| value.contains("compared byte-for-byte"))
    );
    Ok(())
}

#[tokio::test]
async fn benchmark_main_binary_executes_hybrid_warmup_and_measurement()
-> Result<(), Box<dyn std::error::Error>> {
    let temp = tempfile::tempdir()?;
    let data_root = temp.path().join("data");
    let output_root = temp.path().join("reports");
    fs::create_dir_all(&data_root)?;
    fs::create_dir_all(&output_root)?;

    let output = Command::new(env!("CARGO_BIN_EXE_ultra-kv"))
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .arg("benchmark")
        .args([
            "--engines",
            "ultrakv_hybrid",
            "--scenarios",
            "mixed",
            "--dataset",
            "2",
            "--value-size",
            "8",
            "--concurrency",
            "1",
            "--warmup-secs",
            "1",
            "--duration-secs",
            "1",
            "--repeats",
            "1",
            "--slow-op-threshold-ms",
            "1",
            "--slow-op-max-samples",
            "4",
            "--data-root",
            data_root.to_string_lossy().as_ref(),
            "--output",
            output_root.to_string_lossy().as_ref(),
        ])
        .output()
        .await?;

    assert!(
        output.status.success(),
        "benchmark binary failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let run_dir = fs::read_dir(&output_root)?
        .next()
        .transpose()?
        .expect("binary report directory")
        .path();
    assert!(run_dir.join("report.json").is_file());
    assert_eq!(fs::read_dir(&data_root)?.count(), 0);
    Ok(())
}

#[tokio::test]
async fn benchmark_main_binary_exercises_both_native_v2_hot_engines()
-> Result<(), Box<dyn std::error::Error>> {
    let temp = tempfile::tempdir()?;
    let data_root = temp.path().join("data");
    let output_root = temp.path().join("reports");
    fs::create_dir_all(&data_root)?;
    fs::create_dir_all(&output_root)?;

    let output = Command::new(env!("CARGO_BIN_EXE_ultra-kv"))
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .arg("benchmark")
        .args([
            "--engines",
            "ultrakv_ram,ultrakv_ram_shared_nothing",
            "--ultrakv-ram-local",
            "--scenarios",
            "get",
            "--dataset",
            "4",
            "--value-size",
            "8",
            "--concurrency",
            "1",
            "--warmup-secs",
            "0",
            "--duration-secs",
            "1",
            "--repeats",
            "1",
            "--data-root",
            data_root.to_string_lossy().as_ref(),
            "--output",
            output_root.to_string_lossy().as_ref(),
        ])
        .output()
        .await?;

    assert!(
        output.status.success(),
        "targeted HOT benchmark failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let run_dir = fs::read_dir(&output_root)?
        .next()
        .transpose()?
        .expect("targeted HOT report directory")
        .path();
    let report: serde_json::Value =
        serde_json::from_slice(fs::read(run_dir.join("report.json"))?.as_slice())?;
    assert_eq!(report["runs"].as_array().map(Vec::len), Some(2));
    assert!(
        report["runs"]
            .as_array()
            .is_some_and(|runs| runs.iter().all(|run| {
                run["protocol"] == "UltraKV Native v2/Direct Binary"
                    && run["failed_ops"] == 0
                    && run["engine"]
                        .as_str()
                        .is_some_and(|name| name.contains("HOT"))
            }))
    );
    Ok(())
}
