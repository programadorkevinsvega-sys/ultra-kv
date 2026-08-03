use ultra_kv::benchmark_framework::config::parse_config;
use ultra_kv::benchmark_framework::model::{BenchmarkCaseOrder, EngineKind, ScenarioKind};

fn args(values: &[&str]) -> Vec<String> {
    ["--data-root", "/tmp/ultrakv-benchmark-config"]
        .into_iter()
        .chain(values.iter().copied())
        .map(str::to_string)
        .collect()
}

#[test]
fn every_engine_scenario_and_cli_setting_parses_with_stable_deduplication() {
    let config = parse_config(&args(&[
        "--engines",
        "ultrakv,redis,dragonfly,keydb,valkey,ultrakv_ram,ultrakv_ram_shared_nothing,ultrakv_bitcask,ultrakv_bitcask_persistent,ultrakv_disk,ultrakv_hybrid,ultrakv_persistent,redis_memory,redis_aof",
        "--scenarios",
        "get,put,mixed,mixed_50_50,mixed_90_10,eviction,promotion,bulkload,rand_reads,seq_reads,rand_writes,update,del,ttl,get",
        "--dataset",
        "1,2,2",
        "--value-size",
        "8B,16B,16",
        "--threads",
        "1,2,2",
        "--pipeline-depth",
        "8",
        "--duration-secs",
        "3",
        "--warmup-secs",
        "0",
        "--repeats",
        "2",
        "--slow-op-threshold-ms",
        "7",
        "--slow-op-max-samples",
        "9",
        "--case-order",
        "fixed",
        "--generator-cpuset",
        "0-1",
        "--engine-cpuset",
        "2-3",
        "--redis-endpoint",
        "127.0.0.1:6379",
        "--redis-pid",
        "101",
        "--redis-aof-endpoint",
        "127.0.0.1:6383",
        "--redis-aof-pid",
        "104",
        "--redis-aof-data-dir",
        "/tmp/redis-aof",
        "--valkey-endpoint",
        "127.0.0.1:6381",
        "--valkey-pid",
        "102",
        "--dragonfly-endpoint",
        "127.0.0.1:6382",
        "--dragonfly-pid",
        "103",
        "--output",
        "/tmp/ultrakv-benchmark-reports",
    ]))
    .expect("complete benchmark configuration");

    assert_eq!(
        config.engines,
        vec![
            EngineKind::UltraKvRam,
            EngineKind::UltraKvDisk,
            EngineKind::UltraKvHybrid,
            EngineKind::RedisMemory,
            EngineKind::RedisAof,
            EngineKind::Dragonfly,
            EngineKind::Keydb,
            EngineKind::Valkey,
            EngineKind::UltraKvRamSharedNothing,
            EngineKind::UltraKvBitcask,
            EngineKind::UltraKvBitcaskPersistent,
            EngineKind::UltraKvPersistent,
        ]
    );
    assert_eq!(config.scenarios, ScenarioKind::all());
    assert_eq!(config.datasets, vec![1, 2]);
    assert_eq!(config.value_sizes, vec![8, 16]);
    assert_eq!(config.concurrency_levels, vec![1, 2]);
    assert_eq!(config.pipeline_depth, 8);
    assert_eq!(config.duration_secs, 3);
    assert_eq!(config.warmup_secs, 0);
    assert_eq!(config.repeats, 2);
    assert_eq!(config.slow_op_threshold_ms, 7);
    assert_eq!(config.slow_op_max_samples, 9);
    assert_eq!(config.case_order, BenchmarkCaseOrder::Fixed);
    assert_eq!(config.generator_cpuset.as_deref(), Some("0-1"));
    assert_eq!(config.engine_cpuset.as_deref(), Some("2-3"));
    assert_eq!(config.output_dir, "/tmp/ultrakv-benchmark-reports");
}

#[test]
fn default_matrix_uses_all_scenarios_and_repository_storage() {
    let config = parse_config(&[]).expect("repository defaults");

    assert_eq!(
        config.engines,
        vec![
            EngineKind::UltraKvRam,
            EngineKind::UltraKvDisk,
            EngineKind::UltraKvHybrid,
            EngineKind::RedisMemory,
            EngineKind::RedisAof,
        ]
    );
    assert_eq!(config.scenarios, ScenarioKind::all());
    assert_eq!(config.case_order, BenchmarkCaseOrder::Balanced);
    assert!(!config.data_root.is_empty());
    assert!(!config.concurrency_levels.is_empty());
}

#[test]
fn malformed_and_unbounded_cli_values_are_rejected() {
    let missing_value_flags = [
        "--engines",
        "--scenarios",
        "--dataset",
        "--value-size",
        "--concurrency",
        "--pipeline-depth",
        "--duration-secs",
        "--warmup-secs",
        "--repeats",
        "--slow-op-threshold-ms",
        "--slow-op-max-samples",
        "--case-order",
        "--generator-cpuset",
        "--engine-cpuset",
        "--ultrakv-ram-endpoint",
        "--ultrakv-ram-metrics-endpoint",
        "--redis-endpoint",
        "--redis-pid",
        "--redis-metrics-agent-endpoint",
        "--redis-aof-endpoint",
        "--redis-aof-pid",
        "--redis-aof-metrics-agent-endpoint",
        "--redis-aof-data-dir",
        "--valkey-endpoint",
        "--valkey-pid",
        "--valkey-metrics-agent-endpoint",
        "--dragonfly-endpoint",
        "--dragonfly-pid",
        "--dragonfly-metrics-agent-endpoint",
        "--data-root",
        "--output",
    ];
    for flag in missing_value_flags {
        let error = parse_config(&args(&[flag])).expect_err(flag);
        assert!(
            error.to_string().contains("requires a value"),
            "{flag}: {error}"
        );
    }

    let invalid_cases = [
        (vec!["--dataset", "x"], "usize list"),
        (vec!["--value-size", "x"], "byte-size list"),
        (vec!["--concurrency", "x"], "usize list"),
        (vec!["--pipeline-depth", "x"], "must be usize"),
        (vec!["--duration-secs", "x"], "must be u64"),
        (vec!["--warmup-secs", "x"], "must be u64"),
        (vec!["--repeats", "x"], "must be usize"),
        (vec!["--slow-op-threshold-ms", "x"], "must be u64"),
        (vec!["--slow-op-max-samples", "x"], "must be usize"),
        (
            vec!["--case-order", "unknown"],
            "unknown benchmark case order",
        ),
        (
            vec!["--generator-cpuset", "3-1"],
            "invalid generator CPU set",
        ),
        (vec!["--engine-cpuset", "bad"], "invalid engine CPU set"),
        (vec!["--redis-pid", "x"], "must be u32"),
        (vec!["--duration-secs", "0"], "duration_secs must be > 0"),
        (vec!["--repeats", "0"], "repeats must be > 0"),
        (
            vec!["--slow-op-threshold-ms", "0"],
            "slow_op_threshold_ms must be > 0",
        ),
        (
            vec!["--slow-op-max-samples", "0"],
            "slow_op_max_samples must be > 0",
        ),
        (vec!["--concurrency", "0"], "concurrency levels must be > 0"),
        (vec!["--concurrency", "4097"], "exceeds safety limit"),
        (
            vec!["--pipeline-depth", "0"],
            "pipeline depth must be between",
        ),
        (
            vec!["--pipeline-depth", "4097"],
            "pipeline depth must be between",
        ),
        (vec!["--engines", "unknown"], "unknown engine token"),
        (vec!["--scenarios", "unknown"], "unknown scenario token"),
        (vec!["--data-root", " "], "data root must not be empty"),
        (
            vec!["--ultrakv-ram-endpoint", "127.0.0.1:6380"],
            "--ultrakv-ram-metrics-endpoint is required",
        ),
        (
            vec!["--ultrakv-ram-metrics-agent-endpoint", "127.0.0.1:6410"],
            "unknown benchmark arg",
        ),
        (
            vec!["--redis-endpoint", "127.0.0.1:6379"],
            "--redis-pid or --redis-metrics-agent-endpoint is required",
        ),
        (vec!["--redis-pid", "0"], "--redis-pid must be > 0"),
        (vec!["--unknown"], "unknown benchmark arg"),
    ];
    for (values, expected) in invalid_cases {
        let error = parse_config(&args(values.as_slice())).expect_err(expected);
        assert!(
            error.to_string().contains(expected),
            "{values:?}: expected {expected:?}, got {error}"
        );
    }
}
