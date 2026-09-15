use std::env;

use anyhow::{Context, Result, bail};

use crate::benchmark_framework::environment::load_repository_dotenv;
use crate::benchmark_framework::metrics::affinity::parse_cpu_set;
use crate::benchmark_framework::model::{
    BenchmarkCaseOrder, BenchmarkConfig, BenchmarkMetricsAgents, EngineKind, HardwareCounterMode,
    ScenarioKind,
};
use crate::infrastructure::protocol::V2_MAX_PIPELINE_OPS;
use crate::shared::capacity::parse_byte_size;

const MAX_BENCHMARK_CONCURRENCY: usize = 4_096;

pub fn parse_config(args: &[String]) -> Result<BenchmarkConfig> {
    parse_config_with_loader(args, load_dotenv)
}

fn parse_config_with_loader(
    args: &[String],
    loader: impl FnOnce() -> Result<()>,
) -> Result<BenchmarkConfig> {
    loader()?;
    parse_loaded_config(args, env::var("ULTRA_KV_BENCH_TMPDIR").ok())
}

fn parse_loaded_config(args: &[String], mut data_root: Option<String>) -> Result<BenchmarkConfig> {
    let cpu_threads = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);

    let mut engines_raw = String::from("ultrakv,redis");
    let mut scenarios_raw = String::from("all");
    let mut datasets = vec![16_384usize];
    let mut value_sizes = vec![256usize];
    let mut concurrency_levels = auto_concurrency(cpu_threads);
    let mut pipeline_depth = non_empty_env("ULTRA_KV_BENCH_PIPELINE_DEPTH")
        .context("ULTRA_KV_BENCH_PIPELINE_DEPTH is required")?
        .parse::<usize>()
        .context("ULTRA_KV_BENCH_PIPELINE_DEPTH must be usize")?;
    let mut prefill_concurrency = non_empty_env("ULTRA_KV_BENCH_PREFILL_CONCURRENCY")
        .context("ULTRA_KV_BENCH_PREFILL_CONCURRENCY is required")?
        .parse::<usize>()
        .context("ULTRA_KV_BENCH_PREFILL_CONCURRENCY must be usize")?;
    let mut reuse_prepared_dataset = non_empty_env("ULTRA_KV_BENCH_REUSE_PREPARED_DATASET")
        .context("ULTRA_KV_BENCH_REUSE_PREPARED_DATASET is required")?
        .parse::<bool>()
        .context("ULTRA_KV_BENCH_REUSE_PREPARED_DATASET must be true or false")?;
    let mut duration_secs = 8u64;
    let mut warmup_secs = 2u64;
    let mut repeats = 3usize;
    let mut slow_op_threshold_ms = 100u64;
    let mut slow_op_max_samples = 256usize;
    let mut case_order = non_empty_env("ULTRA_KV_BENCH_CASE_ORDER")
        .map(|raw| parse_case_order(raw.as_str()))
        .transpose()?
        .unwrap_or_default();
    let mut generator_cpuset = non_empty_env("ULTRA_KV_BENCH_GENERATOR_CPUSET");
    let mut engine_cpuset = non_empty_env("ULTRA_KV_BENCH_ENGINE_CPUSET");
    let mut hardware_counter_mode = non_empty_env("ULTRA_KV_BENCH_PERF_MODE")
        .map(|raw| parse_hardware_counter_mode(raw.as_str()))
        .transpose()?
        .unwrap_or_default();
    let perf_l2_references_event = non_empty_env("ULTRA_KV_BENCH_PERF_L2_REFERENCES_EVENT");
    let perf_l2_misses_event = non_empty_env("ULTRA_KV_BENCH_PERF_L2_MISSES_EVENT");
    let ultrakv_ram_endpoint_env = non_empty_env("ULTRA_KV_BENCH_ULTRAKV_RAM_ENDPOINT");
    let mut ultrakv_ram_endpoint = None::<String>;
    let mut ultrakv_ram_metrics_endpoint =
        non_empty_env("ULTRA_KV_BENCH_ULTRAKV_RAM_METRICS_ENDPOINT");
    let mut ultrakv_ram_endpoint_from_cli = false;
    let mut ultrakv_ram_metrics_endpoint_from_cli = false;
    let mut force_local_ultrakv_ram = false;
    let redis_endpoint_env = non_empty_env("ULTRA_KV_BENCH_REDIS_ENDPOINT");
    let mut redis_endpoint = None::<String>;
    let mut redis_pid = None::<u32>;
    let mut redis_agent_endpoint = non_empty_env("ULTRA_KV_BENCH_REDIS_METRICS_AGENT_ENDPOINT");
    let redis_aof_endpoint_env = non_empty_env("ULTRA_KV_BENCH_REDIS_AOF_ENDPOINT");
    let mut redis_aof_endpoint = None::<String>;
    let mut redis_aof_pid = None::<u32>;
    let mut redis_aof_data_dir = non_empty_env("ULTRA_KV_BENCH_REDIS_AOF_DATA_DIR");
    let mut redis_aof_agent_endpoint =
        non_empty_env("ULTRA_KV_BENCH_REDIS_AOF_METRICS_AGENT_ENDPOINT");
    let valkey_endpoint_env = non_empty_env("ULTRA_KV_BENCH_VALKEY_ENDPOINT");
    let mut valkey_endpoint = None::<String>;
    let mut valkey_pid = None::<u32>;
    let mut valkey_agent_endpoint = non_empty_env("ULTRA_KV_BENCH_VALKEY_METRICS_AGENT_ENDPOINT");
    let dragonfly_endpoint_env = non_empty_env("ULTRA_KV_BENCH_DRAGONFLY_ENDPOINT");
    let mut dragonfly_endpoint = None::<String>;
    let mut dragonfly_pid = None::<u32>;
    let mut dragonfly_agent_endpoint =
        non_empty_env("ULTRA_KV_BENCH_DRAGONFLY_METRICS_AGENT_ENDPOINT");
    let ultrakv_metrics_token = non_empty_env("ULTRA_KV_BENCH_EMBEDDED_METRICS_TOKEN");
    let metrics_agent_token = non_empty_env("ULTRA_KV_BENCH_METRICS_AGENT_TOKEN");
    let metrics_agent_request_timeout_ms =
        non_empty_env("ULTRA_KV_BENCH_METRICS_AGENT_REQUEST_TIMEOUT_MS")
            .context("ULTRA_KV_BENCH_METRICS_AGENT_REQUEST_TIMEOUT_MS is required")?
            .parse::<u64>()
            .context("ULTRA_KV_BENCH_METRICS_AGENT_REQUEST_TIMEOUT_MS must be u64")?;
    let mut output_dir = String::from("reports");

    let mut idx = 0usize;
    while idx < args.len() {
        match args[idx].as_str() {
            "--engines" => {
                let next = args.get(idx + 1).context("--engines requires a value")?;
                engines_raw = next.clone();
                idx += 2;
            }
            "--scenarios" => {
                let next = args.get(idx + 1).context("--scenarios requires a value")?;
                scenarios_raw = next.clone();
                idx += 2;
            }
            "--dataset" => {
                let next = args.get(idx + 1).context("--dataset requires a value")?;
                datasets = parse_usize_csv(next).context("--dataset must be usize list")?;
                idx += 2;
            }
            "--value-size" => {
                let next = args.get(idx + 1).context("--value-size requires a value")?;
                value_sizes =
                    parse_byte_size_csv(next).context("--value-size must be a byte-size list")?;
                idx += 2;
            }
            "--concurrency" | "--threads" => {
                let next = args
                    .get(idx + 1)
                    .context("--concurrency requires a value")?;
                concurrency_levels =
                    parse_usize_csv(next).context("--concurrency must be usize list")?;
                idx += 2;
            }
            "--pipeline-depth" => {
                let next = args
                    .get(idx + 1)
                    .context("--pipeline-depth requires a value")?;
                pipeline_depth = next
                    .parse::<usize>()
                    .context("--pipeline-depth must be usize")?;
                idx += 2;
            }
            "--prefill-concurrency" => {
                let next = args
                    .get(idx + 1)
                    .context("--prefill-concurrency requires a value")?;
                prefill_concurrency = next
                    .parse::<usize>()
                    .context("prefill-concurrency must be usize")?;
                idx += 2;
            }
            "--reuse-prepared-dataset" => {
                let next = args
                    .get(idx + 1)
                    .context("--reuse-prepared-dataset requires true or false")?;
                reuse_prepared_dataset = next
                    .parse::<bool>()
                    .context("--reuse-prepared-dataset must be true or false")?;
                idx += 2;
            }
            "--duration-secs" => {
                let next = args
                    .get(idx + 1)
                    .context("--duration-secs requires a value")?;
                duration_secs = next.parse::<u64>().context("duration-secs must be u64")?;
                idx += 2;
            }
            "--warmup-secs" => {
                let next = args
                    .get(idx + 1)
                    .context("--warmup-secs requires a value")?;
                warmup_secs = next.parse::<u64>().context("warmup-secs must be u64")?;
                idx += 2;
            }
            "--repeats" => {
                let next = args.get(idx + 1).context("--repeats requires a value")?;
                repeats = next.parse::<usize>().context("repeats must be usize")?;
                idx += 2;
            }
            "--slow-op-threshold-ms" => {
                let next = args
                    .get(idx + 1)
                    .context("--slow-op-threshold-ms requires a value")?;
                slow_op_threshold_ms = next
                    .parse::<u64>()
                    .context("slow-op-threshold-ms must be u64")?;
                idx += 2;
            }
            "--slow-op-max-samples" => {
                let next = args
                    .get(idx + 1)
                    .context("--slow-op-max-samples requires a value")?;
                slow_op_max_samples = next
                    .parse::<usize>()
                    .context("slow-op-max-samples must be usize")?;
                idx += 2;
            }
            "--case-order" => {
                let next = args.get(idx + 1).context("--case-order requires a value")?;
                case_order = parse_case_order(next)?;
                idx += 2;
            }
            "--generator-cpuset" => {
                let next = args
                    .get(idx + 1)
                    .context("--generator-cpuset requires a value")?;
                generator_cpuset = Some(next.clone());
                idx += 2;
            }
            "--engine-cpuset" => {
                let next = args
                    .get(idx + 1)
                    .context("--engine-cpuset requires a value")?;
                engine_cpuset = Some(next.clone());
                idx += 2;
            }
            "--hardware-counters" => {
                let next = args
                    .get(idx + 1)
                    .context("--hardware-counters requires a value")?;
                hardware_counter_mode = parse_hardware_counter_mode(next)?;
                idx += 2;
            }
            "--ultrakv-ram-endpoint" => {
                let next = args
                    .get(idx + 1)
                    .context("--ultrakv-ram-endpoint requires a value")?;
                ultrakv_ram_endpoint = Some(next.clone());
                ultrakv_ram_endpoint_from_cli = true;
                idx += 2;
            }
            "--ultrakv-ram-metrics-endpoint" => {
                let next = args
                    .get(idx + 1)
                    .context("--ultrakv-ram-metrics-endpoint requires a value")?;
                ultrakv_ram_metrics_endpoint = Some(next.clone());
                ultrakv_ram_metrics_endpoint_from_cli = true;
                idx += 2;
            }
            "--ultrakv-ram-local" => {
                force_local_ultrakv_ram = true;
                idx += 1;
            }
            "--redis-endpoint" => {
                let next = args
                    .get(idx + 1)
                    .context("--redis-endpoint requires a value")?;
                redis_endpoint = Some(next.clone());
                idx += 2;
            }
            "--redis-metrics-agent-endpoint" => {
                let next = args
                    .get(idx + 1)
                    .context("--redis-metrics-agent-endpoint requires a value")?;
                redis_agent_endpoint = Some(next.clone());
                idx += 2;
            }
            "--redis-pid" => {
                let next = args.get(idx + 1).context("--redis-pid requires a value")?;
                redis_pid = Some(parse_pid(next, "--redis-pid")?);
                idx += 2;
            }
            "--redis-aof-endpoint" => {
                let next = args
                    .get(idx + 1)
                    .context("--redis-aof-endpoint requires a value")?;
                redis_aof_endpoint = Some(next.clone());
                idx += 2;
            }
            "--redis-aof-pid" => {
                let next = args
                    .get(idx + 1)
                    .context("--redis-aof-pid requires a value")?;
                redis_aof_pid = Some(parse_pid(next, "--redis-aof-pid")?);
                idx += 2;
            }
            "--redis-aof-data-dir" => {
                let next = args
                    .get(idx + 1)
                    .context("--redis-aof-data-dir requires a value")?;
                redis_aof_data_dir = Some(next.clone());
                idx += 2;
            }
            "--redis-aof-metrics-agent-endpoint" => {
                let next = args
                    .get(idx + 1)
                    .context("--redis-aof-metrics-agent-endpoint requires a value")?;
                redis_aof_agent_endpoint = Some(next.clone());
                idx += 2;
            }
            "--valkey-endpoint" => {
                let next = args
                    .get(idx + 1)
                    .context("--valkey-endpoint requires a value")?;
                valkey_endpoint = Some(next.clone());
                idx += 2;
            }
            "--valkey-pid" => {
                let next = args.get(idx + 1).context("--valkey-pid requires a value")?;
                valkey_pid = Some(parse_pid(next, "--valkey-pid")?);
                idx += 2;
            }
            "--valkey-metrics-agent-endpoint" => {
                let next = args
                    .get(idx + 1)
                    .context("--valkey-metrics-agent-endpoint requires a value")?;
                valkey_agent_endpoint = Some(next.clone());
                idx += 2;
            }
            "--dragonfly-endpoint" => {
                let next = args
                    .get(idx + 1)
                    .context("--dragonfly-endpoint requires a value")?;
                dragonfly_endpoint = Some(next.clone());
                idx += 2;
            }
            "--dragonfly-pid" => {
                let next = args
                    .get(idx + 1)
                    .context("--dragonfly-pid requires a value")?;
                dragonfly_pid = Some(parse_pid(next, "--dragonfly-pid")?);
                idx += 2;
            }
            "--dragonfly-metrics-agent-endpoint" => {
                let next = args
                    .get(idx + 1)
                    .context("--dragonfly-metrics-agent-endpoint requires a value")?;
                dragonfly_agent_endpoint = Some(next.clone());
                idx += 2;
            }
            "--data-root" => {
                let next = args.get(idx + 1).context("--data-root requires a value")?;
                data_root = Some(next.clone());
                idx += 2;
            }
            "--output" => {
                let next = args.get(idx + 1).context("--output requires a value")?;
                output_dir = next.clone();
                idx += 2;
            }
            "--help" | "-h" => {
                print_help();
                std::process::exit(0);
            }
            other => {
                bail!("unknown benchmark arg: {other}");
            }
        }
    }

    if duration_secs == 0 {
        bail!("duration_secs must be > 0");
    }
    if repeats == 0 {
        bail!("repeats must be > 0");
    }
    if slow_op_threshold_ms == 0 {
        bail!("slow_op_threshold_ms must be > 0");
    }
    if slow_op_max_samples == 0 {
        bail!("slow_op_max_samples must be > 0");
    }
    if let Some(specification) = generator_cpuset.as_deref() {
        parse_cpu_set(specification).context("invalid generator CPU set")?;
    }
    if let Some(specification) = engine_cpuset.as_deref() {
        parse_cpu_set(specification).context("invalid engine CPU set")?;
    }
    validate_perf_event_pair(
        perf_l2_references_event.as_deref(),
        perf_l2_misses_event.as_deref(),
    )?;
    if hardware_counter_mode.is_required() && perf_l2_references_event.is_none() {
        bail!("required hardware counters need explicit L2 reference and miss events for this CPU");
    }
    for concurrency in &concurrency_levels {
        if *concurrency == 0 {
            bail!("concurrency levels must be > 0");
        }
        if *concurrency > MAX_BENCHMARK_CONCURRENCY {
            bail!(
                "concurrency level {concurrency} exceeds safety limit \
                 ({MAX_BENCHMARK_CONCURRENCY})"
            );
        }
    }
    if pipeline_depth == 0 || pipeline_depth > V2_MAX_PIPELINE_OPS {
        bail!(
            "pipeline depth must be between 1 and {V2_MAX_PIPELINE_OPS} operations per connection"
        );
    }
    for concurrency in &concurrency_levels {
        concurrency
            .checked_mul(pipeline_depth)
            .context("concurrency multiplied by pipeline depth exceeds usize")?;
    }
    if prefill_concurrency == 0 {
        bail!("prefill_concurrency must be > 0");
    }
    if prefill_concurrency > MAX_BENCHMARK_CONCURRENCY {
        bail!(
            "prefill concurrency {prefill_concurrency} exceeds safety limit \
             ({MAX_BENCHMARK_CONCURRENCY})"
        );
    }

    let engines = expand_engines(&engines_raw)?;
    let scenarios = parse_scenarios(&scenarios_raw)?;
    let data_root =
        data_root.context("ULTRA_KV_BENCH_TMPDIR or --data-root is required for benchmarks")?;
    if data_root.trim().is_empty() {
        bail!("benchmark data root must not be empty");
    }
    if force_local_ultrakv_ram {
        if ultrakv_ram_endpoint.is_some() {
            bail!("--ultrakv-ram-local conflicts with --ultrakv-ram-endpoint");
        }
        ultrakv_ram_metrics_endpoint = None;
    } else if ultrakv_ram_endpoint_from_cli || ultrakv_ram_metrics_endpoint_from_cli {
        if !ultrakv_ram_endpoint_from_cli {
            ultrakv_ram_endpoint = None;
        }
        if !ultrakv_ram_metrics_endpoint_from_cli {
            ultrakv_ram_metrics_endpoint = None;
        }
    } else if ultrakv_ram_endpoint.is_none() && ultrakv_ram_metrics_endpoint.is_some() {
        ultrakv_ram_endpoint = ultrakv_ram_endpoint_env;
    }
    if redis_endpoint.is_none() && (redis_pid.is_some() || redis_agent_endpoint.is_some()) {
        redis_endpoint = redis_endpoint_env;
    }
    if redis_aof_endpoint.is_none()
        && (redis_aof_pid.is_some() || redis_aof_agent_endpoint.is_some())
    {
        redis_aof_endpoint = redis_aof_endpoint_env;
    }
    if valkey_endpoint.is_none() && (valkey_pid.is_some() || valkey_agent_endpoint.is_some()) {
        valkey_endpoint = valkey_endpoint_env;
    }
    if dragonfly_endpoint.is_none()
        && (dragonfly_pid.is_some() || dragonfly_agent_endpoint.is_some())
    {
        dragonfly_endpoint = dragonfly_endpoint_env;
    }
    validate_ultrakv_remote_metrics(
        ultrakv_ram_endpoint.as_deref(),
        ultrakv_ram_metrics_endpoint.as_deref(),
    )?;
    validate_external_monitor(
        "redis",
        redis_endpoint.as_deref(),
        redis_pid,
        redis_agent_endpoint.as_deref(),
    )?;
    validate_external_monitor(
        "redis-aof",
        redis_aof_endpoint.as_deref(),
        redis_aof_pid,
        redis_aof_agent_endpoint.as_deref(),
    )?;
    validate_external_data_dir(
        "redis-aof",
        redis_aof_agent_endpoint
            .is_none()
            .then_some(redis_aof_endpoint.as_deref())
            .flatten(),
        redis_aof_data_dir.as_deref(),
    )?;
    validate_external_monitor(
        "valkey",
        valkey_endpoint.as_deref(),
        valkey_pid,
        valkey_agent_endpoint.as_deref(),
    )?;
    validate_external_monitor(
        "dragonfly",
        dragonfly_endpoint.as_deref(),
        dragonfly_pid,
        dragonfly_agent_endpoint.as_deref(),
    )?;
    let any_metrics_agent = [
        redis_agent_endpoint.as_deref(),
        redis_aof_agent_endpoint.as_deref(),
        valkey_agent_endpoint.as_deref(),
        dragonfly_agent_endpoint.as_deref(),
    ]
    .into_iter()
    .any(|endpoint| endpoint.is_some());
    if metrics_agent_request_timeout_ms == 0 {
        bail!("ULTRA_KV_BENCH_METRICS_AGENT_REQUEST_TIMEOUT_MS must be > 0");
    }
    if ultrakv_ram_metrics_endpoint.is_some() && ultrakv_metrics_token.is_none() {
        bail!(
            "ULTRA_KV_BENCH_EMBEDDED_METRICS_TOKEN is required for the remote UltraKV metrics endpoint"
        );
    }
    if any_metrics_agent && metrics_agent_token.is_none() {
        bail!("ULTRA_KV_BENCH_METRICS_AGENT_TOKEN is required for remote metrics agents");
    }

    Ok(BenchmarkConfig {
        engines,
        scenarios,
        datasets,
        value_sizes,
        concurrency_levels,
        pipeline_depth,
        prefill_concurrency,
        reuse_prepared_dataset,
        duration_secs,
        warmup_secs,
        repeats,
        slow_op_threshold_ms,
        slow_op_max_samples,
        case_order,
        generator_cpuset,
        engine_cpuset,
        hardware_counter_mode,
        perf_l2_references_event,
        perf_l2_misses_event,
        data_root,
        ultrakv_ram_endpoint,
        redis_endpoint,
        redis_pid,
        redis_aof_endpoint,
        redis_aof_pid,
        redis_aof_data_dir,
        valkey_endpoint,
        valkey_pid,
        dragonfly_endpoint,
        dragonfly_pid,
        metrics_agents: BenchmarkMetricsAgents {
            ultrakv_ram_endpoint: ultrakv_ram_metrics_endpoint,
            redis_memory_endpoint: redis_agent_endpoint,
            redis_aof_endpoint: redis_aof_agent_endpoint,
            valkey_endpoint: valkey_agent_endpoint,
            dragonfly_endpoint: dragonfly_agent_endpoint,
            request_timeout_ms: metrics_agent_request_timeout_ms,
            ultrakv_token: ultrakv_metrics_token,
            external_agent_token: metrics_agent_token,
        },
        output_dir,
    })
}

fn load_dotenv() -> Result<()> {
    load_repository_dotenv().map(|_| ())
}

fn non_empty_env(name: &str) -> Option<String> {
    env::var(name).ok().filter(|value| !value.trim().is_empty())
}

fn parse_pid(raw: &str, flag: &str) -> Result<u32> {
    let pid = raw
        .parse::<u32>()
        .with_context(|| format!("{flag} must be u32"))?;
    if pid == 0 {
        bail!("{flag} must be > 0");
    }
    Ok(pid)
}

fn parse_case_order(raw: &str) -> Result<BenchmarkCaseOrder> {
    BenchmarkCaseOrder::parse(raw)
        .with_context(|| format!("unknown benchmark case order `{raw}`; use fixed or balanced"))
}

fn parse_hardware_counter_mode(raw: &str) -> Result<HardwareCounterMode> {
    HardwareCounterMode::parse(raw).with_context(|| {
        format!("unknown hardware counter mode `{raw}`; use off, auto, or required")
    })
}

fn validate_perf_event_pair(references: Option<&str>, misses: Option<&str>) -> Result<()> {
    if references.is_some() != misses.is_some() {
        bail!(
            "ULTRA_KV_BENCH_PERF_L2_REFERENCES_EVENT and \
             ULTRA_KV_BENCH_PERF_L2_MISSES_EVENT must be configured together"
        );
    }
    for (name, event) in [
        ("ULTRA_KV_BENCH_PERF_L2_REFERENCES_EVENT", references),
        ("ULTRA_KV_BENCH_PERF_L2_MISSES_EVENT", misses),
    ] {
        if let Some(event) = event
            && !event.chars().all(|character| {
                character.is_ascii_alphanumeric()
                    || matches!(character, '_' | '-' | '.' | '/' | '=' | ':' | ',')
            })
        {
            bail!("{name} contains an unsupported perf event character");
        }
    }
    Ok(())
}

fn validate_external_monitor(
    engine: &str,
    endpoint: Option<&str>,
    pid: Option<u32>,
    agent_endpoint: Option<&str>,
) -> Result<()> {
    if pid.is_some() && agent_endpoint.is_some() {
        bail!("--{engine}-pid and --{engine}-metrics-agent-endpoint are mutually exclusive");
    }
    match (endpoint, pid, agent_endpoint) {
        (Some(_), None, None) => bail!(
            "--{engine}-pid or --{engine}-metrics-agent-endpoint is required with --{engine}-endpoint"
        ),
        (None, Some(_), _) => bail!("--{engine}-endpoint is required with --{engine}-pid"),
        (None, _, Some(_)) => {
            bail!("--{engine}-endpoint is required with --{engine}-metrics-agent-endpoint")
        }
        _ => Ok(()),
    }
}

fn validate_ultrakv_remote_metrics(
    endpoint: Option<&str>,
    metrics_endpoint: Option<&str>,
) -> Result<()> {
    match (endpoint, metrics_endpoint) {
        (Some(_), None) => {
            bail!("--ultrakv-ram-metrics-endpoint is required with --ultrakv-ram-endpoint")
        }
        (None, Some(_)) => {
            bail!("--ultrakv-ram-endpoint is required with --ultrakv-ram-metrics-endpoint")
        }
        _ => Ok(()),
    }
}

fn validate_external_data_dir(
    engine: &str,
    endpoint: Option<&str>,
    data_dir: Option<&str>,
) -> Result<()> {
    if endpoint.is_some() && data_dir.is_none_or(|path| path.trim().is_empty()) {
        bail!("--{engine}-data-dir is required with --{engine}-endpoint");
    }
    Ok(())
}

fn parse_usize_csv(raw: &str) -> Result<Vec<usize>> {
    let mut parsed = Vec::<usize>::new();
    for token in raw.split(',') {
        let value = token.trim().parse::<usize>()?;
        if !parsed.contains(&value) {
            parsed.push(value);
        }
    }
    Ok(parsed)
}

fn parse_byte_size_csv(raw: &str) -> Result<Vec<usize>> {
    let mut parsed = Vec::<usize>::new();
    for token in raw.split(',') {
        let bytes = parse_byte_size(token)?;
        let value = usize::try_from(bytes).context("byte size exceeds platform usize")?;
        if !parsed.contains(&value) {
            parsed.push(value);
        }
    }
    Ok(parsed)
}

fn parse_scenarios(raw: &str) -> Result<Vec<ScenarioKind>> {
    if raw.trim().eq_ignore_ascii_case("all") {
        return Ok(ScenarioKind::all());
    }

    let mut parsed = Vec::<ScenarioKind>::new();
    for token in raw.split(',') {
        let scenario = ScenarioKind::parse(token)
            .with_context(|| format!("unknown scenario token: {token}"))?;
        if !parsed.contains(&scenario) {
            parsed.push(scenario);
        }
    }
    Ok(parsed)
}

fn expand_engines(raw: &str) -> Result<Vec<EngineKind>> {
    let mut parsed = Vec::<EngineKind>::new();

    for token in raw.split(',') {
        let id = token.trim().to_ascii_lowercase();
        match id.as_str() {
            "ultrakv" => {
                push_unique(&mut parsed, EngineKind::UltraKvRam);
                push_unique(&mut parsed, EngineKind::UltraKvDisk);
                push_unique(&mut parsed, EngineKind::UltraKvHybrid);
            }
            "redis" => {
                push_unique(&mut parsed, EngineKind::RedisMemory);
                push_unique(&mut parsed, EngineKind::RedisAof);
            }
            "dragonfly" => push_unique(&mut parsed, EngineKind::Dragonfly),
            "keydb" => push_unique(&mut parsed, EngineKind::Keydb),
            "valkey" => push_unique(&mut parsed, EngineKind::Valkey),
            "ultrakv_ram" => push_unique(&mut parsed, EngineKind::UltraKvRam),
            "ultrakv_ram_shared_nothing" => {
                push_unique(&mut parsed, EngineKind::UltraKvRamSharedNothing);
            }
            "ultrakv_bitcask" => push_unique(&mut parsed, EngineKind::UltraKvBitcask),
            "ultrakv_bitcask_persistent" => {
                push_unique(&mut parsed, EngineKind::UltraKvBitcaskPersistent);
            }
            "ultrakv_disk" => push_unique(&mut parsed, EngineKind::UltraKvDisk),
            "ultrakv_hybrid" => push_unique(&mut parsed, EngineKind::UltraKvHybrid),
            "ultrakv_persistent" => push_unique(&mut parsed, EngineKind::UltraKvPersistent),
            "redis_memory" => push_unique(&mut parsed, EngineKind::RedisMemory),
            "redis_aof" => push_unique(&mut parsed, EngineKind::RedisAof),
            other => bail!("unknown engine token: {other}"),
        }
    }

    Ok(parsed)
}

fn push_unique(target: &mut Vec<EngineKind>, value: EngineKind) {
    if !target.contains(&value) {
        target.push(value);
    }
}

fn auto_concurrency(cpu_threads: usize) -> Vec<usize> {
    if cpu_threads <= 1 {
        return vec![1];
    }

    let mut levels = Vec::<usize>::new();
    let mut current = 1usize;
    while current < cpu_threads {
        levels.push(current);
        current = current.saturating_mul(2);
    }
    levels.push(cpu_threads);
    levels
}

pub fn print_help() {
    println!(
        "benchmark framework\n\
--engines <list>              ultrakv,ultrakv_ram_shared_nothing,ultrakv_bitcask,ultrakv_bitcask_persistent,ultrakv_persistent,redis,redis_aof,dragonfly,keydb,valkey\n\
--scenarios <list|all>        default: all\n\
--dataset <list>              e.g. 128,512,2048,16384,100000\n\
--value-size <list>           bytes or units, e.g. 256,1KiB,4KiB\n\
--concurrency <list>          concurrent tasks/connections, e.g. 1,2,4,8,32,64\n\
--threads <list>              deprecated alias for --concurrency\n\
--pipeline-depth <usize>      requests in flight per connection (env: ULTRA_KV_BENCH_PIPELINE_DEPTH)\n\
--prefill-concurrency <usize> preparation/verification connections (env: ULTRA_KV_BENCH_PREFILL_CONCURRENCY)\n\
--reuse-prepared-dataset <bool> reuse verified state for safe scenarios (env: ULTRA_KV_BENCH_REUSE_PREPARED_DATASET)\n\
--duration-secs <u64>         measured duration per run (default: 8)\n\
--warmup-secs <u64>           warmup duration per run (default: 2)\n\
--repeats <usize>             repetitions per point (default: 3)\n\
--slow-op-threshold-ms <u64>  default: 100\n\
--slow-op-max-samples <usize> default: 256\n\
--case-order <mode>           fixed or balanced (env: ULTRA_KV_BENCH_CASE_ORDER)\n\
--generator-cpuset <list>     optional load-generator CPU set, e.g. 0-3\n\
--engine-cpuset <list>        optional engine CPU set, e.g. 4-7\n\
--hardware-counters <mode>   off, auto, or required (env: ULTRA_KV_BENCH_PERF_MODE)\n\
--data-root <dir>             working data root (env: ULTRA_KV_BENCH_TMPDIR)\n\
--ultrakv-ram-endpoint <host:port> use an already running remote HOT server\n\
--ultrakv-ram-metrics-endpoint <host:port> embedded metrics endpoint for remote HOT\n\
--ultrakv-ram-local           start an isolated local HOT server and ignore remote HOT metrics settings\n\
--redis-endpoint <host:port>  override ULTRA_KV_BENCH_REDIS_ENDPOINT\n\
--redis-pid <u32>             host PID monitored for external redis\n\
--redis-metrics-agent-endpoint <host:port> remote metrics agent instead of local PID\n\
--redis-aof-endpoint <host:port> override ULTRA_KV_BENCH_REDIS_AOF_ENDPOINT\n\
--redis-aof-pid <u32>         host PID monitored for external redis-aof\n\
--redis-aof-metrics-agent-endpoint <host:port> remote metrics agent for redis-aof\n\
--redis-aof-data-dir <dir>    host persistence path used to monitor Redis AOF disk I/O\n\
--valkey-endpoint <host:port> override ULTRA_KV_BENCH_VALKEY_ENDPOINT\n\
--valkey-pid <u32>            host PID monitored for external valkey\n\
--valkey-metrics-agent-endpoint <host:port> remote metrics agent for valkey\n\
--dragonfly-endpoint <host:port> override ULTRA_KV_BENCH_DRAGONFLY_ENDPOINT\n\
--dragonfly-pid <u32>         host PID monitored for external dragonfly\n\
--dragonfly-metrics-agent-endpoint <host:port> remote metrics agent for dragonfly\n\
--output <dir>                default: reports"
    );
}

#[cfg(test)]
mod tests {
    #![cfg_attr(coverage_nightly, coverage(off))]
    use super::{
        auto_concurrency, parse_config, parse_config_with_loader, parse_hardware_counter_mode,
        parse_loaded_config, validate_external_data_dir, validate_external_monitor,
        validate_perf_event_pair,
    };
    use crate::benchmark_framework::model::{
        BenchmarkCaseOrder, EngineKind, HardwareCounterMode, ScenarioKind,
    };

    #[test]
    fn hardware_counter_modes_and_l2_event_pairs_are_explicit() {
        assert_eq!(
            parse_hardware_counter_mode("off").unwrap(),
            HardwareCounterMode::Off
        );
        assert_eq!(
            parse_hardware_counter_mode("auto").unwrap(),
            HardwareCounterMode::Auto
        );
        assert_eq!(
            parse_hardware_counter_mode("required").unwrap(),
            HardwareCounterMode::Required
        );
        assert!(parse_hardware_counter_mode("sometimes").is_err());
        assert!(validate_perf_event_pair(None, None).is_ok());
        assert!(validate_perf_event_pair(Some("l2.refs"), Some("l2.misses")).is_ok());
        assert!(validate_perf_event_pair(Some("l2.refs"), None).is_err());
        assert!(validate_perf_event_pair(Some("l2 refs"), Some("l2.misses")).is_err());
    }

    fn args(values: &[&str]) -> Vec<String> {
        ["--data-root", "/tmp/ultra-kv-config-tests"]
            .into_iter()
            .chain(values.iter().copied())
            .map(str::to_string)
            .collect()
    }

    #[test]
    fn parses_external_endpoints_for_redis_valkey_and_dragonfly() {
        let config = parse_config(&args(&[
            "--engines",
            "redis_memory,valkey,dragonfly",
            "--threads",
            "1",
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
        ]))
        .expect("valid external endpoint configuration");

        assert_eq!(
            config.engines,
            vec![
                EngineKind::RedisMemory,
                EngineKind::Valkey,
                EngineKind::Dragonfly
            ]
        );
        assert_eq!(config.redis_endpoint.as_deref(), Some("127.0.0.1:6379"));
        assert_eq!(config.redis_pid, Some(101));
        assert_eq!(config.redis_aof_endpoint.as_deref(), Some("127.0.0.1:6383"));
        assert_eq!(config.redis_aof_pid, Some(104));
        assert_eq!(config.redis_aof_data_dir.as_deref(), Some("/tmp/redis-aof"));
        assert_eq!(config.valkey_endpoint.as_deref(), Some("127.0.0.1:6381"));
        assert_eq!(config.valkey_pid, Some(102));
        assert_eq!(config.dragonfly_endpoint.as_deref(), Some("127.0.0.1:6382"));
        assert_eq!(config.dragonfly_pid, Some(103));
    }

    #[test]
    fn uses_repository_endpoints_with_dynamic_external_pids() {
        let config = parse_config(&args(&[
            "--engines",
            "redis_memory,redis_aof,valkey,dragonfly",
            "--threads",
            "1",
            "--redis-pid",
            "101",
            "--redis-aof-pid",
            "104",
            "--valkey-pid",
            "102",
            "--dragonfly-pid",
            "103",
        ]))
        .expect("repository endpoints must pair with run-specific PIDs");

        assert_eq!(config.redis_endpoint.as_deref(), Some("127.0.0.1:6379"));
        assert_eq!(config.redis_aof_endpoint.as_deref(), Some("127.0.0.1:6383"));
        assert_eq!(config.valkey_endpoint.as_deref(), Some("127.0.0.1:6381"));
        assert_eq!(config.dragonfly_endpoint.as_deref(), Some("127.0.0.1:6382"));
    }

    #[test]
    fn rejects_external_endpoint_without_value() {
        let error = parse_config(&args(&["--threads", "1", "--valkey-endpoint"]))
            .expect_err("missing endpoint value must fail");

        assert!(
            error
                .to_string()
                .contains("--valkey-endpoint requires a value")
        );
        assert!(
            validate_external_data_dir("redis-aof", Some("127.0.0.1:6383"), None)
                .expect_err("persistence endpoint without host data path must fail")
                .to_string()
                .contains("--redis-aof-data-dir is required")
        );
        assert!(validate_external_data_dir("redis-aof", None, None).is_ok());
    }

    #[test]
    fn mixed_alias_selects_the_default_70_30_profile() {
        let config = parse_config(&args(&[
            "--engines",
            "redis_memory",
            "--scenarios",
            "mixed",
            "--threads",
            "1",
        ]))
        .expect("mixed alias must be accepted");

        assert_eq!(config.scenarios, vec![ScenarioKind::Mixed70_30]);
    }

    #[test]
    fn rejects_unmonitored_external_endpoint() {
        let error = parse_config(&args(&[
            "--engines",
            "redis_memory",
            "--threads",
            "1",
            "--redis-endpoint",
            "127.0.0.1:6379",
        ]))
        .expect_err("external endpoint without host PID must fail");

        assert!(
            error
                .to_string()
                .contains("--redis-pid or --redis-metrics-agent-endpoint is required")
        );
    }

    #[test]
    fn rejects_external_pid_without_any_resolved_endpoint() {
        let error = validate_external_monitor("redis", None, Some(7), None)
            .expect_err("PID without endpoint must fail");

        assert!(
            error
                .to_string()
                .contains("--redis-endpoint is required with --redis-pid")
        );
        assert!(
            validate_external_monitor("redis", Some("10.0.0.2:6379"), None, Some("10.0.0.2:6410"),)
                .is_ok()
        );
        assert!(
            validate_external_monitor(
                "redis",
                Some("10.0.0.2:6379"),
                Some(7),
                Some("10.0.0.2:6410"),
            )
            .expect_err("local PID and remote agent must not be mixed")
            .to_string()
            .contains("mutually exclusive")
        );
    }

    #[test]
    fn rejects_zero_external_pid() {
        let error = parse_config(&args(&["--threads", "1", "--redis-pid", "0"]))
            .expect_err("PID zero must fail");

        assert!(error.to_string().contains("--redis-pid must be > 0"));
    }

    #[test]
    fn loader_data_root_and_external_flavor_errors_are_propagated_at_their_call_sites() {
        assert!(parse_config_with_loader(&[], || Err(anyhow::anyhow!("dotenv fixture"))).is_err());
        assert!(parse_loaded_config(&[], None).is_err());

        for flag in ["--valkey-pid", "--dragonfly-pid"] {
            assert!(parse_config(&args(&["--threads", "1", flag, "invalid"])).is_err());
        }
        for (engine, endpoint_flag) in [
            ("valkey", "--valkey-endpoint"),
            ("dragonfly", "--dragonfly-endpoint"),
        ] {
            assert!(
                parse_config(&args(&[
                    "--engines",
                    engine,
                    "--threads",
                    "1",
                    endpoint_flag,
                    "127.0.0.1:6399",
                ]))
                .is_err()
            );
        }
    }

    #[test]
    fn concurrency_may_exceed_logical_cpu_count() {
        let config = parse_config(&args(&[
            "--engines",
            "ultrakv_ram",
            "--concurrency",
            "1,8,32,64",
        ]))
        .expect("async concurrency may exceed logical CPU count");

        assert_eq!(config.concurrency_levels, vec![1, 8, 32, 64]);
    }

    #[test]
    fn local_hot_flag_disables_remote_hot_settings() {
        let config = parse_config(&args(&[
            "--engines",
            "ultrakv_ram",
            "--threads",
            "1",
            "--ultrakv-ram-local",
        ]))
        .expect("local HOT override must parse");

        assert!(config.ultrakv_ram_endpoint.is_none());
        assert!(config.metrics_agents.ultrakv_ram_endpoint.is_none());
    }

    #[test]
    fn persistent_ultrakv_engine_is_an_explicit_non_alias_target() {
        let config = parse_config(&args(&[
            "--engines",
            "ultrakv_persistent",
            "--threads",
            "1",
        ]))
        .expect("persistent engine token must be accepted");

        assert_eq!(config.engines, vec![EngineKind::UltraKvPersistent]);
    }

    #[test]
    fn shared_nothing_ram_engine_is_explicit_and_does_not_change_ultrakv_alias() {
        let shared = parse_config(&args(&[
            "--engines",
            "ultrakv_ram_shared_nothing",
            "--threads",
            "1",
        ]))
        .expect("shared-nothing engine token must be accepted");
        assert_eq!(shared.engines, vec![EngineKind::UltraKvRamSharedNothing]);

        let standard = parse_config(&args(&["--engines", "ultrakv", "--threads", "1"]))
            .expect("standard alias");
        assert!(
            !standard
                .engines
                .contains(&EngineKind::UltraKvRamSharedNothing)
        );
    }

    #[test]
    fn automatic_concurrency_uses_powers_of_two_and_exact_cpu_boundary() {
        assert_eq!(auto_concurrency(0), vec![1]);
        assert_eq!(auto_concurrency(1), vec![1]);
        assert_eq!(auto_concurrency(6), vec![1, 2, 4, 6]);
        assert_eq!(auto_concurrency(8), vec![1, 2, 4, 8]);
    }

    #[test]
    fn case_order_and_optional_cpu_sets_are_explicit_and_validated() {
        let config = parse_config(&args(&[
            "--engines",
            "ultrakv_ram",
            "--threads",
            "1",
            "--case-order",
            "fixed",
            "--prefill-concurrency",
            "12",
            "--reuse-prepared-dataset",
            "false",
            "--generator-cpuset",
            "0-1",
            "--engine-cpuset",
            "2,3",
        ]))
        .expect("diagnostic scheduling configuration");
        assert_eq!(config.case_order, BenchmarkCaseOrder::Fixed);
        assert_eq!(config.prefill_concurrency, 12);
        assert!(!config.reuse_prepared_dataset);
        assert_eq!(config.generator_cpuset.as_deref(), Some("0-1"));
        assert_eq!(config.engine_cpuset.as_deref(), Some("2,3"));

        for invalid in [
            vec!["--case-order", "unknown"],
            vec!["--prefill-concurrency", "0"],
            vec!["--prefill-concurrency", "4097"],
            vec!["--prefill-concurrency", "invalid"],
            vec!["--reuse-prepared-dataset", "invalid"],
            vec!["--generator-cpuset", "3-1"],
            vec!["--engine-cpuset", "invalid"],
        ] {
            assert!(parse_config(&args(&invalid)).is_err());
        }
        assert!(parse_config(&args(&["--prefill-concurrency"])).is_err());
        assert!(parse_config(&args(&["--reuse-prepared-dataset"])).is_err());
    }
}
