# Benchmark Suite

This project uses the unified `benchmark_framework` to measure throughput,
tail latency, resources, and external Redis-compatible engines.

## Scenarios
- `put`: write-heavy workload.
- `get`: read-heavy workload.
- `mixed`: 70/30 read-write mixed traffic.
- `eviction`: RAM pressure with frequent eviction to disk.
- `promotion`: disk-heavy reads that trigger promotion to RAM.
- `concurrency`: balanced 50/50 workload focused on contention.

## Default Concurrency Levels
- Auto-derived from your logical CPU threads (no oversubscription).
- Strategy: powers of two up to CPU threads, plus exact CPU-thread level.
- On an 8-thread machine (like i5-8300H): `1,2,4,8`.
- On a 24-thread machine: `1,2,4,8,16,24`.
- Explicit levels may exceed the logical CPU count up to the safety limit. The
  report marks those cases as oversubscribed scheduler/queue measurements.

## Metrics
Each run captures:
- `ops_per_sec`
- `get_per_sec`
- `put_per_sec`
- `p50`, `p90`, `p95`, `p99`, `p99.9`, `p99.99` latency (microseconds)
- per-run engine counter deltas, failure counters, WAL/compaction/recovery
  counters, final item/segment gauges, and promotion/eviction latency totals
- storage diagnostics:
  - `cache_hit_ratio`
  - `promotion_ratio`
  - `eviction_ratio`
  - `disk_queue_depth`
  - `wal_flush_time_us`
  - `bytes_written`
  - `bytes_read`
  - `average_segment_size_bytes`
  - `promotion_latency_us`
  - `eviction_latency_us`
  - `write_amplification`
- slow-op samples with operation, worker, latency, success, and error
- CPU efficiency for the engine and load generator: operations per logical CPU,
  user/kernel CPU share, and context switches per million successful operations
- optional PMU counters synchronized to the measured worker window: cycles and
  instructions per operation, IPC, branch misses, L1D/L2/LLC references and
  misses, plus the minimum perf running percentage when events are multiplexed
- `machine` and `methodology` metadata for reproducibility:
  - CPU model and logical threads
  - RAM total (`memory.total_bytes`)
  - benchmark storage path + mount/device/model/fs/transport
  - OS and kernel
  - allocator used by the benchmark process

## Run
```bash
./scripts/run_benchmarks.sh
```

The repository `.env` is required. Put manual runtime and benchmark settings
there, including `ULTRA_KV_BENCH_TMPDIR` and the
`ULTRA_KV_BENCH_{REDIS,VALKEY,DRAGONFLY}_ENDPOINT` values; do not duplicate
static server configuration in commands or runner code. Exported variables
take precedence over values from `.env`. Set `ULTRA_KV_ENV_FILE` only when an
alternate env file is intentionally required.

Hardware counters are opt-in through `.env`:

```dotenv
ULTRA_KV_BENCH_PERF_MODE=off # off | auto | required
ULTRA_KV_BENCH_PERF_L2_REFERENCES_EVENT=l2_rqsts.references
ULTRA_KV_BENCH_PERF_L2_MISSES_EVENT=l2_rqsts.miss
```

Use `auto` for diagnosis and `required` for citable evidence. `required` aborts
when `perf`, kernel permissions, the target PID, or any requested PMU event is
unavailable. Confirm the CPU-specific L2 aliases with `perf list`; L1D and LLC
use portable perf aliases. Engine and load-generator counters are independent.

Install and validate the kernel-matched tool before enabling them:

```bash
sudo apt update
sudo apt install "linux-tools-$(uname -r)" linux-tools-generic
perf --version
perf list | rg 'L1-dcache|LLC|l2_rqsts'
perf stat -e cycles,instructions -- sleep 1
```

If the final command is denied, keep the benchmark in `off`/`auto` until the
host grants `perf_event_open` access. External Docker engines commonly run as
root, so their host PID may require an explicit `CAP_PERFMON` operating policy;
do not run the Cargo workspace as root or weaken the host globally just to
obtain a report.

The runner overrides only values that belong to an isolated run: bind address,
data directory/file, cache capacity, and the class-specific promotion
threshold. Every other UltraKV setting is inherited from `.env`.

For NVMe tests, set `ULTRA_KV_BENCH_TMPDIR` in `.env` to a directory on the
mounted NVMe and verify it with `findmnt -T "$ULTRA_KV_BENCH_TMPDIR"` before
collecting evidence.

Custom run example:
```bash
./scripts/run_benchmarks.sh --duration-secs 10 --warmup-secs 2 --dataset-size 50000 --value-size 512
```

Slow-op tuning example:
```bash
./scripts/run_benchmarks.sh --slow-op-threshold-ms 100 --slow-op-max-samples 512
```

## Artifacts
- `artifacts/benchmarks/<timestamp>.json`
- `artifacts/benchmarks/latest.json`
- `artifacts/benchmarks/<timestamp>.log`
- `artifacts/benchmarks/<YYYY-MM-DD>.json` (daily history)
- `artifacts/<YYYY-MM-DD>.json` (root daily history)

`latest.json` and daily entries include machine and methodology metadata so
historical comparisons are tied to concrete hardware/runtime context.

## UltraKV vs Redis-like
The same framework is exposed directly as a subcommand:

```bash
cargo run -- benchmark \
  --engines ultrakv,redis,dragonfly,valkey \
  --dataset 100000 \
  --value-size 256 \
  --concurrency 1,4,8,16,32 \
  --output reports/
```

Outputs per run:
- `report.json`
- `report.csv`
- `report.md`
- `report.html`
- `graphs/*.svg`

Notes:
- `ultrakv` expands to `ultrakv_ram`, `ultrakv_disk`, `ultrakv_hybrid`.
- `redis` expands to `redis_memory`, `redis_aof`.
- `--threads` remains a deprecated alias for `--concurrency`.
- `.env` remains the source for manual UltraKV and benchmark configuration;
  CLI flags describe the workload and external-engine endpoints.
- Detailed engine stats are sampled before and after the measurement window,
  never per operation, so diagnostics do not alter measured request latency.
- Schema 13 reports topology, pipeline depth, RSS/bytes-per-key and optional
  hardware counters. `perf` uses an acknowledged
  control channel, excluding prefill, warm-up, and post-run verification.
- Incremental RSS per key includes hash-table capacity, allocator fragmentation,
  retained pages, and runtime memory; it is not `size_of` a stored record. Compare
  it only across fresh processes with identical keys, payloads, and preparation.
- Redis-compatible engines expose their available `INFO` counters; UltraKV
  additionally exposes native WAL, segment, recovery, and storage metrics.
- Engines must exist in PATH (or env vars `REDIS_BIN`, `DRAGONFLY_BIN`, `KEYDB_BIN`, `VALKEY_BIN`).
