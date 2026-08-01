#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export ROOT_DIR
cd "$ROOT_DIR"

source "$ROOT_DIR/scripts/lib/verify_resources.sh"
verify_resources_apply "$@"

OUTPUT_ROOT="$ROOT_DIR/reports/fase4_baseline/runs"
mkdir -p "$OUTPUT_ROOT"
cargo run --release -- benchmark \
  --engines ultrakv_ram,ultrakv_hybrid,ultrakv_disk,ultrakv_persistent \
  --scenarios put \
  --dataset 16384 \
  --value-size 256 \
  --concurrency 1,2,6,12 \
  --warmup-secs 1 \
  --duration-secs 3 \
  --repeats 5 \
  --output "$OUTPUT_ROOT"

report="$(
  find "$OUTPUT_ROOT" -mindepth 2 -maxdepth 2 -name report.json -printf '%T@ %p\n' |
    sort -nr |
    head -n 1 |
    cut -d' ' -f2-
)"
[[ -n "$report" && -f "$report" ]] || {
  echo "Fase 4 class baseline report was not generated" >&2
  exit 1
}

jq -e '
  .schema_version == 4 and
  .config.datasets == [16384] and
  .config.value_sizes == [256] and
  .config.concurrency_levels == [1, 2, 6, 12] and
  .config.repeats == 5 and
  (.runs | length) == 80 and
  ([.runs[].engine_kind] | unique | sort) ==
    (["UltraKvDisk", "UltraKvHybrid", "UltraKvPersistent", "UltraKvRam"] | sort) and
  all(.runs[];
    .failed_ops == 0 and
    .successful_ops > 0 and
    .throughput_ops_per_sec > 0 and
    .latency_us.p50 > 0 and
    .latency_us.p90 >= .latency_us.p50 and
    .latency_us.p99 >= .latency_us.p90 and
    .latency_us.p99_9 >= .latency_us.p99 and
    .latency_us.p99_99 >= .latency_us.p99_9 and
    .system.cpu_percent > 0 and
    .system.ram_max_bytes > 0 and
    (.workload.logical_write_bytes > 0) and
    (.engine_counters | has("wal_flush_count")) and
    (.storage | has("write_amplification"))
  ) and
  all(.summary.entries[]; .runs == 5 and .stability_cv_ops >= 0) and
  all(.runs[] | select(.engine_kind == "UltraKvRam"); .engine_counters.disk_writes == 0) and
  all(.runs[] | select(
    .engine_kind == "UltraKvDisk" or
    .engine_kind == "UltraKvHybrid" or
    .engine_kind == "UltraKvPersistent"
  ); .disk_device | contains("nvme0n1"))
' "$report" >/dev/null

cp "$report" "$ROOT_DIR/reports/fase4_baseline/latest.json"
printf '[fase4-baseline] report: %s\n' "$report"
