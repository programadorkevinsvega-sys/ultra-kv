#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export ROOT_DIR
cd "$ROOT_DIR"

source "$ROOT_DIR/scripts/lib/verify_resources.sh"
verify_resources_apply "$@"

dotenv_value() {
  local name="$1"
  sed -n "s/^${name}=//p" "$ROOT_DIR/.env" | tail -n 1
}

setting() {
  local name="$1"
  local fallback="$2"
  local exported="${!name:-}"
  if [[ -n "$exported" ]]; then
    printf '%s\n' "$exported"
    return
  fi
  local configured
  configured="$(dotenv_value "$name")"
  printf '%s\n' "${configured:-$fallback}"
}

require_command() {
  command -v "$1" >/dev/null 2>&1 || {
    echo "required command not found: $1" >&2
    exit 2
  }
}

require_positive_integer() {
  local name="$1"
  local value="$2"
  [[ "$value" =~ ^[1-9][0-9]*$ ]] || {
    echo "$name must be a positive integer" >&2
    exit 2
  }
}

for command in cargo find jq tee; do
  require_command "$command"
done

DATASET="$(setting ULTRA_KV_MI_BENCH_DATASET 16384)"
VALUE_SIZE="$(setting ULTRA_KV_MI_BENCH_VALUE_SIZE 256B)"
CONCURRENCY="$(setting ULTRA_KV_MI_BENCH_CONCURRENCY 1,2,4,8)"
PIPELINE_DEPTH="$(setting ULTRA_KV_BENCH_PIPELINE_DEPTH 1)"
WARMUP_SECS="$(setting ULTRA_KV_MI_BENCH_WARMUP_SECS 3)"
DURATION_SECS="$(setting ULTRA_KV_MI_BENCH_DURATION_SECS 5)"
REPEATS="$(setting ULTRA_KV_MI_BENCH_REPEATS 2)"

require_positive_integer ULTRA_KV_MI_BENCH_DATASET "$DATASET"
require_positive_integer ULTRA_KV_BENCH_PIPELINE_DEPTH "$PIPELINE_DEPTH"
require_positive_integer ULTRA_KV_MI_BENCH_WARMUP_SECS "$WARMUP_SECS"
require_positive_integer ULTRA_KV_MI_BENCH_DURATION_SECS "$DURATION_SECS"
require_positive_integer ULTRA_KV_MI_BENCH_REPEATS "$REPEATS"

IFS=',' read -r -a concurrency_levels <<<"$CONCURRENCY"
for level in "${concurrency_levels[@]}"; do
  level="${level//[[:space:]]/}"
  require_positive_integer ULTRA_KV_MI_BENCH_CONCURRENCY "$level"
done

REPORT_ID="${MI_HOT_BENCHMARK_REPORT_ID:-$(date -u +"%Y%m%dT%H%M%SZ")}"
REPORT_ROOT="$ROOT_DIR/reports/mi1_mi2_hot/$REPORT_ID"
CAMPAIGN_ROOT="$REPORT_ROOT/native-v2-hot-engines"
LOG_FILE="$REPORT_ROOT/native-v2-hot-engines.log"
EVIDENCE_DIR="$ROOT_DIR/artifacts/verify/mi1-mi2-performance"
EVIDENCE_FILE="$EVIDENCE_DIR/$REPORT_ID.json"
mkdir -p "$CAMPAIGN_ROOT" "$EVIDENCE_DIR"

cargo build --release --bin ultra-kv --jobs "$ULTRA_KV_VERIFY_BUILD_JOBS"

echo "Starting Native v2 HOT and Shared-Nothing campaign" >&2
ULTRA_KV_BENCH_REUSE_PREPARED_DATASET=true \
ULTRA_KV_METRICS_ENABLED=false \
ULTRA_KV_LOGGING_ENABLED=false \
ULTRA_KV_OTEL_ENABLED=false \
ULTRA_KV_PROFILING_ENABLED=false \
  "$ROOT_DIR/target/release/ultra-kv" benchmark \
    --engines ultrakv_ram,ultrakv_ram_shared_nothing \
    --scenarios get,put,mixed \
    --dataset "$DATASET" \
    --value-size "$VALUE_SIZE" \
    --concurrency "$CONCURRENCY" \
    --pipeline-depth "$PIPELINE_DEPTH" \
    --warmup-secs "$WARMUP_SECS" \
    --duration-secs "$DURATION_SECS" \
    --repeats "$REPEATS" \
    --reuse-prepared-dataset true \
    --output "$CAMPAIGN_ROOT" | tee "$LOG_FILE" >&2

REPORT="$(
  find "$CAMPAIGN_ROOT" -type f -name report.json -printf '%T@ %p\n' |
    sort -nr |
    head -n 1 |
    cut -d' ' -f2-
)"
[[ -n "$REPORT" && -f "$REPORT" ]] || {
  echo "Native v2 campaign did not produce report.json" >&2
  exit 1
}

expected_runs=$((3 * ${#concurrency_levels[@]} * REPEATS * 2))
jq -e \
  --argjson dataset "$DATASET" \
  --argjson repeats "$REPEATS" \
  --argjson pipeline_depth "$PIPELINE_DEPTH" \
  --argjson expected_runs "$expected_runs" '
    .schema_version == 13 and
    (.runs | length) == $expected_runs and
    (.config.datasets == [$dataset]) and
    (.config.repeats == $repeats) and
    (.config.pipeline_depth == $pipeline_depth) and
    (.methodology.correctness_validation | contains("byte-for-byte")) and
    ([.runs[].engine] | unique | length) == 2 and
    all(.runs[];
      .protocol == "UltraKV Native v2/Direct Binary" and
      .failed_ops == 0 and
      .successful_ops > 0 and
      .throughput_ops_per_sec > 0 and
      .latency_us.p99 >= .latency_us.p50 and
      (.workload.get_ops + .workload.put_ops + .workload.delete_ops) ==
        .successful_ops and
      .disk_device == "" and
      .engine_counters.disk_reads == 0 and
      .engine_counters.disk_writes == 0 and
      .engine_counters.bytes_read == 0 and
      .engine_counters.bytes_written == 0
    )
  ' "$REPORT" >/dev/null

jq -n \
  --arg report_id "$REPORT_ID" \
  --arg report_root "$REPORT_ROOT" \
  --arg report "$REPORT" \
  --slurpfile source "$REPORT" '
  {
    phase: "mi1-mi2-performance",
    report_id: $report_id,
    status: "ok",
    protocol: "UltraKV Native v2/Direct Binary",
    report_root: $report_root,
    report: $report,
    summary: $source[0].summary.entries
  }
' >"$EVIDENCE_FILE"
cp "$EVIDENCE_FILE" "$EVIDENCE_DIR/latest.json"

echo "MI.1/MI.2 performance evidence: $EVIDENCE_FILE"
echo "Native v2 HOT benchmark report: $REPORT"
