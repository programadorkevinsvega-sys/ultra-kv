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

require_ratio() {
  local name="$1"
  local value="$2"
  [[ "$value" =~ ^[0-9]+([.][0-9]+)?$ ]] || {
    echo "$name must be a non-negative number" >&2
    exit 2
  }
}

for command in cargo find jq tee; do
  require_command "$command"
done

DATASET="$(setting ULTRA_KV_MI_BENCH_DATASET 16384)"
VALUE_SIZE="$(setting ULTRA_KV_MI_BENCH_VALUE_SIZE 256B)"
CONCURRENCY="$(setting ULTRA_KV_MI_BENCH_CONCURRENCY 1,2,4,8)"
WARMUP_SECS="$(setting ULTRA_KV_MI_BENCH_WARMUP_SECS 3)"
DURATION_SECS="$(setting ULTRA_KV_MI_BENCH_DURATION_SECS 5)"
REPEATS="$(setting ULTRA_KV_MI_BENCH_REPEATS 2)"
COOLDOWN_SECS="$(setting ULTRA_KV_MI_BENCH_COOLDOWN_SECS 10)"
MIN_THROUGHPUT_RATIO="$(setting ULTRA_KV_MI1_V2_MIN_THROUGHPUT_RATIO 0.90)"
MAX_P99_RATIO="$(setting ULTRA_KV_MI1_V2_MAX_P99_RATIO 1.20)"

require_positive_integer ULTRA_KV_MI_BENCH_DATASET "$DATASET"
require_positive_integer ULTRA_KV_MI_BENCH_WARMUP_SECS "$WARMUP_SECS"
require_positive_integer ULTRA_KV_MI_BENCH_DURATION_SECS "$DURATION_SECS"
require_positive_integer ULTRA_KV_MI_BENCH_REPEATS "$REPEATS"
[[ "$COOLDOWN_SECS" =~ ^[0-9]+$ ]] || {
  echo "ULTRA_KV_MI_BENCH_COOLDOWN_SECS must be a non-negative integer" >&2
  exit 2
}
require_ratio ULTRA_KV_MI1_V2_MIN_THROUGHPUT_RATIO "$MIN_THROUGHPUT_RATIO"
require_ratio ULTRA_KV_MI1_V2_MAX_P99_RATIO "$MAX_P99_RATIO"

IFS=',' read -r -a concurrency_levels <<<"$CONCURRENCY"
for level in "${concurrency_levels[@]}"; do
  level="${level//[[:space:]]/}"
  require_positive_integer ULTRA_KV_MI_BENCH_CONCURRENCY "$level"
done

REPORT_ID="${MI_HOT_BENCHMARK_REPORT_ID:-$(date -u +"%Y%m%dT%H%M%SZ")}"
REPORT_ROOT="$ROOT_DIR/reports/mi1_mi2_hot/$REPORT_ID"
EVIDENCE_DIR="$ROOT_DIR/artifacts/verify/mi1-mi2-performance"
EVIDENCE_FILE="$EVIDENCE_DIR/$REPORT_ID.json"
mkdir -p "$REPORT_ROOT" "$EVIDENCE_DIR"

cargo build --release --bin ultra-kv --jobs "$ULTRA_KV_VERIFY_BUILD_JOBS"

run_campaign() {
  local profile="$1"
  local targeted="$2"
  local engines="$3"
  local output_dir="$REPORT_ROOT/$profile"
  local log_file="$REPORT_ROOT/$profile.log"

  mkdir -p "$output_dir"
  echo "Starting $profile: targeted_hot=$targeted engines=$engines" >&2
  ULTRA_KV_BENCH_TARGETED_HOT="$targeted" \
  ULTRA_KV_BENCH_REUSE_PREPARED_DATASET=true \
  ULTRA_KV_METRICS_ENABLED=false \
  ULTRA_KV_LOGGING_ENABLED=false \
  ULTRA_KV_OTEL_ENABLED=false \
  ULTRA_KV_PROFILING_ENABLED=false \
    "$ROOT_DIR/target/release/ultra-kv" benchmark \
      --engines "$engines" \
      --scenarios get,put,mixed \
      --dataset "$DATASET" \
      --value-size "$VALUE_SIZE" \
      --concurrency "$CONCURRENCY" \
      --warmup-secs "$WARMUP_SECS" \
      --duration-secs "$DURATION_SECS" \
      --repeats "$REPEATS" \
      --reuse-prepared-dataset true \
      --output "$output_dir" | tee "$log_file" >&2

  local report
  report="$(
    find "$output_dir" -type f -name report.json -printf '%T@ %p\n' |
      sort -nr |
      head -n 1 |
      cut -d' ' -f2-
  )"
  [[ -n "$report" && -f "$report" ]] || {
    echo "$profile did not produce report.json" >&2
    exit 1
  }
  printf '%s\n' "$report"
}

validate_report() {
  local report="$1"
  local protocol="$2"
  local engine_count="$3"
  local targeted="$4"
  local concurrency_count="${#concurrency_levels[@]}"
  local expected_runs=$((3 * concurrency_count * REPEATS * engine_count))

  jq -e \
    --arg protocol "$protocol" \
    --argjson expected_runs "$expected_runs" \
    --argjson targeted "$targeted" '
      .schema_version == 8 and
      (.runs | length) == $expected_runs and
      (.config.datasets == ['"$DATASET"']) and
      (.config.repeats == '"$REPEATS"') and
      (.methodology.correctness_validation | contains("byte-for-byte")) and
      all(.runs[];
        .protocol == $protocol and
        .failed_ops == 0 and
        .successful_ops > 0 and
        .throughput_ops_per_sec > 0 and
        .latency_us.p99 >= .latency_us.p50 and
        (.workload.get_ops + .workload.put_ops + .workload.delete_ops) ==
          .successful_ops
      ) and
      (
        ($targeted | not) or
        all(.runs[];
          .disk_device == "" and
          .engine_counters.disk_reads == 0 and
          .engine_counters.disk_writes == 0 and
          .engine_counters.bytes_read == 0 and
          .engine_counters.bytes_written == 0
        )
      )
    ' "$report" >/dev/null
}

V1_REPORTS=()
V2_REPORTS=()
execution_order=(
  "shared-v1-a:false:ultrakv_ram_shared_nothing"
  "shared-v2-a:true:ultrakv_ram_shared_nothing"
  "shared-v2-b:true:ultrakv_ram_shared_nothing"
  "shared-v1-b:false:ultrakv_ram_shared_nothing"
)

for profile_setting in "${execution_order[@]}"; do
  profile="${profile_setting%%:*}"
  remainder="${profile_setting#*:}"
  targeted="${remainder%%:*}"
  engines="${remainder#*:}"
  report="$(run_campaign "$profile" "$targeted" "$engines")"
  if [[ "$targeted" == "true" ]]; then
    validate_report "$report" "UltraKV Native v2/Wincode" 1 true
    V2_REPORTS+=("$report")
  else
    validate_report "$report" "UltraKV Native/Wincode" 1 false
    V1_REPORTS+=("$report")
  fi
  if ((COOLDOWN_SECS > 0)); then
    sleep "$COOLDOWN_SECS"
  fi
done

HOT_REPORT="$(
  run_campaign \
    "hot-v2-engines" \
    true \
    "ultrakv_ram,ultrakv_ram_shared_nothing"
)"
validate_report "$HOT_REPORT" "UltraKV Native v2/Wincode" 2 true

V1_BUNDLE="$REPORT_ROOT/shared-v1-reports.json"
V2_BUNDLE="$REPORT_ROOT/shared-v2-reports.json"
jq -s '.' "${V1_REPORTS[@]}" >"$V1_BUNDLE"
jq -s '.' "${V2_REPORTS[@]}" >"$V2_BUNDLE"

COMPARISON="$REPORT_ROOT/v1-v2-comparison.json"
jq -n \
  --arg report_id "$REPORT_ID" \
  --argjson minimum_throughput_ratio "$MIN_THROUGHPUT_RATIO" \
  --argjson maximum_p99_ratio "$MAX_P99_RATIO" \
  --slurpfile v1 "$V1_BUNDLE" \
  --slurpfile v2 "$V2_BUNDLE" '
  def points($reports):
    [$reports[] | .runs[]]
    | sort_by(.scenario, .concurrency)
    | group_by([.scenario, .concurrency])
    | map({
        scenario: .[0].scenario,
        concurrency: .[0].concurrency,
        samples: length,
        avg_ops_per_sec:
          (map(.throughput_ops_per_sec) | add / length),
        avg_p99_us: (map(.latency_us.p99) | add / length)
      });
  points($v1[0]) as $v1_points
  | points($v2[0]) as $v2_points
  | [
      $v1_points[] as $baseline
      | $v2_points[]
      | select(
          .scenario == $baseline.scenario and
          .concurrency == $baseline.concurrency
        )
      | {
          scenario,
          concurrency,
          samples_v1: $baseline.samples,
          samples_v2: .samples,
          v1_ops_per_sec: $baseline.avg_ops_per_sec,
          v2_ops_per_sec: .avg_ops_per_sec,
          throughput_ratio: (
            if $baseline.avg_ops_per_sec == 0 then null
            else .avg_ops_per_sec / $baseline.avg_ops_per_sec
            end
          ),
          v1_p99_us: $baseline.avg_p99_us,
          v2_p99_us: .avg_p99_us,
          p99_ratio: (
            if $baseline.avg_p99_us == 0 then null
            else .avg_p99_us / $baseline.avg_p99_us
            end
          )
        }
    ] as $cases
  | {
      schema_version: 1,
      report_id: $report_id,
      budgets: {
        minimum_v2_throughput_ratio: $minimum_throughput_ratio,
        maximum_v2_p99_ratio: $maximum_p99_ratio
      },
      cases: $cases,
      pass: (
        ($cases | length) > 0 and
        all(
          $cases[];
          .throughput_ratio >= $minimum_throughput_ratio and
          .p99_ratio <= $maximum_p99_ratio
        )
      )
    }
' >"$COMPARISON"

jq -n \
  --arg report_id "$REPORT_ID" \
  --arg report_root "$REPORT_ROOT" \
  --arg hot_report "$HOT_REPORT" \
  --argjson comparison "$(cat "$COMPARISON")" \
  --slurpfile hot "$HOT_REPORT" '
  {
    phase: "mi1-mi2-performance",
    report_id: $report_id,
    status: (
      if $comparison.pass then "ok" else "failed" end
    ),
    report_root: $report_root,
    v1_v2: $comparison,
    hot_v2_report: $hot_report,
    hot_v2_summary: $hot[0].summary.entries
  }
' >"$EVIDENCE_FILE"
cp "$EVIDENCE_FILE" "$EVIDENCE_DIR/latest.json"

jq -r '
  ["scenario", "concurrency", "v1 ops/s", "v2 ops/s", "throughput ratio", "v1 p99 us", "v2 p99 us", "p99 ratio"],
  (.v1_v2.cases[] | [
    .scenario,
    .concurrency,
    (.v1_ops_per_sec | floor),
    (.v2_ops_per_sec | floor),
    (.throughput_ratio * 1000 | round / 1000),
    (.v1_p99_us * 100 | round / 100),
    (.v2_p99_us * 100 | round / 100),
    (.p99_ratio * 1000 | round / 1000)
  ]) | @tsv
' "$EVIDENCE_FILE"

jq -e '.status == "ok"' "$EVIDENCE_FILE" >/dev/null || {
  echo "MI.1 v2 overhead exceeds the configured budget: $COMPARISON" >&2
  exit 1
}

echo "MI.1/MI.2 performance evidence: $EVIDENCE_FILE"
echo "HOT v2 benchmark report: $HOT_REPORT"
