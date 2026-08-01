#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

dotenv_value() {
  local name="$1"
  sed -n "s/^${name}=//p" "$ROOT_DIR/.env" | tail -n 1
}

setting() {
  local name="$1"
  local fallback="$2"
  local current="${!name:-}"
  if [[ -n "$current" ]]; then
    printf '%s\n' "$current"
    return
  fi
  current="$(dotenv_value "$name")"
  printf '%s\n' "${current:-$fallback}"
}

require_command() {
  command -v "$1" >/dev/null 2>&1 || {
    echo "required command not found: $1" >&2
    exit 2
  }
}

MODE="${1:-full}"
case "$MODE" in
  check | quick | full) ;;
  *)
    echo "usage: $0 [check|quick|full]" >&2
    exit 2
    ;;
esac

require_command cargo
require_command curl
require_command jq

DATA_ROOT="$(setting ULTRA_KV_BENCH_TMPDIR "")"
OTEL_HEALTH_URL="$(setting OTEL_HEALTH_URL "http://127.0.0.1:13133/")"
BUILD_JOBS="$(setting ULTRA_KV_VERIFY_BUILD_JOBS "6")"
MAX_THROUGHPUT_OVERHEAD="$(
  setting ULTRA_KV_OBSERVABILITY_MAX_THROUGHPUT_OVERHEAD_PERCENT "10"
)"
MAX_P99_OVERHEAD="$(
  setting ULTRA_KV_OBSERVABILITY_MAX_P99_OVERHEAD_PERCENT "15"
)"

[[ -n "$DATA_ROOT" ]] || {
  echo "ULTRA_KV_BENCH_TMPDIR is required in .env" >&2
  exit 2
}
[[ "$BUILD_JOBS" =~ ^[1-9][0-9]*$ ]] || {
  echo "ULTRA_KV_VERIFY_BUILD_JOBS must be a positive integer" >&2
  exit 2
}
for threshold in "$MAX_THROUGHPUT_OVERHEAD" "$MAX_P99_OVERHEAD"; do
  [[ "$threshold" =~ ^[0-9]+([.][0-9]+)?$ ]] || {
    echo "observability overhead budgets must be non-negative numbers" >&2
    exit 2
  }
done
mkdir -p "$DATA_ROOT"

curl --fail --silent --show-error "$OTEL_HEALTH_URL" >/dev/null || {
  echo "OTEL Collector is not healthy at $OTEL_HEALTH_URL" >&2
  echo "Start the operator-managed observability stack before the A/B run." >&2
  exit 2
}

if [[ "$MODE" == "check" ]]; then
  echo "observability overhead benchmark configuration is valid"
  exit 0
fi

if [[ "$MODE" == "quick" ]]; then
  CONCURRENCY="1,8"
  WARMUP_SECS=1
  DURATION_SECS=2
  REPEATS=1
else
  CONCURRENCY="$(
    setting ULTRA_KV_OBSERVABILITY_BENCH_CONCURRENCY "1,2,4,8"
  )"
  WARMUP_SECS="$(
    setting ULTRA_KV_OBSERVABILITY_BENCH_WARMUP_SECS "2"
  )"
  DURATION_SECS="$(
    setting ULTRA_KV_OBSERVABILITY_BENCH_DURATION_SECS "8"
  )"
  REPEATS="$(setting ULTRA_KV_OBSERVABILITY_BENCH_REPEATS "3")"
fi

REPORT_ID="$(date -u +"%Y%m%dT%H%M%SZ")"
REPORT_ROOT="$ROOT_DIR/reports/observability_overhead/$REPORT_ID"
mkdir -p "$REPORT_ROOT"

cargo build --release --bin ultra-kv --jobs "$BUILD_JOBS"

run_profile() {
  local profile="$1"
  local otel_enabled="$2"
  local concurrency="$3"
  local output_dir="$REPORT_ROOT/$profile/c$concurrency"
  local log_file="$REPORT_ROOT/${profile}-c${concurrency}.log"

  mkdir -p "$output_dir"
  ULTRA_KV_OTEL_ENABLED="$otel_enabled" \
  ULTRA_KV_METRICS_ENABLED="$otel_enabled" \
  ULTRA_KV_LOGGING_ENABLED=false \
  ULTRA_KV_PROFILING_ENABLED=false \
    "$ROOT_DIR/target/release/ultra-kv" benchmark \
      --engines ultrakv_ram \
      --scenarios get \
      --dataset 16384 \
      --value-size 256 \
      --concurrency "$concurrency" \
      --warmup-secs "$WARMUP_SECS" \
      --duration-secs "$DURATION_SECS" \
      --repeats "$REPEATS" \
      --data-root "$DATA_ROOT" \
      --output "$output_dir" | tee "$log_file" >&2

  find "$output_dir" -type f -name report.json -print -quit
}

IFS=',' read -r -a CONCURRENCY_LEVELS <<<"$CONCURRENCY"
OFF_REPORTS=()
ON_REPORTS=()
ORDER_FILE="$REPORT_ROOT/execution-order.jsonl"
: >"$ORDER_FILE"

for index in "${!CONCURRENCY_LEVELS[@]}"; do
  concurrency="${CONCURRENCY_LEVELS[$index]//[[:space:]]/}"
  [[ "$concurrency" =~ ^[1-9][0-9]*$ ]] || {
    echo "invalid concurrency level: ${CONCURRENCY_LEVELS[$index]}" >&2
    exit 2
  }
  if ((index % 2 == 0)); then
    profiles=("otel-off:false" "otel-on:true")
  else
    profiles=("otel-on:true" "otel-off:false")
  fi

  for profile_setting in "${profiles[@]}"; do
    profile="${profile_setting%%:*}"
    otel_enabled="${profile_setting##*:}"
    report="$(run_profile "$profile" "$otel_enabled" "$concurrency")"
    [[ -f "$report" ]] || {
      echo "A/B benchmark did not produce $profile c$concurrency report" >&2
      exit 1
    }
    if [[ "$otel_enabled" == "true" ]]; then
      ON_REPORTS+=("$report")
    else
      OFF_REPORTS+=("$report")
    fi
    jq -cn \
      --argjson position "$(wc -l <"$ORDER_FILE")" \
      --arg profile "$profile" \
      --argjson concurrency "$concurrency" \
      '{position: ($position + 1), profile: $profile, concurrency: $concurrency}' \
      >>"$ORDER_FILE"
  done
done

OFF_BUNDLE="$REPORT_ROOT/otel-off-reports.json"
ON_BUNDLE="$REPORT_ROOT/otel-on-reports.json"
jq -s '.' "${OFF_REPORTS[@]}" >"$OFF_BUNDLE"
jq -s '.' "${ON_REPORTS[@]}" >"$ON_BUNDLE"

COMPARISON="$REPORT_ROOT/comparison.json"
jq -n \
  --argjson max_throughput "$MAX_THROUGHPUT_OVERHEAD" \
  --argjson max_p99 "$MAX_P99_OVERHEAD" \
  --slurpfile off "$OFF_BUNDLE" \
  --slurpfile on "$ON_BUNDLE" \
  --slurpfile execution_order "$ORDER_FILE" '
  def percent_change($baseline; $observed):
    if $baseline == 0 then null
    else (($observed - $baseline) * 100 / $baseline)
    end;
  [
    ($off[0][] | .summary.entries[]
      | select(.engine == "UltraKV (RAM)" and .scenario == "Get")) as $baseline
    | ($on[0][] | .summary.entries[]
      | select(
          .engine == $baseline.engine
          and .scenario == $baseline.scenario
          and .dataset_size == $baseline.dataset_size
          and .value_size_bytes == $baseline.value_size_bytes
          and .concurrency == $baseline.concurrency
        )) as $observed
    | {
        concurrency: $baseline.concurrency,
        throughput_off_ops_per_sec: $baseline.avg_ops_per_sec,
        throughput_on_ops_per_sec: $observed.avg_ops_per_sec,
        throughput_overhead_percent:
          (-percent_change($baseline.avg_ops_per_sec; $observed.avg_ops_per_sec)),
        p99_off_us: $baseline.avg_p99_us,
        p99_on_us: $observed.avg_p99_us,
        p99_overhead_percent:
          percent_change($baseline.avg_p99_us; $observed.avg_p99_us),
        throughput_cv_off: $baseline.stability_cv_ops,
        throughput_cv_on: $observed.stability_cv_ops
      }
  ] as $cases
  | {
      schema_version: 1,
      execution_order: $execution_order,
      off_reports: ($off[0] | map(.artifacts.json)),
      on_reports: ($on[0] | map(.artifacts.json)),
      budgets: {
        max_throughput_overhead_percent: $max_throughput,
        max_p99_overhead_percent: $max_p99
      },
      cases: $cases,
      pass: all(
        $cases[];
        .throughput_overhead_percent <= $max_throughput
        and .p99_overhead_percent <= $max_p99
      )
    }
' >"$COMPARISON"

cp "$COMPARISON" "$ROOT_DIR/reports/observability_overhead/latest.json"
jq -r '
  ["concurrency", "off ops/s", "on ops/s", "throughput overhead %", "off p99 us", "on p99 us", "p99 overhead %"],
  (.cases[] | [
    .concurrency,
    (.throughput_off_ops_per_sec | floor),
    (.throughput_on_ops_per_sec | floor),
    (.throughput_overhead_percent * 100 | round / 100),
    (.p99_off_us * 100 | round / 100),
    (.p99_on_us * 100 | round / 100),
    (.p99_overhead_percent * 100 | round / 100)
  ])
  | @tsv
' "$COMPARISON"

echo "observability overhead evidence: $COMPARISON"
jq -e '.pass == true' "$COMPARISON" >/dev/null || {
  echo "observability overhead exceeds the configured budget" >&2
  exit 1
}
