#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

if [[ "${1:-}" == "--help" || "${1:-}" == "-h" ]]; then
  cat <<'USAGE'
run_benchmarks.sh

Runs the unified benchmark framework and maintains historical artifacts.

Examples:
  ./scripts/run_benchmarks.sh
  ./scripts/run_benchmarks.sh --duration-secs 10 --warmup-secs 2 \
    --dataset-size 50000 --value-size 512
  ./scripts/run_benchmarks.sh --concurrency 1,4,8,16,32 \
    --scenarios put,get,mixed,eviction,promotion,concurrency

Compatibility:
  --dataset-size is translated to --dataset.
  scenario concurrency is translated to mixed_50_50.
  --output is owned by this wrapper; use `cargo run -- benchmark` for a
  custom output directory.
USAGE
  exit 0
fi

external_data_root="${ULTRA_KV_BENCH_TMPDIR-}"
if [[ -f "$ROOT_DIR/.env" ]]; then
  set -a
  # shellcheck disable=SC1091
  source "$ROOT_DIR/.env"
  set +a
fi
if [[ -n "$external_data_root" ]]; then
  ULTRA_KV_BENCH_TMPDIR="$external_data_root"
fi

data_root="${ULTRA_KV_BENCH_TMPDIR:-}"
[[ -n "$data_root" ]] || {
  echo "ULTRA_KV_BENCH_TMPDIR must point to benchmark working storage" >&2
  exit 2
}
mkdir -p "$data_root"

translated_args=()
while (($# > 0)); do
  case "$1" in
    --dataset-size)
      (($# >= 2)) || {
        echo "--dataset-size requires a value" >&2
        exit 2
      }
      translated_args+=(--dataset "$2")
      shift 2
      ;;
    --scenarios)
      (($# >= 2)) || {
        echo "--scenarios requires a value" >&2
        exit 2
      }
      IFS=',' read -r -a scenario_items <<<"$2"
      mapped_scenarios=()
      for scenario in "${scenario_items[@]}"; do
        if [[ "$scenario" == "concurrency" ]]; then
          mapped_scenarios+=(mixed_50_50)
        else
          mapped_scenarios+=("$scenario")
        fi
      done
      scenario_csv="$(IFS=','; printf '%s' "${mapped_scenarios[*]}")"
      translated_args+=(--scenarios "$scenario_csv")
      shift 2
      ;;
    --output)
      echo "--output is managed by run_benchmarks.sh" >&2
      exit 2
      ;;
    *)
      translated_args+=("$1")
      shift
      ;;
  esac
done

artifact_root="$ROOT_DIR/artifacts"
benchmark_dir="$artifact_root/benchmarks"
runs_dir="$benchmark_dir/runs"
mkdir -p "$runs_dir"

timestamp_utc="$(date -u +"%Y%m%dT%H%M%SZ")"
date_utc="$(date -u +"%Y-%m-%d")"
run_json="$benchmark_dir/$timestamp_utc.json"
run_log="$benchmark_dir/$timestamp_utc.log"
latest_json="$benchmark_dir/latest.json"
daily_json="$benchmark_dir/$date_utc.json"
root_daily_json="$artifact_root/$date_utc.json"
marker="$(mktemp)"
trap 'rm -f "$marker"' EXIT

cargo run --release -- benchmark \
  --engines ultrakv_hybrid \
  --scenarios put,get,mixed_70_30,eviction,promotion,mixed_50_50 \
  --repeats 1 \
  --data-root "$data_root" \
  --output "$runs_dir" \
  "${translated_args[@]}" >"$run_log" 2>&1

generated_report="$(
  find "$runs_dir" -type f -name report.json -newer "$marker" \
    -printf '%T@ %p\n' |
    sort -nr |
    head -n1 |
    cut -d' ' -f2-
)"
[[ -n "$generated_report" && -f "$generated_report" ]] || {
  echo "benchmark did not produce report.json; see $run_log" >&2
  exit 1
}

cp "$generated_report" "$run_json"
cp "$generated_report" "$latest_json"

entry_json="$(
  jq -c \
    --arg timestamp_utc "$timestamp_utc" \
    --arg run_json "$run_json" \
    --arg run_log "$run_log" \
    '{
      timestamp_utc: $timestamp_utc,
      run_json: $run_json,
      run_log: $run_log,
      generated_at_unix_ms,
      config,
      machine,
      methodology,
      summary,
      analysis
    }' "$run_json"
)"

append_daily() {
  local destination="$1"
  local temporary
  temporary="$(mktemp)"
  if [[ -f "$destination" ]]; then
    jq --arg date "$date_utc" --argjson entry "$entry_json" '
      if type == "object" and has("date") and has("runs") then
        .runs += [$entry]
      else
        {date: $date, runs: [$entry], previous: .}
      end
    ' "$destination" >"$temporary"
  else
    jq -n --arg date "$date_utc" --argjson entry "$entry_json" \
      '{date: $date, runs: [$entry]}' >"$temporary"
  fi
  mv "$temporary" "$destination"
}

append_daily "$daily_json"
append_daily "$root_daily_json"

printf 'benchmark json: %s\n' "$run_json"
printf 'benchmark latest: %s\n' "$latest_json"
printf 'benchmark log: %s\n' "$run_log"
printf 'benchmark data root: %s\n' "$data_root"
printf 'benchmark generated report: %s\n' "$generated_report"
