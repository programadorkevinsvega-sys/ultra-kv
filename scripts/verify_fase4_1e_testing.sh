#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export ROOT_DIR
cd "$ROOT_DIR"

source "$ROOT_DIR/scripts/lib/verify_resources.sh"
verify_resources_apply "$@"
source "$ROOT_DIR/scripts/lib/verify_report.sh"
report_init "fase4_1e-testing" "$ROOT_DIR"
trap 'exit_code=$?; report_finalize "$exit_code"' EXIT

mode="${1:-quick}"
if [[ "$mode" != "quick" && "$mode" != "full" ]]; then
  echo "usage: $0 [quick|full]" >&2
  exit 2
fi

run_step "[fase4.1e-testing] allocation y backend funcional" \
  'cargo test --test allocation_hot_path --test fase4_1d_direct_io'
run_step "[fase4.1e-testing] benchmark compilable" \
  'cargo bench --bench warm_io_backend_bench --no-run'
run_step "[fase4.1e-testing] soak compilable" \
  'cargo build --release --bin warm_io_soak'

if [[ "$mode" == "full" ]]; then
  run_step "[fase4.1e-testing] comparacion Criterion POSIX/io_uring" \
    '"$ROOT_DIR/scripts/run_fase4_1e_benchmark.sh"'
  run_step "[fase4.1e-testing] reporte comparativo cuantitativo" '
report="$ROOT_DIR/reports/fase4_1e/latest.json"
[[ -f "$report" ]] || { echo "Falta reporte comparativo"; exit 1; }
jq -e "
  .schema_version == 2 and
  .methodology.repetitions >= 5 and
  (.critical_budget | length) == .methodology.repetitions and
  all(.critical_budget[]; .pass) and
  (.repetitions | length) == .methodology.repetitions and
  all(.repetitions[].cases[];
    .latency.p99_ns > 0 and
    .latency.p99_99_ns >= .latency.p99_ns and
    .latency.ops_per_second_at_p50 > 0 and
    .latency.coefficient_of_variation >= 0 and
    .telemetry.wal_sync_failures == 0
  ) and
  .environment.mount.filesystems[0].fstype == \"ext4\"
" "$report" >/dev/null
'
  run_step "[fase4.1e-testing] soak mayor que RAM y recovery" \
    '"$ROOT_DIR/scripts/run_fase4_1e_soak.sh"'
  run_step "[fase4.1e-testing] reporte sostenido" '
report="$ROOT_DIR/reports/fase4_1e_soak/latest.json"
[[ -f "$report" ]] || { echo "Falta reporte soak"; exit 1; }
jq -e "
  .dataset_bytes > .environment.physical_ram_bytes and
  .verified_samples == 3 and
  .telemetry.direct_io_submissions == .telemetry.direct_io_completions and
  .telemetry.direct_io_cqe_errors == 0 and
  .telemetry.fallback_activations == 0
" "$report" >/dev/null
'
fi

echo "[fase4.1e-testing] OK mode=$mode"
