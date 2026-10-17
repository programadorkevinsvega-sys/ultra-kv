#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export ROOT_DIR
cd "$ROOT_DIR"

source "$ROOT_DIR/scripts/lib/verify_resources.sh"
verify_resources_apply "$@"
source "$ROOT_DIR/scripts/lib/verify_report.sh"
report_init "fase4_1" "$ROOT_DIR"
trap 'exit_code=$?; report_finalize "$exit_code"' EXIT

run_step "[fase4.1] inventario global" '
for file in \
  roadmap/fase_4_1_cierre.md \
  scripts/verify_fase4_1_testing.sh \
  scripts/run_fase4_1e_benchmark.sh \
  scripts/run_fase4_1e_soak.sh \
  src/bin/warm_io_soak.rs; do
  [[ -f "$file" ]] || { echo "Falta contrato global: $file"; exit 1; }
done
for phase in fase4_1a fase4_1b fase4_1c fase4_1d fase4_1e; do
  report="artifacts/verify/$phase/latest.json"
  [[ -f "$report" ]] || { echo "Falta evidencia principal $phase"; exit 1; }
  jq -e ".status == \"ok\"" "$report" >/dev/null
done
for phase in fase4_1d fase4_1e; do
  jq -e "(.scope_sha256 | length) == 64" "artifacts/verify/$phase/latest.json" >/dev/null
done
'
run_step "[fase4.1] formato" 'cargo fmt --check'
run_step "[fase4.1] compilacion de todos los targets" \
  'cargo check --workspace --all-targets --all-features'
run_step "[fase4.1] suite workspace" 'cargo test --workspace --all-features'
run_step "[fase4.1] pipeline, recovery y direct I/O focal" '
cargo test \
  --test fase4_1a_warm_contract \
  --test fase4_1b_warm_pipeline \
  --test fase4_1c_shutdown_recovery \
  --test fase4_1d_direct_io \
  --test allocation_hot_path
'
run_step "[fase4.1] evidencia de rendimiento vigente" '
comparison="reports/fase4_1e/latest.json"
soak="reports/fase4_1e_soak/latest.json"
[[ -f "$comparison" && -f "$soak" ]] || { echo "Falta evidencia 4.1.E"; exit 1; }
jq -e "
  .schema_version == 2 and
  .methodology.repetitions >= 5 and
  all(.critical_budget[]; .pass)
" "$comparison" >/dev/null
jq -e "
  .dataset_bytes > .environment.physical_ram_bytes and
  .telemetry.direct_io_cqe_errors == 0 and
  .telemetry.fallback_activations == 0
" "$soak" >/dev/null
'
run_step "[fase4.1] clippy estricto" \
  'cargo clippy --workspace --all-targets --all-features -- -D warnings'
run_step "[fase4.1] dependencias y licencias" \
  'cargo deny check advisories licenses bans sources'

echo "[fase4.1] OK"
