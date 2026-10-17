#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export ROOT_DIR
cd "$ROOT_DIR"

source "$ROOT_DIR/scripts/lib/verify_resources.sh"
verify_resources_apply "$@"
source "$ROOT_DIR/scripts/lib/verify_report.sh"
report_init "fase4" "$ROOT_DIR"
trap 'exit_code=$?; report_finalize "$exit_code"' EXIT

run_step "[fase4] inventario global" '
for file in \
  roadmap/fase_4_cierre.md \
  reglas.md \
  doc/test/testing-observabilidad-backend-guia.md \
  scripts/verify_fase4_testing.sh \
  scripts/run_fase4_baseline.sh \
  observability/fase4-alerts.yml; do
  [[ -f "$file" ]] || { echo "Falta contrato global: $file"; exit 1; }
done
for phase in fase4a fase4b fase4c fase4d; do
  report="artifacts/verify/$phase/latest.json"
  [[ -f "$report" ]] || { echo "Falta evidencia principal $phase"; exit 1; }
  jq -e ".status == \"ok\"" "$report" >/dev/null
done
jq -e "(.scope_sha256 | length) == 64" artifacts/verify/fase4d/latest.json >/dev/null
'
run_step "[fase4] formato" 'cargo fmt --check'
run_step "[fase4] compilacion de todos los targets" \
  'cargo check --workspace --all-targets --all-features'
run_step "[fase4] suite workspace" 'cargo test --workspace --all-features'
run_step "[fase4] matriz funcional focal" '
cargo test \
  --test fase4a_policy_contract \
  --test fase4b_kv_use_case \
  --test fase4c_transitions \
  --test fase4c_key_serialization \
  --test fase4c_stateful \
  --test fase4d_observability
'
run_step "[fase4] baseline cuantitativo vigente" '
report="reports/fase4_baseline/latest.json"
[[ -f "$report" ]] || { echo "Falta baseline global"; exit 1; }
jq -e "
  .schema_version as \$schema |
  ([3, 4] | index(\$schema)) != null and
  (.runs | length) == 80 and
  all(.runs[]; .failed_ops == 0) and
  ([.runs[].engine_kind] | unique | length) == 4
" "$report" >/dev/null
'
run_step "[fase4] clippy estricto" \
  'cargo clippy --workspace --all-targets --all-features -- -D warnings'
run_step "[fase4] dependencias y licencias" \
  'cargo deny check advisories licenses bans sources'

echo "[fase4] OK"
