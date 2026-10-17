#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export ROOT_DIR
cd "$ROOT_DIR"

source "$ROOT_DIR/scripts/lib/verify_resources.sh"
verify_resources_apply "$@"
source "$ROOT_DIR/scripts/lib/verify_report.sh"
report_init "fase4d-testing" "$ROOT_DIR"
trap 'exit_code=$?; report_finalize "$exit_code"' EXIT

mode="${1:-quick}"
if [[ "$mode" != "quick" && "$mode" != "full" ]]; then
  echo "usage: $0 [quick|full]" >&2
  exit 2
fi

run_step "[fase4.d-testing] inventario ejecutable" '
for file in \
  doc/test/fase4d-testing-matrix.md \
  tests/fase4d_observability.rs \
  fuzz/fuzz_targets/phase4d_observability.rs \
  scripts/test_fase4d_fuzz.sh \
  scripts/test_fase4d_mutation.sh; do
  [[ -f "$file" ]] || { echo "Falta evidencia: $file"; exit 1; }
done
'
run_step "[fase4.d-testing] histogramas y alertas unitarias" \
  'cargo test --lib shared::metrics::tests && cargo test --lib application::observability::tests'
run_step "[fase4.d-testing] clases, transiciones y trazas" \
  'cargo test --test fase4d_observability'
run_step "[fase4.d-testing] Miri del histograma preasignado" \
  'cargo +nightly miri test --lib shared::metrics::tests::snapshot_reports_every_required_tail_percentile -- --exact'
run_step "[fase4.d-testing] SAST y SCA" \
  'cargo clippy --workspace --all-targets --all-features -- -D warnings && cargo deny check advisories licenses bans sources'
run_step "[fase4.d-testing] fuzz compilable" \
  '"$ROOT_DIR/scripts/test_fase4d_fuzz.sh" build'

if [[ "$mode" == "full" ]]; then
  run_step "[fase4.d-testing] fuzz dinamico" \
    'FUZZ_SECONDS="${FUZZ_SECONDS:-10}" "$ROOT_DIR/scripts/test_fase4d_fuzz.sh" run'
  run_step "[fase4.d-testing] mutation testing" \
    '"$ROOT_DIR/scripts/test_fase4d_mutation.sh"'
  run_step "[fase4.d-testing] baseline de las cuatro clases" \
    '"$ROOT_DIR/scripts/run_fase4_baseline.sh"'
  run_step "[fase4.d-testing] contrato del baseline" '
report="$ROOT_DIR/reports/fase4_baseline/latest.json"
[[ -f "$report" ]] || { echo "Falta baseline por clase"; exit 1; }
jq -e "
  (.runs | length) == 80 and
  ([.runs[].engine_kind] | unique | length) == 4 and
  all(.runs[]; .failed_ops == 0)
" "$report" >/dev/null
'
fi

echo "[fase4.d-testing] OK mode=$mode"
