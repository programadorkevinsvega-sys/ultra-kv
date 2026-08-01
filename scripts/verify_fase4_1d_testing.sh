#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export ROOT_DIR
cd "$ROOT_DIR"

source "$ROOT_DIR/scripts/lib/verify_resources.sh"
verify_resources_apply "$@"
source "$ROOT_DIR/scripts/lib/verify_report.sh"
report_init "fase4_1d-testing" "$ROOT_DIR"
trap 'exit_code=$?; report_finalize "$exit_code"' EXIT

mode="${1:-quick}"
if [[ "$mode" != "quick" && "$mode" != "full" ]]; then
  echo "usage: $0 [quick|full]" >&2
  exit 2
fi

run_step "[fase4.1d-testing] inventario ejecutable" '
for file in \
  doc/test/fase4_1d-testing-matrix.md \
  tests/fase4_1d_direct_io.rs \
  fuzz/fuzz_targets/direct_io_contract.rs \
  scripts/test_fase4_1d_fuzz.sh \
  scripts/test_fase4_1d_mutation.sh; do
  [[ -f "$file" ]] || { echo "Falta evidencia: $file"; exit 1; }
done
'
run_step "[fase4.1d-testing] unitarias, fallos e integracion real" \
  'cargo test --lib infrastructure::disk::direct_io::tests && cargo test --test fase4_1d_direct_io'
run_step "[fase4.1d-testing] allocation gate" \
  'cargo test --test allocation_hot_path'
run_step "[fase4.1d-testing] Miri del pool alineado" \
  'cargo +nightly miri test --lib infrastructure::disk::direct_io::tests::aligned_pool_preserves_alignment_and_returns_capacity -- --exact'
run_step "[fase4.1d-testing] fuzz compilable" \
  '"$ROOT_DIR/scripts/test_fase4_1d_fuzz.sh" build'

if [[ "$mode" == "full" ]]; then
  run_step "[fase4.1d-testing] fuzz dinamico" \
    'FUZZ_SECONDS="${FUZZ_SECONDS:-10}" "$ROOT_DIR/scripts/test_fase4_1d_fuzz.sh" run'
  run_step "[fase4.1d-testing] mutation testing" \
    '"$ROOT_DIR/scripts/test_fase4_1d_mutation.sh"'
fi

echo "[fase4.1d-testing] OK mode=$mode"
