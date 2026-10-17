#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export ROOT_DIR
cd "$ROOT_DIR"

source "$ROOT_DIR/scripts/lib/verify_report.sh"
report_init "fase4_1a-testing" "$ROOT_DIR"
trap 'exit_code=$?; report_finalize "$exit_code"' EXIT

mode="${1:-quick}"
if [[ "$mode" != "quick" && "$mode" != "full" ]]; then
  echo "usage: $0 [quick|full]" >&2
  exit 2
fi

run_step "[fase4.1a-testing] inventario ejecutable" '
for file in \
  doc/test/fase4_1a-testing-matrix.md \
  tests/fase4_1a_warm_contract.rs \
  fuzz/fuzz_targets/warm_write_contract.rs \
  scripts/test_fase4_1a_fuzz.sh \
  scripts/test_fase4_1a_mutation.sh; do
  [[ -f "$file" ]] || { echo "Falta evidencia: $file"; exit 1; }
done
'
run_step "[fase4.1a-testing] contratos propiedades y concurrencia" \
  'cargo test --test fase4_1a_warm_contract'
run_step "[fase4.1a-testing] interleavings de salud" \
  'cargo test --features loom-tests --lib application::warm_pipeline::loom_tests::close_is_terminal_under_concurrent_degradation -- --exact'
run_step "[fase4.1a-testing] Miri de contratos WARM" \
  "MIRIFLAGS='-Zmiri-disable-isolation' cargo +nightly miri test --test fase4_1a_warm_contract"
run_step "[fase4.1a-testing] SAST y SCA" \
  'cargo clippy --workspace --all-targets --all-features -- -D warnings && cargo deny check advisories licenses bans sources'
run_step "[fase4.1a-testing] fuzz compilable" \
  '"$ROOT_DIR/scripts/test_fase4_1a_fuzz.sh" build'

if [[ "$mode" == "full" ]]; then
  run_step "[fase4.1a-testing] fuzz dinamico" \
    'FUZZ_SECONDS="${FUZZ_SECONDS:-10}" "$ROOT_DIR/scripts/test_fase4_1a_fuzz.sh" run'
  run_step "[fase4.1a-testing] mutation testing" \
    '"$ROOT_DIR/scripts/test_fase4_1a_mutation.sh"'
fi

echo "[fase4.1a-testing] OK mode=$mode"

