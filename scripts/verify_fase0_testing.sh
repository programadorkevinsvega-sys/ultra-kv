#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export ROOT_DIR
cd "$ROOT_DIR"

source "$ROOT_DIR/scripts/lib/verify_report.sh"
report_init "fase0-testing" "$ROOT_DIR"
trap 'exit_code=$?; report_finalize "$exit_code"' EXIT

mode="${1:-quick}"
if [[ "$mode" != "quick" && "$mode" != "full" ]]; then
  echo "usage: $0 [quick|full]" >&2
  exit 2
fi

run_step "[fase0-testing] inventario ejecutable" '
for file in \
  doc/test/fase0-testing-matrix.md \
  tests/fase0_contract_snapshot.rs \
  tests/fase0_e2e.rs \
  tests/fase0_observability.rs \
  tests/fase0_property_integrity.rs \
  tests/fase0_replay_recovery.rs \
  fuzz/fuzz_targets/protocol_v1_decode.rs \
  deny.toml \
  .github/workflows/quality.yml; do
  [[ -f "$file" ]] || { echo "Falta evidencia: $file"; exit 1; }
done
'

run_step "[fase0-testing] unitarias integracion propiedades replay E2E" \
  'cargo test --workspace'
run_step "[fase0-testing] interleavings Loom" \
  'cargo test --features loom-tests --lib shared::atomic::tests::concurrent_counter_and_max_are_monotonic_for_all_interleavings -- --exact'
run_step "[fase0-testing] Miri codec y cache" \
  '"$ROOT_DIR/scripts/test_miri.sh"'
run_step "[fase0-testing] SAST dependencias licencias fuentes" \
  'cargo clippy --workspace --all-targets --all-features -- -D warnings && cargo deny check advisories licenses bans sources'
run_step "[fase0-testing] fuzz target compilable" \
  '"$ROOT_DIR/scripts/test_fuzz.sh" build'
run_step "[fase0-testing] smoke post-deploy" \
  '"$ROOT_DIR/scripts/test_smoke.sh"'

if [[ "$mode" == "full" ]]; then
  run_step "[fase0-testing] fuzz dinamico" \
    'FUZZ_SECONDS="${FUZZ_SECONDS:-10}" "$ROOT_DIR/scripts/test_fuzz.sh" run'
  run_step "[fase0-testing] mutation testing" \
    '"$ROOT_DIR/scripts/test_mutation.sh"'
  run_step "[fase0-testing] load smoke" \
    '"$ROOT_DIR/scripts/test_load_profiles.sh" smoke'
fi

echo "[fase0-testing] OK mode=$mode"
