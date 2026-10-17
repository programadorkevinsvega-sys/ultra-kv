#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export ROOT_DIR
cd "$ROOT_DIR"

source "$ROOT_DIR/scripts/lib/verify_report.sh"
report_init "fase1-testing" "$ROOT_DIR"
trap 'exit_code=$?; report_finalize "$exit_code"' EXIT

mode="${1:-quick}"
if [[ "$mode" != "quick" && "$mode" != "full" ]]; then
  echo "usage: $0 [quick|full]" >&2
  exit 2
fi

run_step "[fase1-testing] inventario ejecutable" '
for file in \
  doc/test/fase1-testing-matrix.md \
  tests/fase1_tcp_hardening.rs \
  tests/fase0_contract_snapshot.rs \
  tests/fase0_e2e.rs \
  tests/fase0_observability.rs \
  fuzz/fuzz_targets/protocol_v2_decode.rs \
  scripts/test_fase1_smoke.sh \
  scripts/test_fase1_mutation.sh \
  deny.toml; do
  [[ -f "$file" ]] || { echo "Falta evidencia: $file"; exit 1; }
done
'

run_step "[fase1-testing] limites lifecycle concurrencia y resiliencia TCP" \
  'cargo test --test fase1_tcp_hardening'
run_step "[fase1-testing] propiedades contrato observabilidad y E2E" \
  'cargo test --lib application::use_cases::kv_use_case::tests && cargo test --test fase0_contract_snapshot && cargo test --test fase0_observability && cargo test --test fase0_e2e'
run_step "[fase1-testing] interleavings Loom" \
  'cargo test --features loom-tests --lib shared::atomic::tests::concurrent_counter_and_max_are_monotonic_for_all_interleavings -- --exact'
run_step "[fase1-testing] Miri codec y cache" \
  '"$ROOT_DIR/scripts/test_miri.sh"'
run_step "[fase1-testing] SAST dependencias licencias fuentes" \
  'cargo clippy --workspace --all-targets --all-features -- -D warnings && cargo deny check advisories licenses bans sources'
run_step "[fase1-testing] fuzz target compilable" \
  '"$ROOT_DIR/scripts/test_fuzz.sh" build'
run_step "[fase1-testing] smoke post-deploy" \
  '"$ROOT_DIR/scripts/test_fase1_smoke.sh"'

if [[ "$mode" == "full" ]]; then
  run_step "[fase1-testing] fuzz dinamico" \
    'FUZZ_SECONDS="${FUZZ_SECONDS:-10}" "$ROOT_DIR/scripts/test_fuzz.sh" run'
  run_step "[fase1-testing] mutation testing de limites" \
    '"$ROOT_DIR/scripts/test_fase1_mutation.sh"'
  run_step "[fase1-testing] load smoke" \
    '"$ROOT_DIR/scripts/test_load_profiles.sh" smoke'
fi

echo "[fase1-testing] OK mode=$mode"
