#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export ROOT_DIR
cd "$ROOT_DIR"
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-2}"

source "$ROOT_DIR/scripts/lib/verify_report.sh"
report_init "fase4b-testing" "$ROOT_DIR"
trap 'exit_code=$?; report_finalize "$exit_code"' EXIT

mode="${1:-quick}"
if [[ "$mode" != "quick" && "$mode" != "full" ]]; then
  echo "usage: $0 [quick|full]" >&2
  exit 2
fi

run_step "[fase4b-testing] inventario ejecutable" '
for file in \
  doc/test/fase4b-testing-matrix.md \
  tests/fase4b_kv_use_case.rs \
  fuzz/fuzz_targets/phase4b_cache_admission.rs \
  scripts/test_fase4b_fuzz.sh \
  scripts/test_fase4b_mutation.sh; do
  [[ -f "$file" ]] || { echo "Falta evidencia: $file"; exit 1; }
done
'
run_step "[fase4b-testing] semantica, propiedades, fallos y concurrencia" \
  'cargo test --test fase4b_kv_use_case'
run_step "[fase4b-testing] shutdown WARM antes de sync final" \
  'cargo test --test fase2_storage_hardening coordinated_app_shutdown_flushes_eventual_batch -- --exact'
run_step "[fase4b-testing] salud terminal bajo interleavings" \
  'cargo test --features loom-tests --lib application::warm_pipeline::loom_tests::close_is_terminal_under_concurrent_degradation -- --exact'
run_step "[fase4b-testing] Miri de rollback condicional" \
  "MIRIFLAGS='-Zmiri-disable-isolation' cargo +nightly miri test --test fase4b_kv_use_case enqueue_failure_restores_the_previous_record -- --exact"
run_step "[fase4b-testing] SAST y SCA" \
  'cargo clippy --workspace --all-targets --all-features -- -D warnings && cargo deny check advisories licenses bans sources'
run_step "[fase4b-testing] fuzz compilable" \
  '"$ROOT_DIR/scripts/test_fase4b_fuzz.sh" build'

if [[ "$mode" == "full" ]]; then
  run_step "[fase4b-testing] fuzz dinamico" \
    'FUZZ_SECONDS="${FUZZ_SECONDS:-10}" "$ROOT_DIR/scripts/test_fase4b_fuzz.sh" run'
  run_step "[fase4b-testing] mutation testing" \
    '"$ROOT_DIR/scripts/test_fase4b_mutation.sh"'
fi

echo "[fase4b-testing] OK mode=$mode"
