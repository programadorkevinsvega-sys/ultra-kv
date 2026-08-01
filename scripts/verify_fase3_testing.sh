#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export ROOT_DIR
cd "$ROOT_DIR"

source "$ROOT_DIR/scripts/lib/verify_report.sh"
report_init "fase3-testing" "$ROOT_DIR"
trap 'exit_code=$?; report_finalize "$exit_code"' EXIT

mode="${1:-quick}"
if [[ "$mode" != "quick" && "$mode" != "full" ]]; then
  echo "usage: $0 [quick|full]" >&2
  exit 2
fi

run_step "[fase3-testing] inventario ejecutable" '
for file in \
  doc/test/fase3-testing-matrix.md \
  tests/hybrid_engine_phase3.rs \
  tests/use_case_concurrency.rs \
  tests/fase0_property_integrity.rs \
  fuzz/fuzz_targets/hybrid_cache_ops.rs \
  scripts/test_fase3_smoke.sh \
  scripts/test_fase3_fuzz.sh \
  scripts/test_fase3_mutation.sh \
  scripts/test_fase3_load.sh \
  deny.toml; do
  [[ -f "$file" ]] || { echo "Falta evidencia: $file"; exit 1; }
done
'

run_step "[fase3-testing] motor hibrido lifecycle fallos y percentiles" \
  'cargo test --test hybrid_engine_phase3 -- --test-threads=1'
run_step "[fase3-testing] propiedades y contencion end-to-end" \
  'cargo test --test fase0_property_integrity && cargo test --test use_case_concurrency'
run_step "[fase3-testing] interleavings de contadores" \
  'cargo test --features loom-tests --lib shared::atomic::tests::concurrent_counter_and_max_are_monotonic_for_all_interleavings -- --exact'
run_step "[fase3-testing] Miri sobre cache" \
  "MIRIFLAGS='-Zmiri-disable-isolation' cargo +nightly miri test --lib infrastructure::memory"
run_step "[fase3-testing] SAST dependencias licencias fuentes" \
  'cargo clippy --workspace --all-targets --all-features -- -D warnings && cargo deny check advisories licenses bans sources'
run_step "[fase3-testing] fuzz de cache compilable" \
  '"$ROOT_DIR/scripts/test_fase3_fuzz.sh" build'
run_step "[fase3-testing] smoke de invariantes hibridos" \
  '"$ROOT_DIR/scripts/test_fase3_smoke.sh"'

if [[ "$mode" == "full" ]]; then
  run_step "[fase3-testing] fuzz dinamico de cache" \
    'FUZZ_SECONDS="${FUZZ_SECONDS:-10}" "$ROOT_DIR/scripts/test_fase3_fuzz.sh" run'
  run_step "[fase3-testing] mutation testing hibrido" \
    '"$ROOT_DIR/scripts/test_fase3_mutation.sh"'
  run_step "[fase3-testing] benchmark Hybrid reproducible" \
    '"$ROOT_DIR/scripts/test_fase3_load.sh" full'
fi

echo "[fase3-testing] OK mode=$mode"
