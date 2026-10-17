#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export ROOT_DIR
cd "$ROOT_DIR"
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-1}"

source "$ROOT_DIR/scripts/lib/verify_report.sh"
report_init "fase4c-testing" "$ROOT_DIR"
trap 'exit_code=$?; report_finalize "$exit_code"' EXIT

mode="${1:-quick}"
if [[ "$mode" != "quick" && "$mode" != "full" ]]; then
  echo "usage: $0 [quick|full]" >&2
  exit 2
fi

run_step "[fase4c-testing] inventario ejecutable" '
for file in \
  doc/test/fase4c-testing-matrix.md \
  fuzz/fuzz_targets/phase4c_stateful.rs \
  scripts/test_fase4c_fuzz.sh \
  scripts/test_fase4c_mutation.sh; do
  [[ -f "$file" ]] || { echo "Falta evidencia: $file"; exit 1; }
done
'
run_step "[fase4c-testing] matriz, concurrencia y propiedades" \
  'cargo test --test fase4c_transitions --test fase4c_key_serialization --test fase4c_stateful'
run_step "[fase4c-testing] Loom de admision y cierre" \
  'cargo test --features loom-tests --lib application::warm_pipeline::loom_tests::close_and_reserve_have_no_untracked_interleaving -- --exact'
run_step "[fase4c-testing] Miri de rollback transaccional" \
  "MIRIFLAGS='-Zmiri-disable-isolation' cargo +nightly miri test --test fase4c_key_serialization failed_disk_transitions_restore_the_previous_logical_state -- --exact"
run_step "[fase4c-testing] SAST y SCA" \
  'cargo clippy --workspace --all-targets --all-features -- -D warnings && cargo deny check advisories licenses bans sources'
run_step "[fase4c-testing] fuzz compilable" \
  '"$ROOT_DIR/scripts/test_fase4c_fuzz.sh" build'

if [[ "$mode" == "full" ]]; then
  run_step "[fase4c-testing] fuzz dinamico" \
    'FUZZ_SECONDS="${FUZZ_SECONDS:-10}" "$ROOT_DIR/scripts/test_fase4c_fuzz.sh" run'
  if [[ -n "${FASE4C_MUTATION_EVIDENCE:-}" ]]; then
    export FASE4C_MUTATION_EVIDENCE
    run_step "[fase4c-testing] mutation testing (evidencia validada)" \
      '"$ROOT_DIR/scripts/fase4c_mutation_evidence.sh" verify "$FASE4C_MUTATION_EVIDENCE"'
  else
    run_step "[fase4c-testing] mutation testing" \
      '"$ROOT_DIR/scripts/test_fase4c_mutation.sh"'
  fi
fi

echo "[fase4c-testing] OK mode=$mode"
