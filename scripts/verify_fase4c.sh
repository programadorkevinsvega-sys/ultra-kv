#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export ROOT_DIR
cd "$ROOT_DIR"
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-1}"

source "$ROOT_DIR/scripts/lib/verify_report.sh"
report_init "fase4c" "$ROOT_DIR"
trap 'exit_code=$?; report_finalize "$exit_code"' EXIT

run_step "[fase4c] arquitectura transaccional" '
for symbol in \
  key_operation_locks \
  last_warm_sequences \
  logical_tombstones \
  apply_record_locked \
  delete_warm_record_locked \
  expire_record_if_current_locked \
  await_prior_warm_locked; do
  rg -n "$symbol" src/application/use_cases/kv_use_case.rs >/dev/null
done
'
run_step "[fase4c] reglas y matriz ejecutable" '
for file in \
  tests/fase4c_transitions.rs \
  tests/fase4c_key_serialization.rs \
  tests/fase4c_stateful.rs \
  doc/test/fase4c-testing-matrix.md; do
  [[ -f "$file" ]] || { echo "Falta evidencia: $file"; exit 1; }
done
if rg -n "println!|Ordering::SeqCst|std::thread::sleep|tokio::time::sleep\\(" \
  src/application/use_cases/kv_use_case.rs tests/fase4c_*.rs >/dev/null; then
  echo "Se detecto una practica prohibida en 4.C"
  exit 1
fi
'
run_step "[fase4c] formato" 'cargo fmt --check'
run_step "[fase4c] check workspace" 'cargo check --workspace --all-targets'
run_step "[fase4c] suite completa" 'cargo test --workspace'
run_step "[fase4c] pruebas focalizadas" \
  'cargo test --test fase4c_transitions --test fase4c_key_serialization --test fase4c_stateful'
run_step "[fase4c] clippy estricto" \
  'cargo clippy --workspace --all-targets --all-features -- -D warnings'
run_step "[fase4c] dependencias y licencias" \
  'cargo deny check advisories licenses bans sources'

echo "[fase4c] OK"
