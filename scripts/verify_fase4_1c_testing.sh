#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export ROOT_DIR
cd "$ROOT_DIR"
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-1}"

source "$ROOT_DIR/scripts/lib/verify_report.sh"
report_init "fase4_1c-testing" "$ROOT_DIR"
trap 'exit_code=$?; report_finalize "$exit_code"' EXIT

mode="${1:-quick}"
if [[ "$mode" != "quick" && "$mode" != "full" ]]; then
  echo "usage: $0 [quick|full]" >&2
  exit 2
fi

run_step "[fase4.1c-testing] inventario ejecutable" '
for file in \
  doc/test/fase4_1c-testing-matrix.md \
  tests/fase4_1c_shutdown_recovery.rs \
  scripts/test_fase4_1c_mutation.sh; do
  [[ -f "$file" ]] || { echo "Falta evidencia: $file"; exit 1; }
done
'
run_step "[fase4.1c-testing] shutdown, fallos y recovery" \
  'cargo test --test fase4_1c_shutdown_recovery'
run_step "[fase4.1c-testing] Loom cierre contra reserva" \
  'cargo test --features loom-tests --lib application::warm_pipeline::loom_tests::close_and_reserve_have_no_untracked_interleaving -- --exact'
run_step "[fase4.1c-testing] Miri de timeout y drenaje" \
  "MIRIFLAGS='-Zmiri-disable-isolation' cargo +nightly miri test --test fase4_1c_shutdown_recovery held_admission_produces_a_typed_drain_timeout_without_false_success -- --exact"
run_step "[fase4.1c-testing] SAST y SCA" \
  'cargo clippy --workspace --all-targets --all-features -- -D warnings && cargo deny check advisories licenses bans sources'
run_step "[fase4.1c-testing] fuzz stateful compilable" \
  '"$ROOT_DIR/scripts/test_fase4c_fuzz.sh" build'

if [[ "$mode" == "full" ]]; then
  run_step "[fase4.1c-testing] fuzz stateful dinamico" \
    'FUZZ_SECONDS="${FUZZ_SECONDS:-10}" "$ROOT_DIR/scripts/test_fase4c_fuzz.sh" run'
  run_step "[fase4.1c-testing] mutation testing" \
    '"$ROOT_DIR/scripts/test_fase4_1c_mutation.sh"'
fi

echo "[fase4.1c-testing] OK mode=$mode"
