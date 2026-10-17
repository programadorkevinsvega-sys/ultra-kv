#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export ROOT_DIR
cd "$ROOT_DIR"
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-1}"

source "$ROOT_DIR/scripts/lib/verify_report.sh"
report_init "fase4_1c" "$ROOT_DIR"
trap 'exit_code=$?; report_finalize "$exit_code"' EXIT

run_step "[fase4.1c] lifecycle completo" '
for symbol in \
  WarmAdmissionTracker \
  wait_for_sequence \
  wait_until_idle \
  sync_backend \
  stop_workers \
  shutdown_storage; do
  rg -n "$symbol" src/application >/dev/null
done
'
run_step "[fase4.1c] configuracion y reglas" '
for file in .env .env.example; do
  rg -q "^ULTRA_KV_WARM_PERSISTENCE_TIMEOUT_MS=" "$file" || {
    echo "Falta timeout de persistencia en $file"
    exit 1
  }
done
if rg -n "println!|Ordering::SeqCst" \
  src/application/warm_pipeline.rs tests/fase4_1c_shutdown_recovery.rs >/dev/null; then
  echo "Se detecto una practica prohibida en 4.1.C"
  exit 1
fi
if rg -n "std::thread::sleep|tokio::time::sleep\\(" \
  tests/fase4_1c_shutdown_recovery.rs >/dev/null; then
  echo "Los tests 4.1.C no pueden usar tiempo real"
  exit 1
fi
'
run_step "[fase4.1c] formato" 'cargo fmt --check'
run_step "[fase4.1c] check workspace" 'cargo check --workspace --all-targets'
run_step "[fase4.1c] suite completa" 'cargo test --workspace'
run_step "[fase4.1c] shutdown y recovery focal" \
  'cargo test --test fase4_1c_shutdown_recovery'
run_step "[fase4.1c] clippy estricto" \
  'cargo clippy --workspace --all-targets --all-features -- -D warnings'
run_step "[fase4.1c] dependencias y licencias" \
  'cargo deny check advisories licenses bans sources'

echo "[fase4.1c] OK"
