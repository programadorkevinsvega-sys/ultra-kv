#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export ROOT_DIR
cd "$ROOT_DIR"

source "$ROOT_DIR/scripts/lib/verify_report.sh"
report_init "fase4_1a" "$ROOT_DIR"
trap 'exit_code=$?; report_finalize "$exit_code"' EXIT

run_step "[fase4.1a] contratos WARM" '
for symbol in \
  WarmWriteCommand \
  WarmWriteSequence \
  WarmAdmission \
  WarmReplayCursor \
  WarmPipelineHealthState \
  WarmPipelineConfig; do
  rg -n "$symbol" src/application src/domain >/dev/null
done
'

run_step "[fase4.1a] configuracion explicita" '
for var in \
  ULTRA_KV_WARM_WORKER_THREADS \
  ULTRA_KV_WARM_QUEUE_CAPACITY \
  ULTRA_KV_WARM_ENQUEUE_TIMEOUT_MS \
  ULTRA_KV_WAL_BATCH_MAX_OPS \
  ULTRA_KV_WAL_BATCH_MAX_BYTES \
  ULTRA_KV_WAL_BATCH_MAX_MS; do
  grep -q "^${var}=" .env || { echo "Falta ${var} en .env"; exit 1; }
  grep -q "^${var}=" .env.example || { echo "Falta ${var} en .env.example"; exit 1; }
done
'

run_step "[fase4.1a] atomicos y limites" '
rg -n "#\\[repr\\(align\\(64\\)\\)\\]" src/application/warm_pipeline.rs >/dev/null
if rg -n "Ordering::SeqCst" src/application/warm_pipeline.rs >/dev/null; then
  echo "Ordering::SeqCst no permitido"
  exit 1
fi
rg -n "checked_add|checked_add\\(1\\)|fetch_update" \
  src/application/warm_pipeline.rs src/domain/entities/warm_write.rs >/dev/null
'

run_step "[fase4.1a] formato" 'cargo fmt --check'
run_step "[fase4.1a] check workspace" 'cargo check --workspace --all-targets'
run_step "[fase4.1a] suite completa" 'cargo test --workspace'
run_step "[fase4.1a] pruebas focalizadas" 'cargo test --test fase4_1a_warm_contract'
run_step "[fase4.1a] clippy estricto" \
  'cargo clippy --workspace --all-targets --all-features -- -D warnings'
run_step "[fase4.1a] dependencias y licencias" \
  'cargo deny check advisories licenses bans sources'

echo "[fase4.1a] OK"

