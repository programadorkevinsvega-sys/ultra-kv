#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export ROOT_DIR
cd "$ROOT_DIR"

source "$ROOT_DIR/scripts/lib/verify_report.sh"
report_init "fase4_1b" "$ROOT_DIR"
trap 'exit_code=$?; report_finalize "$exit_code"' EXIT

run_step "[fase4.1b] arquitectura pipeline" '
for symbol in \
  WarmPipeline \
  WarmQueuePermit \
  WarmBatchSink \
  DiskWarmBatchSink \
  AdaptiveBatchController \
  WarmBatchBudget \
  WarmPipelineMetricsSnapshot; do
  rg -n "$symbol" src/application src/domain src/infrastructure >/dev/null
done
rg -n "mpsc::channel|tokio::spawn|stable_warm_partition|persist_with_retry" \
  src/application/warm_pipeline.rs >/dev/null
'

run_step "[fase4.1b] configuracion bounded explicita" '
for var in \
  ULTRA_KV_WARM_WORKER_THREADS \
  ULTRA_KV_WARM_QUEUE_CAPACITY \
  ULTRA_KV_WARM_ENQUEUE_TIMEOUT_MS \
  ULTRA_KV_WAL_BATCH_MAX_OPS \
  ULTRA_KV_WAL_BATCH_MAX_BYTES \
  ULTRA_KV_WAL_BATCH_MIN_MS \
  ULTRA_KV_WAL_BATCH_MAX_MS \
  ULTRA_KV_WARM_MAX_RETRIES \
  ULTRA_KV_WARM_RETRY_BASE_MS \
  ULTRA_KV_WARM_RETRY_MAX_MS; do
  grep -q "^${var}=" .env || { echo "Falta ${var} en .env"; exit 1; }
  grep -q "^${var}=" .env.example || { echo "Falta ${var} en .env.example"; exit 1; }
done
'

run_step "[fase4.1b] reglas de concurrencia y tiempo" '
rg -n "#\\[repr\\(align\\(64\\)\\)\\]" src/application/warm_pipeline.rs >/dev/null
if rg -n "Ordering::SeqCst|println!" \
  src/application/warm_pipeline.rs tests/fase4_1b_warm_pipeline.rs >/dev/null; then
  echo "Se detecto una practica prohibida en 4.1.B"
  exit 1
fi
if rg -n "std::thread::sleep|tokio::time::sleep\\(" \
  tests/fase4_1b_warm_pipeline.rs >/dev/null; then
  echo "Los tests 4.1.B no pueden usar tiempo real"
  exit 1
fi
rg -n "checked_add|saturating_|WarmQueueFull|WarmEnqueueTimeout|WarmPipelineDegraded" \
  src/application/warm_pipeline.rs src/shared/error.rs >/dev/null
'

run_step "[fase4.1b] formato" 'cargo fmt --check'
run_step "[fase4.1b] check workspace" 'cargo check --workspace --all-targets'
run_step "[fase4.1b] suite completa" 'cargo test --workspace'
run_step "[fase4.1b] pruebas focalizadas" 'cargo test --test fase4_1b_warm_pipeline'
run_step "[fase4.1b] clippy estricto" \
  'cargo clippy --workspace --all-targets --all-features -- -D warnings'
run_step "[fase4.1b] dependencias y licencias" \
  'cargo deny check advisories licenses bans sources'

echo "[fase4.1b] OK"
