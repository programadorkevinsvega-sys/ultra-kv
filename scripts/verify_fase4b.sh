#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export ROOT_DIR
cd "$ROOT_DIR"
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-2}"

source "$ROOT_DIR/scripts/lib/verify_report.sh"
report_init "fase4b" "$ROOT_DIR"
trap 'exit_code=$?; report_finalize "$exit_code"' EXIT

run_step "[fase4b] arquitectura integrada" '
for symbol in \
  new_with_config_and_limits_and_pipeline \
  put_warm_record \
  publish_cache_record \
  rollback_warm_publication \
  is_eviction_eligible \
  persisted_sequence \
  DiskWarmBatchSink; do
  rg -n "$symbol" src/application src/bootstrap src/infrastructure >/dev/null
done
'

run_step "[fase4b] contratos fail-closed y sin I/O lateral" '
rg -n "WarmPipelineRequired|CacheCapacityExhausted|replace_if_record|eviction_candidate_matching" \
  src tests/fase4b_kv_use_case.rs >/dev/null
if rg -n "println!|Ordering::SeqCst" \
  src/application/use_cases/kv_use_case.rs tests/fase4b_kv_use_case.rs >/dev/null; then
  echo "Se detecto una practica prohibida en 4.B"
  exit 1
fi
if rg -n "std::thread::sleep|tokio::time::sleep\\(" \
  tests/fase4b_kv_use_case.rs >/dev/null; then
  echo "Los tests 4.B no pueden usar tiempo real"
  exit 1
fi
'

run_step "[fase4b] formato" 'cargo fmt --check'
run_step "[fase4b] check workspace" 'cargo check --workspace --all-targets'
run_step "[fase4b] suite completa" 'cargo test --workspace'
run_step "[fase4b] pruebas focalizadas" 'cargo test --test fase4b_kv_use_case'
run_step "[fase4b] clippy estricto" \
  'cargo clippy --workspace --all-targets --all-features -- -D warnings'
run_step "[fase4b] dependencias y licencias" \
  'cargo deny check advisories licenses bans sources'

echo "[fase4b] OK"
