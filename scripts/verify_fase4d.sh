#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export ROOT_DIR
cd "$ROOT_DIR"

source "$ROOT_DIR/scripts/lib/verify_resources.sh"
verify_resources_apply "$@"
source "$ROOT_DIR/scripts/lib/verify_report.sh"
report_init "fase4d" "$ROOT_DIR"
trap 'exit_code=$?; report_finalize "$exit_code"' EXIT

run_step "[fase4.d] inventario de observabilidad" '
for file in \
  src/shared/metrics.rs \
  src/application/observability.rs \
  tests/fase4d_observability.rs \
  observability/fase4-alerts.yml \
  doc/operations/fase4-observability-runbook.md \
  doc/test/fase4d-testing-matrix.md \
  scripts/run_fase4_baseline.sh; do
  [[ -f "$file" ]] || { echo "Falta evidencia: $file"; exit 1; }
done
for symbol in \
  EngineObservabilitySnapshot \
  PolicyMetricsSnapshot \
  OperationalAlertThresholds \
  AtomicHistogram \
  warm.batch.persist \
  wal.warm_batch \
  io_uring.operation; do
  rg -n "$symbol" src >/dev/null
done
rg -q "UltraKvDirectIoCancellations" observability/fase4-alerts.yml
'
run_step "[fase4.d] cardinalidad y privacidad" '
rg -q "storage_class_series: 4" observability/fase4-alerts.yml
rg -q "transition_series: 16" observability/fase4-alerts.yml
for forbidden in key value request_id sequence; do
  rg -q "    - ${forbidden}" observability/fase4-alerts.yml
done
if rg -n "println!|Ordering::SeqCst" \
  src/shared/metrics.rs \
  src/application/observability.rs \
  tests/fase4d_observability.rs >/dev/null; then
  echo "Se detecto una practica prohibida en 4.D"
  exit 1
fi
if rg -n "std::thread::sleep|tokio::time::sleep\\(" tests/fase4d_observability.rs >/dev/null; then
  echo "Los tests 4.D no pueden usar esperas de tiempo real"
  exit 1
fi
'
run_step "[fase4.d] formato" 'cargo fmt --check'
run_step "[fase4.d] check workspace" 'cargo check --workspace --all-targets'
run_step "[fase4.d] suite completa" 'cargo test --workspace'
run_step "[fase4.d] observabilidad focal" \
  'cargo test --test fase4d_observability'
run_step "[fase4.d] clippy estricto" \
  'cargo clippy --workspace --all-targets --all-features -- -D warnings'
run_step "[fase4.d] dependencias y licencias" \
  'cargo deny check advisories licenses bans sources'

echo "[fase4.d] OK"
