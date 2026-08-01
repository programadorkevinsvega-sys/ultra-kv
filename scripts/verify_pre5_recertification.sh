#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MODE="${1:-quick}"
cd "$ROOT_DIR"

case "$MODE" in
  quick|e2e|full) ;;
  *)
    echo "usage: $0 [quick|e2e|full]" >&2
    exit 2
    ;;
esac

source "$ROOT_DIR/scripts/lib/verify_resources.sh"
verify_resources_apply "$@"
source "$ROOT_DIR/scripts/lib/verify_report.sh"

report_scope="pre5-recertification-$MODE"
if [[ "$MODE" == "full" ]]; then
  report_scope="pre5-recertification"
fi
report_init "$report_scope" "$ROOT_DIR"
trap 'exit_code=$?; report_finalize "$exit_code"' EXIT

run_step "[pre5] traceability schema and source coverage" \
  './scripts/verify_traceability.sh'
run_step "[pre5] security policy" \
  './scripts/verify_pre5_security.sh quick'
run_step "[pre5] deterministic fault injection" \
  './scripts/verify_pre5_chaos.sh full'
run_step "[pre5] restore drill" \
  './scripts/verify_pre5_dr.sh'
run_step "[pre5] observability configuration and alert contracts" \
  './scripts/verify_pre5_observability.sh config'

if [[ "$MODE" == "e2e" || "$MODE" == "full" ]]; then
  run_step "[pre5] memory-model validation" \
    './scripts/verify_pre5_miri.sh full'
  run_step "[pre5] external observability stack" \
    './scripts/verify_pre5_observability.sh e2e'
fi

if [[ "$MODE" == "full" ]]; then
  run_step "[pre5] full structural and branch coverage" \
    './scripts/test_coverage.sh full'
  run_step "[pre5] full security toolchain" \
    './scripts/verify_pre5_security.sh full'
  run_step "[pre5] Fase 0 deep gate" \
    './scripts/verify_fase0_testing.sh full'
  run_step "[pre5] Fase 1 deep gate" \
    './scripts/verify_fase1_testing.sh full'
  run_step "[pre5] Fase 2 deep gate" \
    './scripts/verify_fase2_testing.sh full'
  run_step "[pre5] Fase 3 deep gate" \
    './scripts/verify_fase3_testing.sh full'
  run_step "[pre5] Fase 4 deep gate" \
    './scripts/verify_fase4_testing.sh full'
  run_step "[pre5] Fase 4.1 deep gate" \
    './scripts/verify_fase4_1_testing.sh full'
  run_step "[pre5] all guide controls are green or justified N/A" \
    'ULTRA_KV_TRACEABILITY_REQUIRE_GREEN=1 ./scripts/verify_traceability.sh'
fi

echo "[pre5] $MODE OK"
