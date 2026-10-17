#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

source "$ROOT_DIR/scripts/lib/verify_resources.sh"
verify_resources_apply "$@"
source "$ROOT_DIR/scripts/lib/verify_report.sh"
report_init "pre5-dr" "$ROOT_DIR"
trap 'exit_code=$?; report_finalize "$exit_code"' EXIT

RTO_SECONDS="${ULTRA_KV_DR_RTO_SECONDS:-30}"
[[ "$RTO_SECONDS" =~ ^[1-9][0-9]*$ ]] || {
  echo "ULTRA_KV_DR_RTO_SECONDS must be a positive integer" >&2
  exit 2
}

run_step "[pre5-dr] runbook contract" '
  test -f doc/operations/pre5-dr-restore-runbook.md
  rg -q "RPO: 0" doc/operations/pre5-dr-restore-runbook.md
  rg -q "RTO" doc/operations/pre5-dr-restore-runbook.md
'
run_step "[pre5-dr] build drill outside operational RTO" \
  'cargo test --test fase0_replay_recovery --no-run'
run_step "[pre5-dr] checksum-identical restore within RTO" \
  "printf 'RPO_TARGET_LOST_RECORDS=0\\nRTO_TARGET_SECONDS=%s\\n' '$RTO_SECONDS'
   timeout '$RTO_SECONDS' cargo test --test fase0_replay_recovery \
     restore_drill_recovers_checksum_identical_dataset -- --exact"
run_step "[pre5-dr] corrupt backup fails closed" \
  "timeout '$RTO_SECONDS' cargo test --test fase0_replay_recovery \
     corrupt_historical_segment_is_rejected -- --exact"

echo "[pre5-dr] RPO=0 and RTO<=${RTO_SECONDS}s OK"
