#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export ROOT_DIR
cd "$ROOT_DIR"

source "$ROOT_DIR/scripts/lib/verify_resources.sh"
verify_resources_apply "$@"
source "$ROOT_DIR/scripts/lib/verify_report.sh"
report_init "fase4-testing" "$ROOT_DIR"
trap 'exit_code=$?; report_finalize "$exit_code"' EXIT

mode="${1:-quick}"
if [[ "$mode" != "quick" && "$mode" != "full" ]]; then
  echo "usage: $0 [quick|full]" >&2
  exit 2
fi
export mode

run_step "[fase4-testing] unitarias e integracion global" '
cargo test --workspace --all-features
cargo test \
  --test fase4a_policy_contract \
  --test fase4b_kv_use_case \
  --test fase4c_transitions \
  --test fase4c_key_serialization \
  --test fase4c_stateful \
  --test fase4d_observability
'
run_step "[fase4-testing] Miri focal" '
cargo +nightly miri test --lib shared::metrics::tests::snapshot_reports_every_required_tail_percentile -- --exact
'
run_step "[fase4-testing] fuzz targets compilables" '
"$ROOT_DIR/scripts/test_fase4b_fuzz.sh" build
"$ROOT_DIR/scripts/test_fase4c_fuzz.sh" build
"$ROOT_DIR/scripts/test_fase4d_fuzz.sh" build
'

if [[ "$mode" == "full" ]]; then
  run_step "[fase4-testing] mutation de admision actual" \
    '"$ROOT_DIR/scripts/test_fase4b_mutation.sh"'
  run_step "[fase4-testing] mutation de transiciones actual" \
    '"$ROOT_DIR/scripts/test_fase4c_mutation.sh"'
  run_step "[fase4-testing] gate profundo 4.D" \
    '"$ROOT_DIR/scripts/verify_fase4d_testing.sh" full'
fi

run_step "[fase4-testing] evidencia profunda coherente" '
if [[ "$mode" == "full" ]]; then
  report="artifacts/verify/fase4d-testing/latest.json"
  jq -e ".status == \"ok\" and (.scope_sha256 | length) == 64" "$report" >/dev/null
fi
'

echo "[fase4-testing] OK mode=$mode"
