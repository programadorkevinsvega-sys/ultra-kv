#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export ROOT_DIR
cd "$ROOT_DIR"

source "$ROOT_DIR/scripts/lib/verify_resources.sh"
verify_resources_apply "$@"
source "$ROOT_DIR/scripts/lib/verify_report.sh"
report_init "fase4_1-testing" "$ROOT_DIR"
trap 'exit_code=$?; report_finalize "$exit_code"' EXIT

mode="${1:-quick}"
if [[ "$mode" != "quick" && "$mode" != "full" ]]; then
  echo "usage: $0 [quick|full]" >&2
  exit 2
fi
export mode

run_step "[fase4.1-testing] integracion global" '
cargo test \
  --test fase4_1a_warm_contract \
  --test fase4_1b_warm_pipeline \
  --test fase4_1c_shutdown_recovery \
  --test fase4_1d_direct_io \
  --test allocation_hot_path
'
run_step "[fase4.1-testing] Miri de recursos unsafe" '
cargo +nightly miri test --lib infrastructure::disk::direct_io::tests::aligned_pool_preserves_alignment_and_returns_capacity -- --exact
'
run_step "[fase4.1-testing] fuzz targets compilables" '
"$ROOT_DIR/scripts/test_fase4_1b_fuzz.sh" build
"$ROOT_DIR/scripts/test_fase4_1d_fuzz.sh" build
'

if [[ "$mode" == "full" ]]; then
  run_step "[fase4.1-testing] fuzz pipeline actual" \
    'FUZZ_SECONDS="${FUZZ_SECONDS:-10}" "$ROOT_DIR/scripts/test_fase4_1b_fuzz.sh" run'
  run_step "[fase4.1-testing] mutation pipeline actual" \
    '"$ROOT_DIR/scripts/test_fase4_1b_mutation.sh"'
  run_step "[fase4.1-testing] mutation shutdown/recovery actual" \
    '"$ROOT_DIR/scripts/test_fase4_1c_mutation.sh"'
  run_step "[fase4.1-testing] gate profundo io_uring" \
    '"$ROOT_DIR/scripts/verify_fase4_1d_testing.sh" full'
  run_step "[fase4.1-testing] gate profundo de rendimiento" \
    '"$ROOT_DIR/scripts/verify_fase4_1e_testing.sh" full'
fi

run_step "[fase4.1-testing] evidencia profunda coherente" '
if [[ "$mode" == "full" ]]; then
  for phase in fase4_1d-testing fase4_1e-testing; do
    report="artifacts/verify/$phase/latest.json"
    jq -e ".status == \"ok\" and (.scope_sha256 | length) == 64" "$report" >/dev/null
  done
fi
'

echo "[fase4.1-testing] OK mode=$mode"
