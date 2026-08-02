#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export ROOT_DIR
cd "$ROOT_DIR"

source "$ROOT_DIR/scripts/lib/verify_resources.sh"
verify_resources_apply "$@"
source "$ROOT_DIR/scripts/lib/verify_report.sh"
report_init "mi1-mi2-deep" "$ROOT_DIR"
trap 'exit_code=$?; report_finalize "$exit_code"' EXIT

dotenv_value() {
  local name="$1"
  sed -n "s/^${name}=//p" "$ROOT_DIR/.env" | tail -n 1
}

FUZZ_SECONDS="${ULTRA_KV_MI1_FUZZ_SECONDS:-$(dotenv_value ULTRA_KV_MI1_FUZZ_SECONDS)}"
FUZZ_SECONDS="${FUZZ_SECONDS:-60}"
[[ "$FUZZ_SECONDS" =~ ^[1-9][0-9]*$ ]] || {
  echo "ULTRA_KV_MI1_FUZZ_SECONDS must be a positive integer" >&2
  exit 2
}

run_step "[mi1/mi2] protocol foundation" \
  './scripts/verify_mi1_protocol_foundation.sh'
run_step "[mi1/mi2] autonomous HOT foundation" \
  './scripts/verify_mi2_hot_engine.sh'
run_step "[mi1] timed protocol fuzz" \
  'FUZZ_SECONDS="'"$FUZZ_SECONDS"'" ./scripts/test_mi1_fuzz.sh run'
run_step "[mi2] Loom shared atomic model" \
  'cargo test --features loom-tests --lib \
    shared::atomic::tests::concurrent_counter_and_max_are_monotonic_for_all_interleavings \
    -j "$ULTRA_KV_VERIFY_BUILD_JOBS" -- --exact'
run_step "[mi1] Miri envelope and target" '
cargo +nightly miri test --lib shared::engine_target::tests
cargo +nightly miri test --lib infrastructure::protocol::v1_envelope::tests
'
run_step "[mi2] Miri compact HOT records and routing" '
cargo +nightly miri test --lib infrastructure::memory::dashmap_hot_store::tests
cargo +nightly miri test --lib infrastructure::memory::shared_nothing_engine::tests
cargo +nightly miri test --lib sdk::sharded_client::tests
'
run_step "[mi1] mutation" './scripts/test_mi1_mutation.sh'
run_step "[mi2] mutation" './scripts/test_mi2_mutation.sh'
run_step "[mi1/mi2] canonical coverage" './scripts/test_coverage.sh full'
run_step "[mi1/mi2] Native v1 HOT engine benchmarks" \
  './scripts/benchmark_mi1_mi2_hot.sh'
run_step "[mi1/mi2] closure evidence integrity" '
jq -e ".status == \"ok\" and .missed == 0 and .timeouts == 0" \
  artifacts/verify/mi1-mutation/latest.json >/dev/null
jq -e ".status == \"ok\" and .missed == 0 and .timeouts == 0" \
  artifacts/verify/mi2-mutation/latest.json >/dev/null
jq -e ".status == \"ok\"" \
  artifacts/verify/pre5-coverage/latest.json >/dev/null
jq -e ".status == \"ok\" and .protocol == \"UltraKV Native v1/Wincode\"" \
  artifacts/verify/mi1-mi2-performance/latest.json >/dev/null
'

echo "[mi1/mi2] deep closure OK"
