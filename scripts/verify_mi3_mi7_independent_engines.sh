#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export ROOT_DIR
cd "$ROOT_DIR"

source "$ROOT_DIR/scripts/lib/verify_resources.sh"
verify_resources_apply "$@"
source "$ROOT_DIR/scripts/lib/verify_report.sh"
report_init "mi3-mi7-independent-engines" "$ROOT_DIR"
trap 'exit_code=$?; report_finalize "$exit_code"' EXIT

run_step "[mi3-mi7] implementation inventory" '
for file in \
  src/application/warm_engine.rs \
  src/application/cold_engine.rs \
  src/application/persistent_engine.rs \
  src/infrastructure/memory/dashmap_hot_engine.rs \
  src/infrastructure/memory/shared_nothing_engine.rs \
  src/interfaces/tcp/unified_gateway.rs \
  src/sdk/ultra_client.rs \
  tests/independent_engine_contract.rs \
  tests/unified_five_engine_e2e.rs; do
  [[ -f "$file" ]] || { echo "missing independent-engine artifact: $file"; exit 1; }
done
rg -q "pub const ALL: \[Self; 5\]" src/shared/engine_target.rs
rg -q "RuntimeEngine::All" src/main.rs
'

run_step "[mi3-mi7] production boundary isolation" '
if rg -n "KvUseCase|HotEngine|SharedNothingEngine" \
  src/application/warm_engine.rs \
  src/application/cold_engine.rs \
  src/application/persistent_engine.rs >/dev/null; then
  echo "disk engine imports another engine or the legacy hybrid use case"
  exit 1
fi
if rg -n "DashMapEngine|BitcaskEngine" src/main.rs >/dev/null; then
  echo "production composition root still exposes a historical runtime"
  exit 1
fi
if rg -n "#\[allow|#!\[allow|todo!|unimplemented!|let _ =" \
  src/application/warm_engine.rs \
  src/application/cold_engine.rs \
  src/application/persistent_engine.rs \
  src/infrastructure/memory/dashmap_hot_engine.rs \
  src/infrastructure/memory/shared_nothing_engine.rs \
  src/interfaces/tcp/unified_gateway.rs \
  src/sdk/ultra_client.rs \
  src/main.rs >/dev/null; then
  echo "independent-engine production scope contains a silenced or incomplete path"
  exit 1
fi
'

run_step "[mi3-mi7] format" 'cargo fmt --all -- --check'
run_step "[mi3-mi7] workspace check" \
  'cargo check --workspace -j "$ULTRA_KV_VERIFY_BUILD_JOBS"'
run_step "[mi3-mi7] five-engine contracts and direct/unified E2E" '
cargo test --test independent_engine_contract --test unified_five_engine_e2e \
  -j "$ULTRA_KV_VERIFY_BUILD_JOBS"
'
run_step "[mi3-mi7] SDK bounded pools" \
  'cargo test --lib sdk::ultra_client::tests -j "$ULTRA_KV_VERIFY_BUILD_JOBS"'
run_step "[mi3-mi7] gateway bounded pool" '
cargo test --lib \
  interfaces::tcp::unified_gateway::tests::bounded_pool_returns_backpressure_and_reuses_the_released_slot \
  -j "$ULTRA_KV_VERIFY_BUILD_JOBS" -- --exact
'
run_step "[mi3-mi7] simultaneous process runtime" '
cargo test --test main_binary \
  main_binary_all_runs_five_independent_engines_and_the_unified_gateway \
  -j "$ULTRA_KV_VERIFY_BUILD_JOBS" -- --exact
'
run_step "[mi3-mi7] strict clippy" \
  'cargo clippy --workspace --all-targets -j "$ULTRA_KV_VERIFY_BUILD_JOBS" -- -D warnings'

echo "[mi3-mi7] independent engines, SDK and gateway foundation OK"
