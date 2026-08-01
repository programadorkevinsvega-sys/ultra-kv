#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export ROOT_DIR
cd "$ROOT_DIR"

source "$ROOT_DIR/scripts/lib/verify_resources.sh"
verify_resources_apply "$@"
source "$ROOT_DIR/scripts/lib/verify_report.sh"
report_init "mi2-hot-engine" "$ROOT_DIR"
trap 'exit_code=$?; report_finalize "$exit_code"' EXIT

run_step "[mi2] autonomous HOT inventory" '
for file in \
  src/infrastructure/memory/dashmap_hot_engine.rs \
  src/infrastructure/memory/dashmap_hot_store.rs \
  src/infrastructure/memory/shared_nothing_engine.rs \
  src/interfaces/tcp/shared_nothing_server.rs \
  src/sdk/sharded_engine_client.rs \
  src/bootstrap/config.rs \
  src/main.rs \
  scripts/test_mi2_mutation.sh \
  scripts/benchmark_mi1_mi2_hot.sh \
  tests/mi2_hot_engine.rs \
  tests/main_binary.rs \
  tests/allocation_hot_path.rs; do
  [[ -f "$file" ]] || { echo "missing MI.2 HOT artifact: $file"; exit 1; }
done
rg -q "pub use infrastructure::memory::HotEngine" src/lib.rs
'

run_step "[mi2] structural disk isolation" '
if rg -n \
  "use crate::.*(disk|Bitcask|WarmPipeline|KvUseCase)|Arc<dyn DiskRepository>" \
  src/infrastructure/memory/dashmap_hot_engine.rs \
  src/infrastructure/memory/shared_nothing_engine.rs >/dev/null; then
  echo "autonomous HOT engines depend on disk or hybrid orchestration"
  exit 1
fi
if rg -n "ValueRecord|StorageClass" \
  src/infrastructure/memory/dashmap_hot_store.rs >/dev/null; then
  echo "autonomous DashMap HOT storage still contains legacy class metadata"
  exit 1
fi
if rg -n "ValueRecord" \
  src/infrastructure/memory/shared_nothing_engine.rs >/dev/null; then
  echo "Shared-Nothing HOT storage still contains the legacy record layout"
  exit 1
fi
'

run_step "[mi2] format" 'cargo fmt --all -- --check'
run_step "[mi2] library check" \
  'cargo check --lib -j "$ULTRA_KV_VERIFY_BUILD_JOBS"'
run_step "[mi2] common HOT contract and targeted server" \
  'cargo test --test mi2_hot_engine -j "$ULTRA_KV_VERIFY_BUILD_JOBS"'
run_step "[mi2] Shared-Nothing v1/v2 dispatch and client validation" '
cargo test --lib interfaces::tcp::shared_nothing_server::tests \
  -j "$ULTRA_KV_VERIFY_BUILD_JOBS"
cargo test --lib sdk::sharded_engine_client::tests \
  -j "$ULTRA_KV_VERIFY_BUILD_JOBS"
cargo test --test ram_engine_contract -j "$ULTRA_KV_VERIFY_BUILD_JOBS"
'
run_step "[mi2] compact DashMap HOT store" \
  'cargo test --lib infrastructure::memory::dashmap_hot_store::tests \
    -j "$ULTRA_KV_VERIFY_BUILD_JOBS"'
run_step "[mi2] HOT config and runtime selection" '
cargo test --lib bootstrap::config::tests \
  -j "$ULTRA_KV_VERIFY_BUILD_JOBS"
cargo test --bin ultra-kv \
  tests::selected_engine_uses_the_declared_tokio_runtime_topology \
  -j "$ULTRA_KV_VERIFY_BUILD_JOBS" -- --exact
'
run_step "[mi2] HOT process lifecycle" \
  'cargo test --test main_binary \
    main_binary_selects_the_independent_hot_service \
    -j "$ULTRA_KV_VERIFY_BUILD_JOBS" -- --exact
cargo test --test main_binary \
    main_binary_exposes_shared_nothing_through_targeted_v2 \
    -j "$ULTRA_KV_VERIFY_BUILD_JOBS" -- --exact'
run_step "[mi2] autonomous DashMap zero-allocation GET" \
  'cargo test --test allocation_hot_path \
    autonomous_dashmap_hot_get_has_zero_allocations_after_warmup \
    -j "$ULTRA_KV_VERIFY_BUILD_JOBS" -- --exact'
run_step "[mi2] clippy" \
  'cargo clippy --lib --bin ultra-kv --test mi2_hot_engine \
    --test allocation_hot_path --test benchmark_framework_e2e \
    --test main_binary --test ram_engine_contract \
    -j "$ULTRA_KV_VERIFY_BUILD_JOBS" -- -D warnings'

echo "[mi2] autonomous HOT foundation OK"
