#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export ROOT_DIR
cd "$ROOT_DIR"

source "$ROOT_DIR/scripts/lib/verify_resources.sh"
verify_resources_apply "$@"
source "$ROOT_DIR/scripts/lib/verify_report.sh"
report_init "shared-nothing-engine" "$ROOT_DIR"
trap 'exit_code=$?; report_finalize "$exit_code"' EXIT

run_step "[shared-nothing] inventory and traceability" '
for file in \
  src/domain/ports/local_ram_engine.rs \
  src/infrastructure/memory/shared_nothing_engine.rs \
  src/interfaces/tcp/shared_nothing_server.rs \
  src/sdk/sharded_client.rs \
  src/shared/sharding.rs \
  tests/ram_engine_contract.rs \
  doc/test/shared-nothing-engine-testing-matrix.md \
  roadmap/adr/0007-shared-nothing-ram-experiment.md \
  roadmap/adr/0008-multiple-runtime-engines.md; do
  [[ -f "$file" ]] || { echo "missing shared-nothing artifact: $file"; exit 1; }
done
'

run_step "[shared-nothing] topology and isolation" '
rg -q "E: LocalRamEngine" src/interfaces/tcp/shared_nothing_server.rs
rg -q "SharedNothingEngine::new" src/main.rs
rg -q "Builder::new_current_thread" src/interfaces/tcp/shared_nothing_server.rs
rg -q "Rc<RefCell<E>>" src/interfaces/tcp/shared_nothing_server.rs
if rg -n "tokio::sync::(mpsc|oneshot)|DashMap|Mutex|RwLock" \
  src/infrastructure/memory/shared_nothing_engine.rs \
  src/sdk/sharded_client.rs >/dev/null; then
  echo "per-request shared-state primitive detected"
  exit 1
fi
'

run_step "[shared-nothing] configuration and observability contracts" '
for var in \
  ULTRA_KV_ENGINE \
  ULTRA_KV_SHARED_NOTHING_SHARDS \
  ULTRA_KV_SHARED_NOTHING_ENDPOINTS \
  ULTRA_KV_SHARED_NOTHING_CONNECTIONS_PER_SHARD; do
  grep -q "^${var}=" .env
  grep -q "^${var}=" .env.example
done
for signal in \
  ultrakv_tcp_requests \
  ultrakv_tcp_request_duration \
  ultrakv_tcp_connections \
  ultrakv_tcp_active_connections \
  ultrakv_tcp_failures \
  ultrakv_tcp_bytes; do
  rg -q "$signal" src/interfaces/tcp/shared_nothing_server.rs
done
rg -q "config.metrics_enabled && config.external_telemetry_enabled" \
  src/interfaces/tcp/shared_nothing_server.rs
'

run_step "[shared-nothing] format" 'cargo fmt --all -- --check'
run_step "[shared-nothing] workspace check" \
  'cargo check --workspace --all-targets -j "$ULTRA_KV_VERIFY_BUILD_JOBS"'
run_step "[shared-nothing] focused unit tests" \
  'cargo test --lib shared_nothing -j "$ULTRA_KV_VERIFY_BUILD_JOBS"'
run_step "[shared-nothing] routing SDK port and methodology units" '
cargo test --lib shared::sharding::tests -j "$ULTRA_KV_VERIFY_BUILD_JOBS"
cargo test --lib sdk::sharded_client::tests -j "$ULTRA_KV_VERIFY_BUILD_JOBS"
cargo test --lib domain::ports::local_ram_engine::tests -j "$ULTRA_KV_VERIFY_BUILD_JOBS"
cargo test --lib \
  bootstrap::config::tests::runtime_engine_selection_is_explicit_and_total \
  -j "$ULTRA_KV_VERIFY_BUILD_JOBS" -- --exact
cargo test --lib \
  benchmark_framework::cli::tests::methodology_records_oversubscription_protocol_and_ram_scope \
  -j "$ULTRA_KV_VERIFY_BUILD_JOBS" -- --exact
cargo test --lib \
  benchmark_framework::cli::tests::worker_aborts_get_on_missing_corrupt_and_transport_failed_values \
  -j "$ULTRA_KV_VERIFY_BUILD_JOBS" -- --exact
cargo test --bin ultra-kv \
  tests::selected_engine_uses_the_declared_tokio_runtime_topology \
  -j "$ULTRA_KV_VERIFY_BUILD_JOBS" -- --exact
'
run_step "[shared-nothing] common RAM contract" \
  'cargo test --test ram_engine_contract -j "$ULTRA_KV_VERIFY_BUILD_JOBS"'
run_step "[shared-nothing] composition-root E2E" \
  'cargo test --test main_binary main_binary_selects_shared_nothing_and_serves_the_hot_contract \
    -j "$ULTRA_KV_VERIFY_BUILD_JOBS" -- --exact
   cargo test --test main_binary main_binary_serves_requests_and_shuts_down_on_sigterm \
    -j "$ULTRA_KV_VERIFY_BUILD_JOBS" -- --exact'
run_step "[shared-nothing] clippy" \
  'cargo clippy --lib --bin ultra-kv --test ram_engine_contract --test main_binary \
    -j "$ULTRA_KV_VERIFY_BUILD_JOBS" -- -D warnings'

echo "[shared-nothing] OK"
