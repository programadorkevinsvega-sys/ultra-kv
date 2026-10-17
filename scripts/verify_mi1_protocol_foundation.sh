#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export ROOT_DIR
cd "$ROOT_DIR"

source "$ROOT_DIR/scripts/lib/verify_resources.sh"
verify_resources_apply "$@"
source "$ROOT_DIR/scripts/lib/verify_report.sh"
report_init "mi1-protocol-foundation" "$ROOT_DIR"
trap 'exit_code=$?; report_finalize "$exit_code"' EXIT

run_step "[mi1] inventory and public contract" '
for file in \
  src/shared/engine_target.rs \
  src/interfaces/dto/engine_messages.rs \
  src/infrastructure/protocol/v2.rs \
  src/interfaces/dto/v2_wire.rs \
  src/interfaces/tcp/server.rs \
  src/sdk/client.rs \
  fuzz/fuzz_targets/protocol_v2_decode.rs \
  scripts/test_mi1_fuzz.sh \
  scripts/test_mi1_mutation.sh \
  scripts/benchmark_mi1_mi2_hot.sh \
  tests/mi1_protocol_contract.rs \
  tests/benchmark_framework_e2e.rs \
  tests/allocation_hot_path.rs \
  roadmap/adr/0011-independent-engines-and-unified-sdk.md \
  doc/test/independent-engines-sdk-gateway-matrix.md; do
  [[ -f "$file" ]] || { echo "missing MI.1 foundation artifact: $file"; exit 1; }
done
rg -q "pub use shared::engine_target::EngineTarget" src/lib.rs
rg -q "BorrowedEngineRequest" src/lib.rs
rg -q "KvClient" src/lib.rs
'

run_step "[mi1] isolation and stable V2 framing" '
if rg -n "StorageClass|SetPolicy" \
  src/interfaces/dto/engine_messages.rs \
  src/infrastructure/protocol/v2.rs >/dev/null; then
  echo "protocol v2 foundation leaked storage-class semantics"
  exit 1
fi
rg -q "pub const V2_DIRECT_REQUEST_HEADER_BYTES: usize = 13" \
  src/infrastructure/protocol/v2.rs
rg -q "pub const V2_GATEWAY_REQUEST_HEADER_BYTES: usize = 14" \
  src/infrastructure/protocol/v2.rs
rg -q "pub const V2_RESPONSE_HEADER_BYTES: usize = 13" \
  src/infrastructure/protocol/v2.rs
if rg -n "crc32fast|Wincode|EngineRequest|EngineResponse" \
  src/infrastructure/protocol/v2.rs \
  src/interfaces/tcp/server.rs >/dev/null; then
  echo "active protocol V2 path contains a removed CRC/Wincode/DTO dependency"
  exit 1
fi
'

run_step "[mi1] format" 'cargo fmt --all -- --check'
run_step "[mi1] library check" \
  'cargo check --lib -j "$ULTRA_KV_VERIFY_BUILD_JOBS"'
run_step "[mi1] target and message units" '
cargo test --lib shared::engine_target::tests \
  -j "$ULTRA_KV_VERIFY_BUILD_JOBS"
cargo test --lib interfaces::dto::engine_messages::tests \
  -j "$ULTRA_KV_VERIFY_BUILD_JOBS"
'
run_step "[mi1] V2 framing and boundary units" \
  'cargo test --lib infrastructure::protocol::v2::tests \
    -j "$ULTRA_KV_VERIFY_BUILD_JOBS"'
run_step "[mi1] Native v2 client units" \
  'cargo test --lib sdk::client::tests \
    -j "$ULTRA_KV_VERIFY_BUILD_JOBS"'
run_step "[mi1] public protocol contract" \
  'cargo test --test mi1_protocol_contract \
    -j "$ULTRA_KV_VERIFY_BUILD_JOBS"'
run_step "[mi1] Native v2 benchmark lifecycle" \
  'cargo test --test benchmark_framework_e2e \
    benchmark_main_binary_exercises_both_native_v2_hot_engines \
    -j "$ULTRA_KV_VERIFY_BUILD_JOBS" -- --exact'
run_step "[mi1] Native v2 TCP server units" \
  'cargo test --lib interfaces::tcp::server::tests \
    -j "$ULTRA_KV_VERIFY_BUILD_JOBS"'
run_step "[mi1] zero-allocation borrowed routing" \
  'cargo test --test allocation_hot_path \
    protocol_v2_borrowed_routing_has_zero_allocations_after_warmup \
    -j "$ULTRA_KV_VERIFY_BUILD_JOBS" -- --exact'
run_step "[mi1] clippy" \
  'cargo clippy --lib --test mi1_protocol_contract --test allocation_hot_path \
    -j "$ULTRA_KV_VERIFY_BUILD_JOBS" -- -D warnings'

echo "[mi1] protocol foundation OK"
