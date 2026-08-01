#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export ROOT_DIR
cd "$ROOT_DIR"

source "$ROOT_DIR/scripts/lib/verify_resources.sh"
verify_resources_apply "$@"

command -v cargo-mutants >/dev/null 2>&1 || {
  echo "cargo-mutants is required: cargo install cargo-mutants --locked" >&2
  exit 2
}
command -v jq >/dev/null 2>&1 || {
  echo "jq is required" >&2
  exit 2
}

REPORT_ID="${MI2_MUTATION_REPORT_ID:-$(date -u +"%Y%m%dT%H%M%SZ")}"
OUTPUT_ROOT="${MI2_MUTATION_OUTPUT:-$ROOT_DIR/artifacts/verify/mi2-mutation/$REPORT_ID}"
mkdir -p "$OUTPUT_ROOT"
status=0

cargo test --test mi2_hot_engine
cargo test --lib infrastructure::memory::dashmap_hot_store::tests
cargo test --lib infrastructure::memory::shared_nothing_engine::tests
cargo test --lib interfaces::tcp::shared_nothing_server::tests
cargo test --lib sdk::sharded_engine_client::tests

run_mutation() {
  local name="$1"
  shift
  if CARGO_TARGET_DIR="$ROOT_DIR/target/mi2-mutants" cargo mutants \
    --output "$OUTPUT_ROOT/$name" \
    --jobs 1 \
    --jobserver-tasks "$ULTRA_KV_VERIFY_BUILD_JOBS" \
    --gitignore true \
    --baseline skip \
    --timeout 90 \
    "$@"; then
    return 0
  fi
  status=1
}

run_mutation dashmap-store \
  --file src/infrastructure/memory/dashmap_hot_store.rs \
  --cargo-test-arg=--lib \
  --cargo-test-arg=infrastructure::memory::dashmap_hot_store::tests

run_mutation dashmap-engine \
  --file src/infrastructure/memory/dashmap_hot_engine.rs \
  --cargo-test-arg=--test \
  --cargo-test-arg=mi2_hot_engine

run_mutation shared-engine \
  --file src/infrastructure/memory/shared_nothing_engine.rs \
  --cargo-test-arg=--lib \
  --cargo-test-arg=infrastructure::memory::shared_nothing_engine::tests

run_mutation sharded-client \
  --file src/sdk/sharded_engine_client.rs \
  --cargo-test-arg=--test \
  --cargo-test-arg=mi2_hot_engine

run_mutation targeted-server \
  --file src/interfaces/tcp/shared_nothing_server.rs \
  --re 'SharedNothingProtocolMode|process_targeted_frame|execute_engine_request|engine_request_key|engine_operation_index|send_targeted_response|engine_error_response' \
  --cargo-test-arg=--lib \
  --cargo-test-arg=interfaces::tcp::shared_nothing_server::tests

run_mutation hot-config \
  --file src/bootstrap/config.rs \
  --re 'HotServerConfig|RuntimeEngine' \
  --cargo-test-arg=--lib \
  --cargo-test-arg=bootstrap::config::tests

missed="$(
  find "$OUTPUT_ROOT" -path '*/mutants.out/missed.txt' -type f -exec cat {} + 2>/dev/null \
    | sed '/^[[:space:]]*$/d' | wc -l
)"
unviable="$(
  find "$OUTPUT_ROOT" -path '*/mutants.out/unviable.txt' -type f -exec cat {} + 2>/dev/null \
    | sed '/^[[:space:]]*$/d' | wc -l
)"
timeouts="$(
  find "$OUTPUT_ROOT" -path '*/mutants.out/timeout.txt' -type f -exec cat {} + 2>/dev/null \
    | sed '/^[[:space:]]*$/d' | wc -l
)"
jq -n \
  --arg phase "mi2-mutation" \
  --arg report_id "$REPORT_ID" \
  --arg status "$(if ((status == 0)); then echo ok; else echo failed; fi)" \
  --arg output_root "$OUTPUT_ROOT" \
  --argjson missed "$missed" \
  --argjson unviable "$unviable" \
  --argjson timeouts "$timeouts" \
  '{
    phase: $phase,
    report_id: $report_id,
    status: $status,
    missed: $missed,
    unviable: $unviable,
    timeouts: $timeouts,
    output_root: $output_root
  }' >"$OUTPUT_ROOT/summary.json"
mkdir -p "$ROOT_DIR/artifacts/verify/mi2-mutation"
cp "$OUTPUT_ROOT/summary.json" "$ROOT_DIR/artifacts/verify/mi2-mutation/latest.json"
echo "MI.2 mutation evidence: $OUTPUT_ROOT/summary.json"
exit "$status"
