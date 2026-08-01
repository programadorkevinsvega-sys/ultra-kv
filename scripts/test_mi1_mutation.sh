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

REPORT_ID="${MI1_MUTATION_REPORT_ID:-$(date -u +"%Y%m%dT%H%M%SZ")}"
OUTPUT_ROOT="${MI1_MUTATION_OUTPUT:-$ROOT_DIR/artifacts/verify/mi1-mutation/$REPORT_ID}"
mkdir -p "$OUTPUT_ROOT"
status=0
RESUME_FROM="${MI1_MUTATION_RESUME_FROM:-}"
if [[ -n "$RESUME_FROM" && ! -d "$RESUME_FROM" ]]; then
  echo "MI1_MUTATION_RESUME_FROM is not a directory: $RESUME_FROM" >&2
  exit 2
fi

cargo test --lib shared::engine_target::tests
cargo test --lib infrastructure::protocol::v2_envelope::tests
cargo test --lib sdk::engine_client::tests
cargo test --test mi1_protocol_contract

run_mutation() {
  local name="$1"
  shift
  local -a iteration_args=()
  if [[ -n "$RESUME_FROM" ]]; then
    local previous="$RESUME_FROM/$name/mutants.out"
    [[ -d "$previous" ]] || {
      echo "missing previous mutation outcome: $previous" >&2
      status=1
      return
    }
    mkdir -p "$OUTPUT_ROOT/$name"
    cp -a "$previous" "$OUTPUT_ROOT/$name/mutants.out"
    iteration_args+=(--iterate)
  fi
  if CARGO_TARGET_DIR="$ROOT_DIR/target/mi1-mutants" cargo mutants \
    --output "$OUTPUT_ROOT/$name" \
    --jobs 1 \
    --gitignore true \
    "${iteration_args[@]}" \
    "$@"; then
    return 0
  fi
  status=1
}

run_mutation target-envelope \
  --jobserver-tasks "$ULTRA_KV_VERIFY_BUILD_JOBS" \
  --baseline skip \
  --file src/shared/engine_target.rs \
  --file src/infrastructure/protocol/v2_envelope.rs \
  --cargo-test-arg=--lib \
  --cargo-test-arg=infrastructure::protocol::v2_envelope::tests \
  --timeout 90

run_mutation client \
  --jobserver-tasks "$ULTRA_KV_VERIFY_BUILD_JOBS" \
  --baseline skip \
  --file src/sdk/engine_client.rs \
  --cargo-test-arg=--lib \
  --cargo-test-arg=sdk::engine_client::tests \
  --timeout 90

run_mutation server \
  --jobserver-tasks "$ULTRA_KV_VERIFY_BUILD_JOBS" \
  --baseline skip \
  --file src/interfaces/tcp/server.rs \
  --re 'process_targeted_frame|engine_response_or_timeout|send_targeted_response|engine_operation_index|handle_engine_request|storage_class_for_target|detailed_stats|engine_error_response' \
  --cargo-test-arg=--lib \
  --cargo-test-arg=interfaces::tcp::server::tests \
  --timeout 90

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
  --arg phase "mi1-mutation" \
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
mkdir -p "$ROOT_DIR/artifacts/verify/mi1-mutation"
cp "$OUTPUT_ROOT/summary.json" "$ROOT_DIR/artifacts/verify/mi1-mutation/latest.json"
echo "MI.1 mutation evidence: $OUTPUT_ROOT/summary.json"
exit "$status"
