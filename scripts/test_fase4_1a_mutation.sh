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

cargo test --test fase4_1a_warm_contract
# One scratch build target at a time bounds cargo-mutants temporary disk use.
cargo mutants \
  --jobs 1 \
  --jobserver-tasks "$ULTRA_KV_VERIFY_BUILD_JOBS" \
  --gitignore true \
  --baseline skip \
  --file src/application/warm_pipeline.rs \
  --file src/domain/entities/warm_write.rs \
  --re 'validate|commit_persisted|is_newer_than|estimated_bytes|publish_memory|mark_enqueued|mark_enqueue_failed_and_rolled_back|can_ack|health|mark_degraded|close|is_accepting' \
  --cargo-test-arg=--test \
  --cargo-test-arg=fase4_1a_warm_contract \
  --timeout 90

cargo test --lib sequencer_reports_exhaustion_without_wrapping
cargo mutants \
  --jobs 1 \
  --jobserver-tasks "$ULTRA_KV_VERIFY_BUILD_JOBS" \
  --gitignore true \
  --baseline skip \
  --file src/application/warm_pipeline.rs \
  --re 'next_sequence' \
  --cargo-test-arg=sequencer_reports_exhaustion_without_wrapping \
  --timeout 90
