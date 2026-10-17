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

cargo test --test fase4_1c_shutdown_recovery
# One scratch build target at a time bounds cargo-mutants temporary disk use.
cargo mutants \
  --jobs 1 \
  --jobserver-tasks "$ULTRA_KV_VERIFY_BUILD_JOBS" \
  --gitignore true \
  --baseline skip \
  --file src/application/warm_pipeline.rs \
  --file src/application/use_cases/kv_use_case.rs \
  --re 'acquire_admission_state|close_admission_state|release_admission_state|active_admission_count|wait_for_sequence|close_admission|wait_until_idle|stop_workers|shutdown_storage|await_prior_warm_locked' \
  --cargo-test-arg=--test \
  --cargo-test-arg=fase4_1c_shutdown_recovery \
  --cargo-test-arg=--test \
  --cargo-test-arg=fase4c_transitions \
  --cargo-test-arg=--lib \
  --timeout 60
