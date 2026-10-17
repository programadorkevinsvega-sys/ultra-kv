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

cargo test --test fase4_1b_warm_pipeline
# One scratch build target at a time bounds cargo-mutants temporary disk use.
cargo mutants \
  --jobs 1 \
  --jobserver-tasks "$ULTRA_KV_VERIFY_BUILD_JOBS" \
  --gitignore true \
  --baseline skip \
  --file src/application/warm_pipeline.rs \
  --file src/infrastructure/disk/disk_warm_batch_sink.rs \
  --re 'adaptive|stable_warm_partition|stable_partition|partition_capacities|try_admit|retry_delay|persist_with_retry|persist_batch' \
  --cargo-test-arg=--test \
  --cargo-test-arg=fase4_1b_warm_pipeline \
  --timeout 30
