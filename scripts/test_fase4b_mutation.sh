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

cargo test --test fase4b_kv_use_case
# Each parallel cargo-mutants worker owns a multi-GB scratch target directory.
# Run one mutant worker at a time to keep the full phase gate within disk capacity.
cargo mutants \
  --jobs 1 \
  --jobserver-tasks "$ULTRA_KV_VERIFY_BUILD_JOBS" \
  --gitignore true \
  --baseline skip \
  --file src/application/use_cases/kv_use_case.rs \
  --file src/application/warm_pipeline.rs \
  --file src/infrastructure/memory/dashmap_cache_repository.rs \
  --re 'put_warm_record|publish_cache_record|rollback_warm_publication|make_room_for_new_entry|publish_promotion|evict_one_eligible|is_eviction_eligible|mark_batch_persisted|replace_if_record|eviction_candidate_matching' \
  --cargo-test-arg=--test \
  --cargo-test-arg=fase4b_kv_use_case \
  --timeout 45
