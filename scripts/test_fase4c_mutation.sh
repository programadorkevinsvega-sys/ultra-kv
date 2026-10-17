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

cargo test \
  --test fase4c_transitions \
  --test fase4c_key_serialization \
  --test fase4c_stateful \
  --test fase4_1c_shutdown_recovery
# Each parallel cargo-mutants worker owns a multi-GB scratch target directory.
# Run one mutant worker at a time to keep the full phase gate within disk capacity.
cargo mutants \
  --jobs 1 \
  --jobserver-tasks "$ULTRA_KV_VERIFY_BUILD_JOBS" \
  --gitignore true \
  --baseline skip \
  --file src/application/use_cases/kv_use_case.rs \
  --re 'apply_record_locked|put_hot_record_locked|put_warm_record_locked|delete_locked|delete_record_locked|delete_warm_record_locked|current_record_locked|expire_current_locked|expire_record_if_current_locked|await_prior_warm_locked|cleanup_confirmed_warm_metadata|clear_transition_metadata' \
  --cargo-test-arg=--test \
  --cargo-test-arg=fase4c_transitions \
  --cargo-test-arg=--test \
  --cargo-test-arg=fase4c_key_serialization \
  --cargo-test-arg=--test \
  --cargo-test-arg=fase4c_stateful \
  --cargo-test-arg=--test \
  --cargo-test-arg=fase4_1c_shutdown_recovery \
  --cargo-test-arg=--lib \
  --timeout 60

"$ROOT_DIR/scripts/fase4c_mutation_evidence.sh" capture \
  "$ROOT_DIR/mutants.out/outcomes.json"
