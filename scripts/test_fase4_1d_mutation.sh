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

cargo test --lib infrastructure::disk::direct_io::tests
cargo test \
  --test fase4_1d_direct_io \
  --test allocation_hot_path
# One scratch build target at a time bounds cargo-mutants temporary disk use.
cargo mutants \
  --jobs 1 \
  --jobserver-tasks "$ULTRA_KV_VERIFY_BUILD_JOBS" \
  --gitignore true \
  --baseline skip \
  --file src/infrastructure/disk/direct_io.rs \
  --file src/infrastructure/disk/bitcask_disk_repository.rs \
  --re 'DirectIoConfig::validate|align_up|classify_eagain|classify_cqe_result|is_transient_wait_error|validate_write_progress|warm_command_record_size|encode_warm_entry_into|append_warm_batch_direct|append_warm_chunk_direct' \
  --cargo-test-arg=--lib \
  --cargo-test-arg=--test \
  --cargo-test-arg=fase4_1d_direct_io \
  --cargo-test-arg=--test \
  --cargo-test-arg=allocation_hot_path \
  --timeout 90
