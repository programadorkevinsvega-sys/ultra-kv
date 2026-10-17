#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

command -v cargo-mutants >/dev/null 2>&1 || {
  echo "cargo-mutants is required: cargo install cargo-mutants --locked" >&2
  exit 2
}

# One scratch build target at a time bounds cargo-mutants temporary disk use.
cargo mutants \
  --jobs 1 \
  --file src/application/use_cases/kv_use_case.rs \
  --file src/infrastructure/memory/dashmap_cache_repository.rs \
  --re 'should_promote_after_disk_read|select_eviction_candidate|candidate_outranks|insert_if_absent' \
  --timeout 90
