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
  --file src/infrastructure/disk/bitcask_disk_repository.rs \
  --re 'validate_record_lengths|record_size_u32|should_sync_writer' \
  --timeout 90
