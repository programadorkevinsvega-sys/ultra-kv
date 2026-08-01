#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

command -v cargo-mutants >/dev/null 2>&1 || {
  echo "cargo-mutants is required: cargo install cargo-mutants --locked" >&2
  exit 2
}

cargo mutants \
  --file src/domain/entities/policy.rs \
  --file src/domain/services/default_storage_policy.rs \
  --re 'validate|decision_for' \
  --timeout 90

