#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

cargo test --test fase2_storage_hardening \
  durable_ack_flushes_while_eventual_write_remains_pending \
  -- --exact
cargo test --test fase2_storage_hardening \
  coordinated_app_shutdown_flushes_eventual_batch \
  -- --exact
cargo test --test fase0_replay_recovery \
  garbage_tail_is_truncated_without_losing_committed_records \
  -- --exact
