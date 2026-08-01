#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

for test_name in \
  stats_count_unique_logical_items_across_ram_and_disk \
  concurrent_reads_publish_a_single_promotion \
  eviction_disk_failure_preserves_cache_and_reports_failure \
  disk_write_failure_does_not_publish_or_discard_cache_state; do
  cargo test --test hybrid_engine_phase3 "$test_name" -- --exact
done
