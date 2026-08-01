#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MODE="${1:-quick}"
cd "$ROOT_DIR"

case "$MODE" in
  quick|full) ;;
  *)
    echo "usage: $0 [quick|full]" >&2
    exit 2
    ;;
esac

source "$ROOT_DIR/scripts/lib/verify_resources.sh"
verify_resources_apply "$@"
source "$ROOT_DIR/scripts/lib/verify_report.sh"
report_init "pre5-chaos" "$ROOT_DIR"
trap 'exit_code=$?; report_finalize "$exit_code"' EXIT

run_step "[pre5-chaos] I/O completion, ENOSPC, EAGAIN and short writes" \
  'cargo test --lib infrastructure::disk::direct_io::tests::eagain_retry_budget_and_cqe_errno_are_typed -- --exact &&
   cargo test --lib infrastructure::disk::direct_io::tests::aligned_short_write_can_continue_but_unaligned_progress_is_rejected -- --exact'
run_step "[pre5-chaos] rotation and compaction failure atomicity" \
  'cargo test --test fase2_storage_hardening failed_rotation_does_not_ack_or_lose_previous_segment -- --exact &&
   cargo test --test fase2_storage_hardening failed_compaction_rename_preserves_latest_committed_value -- --exact'
run_step "[pre5-chaos] WARM backpressure, timeout and persistence failure" \
  'cargo test --test fase4_1b_warm_pipeline saturation_returns_typed_full_and_timeout_without_growing -- --exact &&
   cargo test --test fase4_1c_shutdown_recovery warm_to_disk_transition_timeout_preserves_the_previous_warm_value -- --exact &&
   cargo test --test fase4_1c_shutdown_recovery failed_in_flight_batch_cannot_be_misreported_as_a_successful_drain -- --exact'

if [[ "$MODE" == "full" ]]; then
  run_step "[pre5-chaos] crash and replay integrity" \
    'cargo test --test fase2_storage_hardening durable_ack_survives_sigkill_and_replay -- --exact &&
     cargo test --test fase0_replay_recovery garbage_tail_is_truncated_without_losing_committed_records -- --exact'
  run_step "[pre5-chaos] placement failure preserves visible state" \
    'cargo test --test hybrid_engine_phase3 disk_write_failure_does_not_publish_or_discard_cache_state -- --exact &&
     cargo test --test hybrid_engine_phase3 eviction_disk_failure_preserves_cache_and_reports_failure -- --exact'
fi

echo "[pre5-chaos] $MODE OK"
