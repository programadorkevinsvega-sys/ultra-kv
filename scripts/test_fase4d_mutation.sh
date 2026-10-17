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

cargo test --lib shared::metrics::tests
cargo test --lib application::observability::tests
cargo test --test fase4d_observability
# Each parallel cargo-mutants worker owns a multi-GB scratch target directory.
# Run one mutant worker at a time to keep the full phase gate within disk capacity.
cargo mutants \
  --jobs 1 \
  --jobserver-tasks "$ULTRA_KV_VERIFY_BUILD_JOBS" \
  --gitignore true \
  --baseline skip \
  --file src/shared/metrics.rs \
  --file src/application/observability.rs \
  --re 'bucket_index|bucket_upper_bound|percentile|PolicyAlertThresholds::validate|PolicyMetricsSnapshot::evaluate_latency_alerts|OperationalAlertThresholds::validate|EngineObservabilitySnapshot::evaluate_alerts|PolicyObservability::accepted|PolicyObservability::rejected|PolicyObservability::queued|PolicyObservability::persisted|PolicyObservability::promoted|PolicyObservability::demoted|PolicyObservability::deleted|PolicyObservability::expired|PolicyObservability::durable_ack|PolicyObservability::transition|PolicyObservability::snapshot' \
  --cargo-test-arg=--lib \
  --cargo-test-arg=--test \
  --cargo-test-arg=fase4d_observability \
  --timeout 90
