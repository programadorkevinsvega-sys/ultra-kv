#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MODE="${1:-config}"
cd "$ROOT_DIR"

case "$MODE" in
  config|e2e) ;;
  *)
    echo "usage: $0 [config|e2e]" >&2
    exit 2
    ;;
esac

source "$ROOT_DIR/scripts/lib/verify_resources.sh"
verify_resources_apply "$@"
source "$ROOT_DIR/scripts/lib/verify_report.sh"
report_init "pre5-observability" "$ROOT_DIR"
trap 'exit_code=$?; report_finalize "$exit_code"' EXIT

run_step "[pre5-observability] inventory" '
for file in \
  src/bootstrap/telemetry.rs \
  src/bin/telemetry_smoke.rs \
  observability/otel-collector.yml \
  observability/prometheus.yml \
  observability/tempo.yml \
  observability/loki.yml \
  observability/alloy.alloy \
  observability/alerts/pre5.rules.yml \
  observability/grafana/dashboards/ultrakv-overview.json \
  doc/operations/pre5-observability-runbook.md \
  docker-compose.observability.yml \
  docker-compose.benchmark.yml; do
  [[ -f "$file" ]] || { echo "missing observability artifact: $file"; exit 1; }
done
'

run_step "[pre5-observability] compose" '
GRAFANA_ADMIN_PASSWORD=validation-only \
  docker compose --profile observability \
  -f docker-compose.benchmark.yml config --quiet
docker compose -f docker-compose.benchmark.yml config --quiet
GRAFANA_ADMIN_PASSWORD=validation-only \
  docker compose -f docker-compose.observability.yml config --quiet
'

run_step "[pre5-observability] contracts and privacy" '
jq empty observability/grafana/dashboards/ultrakv-overview.json
for metric in \
  ultrakv_tcp_requests \
  ultrakv_tcp_request_duration \
  ultrakv_warm_pipeline_health \
  ultrakv_warm_queue_depth \
  ultrakv_warm_queue_capacity \
  ultrakv_wal_sync_failures_total; do
  rg -q "$metric" src observability
done
if rg -n "KeyValue::new\\(\"(key|value|path|peer|request_id|sequence|trace_id)\"" src; then
  echo "dynamic or sensitive metric label detected"
  exit 1
fi
anchors="$(
  sed -n "s/^## //p" doc/operations/pre5-observability-runbook.md |
    tr "[:upper:]" "[:lower:]" |
    sed "s/[^a-z0-9 -]//g; s/[ ]/-/g"
)"
refs="$(
  sed -n \
    "s/.*pre5-observability-runbook\\.md#\\([^[:space:]]*\\).*/\\1/p" \
    observability/alerts/pre5.rules.yml
)"
[[ "$(printf "%s\n" "$refs" | sed "/^$/d" | wc -l)" -eq 14 ]]
while IFS= read -r ref; do
  printf "%s\n" "$anchors" | grep -qx "$ref" || {
    echo "missing runbook anchor: $ref"
    exit 1
  }
done <<<"$refs"
'

run_step "[pre5-observability] alert trigger and recovery contracts" \
  './scripts/verify_pre5_alerts.sh'

run_step "[pre5-observability] format" 'cargo fmt --check'
run_step "[pre5-observability] check" 'cargo check --workspace --all-targets'
run_step "[pre5-observability] library unit tests" \
  'cargo test --lib -- --test-threads=1'
run_step "[pre5-observability] TCP telemetry tests" \
  'cargo test --test fase1_tcp_hardening -- --test-threads=1'
run_step "[pre5-observability] clippy" \
  'cargo clippy --workspace --all-targets -- -D warnings'

if [[ "$MODE" == "e2e" ]]; then
  run_step "[pre5-observability] end-to-end export and resilience" \
    './scripts/test_pre5_observability_e2e.sh'
fi

echo "[pre5-observability] $MODE OK"
