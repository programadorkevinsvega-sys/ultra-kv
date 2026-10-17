#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PROMETHEUS_CONTAINER="${ULTRA_KV_PROMETHEUS_CONTAINER:-ultrakv-observability-prometheus-1}"
RULES_FILE="$ROOT_DIR/observability/alerts/pre5.rules.yml"
TEST_FILE="$ROOT_DIR/observability/alerts/pre5.test.yaml"

cd "$ROOT_DIR"
source "$ROOT_DIR/scripts/lib/verify_resources.sh"
verify_resources_apply "$@"
source "$ROOT_DIR/scripts/lib/verify_report.sh"
report_init "pre5-alerts" "$ROOT_DIR"
cardinality_test=""
cleanup() {
  local exit_code=$?
  [[ -z "$cardinality_test" ]] || rm -f "$cardinality_test"
  report_finalize "$exit_code"
}
trap cleanup EXIT

command -v docker >/dev/null 2>&1 || {
  echo "docker is required to use the existing Prometheus container" >&2
  exit 2
}
docker inspect "$PROMETHEUS_CONTAINER" >/dev/null 2>&1 || {
  echo "Prometheus container is not running: $PROMETHEUS_CONTAINER" >&2
  exit 2
}

run_step "[pre5-alerts] syntax and static trigger/recovery cases" \
  "docker exec '$PROMETHEUS_CONTAINER' promtool check rules /etc/prometheus/rules/pre5.rules.yml &&
   docker exec '$PROMETHEUS_CONTAINER' promtool test rules /etc/prometheus/rules/pre5.test.yaml"

cardinality_test="$(mktemp)"
{
  printf '%s\n' \
    'rule_files:' \
    '  - /etc/prometheus/rules/pre5.rules.yml' \
    'evaluation_interval: 1m' \
    'tests:' \
    '  - name: cardinality budget triggers and recovers' \
    '    interval: 1m' \
    '    input_series:'
  for index in $(seq 1 501); do
    printf "      - series: 'ultrakv_cardinality_fixture{series=\"%s\"}'\n" "$index"
    printf "        values: '1+0x11 _x7'\n"
  done
  printf '%s\n' \
    '    alert_rule_test:' \
    '      - eval_time: 11m' \
    '        alertname: UltraKvMetricCardinalityHigh' \
    '        exp_alerts:' \
    '          - exp_labels:' \
    '              severity: warning' \
    '            exp_annotations:' \
    '              summary: UltraKV active metric series exceed the local budget' \
    '              runbook: doc/operations/pre5-observability-runbook.md#ultrakvmetriccardinalityhigh' \
    '      - eval_time: 18m' \
    '        alertname: UltraKvMetricCardinalityHigh' \
    '        exp_alerts: []'
} >"$cardinality_test"

run_step "[pre5-alerts] exact 500-series cardinality boundary" \
  "docker exec -i '$PROMETHEUS_CONTAINER' sh -c \
    'cat >/tmp/pre5-cardinality.test.yaml &&
     promtool test rules /tmp/pre5-cardinality.test.yaml;
     status=\$?;
     rm -f /tmp/pre5-cardinality.test.yaml;
     exit \$status' <'$cardinality_test'"

alert_count="$(rg -c '^[[:space:]]+- alert:' "$RULES_FILE")"
test_count="$(rg -c '^[[:space:]]+- name:' "$TEST_FILE")"
[[ "$alert_count" -eq 14 ]] || {
  echo "expected 14 alerts, found $alert_count" >&2
  exit 1
}
[[ "$test_count" -eq 13 ]] || {
  echo "expected 13 static alert tests, found $test_count" >&2
  exit 1
}

echo "[pre5-alerts] 14/14 trigger and recovery contracts OK"
