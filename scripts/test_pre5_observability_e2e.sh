#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

command -v curl >/dev/null 2>&1 || {
  echo "curl is required" >&2
  exit 2
}
command -v jq >/dev/null 2>&1 || {
  echo "jq is required" >&2
  exit 2
}

env_value() {
  local name="$1"
  sed -n "s/^${name}=//p" "$ROOT_DIR/.env" | tail -n 1
}

OTEL_HEALTH_URL="${OTEL_HEALTH_URL:-$(env_value OTEL_HEALTH_URL)}"
PROMETHEUS_URL="${PROMETHEUS_URL:-$(env_value PROMETHEUS_URL)}"
TEMPO_URL="${TEMPO_URL:-$(env_value TEMPO_URL)}"
LOKI_URL="${LOKI_URL:-$(env_value LOKI_URL)}"
ALLOY_URL="${ALLOY_URL:-$(env_value ALLOY_URL)}"
PYROSCOPE_URL="${PYROSCOPE_URL:-$(env_value PYROSCOPE_URL)}"
GRAFANA_URL="${GRAFANA_URL:-$(env_value GRAFANA_URL)}"
ULTRAKV_HOST="${ULTRA_KV_OBSERVABILITY_HOST:-$(env_value ULTRA_KV_OBSERVABILITY_HOST)}"
ULTRAKV_BIND_HOST="${ULTRA_KV_OBSERVABILITY_BIND_HOST:-$(env_value ULTRA_KV_OBSERVABILITY_BIND_HOST)}"
ULTRAKV_PORT="${ULTRA_KV_OBSERVABILITY_PORT:-$(env_value ULTRA_KV_OBSERVABILITY_PORT)}"
RESILIENCE_PORT="${ULTRA_KV_OBSERVABILITY_RESILIENCE_PORT:-$(env_value ULTRA_KV_OBSERVABILITY_RESILIENCE_PORT)}"
UNREACHABLE_OTLP_PORT="${ULTRA_KV_UNREACHABLE_OTLP_PORT:-$(env_value ULTRA_KV_UNREACHABLE_OTLP_PORT)}"
work_dir="$(
  mktemp -d \
    "${ULTRA_KV_OBSERVABILITY_TMPDIR:-/tmp}/ultrakv-observability.XXXXXX"
)"
app_pid=""

cleanup() {
  local exit_code=$?
  trap - EXIT INT TERM
  if [[ -n "$app_pid" ]] && kill -0 "$app_pid" 2>/dev/null; then
    kill -TERM "$app_pid" 2>/dev/null || true
    wait "$app_pid" 2>/dev/null || true
  fi
  rm -rf "$work_dir"
  exit "$exit_code"
}
trap cleanup EXIT INT TERM

http_required() {
  local name="$1"
  local url="$2"
  if ! curl --connect-timeout 2 --max-time 5 -fsS "$url" >/dev/null; then
    printf 'external service unavailable: %s (%s)\n' "$name" "$url" >&2
    printf '%s\n' \
      "start or repair the observability stack manually; this E2E never manages Docker" \
      >&2
    return 1
  fi
}

tcp_open() {
  local host="$1"
  local port="$2"
  timeout 1 bash -c \
    'exec 3<>"/dev/tcp/$1/$2"' _ "$host" "$port" \
    >/dev/null 2>&1
}

assert_port_free() {
  local port="$1"
  if tcp_open "$ULTRAKV_HOST" "$port"; then
    printf 'local test port is already in use: %s:%s\n' \
      "$ULTRAKV_HOST" "$port" >&2
    return 1
  fi
}

wait_for() {
  local description="$1"
  shift
  local deadline=$((SECONDS + 60))
  until "$@"; do
    if ((SECONDS >= deadline)); then
      printf 'timed out waiting for %s\n' "$description" >&2
      return 1
    fi
    sleep 2
  done
}

wait_for_app() {
  local port="$1"
  local deadline=$((SECONDS + 30))
  until tcp_open "$ULTRAKV_HOST" "$port"; do
    if [[ -z "$app_pid" ]] || ! kill -0 "$app_pid" 2>/dev/null; then
      echo "UltraKV exited before accepting connections" >&2
      return 1
    fi
    if ((SECONDS >= deadline)); then
      echo "UltraKV did not accept connections within 30 seconds" >&2
      return 1
    fi
    sleep 0.2
  done
}

start_ultrakv() {
  local port="$1"
  local otlp_endpoint="$2"
  local instance="$3"

  ULTRA_KV_BIND_ADDR="$ULTRAKV_BIND_HOST:$port" \
  ULTRA_KV_DATA_DIR="$work_dir/$instance-data" \
  ULTRA_KV_DATA_FILE=observability.log \
  ULTRA_KV_LOG_DIR="$ROOT_DIR/observability/runtime-logs" \
  ULTRA_KV_LOGGING_ENABLED=true \
  ULTRA_KV_METRICS_ENABLED=true \
  ULTRA_KV_OTEL_ENABLED=true \
  OTEL_EXPORTER_OTLP_ENDPOINT="$otlp_endpoint" \
  ULTRA_KV_OTEL_EXPORT_INTERVAL_MS=1000 \
  ULTRA_KV_OTEL_EXPORT_TIMEOUT_MS=1000 \
  ULTRA_KV_OTEL_TRACE_SAMPLE_RATIO=1.0 \
  ULTRA_KV_PROFILING_ENABLED="${ULTRA_KV_PROFILING_ENABLED:-true}" \
  ULTRA_KV_PROFILING_ENDPOINT="$PYROSCOPE_URL" \
  ULTRA_KV_PROFILING_SAMPLE_RATE_HZ="${ULTRA_KV_PROFILING_SAMPLE_RATE_HZ:-100}" \
  RUST_LOG=info \
    "$ROOT_DIR/target/debug/ultra-kv" \
    >"$work_dir/$instance.stdout.log" 2>&1 &
  app_pid=$!
  wait_for_app "$port"
}

stop_ultrakv() {
  kill -TERM "$app_pid"
  wait "$app_pid"
  app_pid=""
}

prometheus_query() {
  local query="$1"
  curl --connect-timeout 2 --max-time 5 -fsSG \
    --data-urlencode "query=$query" \
    "$PROMETHEUS_URL/api/v1/query" |
    jq -e '.status == "success" and (.data.result | length > 0)' >/dev/null
}

tempo_has_trace() {
  local end_seconds
  end_seconds="$(date -u +%s)"
  curl --connect-timeout 2 --max-time 5 -fsSG \
    --data-urlencode 'q={ resource.service.name = "ultra-kv" }' \
    --data-urlencode "start=$e2e_started_seconds" \
    --data-urlencode "end=$end_seconds" \
    "$TEMPO_URL/api/search" |
    jq -e '(.traces | length) > 0' >/dev/null
}

loki_has_log() {
  local end_nanoseconds
  end_nanoseconds="$(date -u +%s)000000000"
  curl --connect-timeout 2 --max-time 5 -fsSG \
    --data-urlencode \
      'query={job="ultrakv",service_name="ultrakv"} |= "ultra-kv tcp server listening"' \
    --data-urlencode "start=${e2e_started_seconds}000000000" \
    --data-urlencode "end=$end_nanoseconds" \
    --data-urlencode 'limit=100' \
    "$LOKI_URL/loki/api/v1/query_range" |
    jq -e '.status == "success" and (.data.result | length > 0)' >/dev/null
}

pyroscope_has_profile() {
  local now_ms
  now_ms="$(date -u +%s)000"
  curl --connect-timeout 2 --max-time 10 -fsS \
    -H 'Content-Type: application/json' \
    -d "$(
      jq -cn \
        --argjson start "${e2e_started_seconds}000" \
        --argjson end "$now_ms" \
        '{
          start: $start,
          end: $end,
          matchers: ["{service_name=\"ultra-kv\"}"]
        }'
    )" \
    "$PYROSCOPE_URL/querier.v1.QuerierService/Series" |
    jq -e '
      ((.labelsSet // .labelsSets // .series // []) | length) > 0
    ' >/dev/null
}

prometheus_has_exemplar() {
  local end_seconds
  end_seconds="$(date -u +%s)"
  curl --connect-timeout 2 --max-time 10 -fsSG \
    --data-urlencode 'query={__name__=~"ultrakv_spanmetrics_duration.+"}' \
    --data-urlencode "start=$e2e_started_seconds" \
    --data-urlencode "end=$end_seconds" \
    "$PROMETHEUS_URL/api/v1/query_exemplars" |
    jq -e '
      .status == "success"
      and any(.data[]?;
        any(.exemplars[]?;
          ((.labels.trace_id // .labels.traceID // "") | length) == 32
        )
      )
    ' >/dev/null
}

# Docker lifecycle is deliberately outside this script. These checks consume
# the operator-managed stack and fail without mutating it.
http_required "OpenTelemetry Collector" "$OTEL_HEALTH_URL"
http_required "Prometheus" "$PROMETHEUS_URL/-/ready"
http_required "Tempo" "$TEMPO_URL/api/status/buildinfo"
http_required "Loki" "$LOKI_URL/metrics"
http_required "Grafana Alloy" "$ALLOY_URL/metrics"
http_required "Pyroscope" "$PYROSCOPE_URL/api/v1/status/buildinfo"
http_required "Grafana" "$GRAFANA_URL/api/health"
curl -fsS "$GRAFANA_URL/api/health" |
  jq -e '.database == "ok"' >/dev/null

assert_port_free "$ULTRAKV_PORT"
assert_port_free "$RESILIENCE_PORT"
if tcp_open 127.0.0.1 "$UNREACHABLE_OTLP_PORT"; then
  echo "configured unreachable OTLP port is accepting connections" >&2
  exit 2
fi

taskset -c "${ULTRA_KV_VERIFY_CPUSET:-0-5}" \
  nice -n 10 env CARGO_BUILD_JOBS="${ULTRA_KV_VERIFY_BUILD_JOBS:-6}" \
  cargo build --bin ultra-kv --bin telemetry_smoke

mkdir -p "$ROOT_DIR/observability/runtime-logs"
privacy_marker="$work_dir/privacy-start"
touch "$privacy_marker"
e2e_started_seconds="$(date -u +%s)"
smoke_id="$(date -u +%Y%m%dT%H%M%S)-$$"

start_ultrakv \
  "$ULTRAKV_PORT" \
  "${OTEL_EXPORTER_OTLP_ENDPOINT:-http://127.0.0.1:4317}" \
  exported
"$ROOT_DIR/target/debug/telemetry_smoke" \
  "$ULTRAKV_HOST:$ULTRAKV_PORT" "$smoke_id"

wait_for "request counter export" \
  prometheus_query 'ultrakv_tcp_requests_total'
prometheus_query 'ultrakv_tcp_request_duration_seconds_bucket'
prometheus_query 'ultrakv_warm_queue_capacity'
prometheus_query 'process_resident_memory_bytes'
wait_for "Blackbox synthetic probe" \
  prometheus_query 'probe_success{job="ultrakv-synthetic"} == 1'
wait_for "Tempo trace export" tempo_has_trace
wait_for "Loki log ingestion" loki_has_log
wait_for "span-derived metric export" \
  prometheus_query '{__name__=~"ultrakv_spanmetrics_calls.+"}'
wait_for "Prometheus exemplar with trace ID" prometheus_has_exemplar
curl --connect-timeout 2 --max-time 5 -fsS \
  "$PROMETHEUS_URL/api/v1/rules?type=alert" |
  jq -e '
    .status == "success"
    and ([.data.groups[].rules[] | select(.type == "alerting")] | length) == 14
    and all(.data.groups[].rules[] | select(.type == "alerting");
      (.health == "ok") and ((.annotations.runbook // "") | length > 0)
    )
  ' >/dev/null

series_count="$(
  curl -fsSG \
    --data-urlencode 'query=count({__name__=~"ultrakv_.+"})' \
    "$PROMETHEUS_URL/api/v1/query" |
    jq -r '.data.result[0].value[1] // "0"'
)"
awk -v count="$series_count" 'BEGIN { exit !(count <= 500) }'
stop_ultrakv
wait_for "Pyroscope CPU profile ingestion" pyroscope_has_profile

# Exercise exporter failure without stopping or reconfiguring the external
# Collector. KV operations and graceful shutdown must remain available.
ULTRA_KV_PROFILING_ENABLED=false start_ultrakv \
  "$RESILIENCE_PORT" \
  "http://127.0.0.1:$UNREACHABLE_OTLP_PORT" \
  collector-unreachable
"$ROOT_DIR/target/debug/telemetry_smoke" \
  "$ULTRAKV_HOST:$RESILIENCE_PORT" "collector-unreachable-$smoke_id"
sleep 3
kill -0 "$app_pid"
stop_ultrakv

privacy_violation=false
while IFS= read -r -d '' log_file; do
  if grep -Fn \
    -e "telemetry-smoke-$smoke_id" \
    -e "telemetry-smoke-private-value" \
    "$log_file" >/dev/null; then
    privacy_violation=true
    break
  fi
done < <(
  find "$ROOT_DIR/observability/runtime-logs" \
    -type f -newer "$privacy_marker" -print0
)
if [[ "$privacy_violation" == true ]]; then
  echo "structured logs exposed the smoke key or value" >&2
  exit 1
fi

echo "pre5 observability end-to-end: ok (external Docker stack left unchanged)"
