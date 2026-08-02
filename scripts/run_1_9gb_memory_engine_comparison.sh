#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
COMPOSE_FILE="$ROOT_DIR/docker-compose.benchmark.yml"
COOLDOWN_SECONDS=60
ENGINES=(ultrakv_ram redis_memory valkey dragonfly)
SCENARIOS=(get put)
SERVICES=(redis valkey dragonfly)
RESULT_LABELS=()
RESULT_DIRS=()
ACTIVE_SERVICE=""

cd "$ROOT_DIR"
source "$ROOT_DIR/scripts/lib/capacity.sh"

if [[ -f "$ROOT_DIR/.env" ]]; then
  set -a
  # shellcheck disable=SC1091
  source "$ROOT_DIR/.env"
  set +a
fi

DATASET="${ULTRA_KV_BENCH_MEMORY_DATASET:-8000000}"
MEMORY_TARGET="${ULTRA_KV_BENCH_MEMORY_TARGET:-330B}"
ESTIMATED_ENTRY_SIZE="${ULTRA_KV_BENCH_MEMORY_ENTRY_ESTIMATE:-400B}"
VALUE_SIZE="${ULTRA_KV_BENCH_MEMORY_VALUE_SIZE:-256B}"
WARMUP_SECONDS="${ULTRA_KV_BENCH_MEMORY_WARMUP_SECS:-5}"
DURATION_SECONDS="${ULTRA_KV_BENCH_MEMORY_DURATION_SECS:-10}"
REPEATS="${ULTRA_KV_BENCH_MEMORY_REPEATS:-3}"
PIPELINE_DEPTH="${ULTRA_KV_BENCH_MEMORY_PIPELINE_DEPTH:-8}"
TARGET_BYTES_PER_ENTRY="$(parse_byte_size "$MEMORY_TARGET")" || {
  echo "ULTRA_KV_BENCH_MEMORY_TARGET must be a valid byte size" >&2
  exit 2
}
ESTIMATED_BYTES_PER_ENTRY="$(parse_byte_size "$ESTIMATED_ENTRY_SIZE")" || {
  echo "ULTRA_KV_BENCH_MEMORY_ENTRY_ESTIMATE must be a valid byte size" >&2
  exit 2
}
VALUE_SIZE_BYTES="$(parse_byte_size "$VALUE_SIZE")" || {
  echo "ULTRA_KV_BENCH_MEMORY_VALUE_SIZE must be a valid byte size" >&2
  exit 2
}
((TARGET_BYTES_PER_ENTRY > 0 && ESTIMATED_BYTES_PER_ENTRY > 0 && VALUE_SIZE_BYTES > 0)) || {
  echo "Benchmark target, entry, and value sizes must resolve to positive bytes" >&2
  exit 2
}
[[ "$WARMUP_SECONDS" =~ ^[0-9]+$ ]] || {
  echo "ULTRA_KV_BENCH_MEMORY_WARMUP_SECS must be a non-negative integer" >&2
  exit 2
}
[[ "$DURATION_SECONDS" =~ ^[1-9][0-9]*$ ]] || {
  echo "ULTRA_KV_BENCH_MEMORY_DURATION_SECS must be a positive integer" >&2
  exit 2
}
[[ "$REPEATS" =~ ^[1-9][0-9]*$ ]] || {
  echo "ULTRA_KV_BENCH_MEMORY_REPEATS must be a positive integer" >&2
  exit 2
}
[[ "$DATASET" =~ ^[1-9][0-9]*$ ]] || {
  echo "ULTRA_KV_BENCH_MEMORY_DATASET must be a positive integer" >&2
  exit 2
}
[[ "$PIPELINE_DEPTH" =~ ^[1-9][0-9]*$ ]] || {
  echo "ULTRA_KV_BENCH_MEMORY_PIPELINE_DEPTH must be a positive integer" >&2
  exit 2
}

if [[ "${1:-}" == "--help" || "${1:-}" == "-h" ]]; then
  cat <<'USAGE'
run_1_9gb_memory_engine_comparison.sh

Runs GET and PUT benchmarks sequentially and in isolation for:
  UltraKV HOT, Redis, Valkey, and Dragonfly.

By default each scenario uses 8,000,000 keys, 256-byte values, pipeline depth
8, concurrency 1/2/4/8, 5 seconds of warm-up, 10 seconds of measurement, and
3 repetitions. ULTRA_KV_BENCH_MEMORY_DATASET selects the key count and
ULTRA_KV_BENCH_MEMORY_TARGET records the acceptance threshold per key.
ULTRA_KV_BENCH_MEMORY_ENTRY_ESTIMATE and ULTRA_KV_BENCH_MEMORY_VALUE_SIZE in
.env accept human-readable byte units.
ULTRA_KV_BENCH_MEMORY_WARMUP_SECS, ULTRA_KV_BENCH_MEMORY_DURATION_SECS,
ULTRA_KV_BENCH_MEMORY_REPEATS, and ULTRA_KV_BENCH_MEMORY_PIPELINE_DEPTH control
the campaign timing and pipelining.

Only one engine is active and loaded at a time. Redis, Valkey, and Dragonfly
are recreated individually, validated, flushed, and stopped around every
scenario. The script waits 60 seconds between isolated runs.

Measured time plus warm-up is about 19 minutes for the full campaign.
Preparation of 8,000,000 keys, byte-for-byte verification, write restoration,
cooldowns, reports, and compilation remain hardware-dependent and can add
several hours. Progress and ETA are printed per case; an interrupted run keeps
checkpoint.json in its timestamped report directory.
USAGE
  exit 0
fi

if (($# != 0)); then
  echo "Unknown argument: $1" >&2
  echo "Use --help for usage." >&2
  exit 2
fi

for command in cargo docker find; do
  command -v "$command" >/dev/null 2>&1 || {
    echo "Required command is unavailable: $command" >&2
    exit 2
  }
done
docker compose version >/dev/null
[[ -f "$COMPOSE_FILE" ]] || {
  echo "Compose file not found: $COMPOSE_FILE" >&2
  exit 2
}

container_id_for() {
  local service="$1"
  docker compose -f "$COMPOSE_FILE" ps -q "$service"
}

validate_service() {
  local service="$1"
  local container_id running health
  container_id="$(container_id_for "$service")"
  [[ -n "$container_id" ]] || {
    echo "Benchmark service is not running: $service" >&2
    exit 2
  }
  running="$(docker inspect -f '{{.State.Running}}' "$container_id")"
  health="$(docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}' "$container_id")"
  [[ "$running" == "true" ]] || {
    echo "Benchmark service is stopped: $service" >&2
    exit 2
  }
  [[ "$health" == "healthy" || "$health" == "none" ]] || {
    echo "Benchmark service is not healthy: $service ($health)" >&2
    exit 2
  }
}

service_pid() {
  local service="$1"
  local container_id pid
  validate_service "$service"
  container_id="$(container_id_for "$service")"
  pid="$(docker inspect -f '{{.State.Pid}}' "$container_id")"
  [[ "$pid" =~ ^[1-9][0-9]*$ ]] || {
    echo "Invalid host PID for $service: $pid" >&2
    exit 2
  }
  printf '%s\n' "$pid"
}

service_maxmemory() {
  local service="$1"
  local container_id client
  container_id="$(container_id_for "$service")"
  if [[ "$service" == "valkey" ]]; then
    client="valkey-cli"
  else
    client="redis-cli"
  fi
  docker exec "$container_id" "$client" --raw CONFIG GET maxmemory |
    tail -n 1
}

validate_memory_capacity() {
  local service="$1"
  local estimated_dataset_bytes minimum_payload_bytes maxmemory
  estimated_dataset_bytes=$((DATASET * ESTIMATED_BYTES_PER_ENTRY))
  minimum_payload_bytes=$((DATASET * VALUE_SIZE_BYTES))

  maxmemory="$(service_maxmemory "$service")"
  [[ "$maxmemory" =~ ^[0-9]+$ ]] || {
    echo "Could not read maxmemory from $service: $maxmemory" >&2
    exit 2
  }
  if ((maxmemory > 0 && maxmemory < estimated_dataset_bytes)); then
    cat >&2 <<EOF
$service maxmemory is $maxmemory bytes, below the estimated
$estimated_dataset_bytes bytes needed for this dataset. The raw value payload
alone is $minimum_payload_bytes bytes. Increase BENCH_ENGINE_MAXMEMORY and
BENCH_MEMORY_LIMIT in .env, then recreate the benchmark containers.
EOF
    exit 2
  fi
  printf 'Validated %s capacity: maxmemory=%s estimated_base_dataset=%s raw_values=%s\n' \
    "$service" "$maxmemory" "$estimated_dataset_bytes" "$minimum_payload_bytes"
}

clear_service_dataset() {
  local service="$1"
  local container_id client
  container_id="$(container_id_for "$service")"
  [[ -n "$container_id" ]] || return 0
  if [[ "$service" == "valkey" ]]; then
    client="valkey-cli"
  else
    client="redis-cli"
  fi
  docker exec "$container_id" "$client" FLUSHALL >/dev/null
}

stop_external_services() {
  docker compose -f "$COMPOSE_FILE" stop "${SERVICES[@]}" >/dev/null
  ACTIVE_SERVICE=""
}

start_external_service() {
  local service="$1"
  stop_external_services
  docker compose -f "$COMPOSE_FILE" up \
    -d \
    --force-recreate \
    --wait \
    --wait-timeout 60 \
    "$service"
  ACTIVE_SERVICE="$service"
  validate_service "$service"
  validate_memory_capacity "$service"
}

release_active_service() {
  if [[ -n "$ACTIVE_SERVICE" ]]; then
    clear_service_dataset "$ACTIVE_SERVICE"
    docker compose -f "$COMPOSE_FILE" stop "$ACTIVE_SERVICE" >/dev/null
    ACTIVE_SERVICE=""
  fi
}

cleanup() {
  local exit_code="$1"
  trap - EXIT INT TERM
  set +e
  release_active_service
  exit "$exit_code"
}

trap 'cleanup $?' EXIT
trap 'cleanup 130' INT
trap 'cleanup 143' TERM

print_results() {
  local index
  if ((${#RESULT_DIRS[@]} == 0)); then
    return
  fi
  printf '\nGenerated benchmark reports:\n'
  for index in "${!RESULT_DIRS[@]}"; do
    printf '  %-32s %s\n' "${RESULT_LABELS[$index]}" "${RESULT_DIRS[$index]}"
  done
}

run_scenario() {
  local engine="$1"
  local scenario="$2"
  local output_relative output_absolute marker
  local -a generated_reports external_args

  external_args=()
  case "$engine" in
    redis_memory)
      start_external_service redis
      external_args=(--redis-pid "$(service_pid redis)")
      ;;
    valkey)
      start_external_service valkey
      external_args=(--valkey-pid "$(service_pid valkey)")
      ;;
    dragonfly)
      start_external_service dragonfly
      external_args=(--dragonfly-pid "$(service_pid dragonfly)")
      ;;
    ultrakv_ram | ultrakv_ram_shared_nothing)
      stop_external_services
      ;;
    *)
      echo "Unsupported isolated benchmark engine: $engine" >&2
      exit 2
      ;;
  esac

  output_relative="reports/isolated_${engine}_dataset_${DATASET}_${scenario}_pipeline_${PIPELINE_DEPTH}"
  output_absolute="$ROOT_DIR/$output_relative"
  mkdir -p "$output_absolute"
  marker="$(mktemp)"

  printf '\nStarting isolated engine=%s scenario=%s at %s\n' \
    "$engine" "$scenario" "$(date --iso-8601=seconds)"
  printf 'Output root: %s\n' "$output_relative"
  printf 'Memory acceptance target: %s bytes/key\n' "$TARGET_BYTES_PER_ENTRY"

  if ! ULTRA_KV_BENCH_TARGETED_HOT=true \
    cargo run --release -- benchmark \
    --engines "$engine" \
    --scenarios "$scenario" \
    --dataset "$DATASET" \
    --value-size "$VALUE_SIZE" \
    --concurrency 1,2,4,8 \
    --pipeline-depth "$PIPELINE_DEPTH" \
    --warmup-secs "$WARMUP_SECONDS" \
    --duration-secs "$DURATION_SECONDS" \
    --repeats "$REPEATS" \
    --reuse-prepared-dataset true \
    "${external_args[@]}" \
    --output "$output_relative"; then
    rm -f "$marker"
    echo "Benchmark failed for engine=$engine scenario=$scenario" >&2
    release_active_service
    print_results
    exit 1
  fi

  mapfile -d '' -t generated_reports < <(
    find "$output_absolute" \
      -mindepth 2 \
      -maxdepth 2 \
      -type f \
      -name report.json \
      -newer "$marker" \
      -print0
  )
  rm -f "$marker"

  if ((${#generated_reports[@]} != 1)); then
    echo "Expected one new report.json for engine=$engine scenario=$scenario, found ${#generated_reports[@]}." >&2
    print_results
    exit 1
  fi

  RESULT_LABELS+=("$engine/$scenario")
  RESULT_DIRS+=("$(dirname "${generated_reports[0]}")")
  printf 'Completed engine=%s scenario=%s: %s\n' \
    "$engine" "$scenario" "${RESULT_DIRS[-1]}"
  release_active_service
}

stop_external_services
total_runs=$((${#ENGINES[@]} * ${#SCENARIOS[@]}))
completed_runs=0

for engine in "${ENGINES[@]}"; do
  for scenario in "${SCENARIOS[@]}"; do
    run_scenario "$engine" "$scenario"
    completed_runs=$((completed_runs + 1))
    if ((completed_runs < total_runs)); then
      printf 'Cooling down CPU and releasing engine memory for %s seconds (%s/%s complete)...\n' \
        "$COOLDOWN_SECONDS" "$completed_runs" "$total_runs"
      sleep "$COOLDOWN_SECONDS"
    fi
  done
done

print_results
