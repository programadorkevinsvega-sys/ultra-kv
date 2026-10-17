#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
COMPOSE_FILE="$ROOT_DIR/docker-compose.benchmark.yml"

load_repository_env() {
  [[ -f "$ROOT_DIR/.env" ]] || {
    echo "repository .env is required" >&2
    exit 2
  }
  set -a
  # shellcheck disable=SC1091
  source "$ROOT_DIR/.env"
  set +a
}

require_command() {
  command -v "$1" >/dev/null 2>&1 || {
    echo "$1 is required" >&2
    exit 2
  }
}

compose() {
  docker compose \
    --env-file "$ROOT_DIR/.env" \
    -f "$COMPOSE_FILE" \
    --profile persistence \
    "$@"
}

redis_cmd() {
  local service="$1"
  shift
  compose exec -T "$service" redis-cli --raw "$@"
}

config_value() {
  local service="$1"
  local key="$2"
  redis_cmd "$service" CONFIG GET "$key" | tail -n 1
}

assert_equal() {
  local expected="$1"
  local actual="$2"
  local label="$3"
  [[ "$actual" == "$expected" ]] || {
    printf '%s: expected %q, got %q\n' "$label" "$expected" "$actual" >&2
    return 1
  }
}

validate_nvme_path() {
  local path="$1"
  local label="$2"
  [[ -d "$path" && -w "$path" ]] || {
    echo "$label must be an existing writable directory: $path" >&2
    return 1
  }
  local actual_uuid
  actual_uuid="$(findmnt -T "$path" -no UUID)"
  assert_equal "$ULTRA_KV_BENCH_PERSISTENCE_UUID" "$actual_uuid" "$label filesystem UUID"
}

validate_static_config() {
  compose config --quiet
  validate_nvme_path "$ULTRA_KV_BENCH_REDIS_AOF_DATA_DIR" "Redis AOF data directory"
  validate_nvme_path "$ULTRA_KV_BENCH_REDIS_RDB_DATA_DIR" "Redis RDB data directory"
  [[ "$REDIS_PERSISTENCE_TEST_KEYS" =~ ^[1-9][0-9]*$ ]] || {
    echo "REDIS_PERSISTENCE_TEST_KEYS must be a positive integer" >&2
    return 1
  }
  printf 'compose_sha256=%s\n' "$(sha256sum "$COMPOSE_FILE" | awk '{print $1}')"
  printf 'nvme_uuid=%s\n' "$ULTRA_KV_BENCH_PERSISTENCE_UUID"
  printf 'aof_path=%s\n' "$ULTRA_KV_BENCH_REDIS_AOF_DATA_DIR"
  printf 'rdb_path=%s\n' "$ULTRA_KV_BENCH_REDIS_RDB_DATA_DIR"
  printf 'aof_contract=appendonly=yes,appendfsync=always\n'
  printf 'rdb_contract=save=%s,rdbchecksum=yes\n' "$REDIS_RDB_SAVE_POLICY"
}

validate_service_contract() {
  local service="$1"
  assert_equal "PONG" "$(redis_cmd "$service" PING)" "$service readiness"
  case "$service" in
    redis-aof)
      assert_equal "yes" "$(config_value "$service" appendonly)" "AOF enabled"
      assert_equal "always" "$(config_value "$service" appendfsync)" "AOF fsync policy"
      assert_equal "no" "$(config_value "$service" no-appendfsync-on-rewrite)" \
        "AOF rewrite fsync policy"
      ;;
    redis-rdb)
      assert_equal "no" "$(config_value "$service" appendonly)" "RDB AOF disabled"
      [[ -n "$(config_value "$service" save)" ]] || {
        echo "Redis RDB snapshot schedule must not be empty" >&2
        return 1
      }
      assert_equal "yes" "$(config_value "$service" rdbchecksum)" "RDB checksum"
      ;;
    *)
      echo "unknown persistence service: $service" >&2
      return 2
      ;;
  esac
}

dataset_keys() {
  local prefix="$1"
  local index
  for ((index = 0; index < REDIS_PERSISTENCE_TEST_KEYS; index++)); do
    printf '%s:%06d\n' "$prefix" "$index"
  done
}

dataset_values() {
  local prefix="$1"
  local index
  for ((index = 0; index < REDIS_PERSISTENCE_TEST_KEYS; index++)); do
    printf '%s-value-%06d-0123456789abcdef0123456789abcdef\n' "$prefix" "$index"
  done
}

emit_resp_dataset() {
  local prefix="$1"
  local index key value
  for ((index = 0; index < REDIS_PERSISTENCE_TEST_KEYS; index++)); do
    printf -v key '%s:%06d' "$prefix" "$index"
    printf -v value '%s-value-%06d-0123456789abcdef0123456789abcdef' "$prefix" "$index"
    printf '*3\r\n$3\r\nSET\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n' \
      "${#key}" "$key" "${#value}" "$value"
  done
}

load_dataset() {
  local service="$1"
  local prefix="$2"
  local output
  redis_cmd "$service" FLUSHALL SYNC >/dev/null
  output="$(emit_resp_dataset "$prefix" | compose exec -T "$service" redis-cli --pipe)"
  grep -Eq 'errors: 0([[:space:]]|$)' <<<"$output" || {
    echo "$output" >&2
    return 1
  }
}

expected_checksum() {
  local prefix="$1"
  dataset_values "$prefix" | sha256sum | awk '{print $1}'
}

actual_checksum() {
  local service="$1"
  local prefix="$2"
  local keys=()
  mapfile -t keys < <(dataset_keys "$prefix")
  redis_cmd "$service" MGET "${keys[@]}" | sha256sum | awk '{print $1}'
}

verify_dataset() {
  local service="$1"
  local prefix="$2"
  local expected actual count
  expected="$(expected_checksum "$prefix")"
  actual="$(actual_checksum "$service" "$prefix")"
  count="$(redis_cmd "$service" DBSIZE)"
  assert_equal "$REDIS_PERSISTENCE_TEST_KEYS" "$count" "$service recovered key count"
  assert_equal "$expected" "$actual" "$service recovered dataset SHA-256"
  printf 'service=%s keys=%s sha256=%s\n' "$service" "$count" "$actual"
}

kill_and_restart() {
  local service="$1"
  local container_id
  container_id="$(compose ps -q "$service")"
  [[ -n "$container_id" ]] || {
    echo "$service is not running" >&2
    return 1
  }
  docker kill --signal KILL "$container_id" >/dev/null
  compose up -d --no-deps --wait "$service"
}

verify_aof_recovery() {
  local service="redis-aof"
  local prefix="ultrakv-aof-recovery"
  validate_service_contract "$service"
  load_dataset "$service" "$prefix"

  local wait_result=()
  mapfile -t wait_result < <(redis_cmd "$service" WAITAOF 1 0 5000)
  assert_equal "1" "${wait_result[0]:-}" "WAITAOF local durable acknowledgements"
  find "$ULTRA_KV_BENCH_REDIS_AOF_DATA_DIR" -type f -size +0c \
    -path '*/appendonlydir/*' -print -quit | grep -q . || {
    echo "Redis AOF did not create a non-empty append-only artifact" >&2
    return 1
  }
  verify_dataset "$service" "$prefix"
  kill_and_restart "$service"
  validate_service_contract "$service"
  verify_dataset "$service" "$prefix"
}

verify_rdb_recovery() {
  local service="redis-rdb"
  local prefix="ultrakv-rdb-recovery"
  validate_service_contract "$service"
  load_dataset "$service" "$prefix"

  assert_equal "OK" "$(redis_cmd "$service" SAVE)" "RDB SAVE barrier"
  [[ -s "$ULTRA_KV_BENCH_REDIS_RDB_DATA_DIR/dump.rdb" ]] || {
    echo "Redis RDB did not create a non-empty dump.rdb" >&2
    return 1
  }
  verify_dataset "$service" "$prefix"
  kill_and_restart "$service"
  validate_service_contract "$service"
  verify_dataset "$service" "$prefix"
}

run_public_mode() {
  local mode="$1"
  source "$ROOT_DIR/scripts/lib/verify_report.sh"
  report_init "redis-persistence" "$ROOT_DIR"
  trap 'exit_code=$?; report_finalize "$exit_code"' EXIT

  local script
  printf -v script '%q' "$ROOT_DIR/scripts/verify_redis_persistence.sh"
  run_step "[redis-persistence] static Compose and NVMe contract" "$script __config"
  case "$mode" in
    config) ;;
    aof)
      run_step "[redis-persistence] AOF durable ACK and SIGKILL recovery" "$script __aof"
      ;;
    rdb)
      run_step "[redis-persistence] RDB SAVE and SIGKILL recovery" "$script __rdb"
      ;;
    full)
      run_step "[redis-persistence] AOF durable ACK and SIGKILL recovery" "$script __aof"
      run_step "[redis-persistence] RDB SAVE and SIGKILL recovery" "$script __rdb"
      ;;
    *)
      echo "usage: $0 config|aof|rdb|full" >&2
      return 2
      ;;
  esac
}

load_repository_env
for command in docker findmnt jq sha256sum awk grep; do
  require_command "$command"
done

case "${1:-}" in
  __config) validate_static_config ;;
  __aof) verify_aof_recovery ;;
  __rdb) verify_rdb_recovery ;;
  config | aof | rdb | full) run_public_mode "$1" ;;
  *)
    echo "usage: $0 config|aof|rdb|full" >&2
    echo "aof, rdb, and full intentionally SIGKILL and recreate dedicated containers" >&2
    exit 2
    ;;
esac
