#!/usr/bin/env bash
set -euo pipefail

verify_env_value() {
  local name="$1"
  local env_file="${ROOT_DIR:?ROOT_DIR is required}/.env"

  [[ -f "$env_file" ]] || return 0
  sed -n "s/^${name}=//p" "$env_file" | tail -n 1
}

verify_positive_integer() {
  local name="$1"
  local value="$2"

  [[ "$value" =~ ^[1-9][0-9]*$ ]] || {
    echo "$name must be a positive integer" >&2
    exit 2
  }
}

verify_resources_apply() {
  local configured_cpuset configured_build_jobs configured_mutation_jobs
  local configured_low_impact

  configured_cpuset="$(
    printf '%s' "${ULTRA_KV_VERIFY_CPUSET:-$(verify_env_value ULTRA_KV_VERIFY_CPUSET)}"
  )"
  configured_build_jobs="$(
    printf '%s' "${ULTRA_KV_VERIFY_BUILD_JOBS:-$(verify_env_value ULTRA_KV_VERIFY_BUILD_JOBS)}"
  )"
  configured_mutation_jobs="$(
    printf '%s' "${ULTRA_KV_VERIFY_MUTATION_JOBS:-$(verify_env_value ULTRA_KV_VERIFY_MUTATION_JOBS)}"
  )"
  configured_low_impact="$(
    printf '%s' "${ULTRAKV_VERIFY_LOW_IMPACT:-$(verify_env_value ULTRAKV_VERIFY_LOW_IMPACT)}"
  )"

  configured_cpuset="${configured_cpuset:-0-5}"
  configured_build_jobs="${configured_build_jobs:-6}"
  configured_mutation_jobs="${configured_mutation_jobs:-6}"
  configured_low_impact="${configured_low_impact:-0}"

  verify_positive_integer ULTRA_KV_VERIFY_BUILD_JOBS "$configured_build_jobs"
  verify_positive_integer ULTRA_KV_VERIFY_MUTATION_JOBS "$configured_mutation_jobs"
  [[ "$configured_low_impact" == "0" || "$configured_low_impact" == "1" ]] || {
    echo "ULTRAKV_VERIFY_LOW_IMPACT must be 0 or 1" >&2
    exit 2
  }
  command -v taskset >/dev/null 2>&1 || {
    echo "taskset is required to enforce verification CPU affinity" >&2
    exit 2
  }
  taskset -c "$configured_cpuset" true >/dev/null

  export ULTRA_KV_VERIFY_CPUSET="$configured_cpuset"
  export ULTRA_KV_VERIFY_BUILD_JOBS="$configured_build_jobs"
  export ULTRA_KV_VERIFY_MUTATION_JOBS="$configured_mutation_jobs"
  export ULTRAKV_VERIFY_LOW_IMPACT="$configured_low_impact"
  export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-$configured_build_jobs}"
  export CARGO_MUTANTS_JOBS="${CARGO_MUTANTS_JOBS:-$configured_mutation_jobs}"

  if [[ "${ULTRA_KV_VERIFY_AFFINITY_APPLIED:-0}" != "1" ]]; then
    export ULTRA_KV_VERIFY_AFFINITY_APPLIED=1
    exec taskset -c "$configured_cpuset" "$0" "$@"
  fi
}
