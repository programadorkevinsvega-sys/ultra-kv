#!/usr/bin/env bash
set -euo pipefail

PHASE_NAME=""
REPORT_DIR=""
REPORT_ID=""
REPORT_FILE=""
LATEST_REPORT_LINK=""
REPORT_LOG_FILE=""
REPORT_STARTED_UTC=""
REPORT_STARTED_NS=""
REPORT_STATUS="ok"
REPORT_STEPS_FILE=""
REPORT_FINALIZED="0"

report_init() {
  local phase_name="$1"
  local root_dir="$2"

  PHASE_NAME="$phase_name"
  REPORT_DIR="$root_dir/artifacts/verify/$phase_name"
  mkdir -p "$REPORT_DIR"

  REPORT_ID="$(date -u +"%Y%m%dT%H%M%SZ")"
  REPORT_FILE="$REPORT_DIR/$REPORT_ID.json"
  LATEST_REPORT_LINK="$REPORT_DIR/latest.json"
  REPORT_LOG_FILE="$REPORT_DIR/$REPORT_ID.log"
  REPORT_STARTED_UTC="$(date -u +"%Y-%m-%dT%H:%M:%SZ")"
  REPORT_STARTED_NS="$(date +%s%N)"
  REPORT_STATUS="ok"
  REPORT_STEPS_FILE="$REPORT_DIR/.$REPORT_ID.steps.json"
  printf '[]\n' >"$REPORT_STEPS_FILE"
  REPORT_FINALIZED="0"
}

append_step_json() {
  local step_json_file="$1"
  local updated_steps_file="${REPORT_STEPS_FILE}.tmp"

  jq -c --slurpfile step "$step_json_file" '. + $step' \
    "$REPORT_STEPS_FILE" >"$updated_steps_file"
  mv "$updated_steps_file" "$REPORT_STEPS_FILE"
}

sum_test_metric() {
  local metric_label="$1"
  local output="$2"
  local matches

  matches="$(printf "%s\n" "$output" | grep -oE "[0-9]+ ${metric_label}" || true)"
  if [[ -z "$matches" ]]; then
    echo 0
    return
  fi

  printf "%s\n" "$matches" | awk '{ sum += $1 } END { print sum + 0 }'
}

run_step() {
  local step_name="$1"
  shift
  local command="$*"

  local started_ns ended_ns duration_ms
  started_ns="$(date +%s%N)"

  local tmp_output
  tmp_output="$(mktemp)"

  set +e
  if [[ "${ULTRAKV_VERIFY_LOW_IMPACT:-1}" == "1" ]] && command -v ionice >/dev/null 2>&1; then
    ionice -c 3 nice -n 19 bash -lc "$command" >"$tmp_output" 2>&1
  else
    bash -lc "$command" >"$tmp_output" 2>&1
  fi
  local step_exit=$?
  set -e

  ended_ns="$(date +%s%N)"
  duration_ms="$(((ended_ns - started_ns) / 1000000))"

  local output
  output="$(cat "$tmp_output")"

  printf "%s\n" "$output"
  {
    printf "===== STEP: %s =====\n" "$step_name"
    printf "COMMAND: %s\n" "$command"
    printf "EXIT_CODE: %s\n" "$step_exit"
    printf "DURATION_MS: %s\n" "$duration_ms"
    printf "%s\n\n" "$output"
  } >>"$REPORT_LOG_FILE"

  local output_lines
  output_lines="$(printf "%s" "$output" | awk 'END { print NR + 0 }')"

  local tests_passed tests_failed tests_ignored tests_measured tests_filtered
  tests_passed="$(sum_test_metric "passed" "$output")"
  tests_failed="$(sum_test_metric "failed" "$output")"
  tests_ignored="$(sum_test_metric "ignored" "$output")"
  tests_measured="$(sum_test_metric "measured" "$output")"
  tests_filtered="$(sum_test_metric "filtered out" "$output")"

  local step_json_file
  step_json_file="$(mktemp "$REPORT_DIR/.step.XXXXXX")"
  jq -cn \
      --arg step "$step_name" \
      --arg command "$command" \
      --rawfile output "$tmp_output" \
      --arg status "$( [[ $step_exit -eq 0 ]] && echo "ok" || echo "failed" )" \
      --argjson exit_code "$step_exit" \
      --argjson duration_ms "$duration_ms" \
      --argjson output_lines "$output_lines" \
      --argjson tests_passed "$tests_passed" \
      --argjson tests_failed "$tests_failed" \
      --argjson tests_ignored "$tests_ignored" \
      --argjson tests_measured "$tests_measured" \
      --argjson tests_filtered_out "$tests_filtered" \
      '{
        step: $step,
        command: $command,
        status: $status,
        exit_code: $exit_code,
        duration_ms: $duration_ms,
        metrics: {
          output_lines: $output_lines,
          tests_passed: $tests_passed,
          tests_failed: $tests_failed,
          tests_ignored: $tests_ignored,
          tests_measured: $tests_measured,
          tests_filtered_out: $tests_filtered_out
        },
        output: $output
      }' >"$step_json_file"

  append_step_json "$step_json_file"
  rm -f "$step_json_file" "$tmp_output"

  if [[ $step_exit -ne 0 ]]; then
    REPORT_STATUS="failed"
    return "$step_exit"
  fi
}

report_finalize() {
  local script_exit_code="$1"

  if [[ "$REPORT_FINALIZED" == "1" ]]; then
    return
  fi
  REPORT_FINALIZED="1"

  if [[ "$script_exit_code" -ne 0 ]]; then
    REPORT_STATUS="failed"
  fi

  local finished_ns total_duration_ms finished_utc scope_sha256
  finished_ns="$(date +%s%N)"
  total_duration_ms="$(((finished_ns - REPORT_STARTED_NS) / 1000000))"
  finished_utc="$(date -u +"%Y-%m-%dT%H:%M:%SZ")"
  scope_sha256="$(
    {
      find src tests benches scripts fuzz observability \
        -type f -print0 2>/dev/null
      printf '%s\0' Cargo.toml Cargo.lock .env.example
    } |
      sort -z |
      xargs -0 sha256sum |
      sha256sum |
      awk '{ print $1 }'
  )"

  local total_tests_passed total_tests_failed total_tests_ignored total_tests_measured total_tests_filtered
  total_tests_passed="$(jq '[.[] | .metrics.tests_passed] | add // 0' "$REPORT_STEPS_FILE")"
  total_tests_failed="$(jq '[.[] | .metrics.tests_failed] | add // 0' "$REPORT_STEPS_FILE")"
  total_tests_ignored="$(jq '[.[] | .metrics.tests_ignored] | add // 0' "$REPORT_STEPS_FILE")"
  total_tests_measured="$(jq '[.[] | .metrics.tests_measured] | add // 0' "$REPORT_STEPS_FILE")"
  total_tests_filtered="$(jq '[.[] | .metrics.tests_filtered_out] | add // 0' "$REPORT_STEPS_FILE")"

  jq -n \
    --arg phase "$PHASE_NAME" \
    --arg report_id "$REPORT_ID" \
    --arg status "$REPORT_STATUS" \
    --arg started_at_utc "$REPORT_STARTED_UTC" \
    --arg finished_at_utc "$finished_utc" \
    --arg log_file "$REPORT_LOG_FILE" \
    --arg scope_sha256 "$scope_sha256" \
    --arg kernel "$(uname -r)" \
    --arg rustc "$(rustc --version)" \
    --arg cpu_affinity "$(taskset -pc $$ 2>/dev/null | sed 's/.*: //' || echo unknown)" \
    --arg build_jobs "${CARGO_BUILD_JOBS:-unknown}" \
    --arg mutation_jobs "${CARGO_MUTANTS_JOBS:-unknown}" \
    --argjson total_duration_ms "$total_duration_ms" \
    --argjson tests_passed "$total_tests_passed" \
    --argjson tests_failed "$total_tests_failed" \
    --argjson tests_ignored "$total_tests_ignored" \
    --argjson tests_measured "$total_tests_measured" \
    --argjson tests_filtered_out "$total_tests_filtered" \
    --slurpfile steps "$REPORT_STEPS_FILE" \
    '{
      phase: $phase,
      report_id: $report_id,
      status: $status,
      started_at_utc: $started_at_utc,
      finished_at_utc: $finished_at_utc,
      total_duration_ms: $total_duration_ms,
      scope_sha256: $scope_sha256,
      environment: {
        kernel: $kernel,
        rustc: $rustc,
        cpu_affinity: $cpu_affinity,
        cargo_build_jobs: $build_jobs,
        mutation_jobs: $mutation_jobs
      },
      summary: {
        tests_passed: $tests_passed,
        tests_failed: $tests_failed,
        tests_ignored: $tests_ignored,
        tests_measured: $tests_measured,
        tests_filtered_out: $tests_filtered_out
      },
      log_file: $log_file,
      steps: $steps[0]
    }' >"$REPORT_FILE"

  cp "$REPORT_FILE" "$LATEST_REPORT_LINK"
  rm -f "$REPORT_STEPS_FILE"

  echo "[${PHASE_NAME}] reporte JSON: $REPORT_FILE"
  echo "[${PHASE_NAME}] reporte JSON latest: $LATEST_REPORT_LINK"
  echo "[${PHASE_NAME}] log: $REPORT_LOG_FILE"
}
