#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MODE="${1:-full}"

source "$ROOT_DIR/scripts/lib/verify_resources.sh"
verify_resources_apply "$@"

case "$MODE" in
  quick|full) ;;
  *)
    echo "usage: $0 [quick|full]" >&2
    exit 2
    ;;
esac

command -v cargo-llvm-cov >/dev/null 2>&1 || {
  echo "cargo-llvm-cov is required: cargo install cargo-llvm-cov --locked" >&2
  exit 2
}
command -v jq >/dev/null 2>&1 || {
  echo "jq is required to validate coverage JSON" >&2
  exit 2
}

REPORT_DIR="$ROOT_DIR/artifacts/verify/pre5-coverage"
REPORT_ID="$(date -u +"%Y%m%dT%H%M%SZ")"
RAW_REPORT="$REPORT_DIR/$REPORT_ID.llvm-cov.json"
REPORT_FILE="$REPORT_DIR/$REPORT_ID.json"
LATEST_REPORT="$REPORT_DIR/latest.json"
COMMAND_LOG="$REPORT_DIR/$REPORT_ID.log"
mkdir -p "$REPORT_DIR"

coverage_toolchain="$(
  printf '%s' \
    "${ULTRA_KV_COVERAGE_TOOLCHAIN:-$(verify_env_value ULTRA_KV_COVERAGE_TOOLCHAIN)}"
)"
coverage_toolchain="${coverage_toolchain:-nightly-2025-06-15}"
[[ "$coverage_toolchain" =~ ^[A-Za-z0-9._-]+$ ]] || {
  echo "ULTRA_KV_COVERAGE_TOOLCHAIN contains invalid characters" >&2
  exit 2
}

command -v rustup >/dev/null 2>&1 || {
  echo "rustup is required to select the coverage toolchain" >&2
  exit 2
}
rustc_verbose="$(rustup run "$coverage_toolchain" rustc -vV 2>/dev/null)" || {
  echo "coverage toolchain is not installed: $coverage_toolchain" >&2
  echo "install it with: rustup toolchain install $coverage_toolchain --profile minimal --component llvm-tools-preview" >&2
  exit 2
}
rustc_version="$(printf '%s\n' "$rustc_verbose" | sed -n '1p')"
llvm_version="$(
  printf '%s\n' "$rustc_verbose" | sed -n 's/^LLVM version: //p'
)"
llvm_major="${llvm_version%%.*}"
[[ "$llvm_major" =~ ^[0-9]+$ ]] || {
  echo "could not determine LLVM version for $coverage_toolchain" >&2
  exit 2
}

toolchain=("+$coverage_toolchain")
branch_args=()
if [[ "$MODE" == "full" ]]; then
  if [[ "$llvm_major" != "20" ]]; then
    echo "LLVM $llvm_major is not validated for UltraKV branch coverage; LLVM 21/22 crash while exporting instantiations" >&2
    echo "use ULTRA_KV_COVERAGE_TOOLCHAIN=nightly-2025-06-15 (LLVM 20.1.5)" >&2
    exit 2
  fi
  branch_args=(--branch)
fi
coverage_cli_version="$(cargo "${toolchain[@]}" llvm-cov --version)"
export LLVM_COV_FLAGS="${LLVM_COV_FLAGS:---num-threads=1}"
# LLVM 21/22 crash in getInstantiationGroups while exporting the Bitcask map.
export CARGO_INCREMENTAL=1
coverage_feature_scope="production-default"

started_at="$(date -u +"%Y-%m-%dT%H:%M:%SZ")"
started_ns="$(date +%s%N)"

set +e
cargo "${toolchain[@]}" llvm-cov \
  --workspace \
  --lib \
  --bins \
  --tests \
  --json \
  --output-path "$RAW_REPORT" \
  "${branch_args[@]}" \
  2>&1 | tee "$COMMAND_LOG"
coverage_exit=${PIPESTATUS[0]}
set -e

finished_ns="$(date +%s%N)"
duration_ms="$(((finished_ns - started_ns) / 1000000))"
finished_at="$(date -u +"%Y-%m-%dT%H:%M:%SZ")"

functions_count=0
functions_covered=0
lines_count=0
lines_covered=0
regions_count=0
regions_covered=0
raw_functions_count=0
raw_functions_covered=0
raw_lines_count=0
raw_lines_covered=0
raw_regions_count=0
raw_regions_covered=0
raw_branches_count=0
raw_branches_covered=0
branches_count=0
branches_covered=0
source_files_count=0
source_files_fully_covered=0
source_files_with_zero_lines=0
top_source_gaps='[]'
raw_report_valid=false

if [[ -s "$RAW_REPORT" ]] \
  && jq -e '.data[0].files and .data[0].totals' "$RAW_REPORT" >/dev/null 2>&1; then
  raw_report_valid=true
  raw_functions_count="$(jq '.data[0].totals.functions.count // 0' "$RAW_REPORT")"
  raw_functions_covered="$(jq '.data[0].totals.functions.covered // 0' "$RAW_REPORT")"
  raw_lines_count="$(jq '.data[0].totals.lines.count // 0' "$RAW_REPORT")"
  raw_lines_covered="$(jq '.data[0].totals.lines.covered // 0' "$RAW_REPORT")"
  raw_regions_count="$(jq '.data[0].totals.regions.count // 0' "$RAW_REPORT")"
  raw_regions_covered="$(jq '.data[0].totals.regions.covered // 0' "$RAW_REPORT")"
  raw_branches_count="$(jq '.data[0].totals.branches.count // 0' "$RAW_REPORT")"
  raw_branches_covered="$(jq '.data[0].totals.branches.covered // 0' "$RAW_REPORT")"
  functions_count="$(
    jq '[
      .data[0].files[]
      | select(.filename | contains("/src/"))
      | .summary.functions.count
    ] | add // 0' "$RAW_REPORT"
  )"
  functions_covered="$(
    jq '[
      .data[0].files[]
      | select(.filename | contains("/src/"))
      | .summary.functions.covered
    ] | add // 0' "$RAW_REPORT"
  )"
  lines_count="$(
    jq '[
      .data[0].files[]
      | select(.filename | contains("/src/"))
      | [
          .segments[]
          | select(.[3] == true and .[5] == false)
          | .[0]
        ]
      | unique
      | length
    ] | add // 0' "$RAW_REPORT"
  )"
  lines_covered="$(
    jq '[
      .data[0].files[]
      | select(.filename | contains("/src/"))
      | [
          .segments[]
          | select(.[2] > 0 and .[3] == true and .[5] == false)
          | .[0]
        ]
      | unique
      | length
    ] | add // 0' "$RAW_REPORT"
  )"
  regions_count="$(
    jq '[
      .data[0].files[]
      | select(.filename | contains("/src/"))
      | [
          .segments[]
          | select(.[3] == true and .[4] == true and .[5] == false)
        ]
      | length
    ] | add // 0' "$RAW_REPORT"
  )"
  regions_covered="$(
    jq '[
      .data[0].files[]
      | select(.filename | contains("/src/"))
      | [
          .segments[]
          | select(
              .[2] > 0
              and .[3] == true
              and .[4] == true
              and .[5] == false
            )
        ]
      | length
    ] | add // 0' "$RAW_REPORT"
  )"
  branches_count="$(
    jq '[
      .data[0].files[]
      | select(.filename | contains("/src/"))
      | .filename as $file
      | .branches[]
      | {
          file: $file,
          start_line: .[0],
          start_column: .[1],
          end_line: .[2],
          end_column: .[3]
        }
    ]
    | unique_by([
        .file,
        .start_line,
        .start_column,
        .end_line,
        .end_column
      ])
    | length * 2' "$RAW_REPORT"
  )"
  branches_covered="$(
    jq '[
      .data[0].files[]
      | select(.filename | contains("/src/"))
      | .filename as $file
      | .branches[]
      | {
          file: $file,
          start_line: .[0],
          start_column: .[1],
          end_line: .[2],
          end_column: .[3],
          true_count: .[4],
          false_count: .[5]
        }
    ]
    | group_by([
        .file,
        .start_line,
        .start_column,
        .end_line,
        .end_column
      ])
    | map({
        true_count: (map(.true_count) | add),
        false_count: (map(.false_count) | add)
      })
    | map(
        (if .true_count > 0 then 1 else 0 end)
        + (if .false_count > 0 then 1 else 0 end)
      )
    | add // 0' "$RAW_REPORT"
  )"
  source_files_count="$(
    jq '[.data[0].files[] | select(.filename | contains("/src/"))] | length' \
      "$RAW_REPORT"
  )"
  source_files_fully_covered="$(
    jq '[
      .data[0].files[]
      | select(.filename | contains("/src/"))
      | select(
          .summary.functions.percent == 100
          and (
            [
              .segments[]
              | select(.[3] == true and .[5] == false)
              | .[0]
            ]
            | unique
            | length
          ) == (
            [
              .segments[]
              | select(.[2] > 0 and .[3] == true and .[5] == false)
              | .[0]
            ]
            | unique
            | length
          )
          and (
            [
              .segments[]
              | select(.[3] == true and .[4] == true and .[5] == false)
            ]
            | length
          ) == (
            [
              .segments[]
              | select(
                  .[2] > 0
                  and .[3] == true
                  and .[4] == true
                  and .[5] == false
                )
            ]
            | length
          )
        )
    ] | length' "$RAW_REPORT"
  )"
  source_files_with_zero_lines="$(
    jq '[
      .data[0].files[]
      | select(.filename | contains("/src/"))
      | select(.summary.lines.covered == 0)
    ] | length' "$RAW_REPORT"
  )"
  top_source_gaps="$(
    jq -c '[
      .data[0].files[]
      | select(.filename | contains("/src/"))
      | {
          file: (.filename | split("/redis/")[-1]),
          uncovered_functions:
            (.summary.functions.count - .summary.functions.covered),
          uncovered_lines: (
            (
              [
                .segments[]
                | select(.[3] == true and .[5] == false)
                | .[0]
              ]
              | unique
              | length
            ) - (
              [
                .segments[]
                | select(.[2] > 0 and .[3] == true and .[5] == false)
                | .[0]
              ]
              | unique
              | length
            )
          ),
          uncovered_regions: (
            (
              [
                .segments[]
                | select(.[3] == true and .[4] == true and .[5] == false)
              ]
              | length
            ) - (
              [
                .segments[]
                | select(
                    .[2] > 0
                    and .[3] == true
                    and .[4] == true
                    and .[5] == false
                  )
              ]
              | length
            )
          ),
          uncovered_branches: (
            [
              .branches[]
              | {
                  start_line: .[0],
                  start_column: .[1],
                  end_line: .[2],
                  end_column: .[3],
                  true_count: .[4],
                  false_count: .[5]
                }
            ]
            | group_by([
                .start_line,
                .start_column,
                .end_line,
                .end_column
              ])
            | map({
                true_count: (map(.true_count) | add),
                false_count: (map(.false_count) | add)
              })
            | map(
                (if .true_count == 0 then 1 else 0 end)
                + (if .false_count == 0 then 1 else 0 end)
              )
            | add // 0
          )
        }
      | select(
          .uncovered_functions > 0
          or .uncovered_lines > 0
          or .uncovered_regions > 0
          or .uncovered_branches > 0
        )
    ] | sort_by(
      -.uncovered_branches,
      -.uncovered_lines,
      -.uncovered_regions
    )[:20]' "$RAW_REPORT"
  )"
fi

status="ok"
failure_reason=""
if ((coverage_exit != 0)); then
  status="failed"
  if grep -Eq 'signal: 11 \(SIGSEGV\)|getInstantiationGroups' "$COMMAND_LOG"; then
    failure_reason="llvm_cov_export_sigsegv"
  else
    failure_reason="coverage_command_failed"
  fi
elif [[ "$raw_report_valid" != "true" ]]; then
  status="failed"
  failure_reason="coverage_report_missing_or_invalid"
fi
if ((functions_count != functions_covered)) \
  || ((lines_count != lines_covered)) \
  || ((regions_count != regions_covered)) \
  || ((source_files_count != source_files_fully_covered)); then
  status="failed"
  failure_reason="${failure_reason:-structural_coverage_below_threshold}"
fi
if [[ "$MODE" == "full" ]] && {
  ((branches_count == 0)) || ((branches_count != branches_covered))
}; then
  status="failed"
  failure_reason="${failure_reason:-branch_coverage_below_threshold}"
fi

jq -n \
  --arg phase "pre5-coverage" \
  --arg report_id "$REPORT_ID" \
  --arg status "$status" \
  --arg failure_reason "$failure_reason" \
  --arg mode "$MODE" \
  --arg started_at_utc "$started_at" \
  --arg finished_at_utc "$finished_at" \
  --arg raw_report "$RAW_REPORT" \
  --arg command_log "$COMMAND_LOG" \
  --arg coverage_toolchain "$coverage_toolchain" \
  --arg rustc "$rustc_version" \
  --arg llvm "$llvm_version" \
  --arg cargo_llvm_cov "$coverage_cli_version" \
  --arg llvm_cov_flags "$LLVM_COV_FLAGS" \
  --arg cargo_incremental "$CARGO_INCREMENTAL" \
  --arg feature_scope "$coverage_feature_scope" \
  --arg kernel "$(uname -r)" \
  --argjson raw_report_valid "$raw_report_valid" \
  --argjson exit_code "$coverage_exit" \
  --argjson duration_ms "$duration_ms" \
  --argjson functions_count "$functions_count" \
  --argjson functions_covered "$functions_covered" \
  --argjson lines_count "$lines_count" \
  --argjson lines_covered "$lines_covered" \
  --argjson regions_count "$regions_count" \
  --argjson regions_covered "$regions_covered" \
  --argjson raw_functions_count "$raw_functions_count" \
  --argjson raw_functions_covered "$raw_functions_covered" \
  --argjson raw_lines_count "$raw_lines_count" \
  --argjson raw_lines_covered "$raw_lines_covered" \
  --argjson raw_regions_count "$raw_regions_count" \
  --argjson raw_regions_covered "$raw_regions_covered" \
  --argjson raw_branches_count "$raw_branches_count" \
  --argjson raw_branches_covered "$raw_branches_covered" \
  --argjson branches_count "$branches_count" \
  --argjson branches_covered "$branches_covered" \
  --argjson source_files_count "$source_files_count" \
  --argjson source_files_fully_covered "$source_files_fully_covered" \
  --argjson source_files_with_zero_lines "$source_files_with_zero_lines" \
  --argjson top_source_gaps "$top_source_gaps" \
  '{
    phase: $phase,
    report_id: $report_id,
    status: $status,
    failure_reason:
      (if $failure_reason == "" then null else $failure_reason end),
    mode: $mode,
    started_at_utc: $started_at_utc,
    finished_at_utc: $finished_at_utc,
    duration_ms: $duration_ms,
    environment: {
      coverage_toolchain: $coverage_toolchain,
      rustc: $rustc,
      llvm: $llvm,
      cargo_llvm_cov: $cargo_llvm_cov,
      llvm_cov_flags: $llvm_cov_flags,
      cargo_incremental: $cargo_incremental,
      kernel: $kernel
    },
    command_exit_code: $exit_code,
    raw_report_valid: $raw_report_valid,
    normalization: {
      scope: "canonical production source locations under src/",
      rationale:
        "merge duplicate Rust monomorphizations emitted into unit, binary, and integration test crates",
      branches:
        "each canonical condition contributes true and false outcomes after execution counts are merged by source coordinate"
    },
    feature_scope: {
      covered: $feature_scope,
      excluded_test_features: ["loom-tests"],
      excluded_test_features_gate:
        "phase deep gates execute the dedicated Loom model tests"
    },
    thresholds: {
      functions_percent: 100,
      lines_percent: 100,
      file_lines_percent: 100,
      regions_percent: 100,
      branches_percent: 100
    },
    totals: {
      functions: {count: $functions_count, covered: $functions_covered},
      lines: {count: $lines_count, covered: $lines_covered},
      regions: {count: $regions_count, covered: $regions_covered},
      branches: {count: $branches_count, covered: $branches_covered}
    },
    raw_llvm_totals: {
      functions: {count: $raw_functions_count, covered: $raw_functions_covered},
      lines: {count: $raw_lines_count, covered: $raw_lines_covered},
      regions: {count: $raw_regions_count, covered: $raw_regions_covered},
      branches: {count: $raw_branches_count, covered: $raw_branches_covered}
    },
    source_files: {
      count: $source_files_count,
      fully_covered: $source_files_fully_covered,
      with_zero_covered_lines: $source_files_with_zero_lines,
      top_gaps: $top_source_gaps
    },
    raw_report: $raw_report,
    command_log: $command_log
  }' >"$REPORT_FILE"

cp "$REPORT_FILE" "$LATEST_REPORT"
echo "coverage evidence: $REPORT_FILE"

if [[ "$status" != "ok" ]]; then
  exit 1
fi
