#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ARTIFACT_DIR="$ROOT_DIR/artifacts/verify/fase4c-mutation"
SCOPE_FILES=(
  "Cargo.toml"
  "Cargo.lock"
  "src/application/use_cases/kv_use_case.rs"
  "tests/fase4c_transitions.rs"
  "tests/fase4c_key_serialization.rs"
  "tests/fase4c_stateful.rs"
  "tests/fase4_1c_shutdown_recovery.rs"
)

usage() {
  echo "usage: $0 capture [outcomes.json] | verify <evidence.json>" >&2
  exit 2
}

scope_sha256() {
  (
    cd "$ROOT_DIR"
    sha256sum "${SCOPE_FILES[@]}" | sha256sum | awk '{print $1}'
  )
}

validate_summary() {
  local json_file="$1"
  jq -e '
    (.total_mutants | type == "number" and . > 0) and
    (.caught | type == "number" and . >= 0) and
    (.unviable | type == "number" and . >= 0) and
    (.missed == 0) and
    (.timeout == 0) and
    (.caught + .unviable == .total_mutants)
  ' "$json_file" >/dev/null
}

capture() {
  local outcomes_file="${1:-$ROOT_DIR/mutants.out/outcomes.json}"
  [[ -f "$outcomes_file" ]] || {
    echo "mutation outcomes not found: $outcomes_file" >&2
    exit 1
  }
  validate_summary "$outcomes_file"

  if rg -n "changed by cargo-mutants" "$ROOT_DIR/src" "$ROOT_DIR/tests" >/dev/null; then
    echo "cargo-mutants left a mutation marker in the source tree" >&2
    exit 1
  fi

  local report_id evidence_file scope_hash
  report_id="$(date -u +"%Y%m%dT%H%M%SZ")"
  evidence_file="$ARTIFACT_DIR/$report_id.json"
  scope_hash="$(scope_sha256)"
  mkdir -p "$ARTIFACT_DIR"

  jq -n \
    --arg report_id "$report_id" \
    --arg generated_at_utc "$(date -u +"%Y-%m-%dT%H:%M:%SZ")" \
    --arg scope_sha256 "$scope_hash" \
    --argjson scope_files "$(printf '%s\n' "${SCOPE_FILES[@]}" | jq -R . | jq -s .)" \
    --slurpfile outcomes "$outcomes_file" \
    '{
      phase: "fase4c-mutation",
      report_id: $report_id,
      status: "ok",
      generated_at_utc: $generated_at_utc,
      scope_sha256: $scope_sha256,
      scope_files: $scope_files,
      summary: {
        total_mutants: $outcomes[0].total_mutants,
        caught: $outcomes[0].caught,
        unviable: $outcomes[0].unviable,
        missed: $outcomes[0].missed,
        timeout: $outcomes[0].timeout
      },
      cargo_mutants_started_at: $outcomes[0].start_time,
      cargo_mutants_finished_at: $outcomes[0].end_time
    }' >"$evidence_file"

  cp "$evidence_file" "$ARTIFACT_DIR/latest.json"
  echo "[fase4c-mutation] evidencia: $evidence_file"
}

verify() {
  local evidence_file="${1:-}"
  [[ -n "$evidence_file" ]] || usage
  [[ -f "$evidence_file" ]] || {
    echo "mutation evidence not found: $evidence_file" >&2
    exit 1
  }

  jq -e '
    .phase == "fase4c-mutation" and
    .status == "ok" and
    (.summary.total_mutants | type == "number" and . > 0) and
    (.summary.caught | type == "number" and . >= 0) and
    (.summary.unviable | type == "number" and . >= 0) and
    (.summary.missed == 0) and
    (.summary.timeout == 0) and
    (.summary.caught + .summary.unviable == .summary.total_mutants)
  ' "$evidence_file" >/dev/null

  local expected_hash actual_hash
  expected_hash="$(jq -er '.scope_sha256' "$evidence_file")"
  actual_hash="$(scope_sha256)"
  [[ "$expected_hash" == "$actual_hash" ]] || {
    echo "mutation evidence does not match the current Fase 4.C scope" >&2
    exit 1
  }

  jq -r '
    "[fase4c-mutation] verified: \(.summary.total_mutants) mutants, " +
    "\(.summary.caught) caught, \(.summary.unviable) unviable, " +
    "\(.summary.missed) missed, \(.summary.timeout) timeout"
  ' "$evidence_file"
}

case "${1:-}" in
  capture)
    shift
    capture "${1:-}"
    ;;
  verify)
    shift
    verify "${1:-}"
    ;;
  *)
    usage
    ;;
esac
