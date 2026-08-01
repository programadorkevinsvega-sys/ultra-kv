#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MANIFEST="${ULTRA_KV_TRACEABILITY_MANIFEST:-$ROOT_DIR/observability/traceability.json}"

command -v jq >/dev/null 2>&1 || {
  echo "jq is required to validate traceability" >&2
  exit 2
}
command -v rg >/dev/null 2>&1 || {
  echo "rg is required to validate traceability" >&2
  exit 2
}
[[ -f "$MANIFEST" ]] || {
  echo "traceability manifest not found: $MANIFEST" >&2
  exit 2
}

jq -e '
  .schema_version == 1 and
  .scope == "pre5-recertification" and
  (.certification_status | IN("pending", "certified")) and
  (.entries | type == "array" and length > 0) and
  (.guide_controls | type == "array" and length == 29) and
  all(.entries[];
    (.id | type == "string" and length > 0) and
    (.phases | type == "array" and length > 0) and
    (.requirements | type == "array" and length > 0) and
    (.source_patterns | type == "array" and length > 0) and
    (.tests | type == "array" and length > 0) and
    (.telemetry | type == "array" and length > 0) and
    (.evidence | type == "array" and length > 0) and
    (.status | IN("pending", "certified"))
  ) and
  all(.guide_controls[];
    (.id | type == "string" and length > 0) and
    (.name | type == "string" and length > 0) and
    (.status | IN("pass", "fail", "na")) and
    (.reason | type == "string" and length > 0) and
    (.evidence | type == "array" and length > 0) and
    all(.evidence[]; type == "string" and length > 0)
  ) and
  ([.guide_controls[].id] | unique | length == 29)
' "$MANIFEST" >/dev/null

mapfile -t source_files < <(cd "$ROOT_DIR" && rg --files src -g '*.rs' | sort)
mapfile -t source_patterns < <(jq -r '.entries[].source_patterns[]' "$MANIFEST")

unmapped=()
for source_file in "${source_files[@]}"; do
  matched=0
  for pattern in "${source_patterns[@]}"; do
    if [[ "$source_file" =~ $pattern ]]; then
      matched=1
      break
    fi
  done
  if [[ "$matched" == "0" ]]; then
    unmapped+=("$source_file")
  fi
done

if ((${#unmapped[@]} > 0)); then
  printf 'production source without traceability: %s\n' "${unmapped[@]}" >&2
  exit 1
fi

empty_patterns=()
for pattern in "${source_patterns[@]}"; do
  matched=0
  for source_file in "${source_files[@]}"; do
    if [[ "$source_file" =~ $pattern ]]; then
      matched=1
      break
    fi
  done
  if [[ "$matched" == "0" ]]; then
    empty_patterns+=("$pattern")
  fi
done

if ((${#empty_patterns[@]} > 0)); then
  printf 'traceability pattern matches no production source: %s\n' \
    "${empty_patterns[@]}" >&2
  exit 1
fi

missing_tests=()
while IFS= read -r test_path; do
  [[ "$test_path" == N/A:* ]] && continue
  [[ -e "$ROOT_DIR/$test_path" ]] || missing_tests+=("$test_path")
done < <(jq -r '.entries[].tests[]' "$MANIFEST")

if ((${#missing_tests[@]} > 0)); then
  printf 'traceability test target does not exist: %s\n' "${missing_tests[@]}" >&2
  exit 1
fi

missing_control_evidence=()
while IFS= read -r evidence_path; do
  [[ -e "$ROOT_DIR/$evidence_path" ]] ||
    missing_control_evidence+=("$evidence_path")
done < <(jq -r '.guide_controls[].evidence[]' "$MANIFEST")

if ((${#missing_control_evidence[@]} > 0)); then
  printf 'guide control evidence does not exist: %s\n' \
    "${missing_control_evidence[@]}" >&2
  exit 1
fi

fail_controls="$(jq '[.guide_controls[] | select(.status == "fail")] | length' "$MANIFEST")"
pass_controls="$(jq '[.guide_controls[] | select(.status == "pass")] | length' "$MANIFEST")"
na_controls="$(jq '[.guide_controls[] | select(.status == "na")] | length' "$MANIFEST")"

echo "traceability schema: valid"
echo "production Rust files mapped: ${#source_files[@]}"
echo "guide controls failing: $fail_controls"
echo "guide controls passing: $pass_controls"
echo "guide controls N/A with reason: $na_controls"

if [[ "${ULTRA_KV_TRACEABILITY_REQUIRE_GREEN:-0}" == "1" ]] && ((fail_controls > 0)); then
  echo "traceability certification is not green" >&2
  exit 1
fi
