#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

scan_args=(
  --hidden
  --glob '!.git/**'
  --glob '!target/**'
  --glob '!artifacts/**'
  --glob '!reports/**'
  --glob '!data/**'
  --glob '!observability/runtime-logs/**'
)

high_confidence_secret_pattern='AKIA[0-9A-Z]{16}|gh[pousr]_[A-Za-z0-9]{36,}|AIza[0-9A-Za-z_-]{35}|-----BEGIN ([A-Z ]+ )?PRIVATE KEY-----'
if rg -n "${scan_args[@]}" "$high_confidence_secret_pattern" .; then
  echo "high-confidence credential material detected" >&2
  exit 1
fi

grep -qx '/.env' .gitignore || {
  echo ".env must remain ignored" >&2
  exit 1
}
grep -qx 'GRAFANA_ADMIN_PASSWORD=' .env.example || {
  echo ".env.example must not contain a Grafana password" >&2
  exit 1
}

for compose_file in docker-compose.benchmark.yml docker-compose.observability.yml; do
  rg -q 'GF_SECURITY_ADMIN_PASSWORD:.*\$\{GRAFANA_ADMIN_PASSWORD' "$compose_file" || {
    echo "$compose_file must source the Grafana password from the environment" >&2
    exit 1
  }
done

while IFS=: read -r source_file line_number _; do
  start_line=$((line_number > 4 ? line_number - 4 : 1))
  if ! sed -n "${start_line},${line_number}p" "$source_file" |
    rg -q '// SAFETY:'; then
    echo "unsafe without a nearby SAFETY proof: $source_file:$line_number" >&2
    exit 1
  fi
done < <(rg -n '\bunsafe (impl|\{)' src --glob '*.rs')

allowed_unsafe_files="$(
  printf '%s\n' \
    src/benchmark_framework/metrics/affinity.rs \
    src/benchmark_framework/metrics/perf.rs \
    src/bootstrap/telemetry.rs \
    src/infrastructure/disk/direct_io.rs \
    src/interfaces/tcp/server.rs \
    src/sdk/client.rs \
    src/shared/cpu.rs |
    sort
)"
actual_unsafe_files="$(
  rg -l '\bunsafe (fn|impl|\{)' src --glob '*.rs' | sort
)"
unexpected_unsafe_files="$(
  comm -23 \
    <(printf '%s\n' "$actual_unsafe_files") \
    <(printf '%s\n' "$allowed_unsafe_files")
)"
if [[ -n "$unexpected_unsafe_files" ]]; then
  printf 'unsafe found outside the symbol-owned file allowlist:\n%s\n' \
    "$unexpected_unsafe_files" >&2
  exit 1
fi

echo "secret and unsafe policy scan: ok"
