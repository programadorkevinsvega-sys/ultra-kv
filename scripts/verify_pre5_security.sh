#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MODE="${1:-quick}"
cd "$ROOT_DIR"

case "$MODE" in
  quick|full) ;;
  *)
    echo "usage: $0 [quick|full]" >&2
    exit 2
    ;;
esac

source "$ROOT_DIR/scripts/lib/verify_resources.sh"
verify_resources_apply "$@"
source "$ROOT_DIR/scripts/lib/verify_report.sh"
report_init "pre5-security" "$ROOT_DIR"
trap 'exit_code=$?; report_finalize "$exit_code"' EXIT

run_step "[pre5-security] policy and secret scan" \
  './scripts/check_secrets.sh'
run_step "[pre5-security] SAST" \
  'cargo clippy --workspace --all-targets --all-features -- -D warnings'
run_step "[pre5-security] dependency policy" \
  'cargo deny check advisories licenses bans sources'

if [[ "$MODE" == "full" ]]; then
  for command_name in cargo-audit cargo-geiger gitleaks; do
    command -v "$command_name" >/dev/null 2>&1 || {
      echo "$command_name is required for the full security gate" >&2
      exit 2
    }
  done
  run_step "[pre5-security] vulnerability audit" \
    'cargo audit --deny warnings'
  run_step "[pre5-security] unsafe inventory" \
    'cargo geiger --all-features'
  run_step "[pre5-security] repository secret scan" \
    'gitleaks detect --no-git --redact --config .gitleaks.toml --source .'
fi

echo "[pre5-security] $MODE OK"
