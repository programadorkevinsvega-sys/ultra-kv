#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export ROOT_DIR
cd "$ROOT_DIR"

source "$ROOT_DIR/scripts/lib/verify_report.sh"
report_init "fase4a-testing" "$ROOT_DIR"
trap 'exit_code=$?; report_finalize "$exit_code"' EXIT

mode="${1:-quick}"
if [[ "$mode" != "quick" && "$mode" != "full" ]]; then
  echo "usage: $0 [quick|full]" >&2
  exit 2
fi

run_step "[fase4a-testing] inventario ejecutable" '
for file in \
  doc/test/fase4a-testing-matrix.md \
  tests/fase4a_policy_contract.rs \
  scripts/test_fase4a_mutation.sh; do
  [[ -f "$file" ]] || { echo "Falta evidencia: $file"; exit 1; }
done
'
run_step "[fase4a-testing] contratos y fallos" \
  'cargo test --test fase4a_policy_contract'
run_step "[fase4a-testing] Miri de decisiones" \
  "MIRIFLAGS='-Zmiri-disable-isolation' cargo +nightly miri test --test fase4a_policy_contract"
run_step "[fase4a-testing] SAST y SCA" \
  'cargo clippy --workspace --all-targets --all-features -- -D warnings && cargo deny check advisories licenses bans sources'

if [[ "$mode" == "full" ]]; then
  run_step "[fase4a-testing] mutation testing" \
    '"$ROOT_DIR/scripts/test_fase4a_mutation.sh"'
fi

echo "[fase4a-testing] OK mode=$mode"

