#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export ROOT_DIR
cd "$ROOT_DIR"

source "$ROOT_DIR/scripts/lib/verify_report.sh"
report_init "fase4a" "$ROOT_DIR"
trap 'exit_code=$?; report_finalize "$exit_code"' EXIT

run_step "[fase4a] contratos declarativos" '
for symbol in \
  StoragePolicyDecision \
  WritePath \
  Acknowledgement \
  PromotionPolicy \
  EvictionPolicy \
  DeletePolicy; do
  rg -n "$symbol" src/domain/entities/policy.rs >/dev/null
done
rg -n "fn decision_for|fn validate" src/domain/services/storage_policy.rs >/dev/null
'

run_step "[fase4a] consumo desde aplicacion" '
rg -n "decision_for\\(record.class\\)|decision_for\\(class\\).promotion" \
  src/application/use_cases/kv_use_case.rs >/dev/null
if rg -n "match self\\.policy\\.placement_for" \
  src/application/use_cases/kv_use_case.rs >/dev/null; then
  echo "KvUseCase aun decide semantica por StoragePlacement"
  exit 1
fi
'

run_step "[fase4a] formato" 'cargo fmt --check'
run_step "[fase4a] check workspace" 'cargo check --workspace --all-targets'
run_step "[fase4a] suite completa" 'cargo test --workspace'
run_step "[fase4a] pruebas focalizadas" 'cargo test --test fase4a_policy_contract'
run_step "[fase4a] clippy estricto" \
  'cargo clippy --workspace --all-targets --all-features -- -D warnings'
run_step "[fase4a] dependencias y licencias" \
  'cargo deny check advisories licenses bans sources'

echo "[fase4a] OK"

