#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export ROOT_DIR
cd "$ROOT_DIR"

source "$ROOT_DIR/scripts/lib/verify_resources.sh"
verify_resources_apply "$@"
source "$ROOT_DIR/scripts/lib/verify_report.sh"
report_init "fase4_1e" "$ROOT_DIR"
trap 'exit_code=$?; report_finalize "$exit_code"' EXIT

run_step "[fase4.1e] inventario de optimizacion" '
for file in \
  benches/warm_io_backend_bench.rs \
  src/bin/warm_io_soak.rs \
  scripts/run_fase4_1e_benchmark.sh \
  scripts/run_fase4_1e_soak.sh \
  doc/test/fase4_1e-testing-matrix.md; do
  [[ -f "$file" ]] || { echo "Falta evidencia: $file"; exit 1; }
done
'
run_step "[fase4.1e] formato" 'cargo fmt --check'
run_step "[fase4.1e] allocation gate" 'cargo test --test allocation_hot_path'
run_step "[fase4.1e] benchmark compilable" \
  'cargo bench --bench warm_io_backend_bench --no-run'
run_step "[fase4.1e] soak compilable" \
  'cargo build --release --bin warm_io_soak'
run_step "[fase4.1e] clippy estricto" \
  'cargo clippy --workspace --all-targets --all-features -- -D warnings'

echo "[fase4.1e] OK"
