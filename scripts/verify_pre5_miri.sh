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
report_init "pre5-miri" "$ROOT_DIR"
trap 'exit_code=$?; report_finalize "$exit_code"' EXIT

rustup run nightly cargo miri --version >/dev/null 2>&1 || {
  echo "nightly Miri is required: rustup +nightly component add miri" >&2
  exit 2
}

run_step "[pre5-miri] aligned direct-I/O buffers and classifiers" \
  'MIRIFLAGS="-Zmiri-disable-isolation" cargo +nightly miri test --lib infrastructure::disk::direct_io::tests'

if [[ "$MODE" == "full" ]]; then
  run_step "[pre5-miri] protocol memory contracts" \
    'MIRIFLAGS="-Zmiri-disable-isolation" cargo +nightly miri test --lib infrastructure::protocol'
  run_step "[pre5-miri] cache memory contracts" \
    'MIRIFLAGS="-Zmiri-disable-isolation" cargo +nightly miri test --lib infrastructure::memory'
  run_step "[pre5-miri] fixed histograms" \
    'MIRIFLAGS="-Zmiri-disable-isolation" cargo +nightly miri test --lib shared::metrics::tests'
fi

echo "[pre5-miri] $MODE OK"
