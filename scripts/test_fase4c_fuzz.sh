#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-1}"

mode="${1:-build}"
case "$mode" in
  build)
    ionice -c 3 nice -n 19 cargo +nightly fuzz build phase4c_stateful
    ;;
  run)
    duration="${FUZZ_SECONDS:-60}"
    ionice -c 3 nice -n 19 cargo +nightly fuzz run phase4c_stateful -- "-max_total_time=${duration}"
    ;;
  *)
    echo "usage: $0 [build|run]" >&2
    exit 2
    ;;
esac
