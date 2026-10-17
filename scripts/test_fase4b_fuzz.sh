#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-2}"

mode="${1:-build}"
case "$mode" in
  build)
    nice -n 10 cargo +nightly fuzz build phase4b_cache_admission
    ;;
  run)
    duration="${FUZZ_SECONDS:-60}"
    nice -n 10 cargo +nightly fuzz run phase4b_cache_admission -- "-max_total_time=${duration}"
    ;;
  *)
    echo "usage: $0 [build|run]" >&2
    exit 2
    ;;
esac
