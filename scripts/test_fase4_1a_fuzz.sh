#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

mode="${1:-build}"
case "$mode" in
  build)
    cargo +nightly fuzz build warm_write_contract
    ;;
  run)
    duration="${FUZZ_SECONDS:-60}"
    cargo +nightly fuzz run warm_write_contract -- "-max_total_time=${duration}"
    ;;
  *)
    echo "usage: $0 [build|run]" >&2
    exit 2
    ;;
esac

