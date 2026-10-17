#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export ROOT_DIR
cd "$ROOT_DIR"

source "$ROOT_DIR/scripts/lib/verify_resources.sh"
verify_resources_apply "$@"

mode="${1:-build}"
case "$mode" in
  build)
    cargo +nightly fuzz build phase4d_observability
    ;;
  run)
    duration="${FUZZ_SECONDS:-10}"
    cargo +nightly fuzz run phase4d_observability -- "-max_total_time=${duration}"
    ;;
  *)
    echo "usage: $0 [build|run]" >&2
    exit 2
    ;;
esac
