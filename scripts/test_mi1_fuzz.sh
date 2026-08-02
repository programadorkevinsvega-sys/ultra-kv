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
    cargo +nightly fuzz build protocol_v1_decode
    ;;
  run)
    duration="${FUZZ_SECONDS:-60}"
    [[ "$duration" =~ ^[1-9][0-9]*$ ]] || {
      echo "FUZZ_SECONDS must be a positive integer" >&2
      exit 2
    }
    ionice -c 3 nice -n 19 \
      cargo +nightly fuzz run protocol_v1_decode -- "-max_total_time=${duration}"
    ;;
  *)
    echo "usage: $0 [build|run]" >&2
    exit 2
    ;;
esac
