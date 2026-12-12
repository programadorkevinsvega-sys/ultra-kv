#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

mode="${1:-build}"
case "$mode" in
  build)
    cargo +nightly fuzz build --target x86_64-unknown-linux-gnu protocol_v2_decode
    ;;
  run)
    duration="${FUZZ_SECONDS:-60}"
    cargo +nightly fuzz run --target x86_64-unknown-linux-gnu protocol_v2_decode -- "-max_total_time=${duration}"
    ;;
  *)
    echo "usage: $0 [build|run]" >&2
    exit 2
    ;;
esac
