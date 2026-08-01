#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

rustup component add miri --toolchain nightly
MIRIFLAGS="-Zmiri-disable-isolation" cargo +nightly miri test --lib \
  infrastructure::protocol
MIRIFLAGS="-Zmiri-disable-isolation" cargo +nightly miri test --lib \
  infrastructure::memory
