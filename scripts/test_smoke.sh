#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

cargo test --test fase0_e2e smoke_ping_and_complete_kv_workflow_over_real_transport -- --exact
