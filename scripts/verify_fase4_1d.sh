#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export ROOT_DIR
cd "$ROOT_DIR"

source "$ROOT_DIR/scripts/lib/verify_resources.sh"
verify_resources_apply "$@"
source "$ROOT_DIR/scripts/lib/verify_report.sh"
report_init "fase4_1d" "$ROOT_DIR"
trap 'exit_code=$?; report_finalize "$exit_code"' EXIT

run_step "[fase4.1d] arquitectura directa" '
for symbol in \
  DirectIoWriter \
  AlignedBufferPool \
  BitcaskWriteBackend \
  append_warm_batch_direct \
  register_sync_cancel \
  DirectIoMetricsSnapshot; do
  rg -n "$symbol" src >/dev/null
done
'
run_step "[fase4.1d] configuracion y reglas" '
for file in .env .env.example; do
  for variable in \
    ULTRA_KV_WARM_STORAGE_BACKEND \
    ULTRA_KV_IO_URING_QUEUE_DEPTH \
    ULTRA_KV_DIRECT_IO_ALIGNMENT \
    ULTRA_KV_DIRECT_IO_BUFFER_COUNT \
    ULTRA_KV_DIRECT_IO_BUFFER_BYTES \
    ULTRA_KV_IO_URING_EAGAIN_RETRIES \
    ULTRA_KV_DIRECT_IO_FALLBACK \
    ULTRA_KV_ALLOW_BUFFERED_STORAGE; do
    rg -q "^${variable}=" "$file" || { echo "Falta $variable en $file"; exit 1; }
  done
  rg -q "^ULTRA_KV_WARM_STORAGE_BACKEND=io_uring$" "$file"
  rg -q "^ULTRA_KV_DIRECT_IO_FALLBACK=deny$" "$file"
  rg -q "^ULTRA_KV_ALLOW_BUFFERED_STORAGE=false$" "$file"
done
rg -q "direct_io_cancellations" src/domain/ports/disk_repository.rs
if rg -n "println!|Ordering::SeqCst" \
  src/infrastructure/disk/direct_io.rs \
  src/infrastructure/disk/bitcask_disk_repository.rs \
  tests/fase4_1d_direct_io.rs >/dev/null; then
  echo "Se detecto una practica prohibida en 4.1.D"
  exit 1
fi
if rg -n "std::thread::sleep|tokio::time::sleep\\(" tests/fase4_1d_direct_io.rs >/dev/null; then
  echo "Los tests 4.1.D no pueden usar tiempo real"
  exit 1
fi
'
run_step "[fase4.1d] formato" 'cargo fmt --check'
run_step "[fase4.1d] check workspace" 'cargo check --workspace --all-targets'
run_step "[fase4.1d] suite completa" 'cargo test --workspace'
run_step "[fase4.1d] io_uring O_DIRECT focal" \
  'cargo test --test fase4_1d_direct_io --test allocation_hot_path'
run_step "[fase4.1d] clippy estricto" \
  'cargo clippy --workspace --all-targets --all-features -- -D warnings'
run_step "[fase4.1d] dependencias y licencias" \
  'cargo deny check advisories licenses bans sources'

echo "[fase4.1d] OK"
