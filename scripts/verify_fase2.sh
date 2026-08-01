#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export ROOT_DIR
cd "$ROOT_DIR"

source "$ROOT_DIR/scripts/lib/verify_report.sh"
report_init "fase2" "$ROOT_DIR"
trap 'exit_code=$?; report_finalize "$exit_code"' EXIT

run_step "[fase2] contrato durable y lifecycle" '
rg -n "WriteDurability|set_durable|delete_durable|async fn sync" \
  src/domain/ports/disk_repository.rs >/dev/null
rg -n "StoragePlacement::Durable|set_durable|sync_disk" \
  src/application/use_cases/kv_use_case.rs >/dev/null
rg -n "wal_flusher|final_sync_result|background_shutdown" \
  src/bootstrap/wiring.rs >/dev/null
'

run_step "[fase2] replay acotado y recovery" '
rg -n "validate_record_lengths|recovery_truncation_count|cleanup_stale_temp_files" \
  src/infrastructure/disk/bitcask_disk_repository.rs >/dev/null
rg -n "replay_rejects_oversized_lengths|durable_ack_survives_sigkill|failed_rotation" \
  tests/fase2_storage_hardening.rs >/dev/null
'

run_step "[fase2] protocolo de directorio y compaction observable" '
rg -n "sync_directory|rename\\(&temp_path|compaction_failure_count" \
  src/infrastructure/disk/bitcask_disk_repository.rs >/dev/null
'

run_step "[fase2] higiene estricta" '
if rg -n "TODO|FIXME|placeholder|dummy|mock|stub|for now|Omitted for brevity" \
  src tests benches >/dev/null; then
  echo "Violacion: placeholders/stubs/mocks detectados"
  exit 1
fi
if rg -n "Ordering::SeqCst" src >/dev/null; then
  echo "Violacion: SeqCst no justificado"
  exit 1
fi
'

run_step "[fase2] configuracion y montaje NVMe" '
for var in \
  ULTRA_KV_DATA_DIR \
  ULTRA_KV_DATA_FILE \
  ULTRA_KV_MAX_KEY_BYTES \
  ULTRA_KV_MAX_VALUE_BYTES \
  ULTRA_KV_SEGMENT_MAX_BYTES \
  ULTRA_KV_COMPACTION_MIN_STALE_RATIO \
  ULTRA_KV_COMPACTION_MIN_STALE_BYTES \
  ULTRA_KV_WAL_SYNC_EVERY_N_WRITES \
  ULTRA_KV_WAL_SYNC_MAX_INTERVAL_MS; do
  grep -q "^${var}=" .env || { echo "Falta ${var} en .env"; exit 1; }
  grep -q "^${var}=" .env.example || { echo "Falta ${var} en .env.example"; exit 1; }
done
data_dir="$(sed -n "s/^ULTRA_KV_DATA_DIR=//p" .env | tail -n1)"
[[ -d "$data_dir" ]] || { echo "No existe ULTRA_KV_DATA_DIR=$data_dir"; exit 1; }
findmnt -T "$data_dir" -n -o SOURCE,FSTYPE,OPTIONS
'

run_step "[fase2] formato" 'cargo fmt --check'
run_step "[fase2] check workspace" 'cargo check --workspace --all-targets'
run_step "[fase2] suite completa" 'cargo test --workspace'
run_step "[fase2] pruebas focalizadas" \
  'cargo test --test fase2_storage_hardening -- --test-threads=1'
run_step "[fase2] clippy estricto" \
  'cargo clippy --workspace --all-targets --all-features -- -D warnings'
run_step "[fase2] dependencias y licencias" \
  'cargo deny check advisories licenses bans sources'

echo "[fase2] OK"
