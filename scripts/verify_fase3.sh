#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export ROOT_DIR
cd "$ROOT_DIR"

source "$ROOT_DIR/scripts/lib/verify_report.sh"
report_init "fase3" "$ROOT_DIR"
trap 'exit_code=$?; report_finalize "$exit_code"' EXIT

run_step "[fase3] contratos hibridos" '
rg -n "insert_if_absent|remove_if_record|eviction_candidate|live_keys" \
  src/domain/ports/cache_repository.rs >/dev/null
rg -n "contains_key_at|live_len|sweep_expired" \
  src/domain/ports/disk_repository.rs >/dev/null
'

run_step "[fase3] capacidad promotion TTL y stats logicos" '
rg -n "capacity_guard|duplicated_items|promotion_failures|eviction_failures|ttl_sweep_removals" \
  src/application/use_cases/kv_use_case.rs >/dev/null
rg -n "sync::Mutex as AsyncMutex|insert_if_absent|remove_if_record" \
  src/application/use_cases/kv_use_case.rs \
  src/infrastructure/memory/dashmap_cache_repository.rs >/dev/null
rg -n "hybrid_cache_entries|ScenarioKind::Eviction" \
  src/benchmark_framework/engines/mod.rs >/dev/null
rg -n "failed_ops == 0|engine_counters.evictions" \
  scripts/test_fase3_load.sh >/dev/null
'

run_step "[fase3] pruebas de correctitud y fallos" '
for test_name in \
  eviction_ram_to_disk_preserves_data \
  disk_to_ram_promotion_on_access_threshold \
  stats_count_unique_logical_items_across_ram_and_disk \
  ttl_sweep_removes_expired_ram_and_keydir_entries_without_counting_eviction \
  concurrent_reads_publish_a_single_promotion \
  eviction_disk_failure_preserves_cache_and_reports_failure \
  disk_write_failure_does_not_publish_or_discard_cache_state \
  failed_promotion_maintenance_rolls_back_cache_but_returns_disk_value \
  latency_percentiles_under_eviction_contention; do
  rg -n "$test_name" tests/hybrid_engine_phase3.rs >/dev/null
done
'

run_step "[fase3] higiene estricta" '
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

run_step "[fase3] configuracion y NVMe" '
for var in \
  ULTRA_KV_DATA_DIR \
  ULTRA_KV_BENCH_TMPDIR \
  ULTRA_KV_CACHE_MAX_ENTRIES \
  ULTRA_KV_CACHE_EVICTION_BATCH_SIZE \
  ULTRA_KV_CACHE_EVICTION_SAMPLE_SIZE \
  ULTRA_KV_CACHE_PROMOTION_READ_THRESHOLD; do
  grep -q "^${var}=" .env || { echo "Falta ${var} en .env"; exit 1; }
  grep -q "^${var}=" .env.example || { echo "Falta ${var} en .env.example"; exit 1; }
done
data_dir="$(sed -n "s/^ULTRA_KV_DATA_DIR=//p" .env | tail -n1)"
[[ -d "$data_dir" ]] || { echo "No existe ULTRA_KV_DATA_DIR=$data_dir"; exit 1; }
findmnt -T "$data_dir" -n -o SOURCE,FSTYPE,OPTIONS
'

run_step "[fase3] formato" 'cargo fmt --check'
run_step "[fase3] check workspace" 'cargo check --workspace --all-targets'
run_step "[fase3] suite completa" 'cargo test --workspace'
run_step "[fase3] pruebas focalizadas" \
  'cargo test --test hybrid_engine_phase3 -- --test-threads=1'
run_step "[fase3] clippy estricto" \
  'cargo clippy --workspace --all-targets --all-features -- -D warnings'
run_step "[fase3] dependencias y licencias" \
  'cargo deny check advisories licenses bans sources'

echo "[fase3] OK"
