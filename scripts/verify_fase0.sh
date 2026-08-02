#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

source "$ROOT_DIR/scripts/lib/verify_report.sh"
report_init "fase0" "$ROOT_DIR"
trap 'exit_code=$?; report_finalize "$exit_code"' EXIT

run_step "[fase0] verificando estructura DDD + Clean" '
for path in \
  src/domain \
  src/application \
  src/infrastructure \
  src/interfaces \
  src/bootstrap \
  src/sdk \
  src/shared \
  roadmap/adr; do
  [[ -d "$path" ]] || { echo "Falta directorio: $path"; exit 1; }
done

for file in \
  roadmap/adr/0001-layer-boundaries.md \
  roadmap/adr/0002-concurrent-cache.md \
  roadmap/adr/0003-native-transport-mvp.md \
  roadmap/adr/0004-bitcask-storage.md \
  roadmap/adr/0005-runtime-and-allocation.md; do
  [[ -f "$file" ]] || { echo "Falta ADR: $file"; exit 1; }
done

for file in \
  doc/test/fase0-testing-matrix.md \
  scripts/verify_fase0_testing.sh \
  tests/fase0_contract_snapshot.rs \
  tests/fase0_e2e.rs \
  tests/fase0_observability.rs \
  tests/fase0_property_integrity.rs \
  tests/fase0_replay_recovery.rs \
  fuzz/fuzz_targets/protocol_v1_decode.rs \
  deny.toml \
  .github/workflows/quality.yml; do
  [[ -f "$file" ]] || { echo "Falta activo de testing: $file"; exit 1; }
done
'

run_step "[fase0] verificando boundaries de capas" '
if rg -n \
  "crate::(application|infrastructure|interfaces|bootstrap|sdk|benchmark_framework)" \
  src/domain >/dev/null; then
  echo "Violacion: domain depende de capas externas"
  exit 1
fi

if rg -n \
  "crate::(infrastructure|interfaces|bootstrap|sdk|benchmark_framework)" \
  src/application >/dev/null; then
  echo "Violacion: application depende de adaptadores externos"
  exit 1
fi

if rg -n \
  "crate::(application|interfaces|bootstrap|sdk|benchmark_framework)" \
  src/infrastructure >/dev/null; then
  echo "Violacion: infrastructure depende de capas de entrada/composicion"
  exit 1
fi
'

run_step "[fase0] verificando runtime, allocator y configuracion" '
rg -n "^edition = \"2024\"$" Cargo.toml >/dev/null
rg -n "^mimalloc = " Cargo.toml >/dev/null
rg -n "global_allocator" src/main.rs >/dev/null
rg -n "MiMalloc" src/main.rs >/dev/null
rg -n "benchmark_framework::run_cli" src/main.rs >/dev/null

for var in \
  ULTRA_KV_BIND_ADDR \
  ULTRA_KV_DATA_DIR \
  ULTRA_KV_DATA_FILE \
  ULTRA_KV_SWEEP_INTERVAL_MS \
  ULTRA_KV_SWEEP_CHUNK_SIZE \
  ULTRA_KV_CACHE_MAX_ENTRIES \
  ULTRA_KV_CACHE_EVICTION_BATCH_SIZE \
  ULTRA_KV_CACHE_EVICTION_SAMPLE_SIZE \
  ULTRA_KV_CACHE_PROMOTION_READ_THRESHOLD \
  ULTRA_KV_SEGMENT_MAX_BYTES \
  ULTRA_KV_COMPACTION_MIN_STALE_RATIO \
  ULTRA_KV_COMPACTION_MIN_STALE_BYTES \
  ULTRA_KV_WAL_SYNC_EVERY_N_WRITES \
  ULTRA_KV_WAL_SYNC_MAX_INTERVAL_MS \
  RUST_LOG; do
  rg -n "^${var}=" .env.example >/dev/null || {
    echo "Variable ausente en .env.example: $var"
    exit 1
  }
  rg -n "\"${var}\"" src/bootstrap/config.rs >/dev/null || {
    echo "Variable no validada por ServerConfig: $var"
    exit 1
  }
done
'

run_step "[fase0] verificando memoria, atomics e higiene" '
./scripts/check_secrets.sh

if rg -n "Ordering::SeqCst" src tests benches -g "*.rs" >/dev/null; then
  echo "Violacion: Ordering::SeqCst sin justificacion"
  exit 1
fi

rg -n "#\\[repr\\(align\\(64\\)\\)\\]" src/shared/atomic.rs >/dev/null || {
  echo "Falta alineacion de cache line en contador compartido"
  exit 1
}
rg -n "// ORDEN:" src/shared/atomic.rs >/dev/null || {
  echo "Falta razonamiento de ordering atomico"
  exit 1
}
rg -n "#\\[repr\\(align\\(64\\)\\)\\]" \
  src/application/use_cases/kv_use_case.rs >/dev/null || {
  echo "Falta alineacion del mapa de promociones"
  exit 1
}

if rg -n "TODO|FIXME|Omitted for brevity|for now" \
  src tests benches -g "*.rs" >/dev/null; then
  echo "Violacion: placeholders detectados";
  exit 1;
fi

if rg -n "println!|eprintln!" \
  src/main.rs src/application src/domain src/infrastructure src/interfaces \
  src/bootstrap src/sdk src/shared -g "*.rs" >/dev/null; then
  echo "Violacion: print debugging en runtime"
  exit 1
fi

if rg -n "std::thread::sleep|tokio::time::sleep" tests -g "*.rs" |
  rg -v "^tests/fase2_storage_hardening.rs:493:" >/dev/null; then
  echo "Violacion: tests sincronizados mediante sleep real"
  exit 1
fi
'

run_step "[fase0] verificando cierre documental" '
rg -n "^Estado: (IMPLEMENTADA, NO RECERTIFICADA|IMPLEMENTADA Y CERRADA)" \
  roadmap/fase_0_cierre.md >/dev/null
rg -n "Cumplimiento aplicable de .reglas.md." \
  roadmap/fase_0_cierre.md >/dev/null
rg -n "artifacts/verify/fase0/latest.json" \
  roadmap/fase_0_cierre.md roadmap/roadmap_01.md >/dev/null
rg -n "0 - Arquitectura.*IMPLEMENTADA" roadmap/roadmap_01.md >/dev/null

for adr in \
  0001-layer-boundaries.md \
  0002-concurrent-cache.md \
  0003-native-transport-mvp.md \
  0004-bitcask-storage.md \
  0005-runtime-and-allocation.md; do
  rg -n "$adr" roadmap/fase_0_cierre.md >/dev/null || {
    echo "ADR no enlazado desde el cierre: $adr"
    exit 1
  }
done
'

run_step "[fase0] cargo fmt" 'cargo fmt --check'
run_step "[fase0] cargo check" 'cargo check --workspace --all-targets'
run_step "[fase0] cargo test" 'cargo test --workspace'
run_step "[fase0] Loom" \
  'cargo test --features loom-tests --lib shared::atomic::tests::concurrent_counter_and_max_are_monotonic_for_all_interleavings -- --exact'
run_step "[fase0] seguridad de dependencias" \
  'cargo deny check advisories licenses bans sources'
run_step "[fase0] clippy estricto" \
  'cargo clippy --workspace --all-targets --all-features -- -D warnings'
run_step "[fase0] APIs de produccion sin unwrap/expect" \
  'cargo clippy --workspace --lib --bins --all-features -- -D warnings -D clippy::unwrap_used -D clippy::expect_used'

echo "[fase0] OK"
