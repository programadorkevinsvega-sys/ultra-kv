#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

source "$ROOT_DIR/scripts/lib/verify_report.sh"
report_init "fase1" "$ROOT_DIR"
trap 'exit_code=$?; report_finalize "$exit_code"' EXIT

run_step "[fase1] componentes y evidencia obligatoria" '
for file in \
  src/infrastructure/memory/dashmap_cache_repository.rs \
  src/interfaces/tcp/server.rs \
  src/infrastructure/protocol/bincode_codec.rs \
  tests/fase1_tcp_hardening.rs \
  doc/test/fase1-testing-matrix.md; do
  [[ -f "$file" ]] || { echo "Falta componente: $file"; exit 1; }
done
'

run_step "[fase1] cache concurrente y atomicos alineados" '
rg -n "dashmap::DashMap" src/infrastructure/memory/dashmap_cache_repository.rs >/dev/null
rg -n "#\\[repr\\(align\\(64\\)\\)\\]" \
  src/infrastructure/memory/dashmap_cache_repository.rs \
  src/application/use_cases/kv_use_case.rs \
  src/shared/atomic.rs >/dev/null
rg -n "// ORDEN:" src/shared/atomic.rs >/dev/null
'

run_step "[fase1] protocolo binario borrowing y limites" '
rg -n "LengthDelimitedCodec" src/interfaces/tcp/server.rs src/sdk/client.rs >/dev/null
rg -n "pub fn decode<'\''buf" src/infrastructure/protocol/bincode_codec.rs >/dev/null
rg -n "BorrowedEngineRequest<'\''buf>|BorrowedEngineRequest<'\''_>" \
  src/interfaces/dto/engine_messages.rs src/interfaces/tcp/server.rs >/dev/null
rg -n "MAX_PROTOCOL_FRAME_BYTES|PROTOCOL_ENVELOPE_RESERVE_BYTES" \
  src/infrastructure/protocol/bincode_codec.rs >/dev/null
rg -n "validate_key|validate_value|validate_ttl" \
  src/application/use_cases/kv_use_case.rs >/dev/null
if rg -n "split\\(\" \"\\)|split_whitespace\\(" \
  src/interfaces src/infrastructure/protocol >/dev/null; then
  echo "Violacion: parser textual detectado en protocolo"
  exit 1
fi
'

run_step "[fase1] admision timeouts telemetria y graceful shutdown" '
rg -n "Semaphore|try_acquire_owned|max_connections" \
  src/interfaces/tcp/server.rs >/dev/null
rg -n "idle_timeout|io_timeout|shutdown_grace" \
  src/interfaces/tcp/server.rs >/dev/null
rg -n "CancellationToken|run_until|abort_all" \
  src/interfaces/tcp/server.rs src/application/use_cases/kv_use_case.rs >/dev/null
rg -n "tcp.connection|tcp.request|connection_id|request_id" \
  src/interfaces/tcp/server.rs >/dev/null
rg -n "shutdown_signal|SIGTERM|ctrl_c" src/main.rs >/dev/null
'

run_step "[fase1] higiene y seguridad estatica runtime" '
if rg -n "TODO|FIXME|placeholder|dummy|mock|stub|for now|Omitted for brevity" \
  src/main.rs src/application src/domain src/infrastructure src/interfaces \
  src/bootstrap src/sdk src/shared tests/fase1_tcp_hardening.rs >/dev/null; then
  echo "Violacion: placeholders o stubs detectados"
  exit 1
fi
if rg -n "println!|eprintln!|Ordering::SeqCst" \
  src/main.rs src/application src/domain src/infrastructure src/interfaces \
  src/bootstrap src/sdk src/shared tests/fase1_tcp_hardening.rs >/dev/null; then
  echo "Violacion: patron prohibido detectado"
  exit 1
fi
./scripts/check_secrets.sh
if rg -n "std::thread::sleep|tokio::time::sleep" \
  tests/fase1_tcp_hardening.rs >/dev/null; then
  echo "Violacion: test sincronizado mediante sleep fijo"
  exit 1
fi
'

run_step "[fase1] allocator y configuracion explicita" '
rg -n "#\\[global_allocator\\]" src/main.rs >/dev/null
rg -n "MiMalloc|Jemalloc" src/main.rs >/dev/null
for var in \
  ULTRA_KV_BIND_ADDR \
  ULTRA_KV_DATA_DIR \
  ULTRA_KV_DATA_FILE \
  ULTRA_KV_SWEEP_INTERVAL_MS \
  ULTRA_KV_SWEEP_CHUNK_SIZE \
  ULTRA_KV_MAX_KEY_BYTES \
  ULTRA_KV_MAX_VALUE_BYTES \
  ULTRA_KV_MAX_TTL_MS \
  ULTRA_KV_TCP_MAX_CONNECTIONS \
  ULTRA_KV_TCP_MAX_FRAME_BYTES \
  ULTRA_KV_TCP_IDLE_TIMEOUT_MS \
  ULTRA_KV_TCP_IO_TIMEOUT_MS \
  ULTRA_KV_SHUTDOWN_GRACE_MS \
  ULTRA_KV_CACHE_MAX_ENTRIES \
  RUST_LOG; do
  grep -q "^${var}=" .env || { echo "Falta ${var} en .env"; exit 1; }
  grep -q "^${var}=" .env.example || { echo "Falta ${var} en .env.example"; exit 1; }
done
'

run_step "[fase1] cierre documental verificable" '
rg -n "^Estado: (IMPLEMENTADA, NO RECERTIFICADA|IMPLEMENTADA Y CERRADA)" \
  roadmap/fase_1_cierre.md >/dev/null
rg -n "artifacts/verify/fase1/latest.json" \
  roadmap/fase_1_cierre.md roadmap/roadmap_01.md >/dev/null
rg -n "fase1-testing/latest.json" roadmap/fase_1_cierre.md >/dev/null
'

run_step "[fase1] cargo fmt" 'cargo fmt --all -- --check'
run_step "[fase1] cargo check" 'cargo check --workspace --all-targets'
run_step "[fase1] suite focalizada" 'cargo test --test fase1_tcp_hardening'
run_step "[fase1] workspace tests" 'cargo test --workspace'
run_step "[fase1] Loom" \
  'cargo test --features loom-tests --lib shared::atomic::tests::concurrent_counter_and_max_are_monotonic_for_all_interleavings -- --exact'
run_step "[fase1] seguridad de dependencias" \
  'cargo deny check advisories licenses bans sources'
run_step "[fase1] clippy estricto" \
  'cargo clippy --workspace --all-targets --all-features -- -D warnings'
run_step "[fase1] APIs de produccion sin unwrap/expect" \
  'cargo clippy --workspace --lib --bins --all-features -- -D warnings -D clippy::unwrap_used -D clippy::expect_used'

echo "[fase1] OK"
