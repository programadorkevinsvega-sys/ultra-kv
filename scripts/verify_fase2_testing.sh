#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export ROOT_DIR
cd "$ROOT_DIR"

source "$ROOT_DIR/scripts/lib/verify_report.sh"
report_init "fase2-testing" "$ROOT_DIR"
trap 'exit_code=$?; report_finalize "$exit_code"' EXIT

mode="${1:-quick}"
if [[ "$mode" != "quick" && "$mode" != "full" ]]; then
  echo "usage: $0 [quick|full]" >&2
  exit 2
fi

run_step "[fase2-testing] inventario ejecutable" '
for file in \
  doc/test/fase2-testing-matrix.md \
  tests/fase2_storage_hardening.rs \
  tests/fase0_property_integrity.rs \
  tests/fase0_replay_recovery.rs \
  fuzz/fuzz_targets/bitcask_replay.rs \
  scripts/test_fase2_smoke.sh \
  scripts/test_fase2_fuzz.sh \
  scripts/test_fase2_mutation.sh \
  deny.toml; do
  [[ -f "$file" ]] || { echo "Falta evidencia: $file"; exit 1; }
done
'

run_step "[fase2-testing] durabilidad crash limites fallos concurrencia shutdown" \
  'cargo test --test fase2_storage_hardening -- --test-threads=1'
run_step "[fase2-testing] propiedades integridad replay y restore drill" \
  'cargo test --test fase0_property_integrity && cargo test --test fase0_replay_recovery'
run_step "[fase2-testing] pruebas unitarias Bitcask con filesystem nativo" \
  'cargo test --lib infrastructure::disk::bitcask_disk_repository::tests'
run_step "[fase2-testing] Miri sobre Bitcask con fronteras de filesystem y Direct I/O modeladas" \
  "printf '%s\\n' 'Miri modela fsync de directorio y /dev/full; el writer usa I/O posicional de archivos regulares en lugar de io_uring/O_DIRECT. El paso nativo previo ejecuta las mismas pruebas con las APIs del sistema.' && MIRIFLAGS='-Zmiri-disable-isolation' cargo +nightly miri test --lib infrastructure::disk::bitcask_disk_repository::tests"
run_step "[fase2-testing] SAST dependencias licencias fuentes" \
  'cargo clippy --workspace --all-targets --all-features -- -D warnings && cargo deny check advisories licenses bans sources'
run_step "[fase2-testing] fuzz de replay compilable" \
  '"$ROOT_DIR/scripts/test_fase2_fuzz.sh" build'
run_step "[fase2-testing] smoke durable recovery shutdown" \
  '"$ROOT_DIR/scripts/test_fase2_smoke.sh"'

if [[ "$mode" == "full" ]]; then
  run_step "[fase2-testing] fuzz dinamico de replay" \
    'FUZZ_SECONDS="${FUZZ_SECONDS:-10}" "$ROOT_DIR/scripts/test_fase2_fuzz.sh" run'
  run_step "[fase2-testing] mutation testing de invariantes Bitcask" \
    '"$ROOT_DIR/scripts/test_fase2_mutation.sh"'
  run_step "[fase2-testing] carga smoke con I/O real" \
    '"$ROOT_DIR/scripts/test_load_profiles.sh" smoke'
fi

echo "[fase2-testing] OK mode=$mode"
