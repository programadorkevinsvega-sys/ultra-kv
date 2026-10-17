#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export ROOT_DIR
cd "$ROOT_DIR"

source "$ROOT_DIR/scripts/lib/verify_resources.sh"
verify_resources_apply "$@"
source "$ROOT_DIR/scripts/lib/verify_report.sh"
report_init "mi0-independent-engines" "$ROOT_DIR"
trap 'exit_code=$?; report_finalize "$exit_code"' EXIT

run_step "[mi0] architecture inventory" '
for file in \
  roadmap/motores_independientes_sdk_unificado.md \
  roadmap/adr/0011-independent-engines-and-unified-sdk.md \
  doc/architecture/independent-engines-baseline.md \
  doc/test/independent-engines-sdk-gateway-matrix.md \
  roadmap/adr/0008-multiple-runtime-engines.md \
  roadmap/adr/0009-common-engine-contract-and-bitcask-prototype.md; do
  [[ -f "$file" ]] || { echo "missing MI.0 artifact: $file"; exit 1; }
done
'

run_step "[mi0] architectural invariants" '
rg -q "No existirá .*MultiTierEngine" roadmap/motores_independientes_sdk_unificado.md
rg -q "UnifiedGateway.*no es un motor" roadmap/motores_independientes_sdk_unificado.md
rg -q "no implicit fallback" roadmap/adr/0011-independent-engines-and-unified-sdk.md
rg -q "kv\\.hot" roadmap/adr/0011-independent-engines-and-unified-sdk.md
for target in HOT WARM COLD PERSISTENT; do
  rg -q "$target" roadmap/adr/0011-independent-engines-and-unified-sdk.md
done
'

run_step "[mi0] competitive report integrity" '
for report in \
  reports/ultrakv_ram_ultrakv_ram_shared_nothing_redis_memory_valkey_dragonfly_dataset_16384_get/1785390253438/report.json \
  reports/ultrakv_ram_ultrakv_ram_shared_nothing_redis_memory_valkey_dragonfly_dataset_16384_put/1785384387797/report.json \
  reports/ultrakv_ram_ultrakv_ram_shared_nothing_redis_memory_valkey_dragonfly_dataset_16384_mixed/1785385228810/report.json \
  reports/ultrakv_ram_ultrakv_ram_shared_nothing_redis_memory_valkey_dragonfly_dataset_4750000_get/1785455164716/report.json; do
  jq -e "
    (.runs | length) > 0 and
    ([.runs[].failed_ops] | add) == 0 and
    (.config.datasets | length) == 1 and
    (.config.value_sizes | length) == 1
  " "$report" >/dev/null
done
jq -e "
  .schema_version == 8 and
  (.methodology.correctness_validation | contains(\"byte-for-byte\")) and
  (.config.datasets == [4750000])
" \
  reports/ultrakv_ram_ultrakv_ram_shared_nothing_redis_memory_valkey_dragonfly_dataset_4750000_get/1785455164716/report.json \
  >/dev/null
'

run_step "[mi0] disk prototype report integrity" '
for report in \
  reports/disk_vs_bitcask_smoke_get/1785396248347/report.json \
  reports/disk_vs_bitcask_smoke_put/1785395739541/report.json \
  reports/disk_vs_bitcask_smoke_mixed/1785396652533/report.json; do
  jq -e "
    .schema_version == 7 and
    (.config.repeats == 3) and
    ([.runs[].failed_ops] | add) == 0
  " "$report" >/dev/null
done
'

run_step "[mi0] focused historical evidence" '
jq -e ".status == \"ok\"" artifacts/verify/shared-nothing-engine/latest.json >/dev/null
jq -e ".status == \"ok\"" artifacts/verify/pre5-coverage/latest.json >/dev/null
'

echo "[mi0] OK"
