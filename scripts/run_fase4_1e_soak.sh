#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export ROOT_DIR
cd "$ROOT_DIR"

source "$ROOT_DIR/scripts/lib/verify_resources.sh"
source "$ROOT_DIR/scripts/lib/capacity.sh"
verify_resources_apply "$@"

if [[ -z "${ULTRA_KV_BENCH_TMPDIR:-}" ]]; then
  ULTRA_KV_BENCH_TMPDIR="$(
    sed -n 's/^ULTRA_KV_BENCH_TMPDIR=//p' "$ROOT_DIR/.env" | tail -n 1
  )"
fi
[[ -n "$ULTRA_KV_BENCH_TMPDIR" ]] || {
  echo "ULTRA_KV_BENCH_TMPDIR is required" >&2
  exit 2
}

REPORT_ID="$(date -u +"%Y%m%dT%H%M%SZ")"
REPORT_DIR="$ROOT_DIR/reports/fase4_1e_soak/$REPORT_ID"
SOAK_ROOT="$ULTRA_KV_BENCH_TMPDIR/fase4_1e_soak_$REPORT_ID"
RAW_REPORT="$REPORT_DIR/soak.raw.json"
TIME_REPORT="$REPORT_DIR/process.time"
LOG_FILE="$REPORT_DIR/soak.log"
mkdir -p "$REPORT_DIR" "$SOAK_ROOT"
cleanup() {
  rm -rf -- "$SOAK_ROOT"
}
trap cleanup EXIT

mem_total_bytes="$(awk '/^MemTotal:/ { printf "%.0f\n", $2 * 1024 }' /proc/meminfo)"
extra_bytes="$(parse_byte_size "${ULTRA_KV_FASE4_1E_SOAK_EXTRA_BYTES:-1GiB}")" || {
  echo "ULTRA_KV_FASE4_1E_SOAK_EXTRA_BYTES must be a valid byte size" >&2
  exit 2
}
if [[ -n "${ULTRA_KV_FASE4_1E_SOAK_DATASET_BYTES:-}" ]]; then
  dataset_bytes="$(parse_byte_size "$ULTRA_KV_FASE4_1E_SOAK_DATASET_BYTES")" || {
    echo "ULTRA_KV_FASE4_1E_SOAK_DATASET_BYTES must be a valid byte size" >&2
    exit 2
  }
else
  dataset_bytes=$((mem_total_bytes + extra_bytes))
fi
[[ "$dataset_bytes" =~ ^[1-9][0-9]*$ ]] || {
  echo "ULTRA_KV_FASE4_1E_SOAK_DATASET_BYTES must resolve to a positive size" >&2
  exit 2
}
((dataset_bytes > mem_total_bytes)) || {
  echo "Soak dataset must be larger than physical RAM" >&2
  exit 2
}

set +e
LC_ALL=C /usr/bin/time -v -o "$TIME_REPORT" \
  cargo run --release --bin warm_io_soak -- \
    --root "$SOAK_ROOT" \
    --output "$RAW_REPORT" \
    --dataset-bytes "$dataset_bytes" \
    --value-bytes 64KiB \
    --batch-ops 16 \
    --sync-every-batches 256 \
    >"$LOG_FILE" 2>&1
soak_exit=$?
set -e
cat "$LOG_FILE"
[[ "$soak_exit" -eq 0 ]] || exit "$soak_exit"

max_rss_kib="$(sed -n 's/^[[:space:]]*Maximum resident set size (kbytes):[[:space:]]*//p' "$TIME_REPORT")"
cpu_percent="$(sed -n 's/^[[:space:]]*Percent of CPU this job got:[[:space:]]*//p' "$TIME_REPORT" | tr -d '%')"
mount_json="$(findmnt -T "$ULTRA_KV_BENCH_TMPDIR" -J -o TARGET,SOURCE,FSTYPE,OPTIONS)"
jq \
  --arg report_id "$REPORT_ID" \
  --arg generated_at_utc "$(date -u +"%Y-%m-%dT%H:%M:%SZ")" \
  --arg kernel "$(uname -r)" \
  --arg cpu_affinity "$(taskset -pc $$ | sed 's/.*: //')" \
  --argjson physical_ram_bytes "$mem_total_bytes" \
  --argjson max_rss_kib "$max_rss_kib" \
  --argjson cpu_percent "$cpu_percent" \
  --argjson mount "$mount_json" \
  '. + {
    report_id: $report_id,
    generated_at_utc: $generated_at_utc,
    methodology: {
      purpose: "bounded-memory durability soak; latency acceptance remains in Criterion",
      dataset_relation: "logical unique-value dataset exceeds physical RAM",
      recovery: "three samples verified live and after full WAL replay",
      sustained_backend: "io_uring/O_DIRECT with explicit deny fallback"
    },
    environment: {
      kernel: $kernel,
      cpu_affinity: $cpu_affinity,
      physical_ram_bytes: $physical_ram_bytes,
      mount: $mount
    },
    process: {
      max_rss_kib: $max_rss_kib,
      cpu_percent: $cpu_percent
    }
  }' "$RAW_REPORT" >"$REPORT_DIR/report.json"

jq -e '
  .dataset_bytes > .environment.physical_ram_bytes and
  .verified_samples == 3 and
  .backend == "io-uring-odirect-bitcask" and
  .telemetry.bytes_written >= .dataset_bytes and
  .telemetry.disk_queue_depth_current == 0 and
  .telemetry.wal_sync_failures == 0 and
  .telemetry.direct_io_submissions == .telemetry.direct_io_completions and
  .telemetry.direct_io_cqe_errors == 0 and
  .telemetry.direct_io_cancellations == 0 and
  .telemetry.direct_io_in_flight == 0 and
  .telemetry.fallback_activations == 0 and
  (.process.max_rss_kib * 1024) < (.environment.physical_ram_bytes / 2)
' "$REPORT_DIR/report.json" >/dev/null

cp "$REPORT_DIR/report.json" "$ROOT_DIR/reports/fase4_1e_soak/latest.json"
echo "[fase4_1e-soak] report: $REPORT_DIR/report.json"
