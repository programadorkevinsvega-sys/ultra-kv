#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export ROOT_DIR
cd "$ROOT_DIR"

source "$ROOT_DIR/scripts/lib/verify_resources.sh"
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
mkdir -p "$ULTRA_KV_BENCH_TMPDIR"
export ULTRA_KV_BENCH_TMPDIR

REPETITIONS="${ULTRA_KV_FASE4_1E_REPETITIONS:-5}"
[[ "$REPETITIONS" =~ ^[1-9][0-9]*$ ]] && ((REPETITIONS >= 5)) || {
  echo "ULTRA_KV_FASE4_1E_REPETITIONS must be >= 5" >&2
  exit 2
}

REPORT_ID="$(date -u +"%Y%m%dT%H%M%SZ")"
REPORT_DIR="$ROOT_DIR/reports/fase4_1e/$REPORT_ID"
REPETITIONS_FILE="$REPORT_DIR/repetitions.jsonl"
mkdir -p "$REPORT_DIR"
: >"$REPETITIONS_FILE"

mount_source="$(findmnt -T "$ULTRA_KV_BENCH_TMPDIR" -n -o SOURCE)"
parent_device="$(lsblk -no PKNAME "$mount_source" | head -n 1)"
if [[ -n "$parent_device" ]]; then
  block_device="/dev/$parent_device"
else
  block_device="$mount_source"
fi
block_name="$(basename "$block_device")"
block_stat_file="/sys/block/$block_name/stat"
[[ -r "$block_stat_file" ]] || {
  echo "Cannot read block statistics for $block_device" >&2
  exit 2
}

block_stats() {
  awk '{
    print "{\"read_ios\":" $1
      ",\"read_sectors\":" $3
      ",\"write_ios\":" $5
      ",\"write_sectors\":" $7
      ",\"io_time_ms\":" $10 "}"
  }' "$block_stat_file"
}

sample_metrics() {
  local sample_file="$1"
  local operations="$2"
  jq --argjson operations "$operations" '
    [.times as $times | .iters as $iters |
      range(0; $times | length) as $index |
      ($times[$index] / $iters[$index])] | sort |
    . as $samples |
    ($samples | length) as $count |
    (($samples | add) / $count) as $mean |
    (($samples | map((. - $mean) * (. - $mean)) | add) / $count | sqrt) as $stddev |
    {
      samples: $count,
      p50_ns: $samples[((($count - 1) * 0.50) | floor)],
      p90_ns: $samples[((($count - 1) * 0.90) | floor)],
      p99_ns: $samples[((($count - 1) * 0.99) | floor)],
      p99_9_ns: $samples[((($count - 1) * 0.999) | floor)],
      p99_99_ns: $samples[((($count - 1) * 0.9999) | floor)],
      coefficient_of_variation: (if $mean == 0 then 0 else $stddev / $mean end),
      operations_per_iteration: $operations,
      ops_per_second_at_p50: ($operations * 1000000000 / $samples[((($count - 1) * 0.50) | floor)])
    }
  ' "$sample_file"
}

for repetition in $(seq 1 "$REPETITIONS"); do
  repetition_dir="$REPORT_DIR/repetition-$repetition"
  criterion_dir="$repetition_dir/criterion"
  telemetry_file="$repetition_dir/telemetry.jsonl"
  time_file="$repetition_dir/process.time"
  benchmark_log="$repetition_dir/criterion.log"
  cases_file="$repetition_dir/cases.jsonl"
  mkdir -p "$repetition_dir"
  : >"$telemetry_file"
  : >"$cases_file"

  before_stats="$(block_stats)"
  started_ns="$(date +%s%N)"
  set +e
  LC_ALL=C \
    CRITERION_HOME="$criterion_dir" \
    ULTRA_KV_WARM_BENCH_REPETITION="$repetition" \
    ULTRA_KV_WARM_BENCH_TELEMETRY="$telemetry_file" \
    /usr/bin/time -v -o "$time_file" \
    cargo bench --bench warm_io_backend_bench -- --noplot \
    >"$benchmark_log" 2>&1
  benchmark_exit=$?
  set -e
  cat "$benchmark_log"
  [[ "$benchmark_exit" -eq 0 ]] || exit "$benchmark_exit"
  ended_ns="$(date +%s%N)"
  after_stats="$(block_stats)"
  elapsed_ns="$((ended_ns - started_ns))"

  for durability in eventual sync; do
    for value_bytes in 256 4096 65536; do
      for concurrency in 1 2 6 12; do
        operations="$((16 * concurrency))"
        for backend in posix io_uring_odirect; do
          sample_file="$criterion_dir/warm_io_${durability}_v${value_bytes}_c${concurrency}/backend/${backend}/new/sample.json"
          [[ -f "$sample_file" ]] || {
            echo "Criterion sample missing: $sample_file" >&2
            exit 1
          }
          metrics="$(sample_metrics "$sample_file" "$operations")"
          telemetry="$(
            jq -sc \
              --arg durability "$durability" \
              --arg backend "$backend" \
              --argjson value_bytes "$value_bytes" \
              --argjson concurrency "$concurrency" \
              '
                map(select(
                  .durability == $durability and
                  .backend == $backend and
                  .value_bytes == $value_bytes and
                  .concurrency == $concurrency
                )) |
                if length == 1 then .[0].telemetry
                else error("missing or duplicate benchmark telemetry")
                end
              ' "$telemetry_file"
          )"
          jq -cn \
            --arg durability "$durability" \
            --arg backend "$backend" \
            --argjson value_bytes "$value_bytes" \
            --argjson concurrency "$concurrency" \
            --argjson latency "$metrics" \
            --argjson telemetry "$telemetry" \
            '{
              durability: $durability,
              value_bytes: $value_bytes,
              concurrency: $concurrency,
              backend: $backend,
              latency: $latency,
              telemetry: $telemetry
            }' >>"$cases_file"
        done
      done
    done
  done

  user_seconds="$(sed -n 's/^[[:space:]]*User time (seconds):[[:space:]]*//p' "$time_file")"
  system_seconds="$(sed -n 's/^[[:space:]]*System time (seconds):[[:space:]]*//p' "$time_file")"
  cpu_percent="$(sed -n 's/^[[:space:]]*Percent of CPU this job got:[[:space:]]*//p' "$time_file" | tr -d '%')"
  max_rss_kib="$(sed -n 's/^[[:space:]]*Maximum resident set size (kbytes):[[:space:]]*//p' "$time_file")"
  device="$(
    jq -cn \
      --argjson before "$before_stats" \
      --argjson after "$after_stats" \
      --argjson elapsed_ns "$elapsed_ns" \
      '{
        elapsed_ns: $elapsed_ns,
        read_ios: ($after.read_ios - $before.read_ios),
        write_ios: ($after.write_ios - $before.write_ios),
        read_bytes: (($after.read_sectors - $before.read_sectors) * 512),
        write_bytes: (($after.write_sectors - $before.write_sectors) * 512),
        io_time_ms: ($after.io_time_ms - $before.io_time_ms),
        iops: (
          (($after.read_ios - $before.read_ios) + ($after.write_ios - $before.write_ios))
          * 1000000000 / $elapsed_ns
        )
      }'
  )"
  jq -cn \
    --argjson repetition "$repetition" \
    --argjson elapsed_ns "$elapsed_ns" \
    --argjson user_seconds "$user_seconds" \
    --argjson system_seconds "$system_seconds" \
    --argjson cpu_percent "$cpu_percent" \
    --argjson max_rss_kib "$max_rss_kib" \
    --argjson device "$device" \
    --slurpfile cases "$cases_file" \
    '{
      repetition: $repetition,
      process: {
        elapsed_ns: $elapsed_ns,
        user_seconds: $user_seconds,
        system_seconds: $system_seconds,
        cpu_percent: $cpu_percent,
        max_rss_kib: $max_rss_kib
      },
      device: $device,
      cases: $cases
    }' >>"$REPETITIONS_FILE"
done

mount_json="$(findmnt -T "$ULTRA_KV_BENCH_TMPDIR" -J -o TARGET,SOURCE,FSTYPE,OPTIONS)"
cpu_model="$(lscpu | sed -n 's/^Model name:[[:space:]]*//p' | head -n 1)"
cpu_governor="$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || echo unknown)"
host_logical_cpus="$(lscpu -p=CPU | sed '/^#/d' | wc -l)"
cpu_affinity="$(taskset -pc $$ | sed 's/.*: //')"
disk_model="$(lsblk -dn -o MODEL "$block_device" | sed 's/[[:space:]]*$//')"
io_scheduler="$(cat "/sys/block/$block_name/queue/scheduler" 2>/dev/null || echo unknown)"

jq -n \
  --arg report_id "$REPORT_ID" \
  --arg generated_at_utc "$(date -u +"%Y-%m-%dT%H:%M:%SZ")" \
  --arg benchmark_tmpdir "$ULTRA_KV_BENCH_TMPDIR" \
  --arg kernel "$(uname -r)" \
  --arg rustc "$(rustc --version)" \
  --arg cargo "$(cargo --version)" \
  --arg cpu_model "$cpu_model" \
  --arg cpu_governor "$cpu_governor" \
  --arg cpu_affinity "$cpu_affinity" \
  --arg disk_model "$disk_model" \
  --arg io_scheduler "$io_scheduler" \
  --argjson repetitions_required "$REPETITIONS" \
  --argjson logical_cpus "$(nproc)" \
  --argjson host_logical_cpus "$host_logical_cpus" \
  --argjson mount "$mount_json" \
  --slurpfile repetitions "$REPETITIONS_FILE" \
  '{
    schema_version: 2,
    report_id: $report_id,
    generated_at_utc: $generated_at_utc,
    methodology: {
      harness: "criterion-0.6",
      batch_ops_per_client: 16,
      value_bytes: [256, 4096, 65536],
      concurrency: [1, 2, 6, 12],
      repetitions: $repetitions_required,
      sample_size_per_case: 50,
      warm_up_seconds_per_case: 1,
      measurement_seconds_per_case: 1,
      durability: {
        eventual: "CQE/write completion without fsync in the measured iteration",
        sync: "write completion followed by data fsync in the measured iteration"
      },
      concurrency_definition: "Tokio client tasks started together; one batch and one repository call per task. At c12 the 6-CPU affinity is intentionally oversubscribed.",
      budget_contract: "p99 < 100000 ns applies to io_uring/O_DIRECT eventual, 256-byte values, concurrency 1, every repetition.",
      cv_note: "CV is reported only as dispersion; acceptance is based on tail percentiles, not arithmetic mean."
    },
    environment: {
      benchmark_tmpdir: $benchmark_tmpdir,
      kernel: $kernel,
      rustc: $rustc,
      cargo: $cargo,
      cpu_model: $cpu_model,
      cpu_governor: $cpu_governor,
      cpu_affinity: $cpu_affinity,
      logical_cpus_available_to_process: $logical_cpus,
      host_logical_cpus: $host_logical_cpus,
      disk_model: $disk_model,
      io_scheduler: $io_scheduler,
      mount: $mount
    },
    repetitions: $repetitions,
    critical_budget: [
      $repetitions[] as $repetition |
      $repetition.cases[] |
      select(
        .durability == "eventual" and
        .value_bytes == 256 and
        .concurrency == 1 and
        .backend == "io_uring_odirect"
      ) |
      {
        repetition: $repetition.repetition,
        p99_ns: .latency.p99_ns,
        pass: (.latency.p99_ns < 100000)
      }
    ]
  }' >"$REPORT_DIR/report.json"

jq -e '
  .methodology.repetitions >= 5 and
  (.critical_budget | length) == .methodology.repetitions and
  all(.critical_budget[]; .pass) and
  all(.repetitions[].cases[];
    .latency.samples == 50 and
    .latency.p99_99_ns >= .latency.p99_ns and
    .telemetry.wal_sync_failures == 0 and
    .telemetry.fallback_activations == 0 and
    .telemetry.disk_queue_depth_max <= .concurrency and
    (if .backend == "io_uring_odirect" then
      .telemetry.direct_io_submissions == .telemetry.direct_io_completions and
      .telemetry.direct_io_cqe_errors == 0 and
      .telemetry.direct_io_cancellations == 0 and
      .telemetry.direct_io_in_flight_max <= 1
    else true end)
  )
' "$REPORT_DIR/report.json" >/dev/null

cp "$REPORT_DIR/report.json" "$ROOT_DIR/reports/fase4_1e/latest.json"
echo "[fase4_1e] report: $REPORT_DIR/report.json"
