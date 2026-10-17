#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

profile="${1:-quick}"
output="artifacts/load/fase3-${profile}"
case "$profile" in
  quick)
    duration=1
    warmup=0
    repeats=1
    dataset=128
    threads=1
    scenarios="mixed_70_30"
    ;;
  full)
    duration="${FASE3_LOAD_SECONDS:-3}"
    warmup=1
    repeats=3
    dataset=4096
    threads="1,4"
    scenarios="mixed_70_30,eviction"
    ;;
  *)
    echo "usage: $0 [quick|full]" >&2
    exit 2
    ;;
esac

cargo run --release -- benchmark \
  --engines ultrakv_hybrid \
  --scenarios "$scenarios" \
  --dataset "$dataset" \
  --value-size 256 \
  --threads "$threads" \
  --duration-secs "$duration" \
  --warmup-secs "$warmup" \
  --repeats "$repeats" \
  --output "$output"

report="$(
  find "$output" -mindepth 2 -maxdepth 2 -name report.json -printf '%T@ %p\n' |
    sort -nr |
    head -n1 |
    cut -d' ' -f2-
)"
[[ -n "$report" && -f "$report" ]] || {
  echo "benchmark report was not generated" >&2
  exit 1
}
jq -e 'all(.runs[]; .failed_ops == 0)' "$report" >/dev/null || {
  echo "benchmark reported failed operations" >&2
  exit 1
}
if [[ "$profile" == "full" ]]; then
  jq -e '
    [.runs[] | select(.scenario == "Eviction") | .engine_counters.evictions]
    | length > 0 and all(.[]; . > 0)
  ' "$report" >/dev/null || {
    echo "eviction scenario did not observe real cache evictions" >&2
    exit 1
  }
fi
