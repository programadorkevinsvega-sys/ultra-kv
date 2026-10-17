#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

profile="${1:-smoke}"
cpu_threads="$(getconf _NPROCESSORS_ONLN)"
output="artifacts/load/${profile}"

case "$profile" in
  smoke)
    duration=1
    warmup=0
    repeats=1
    dataset=128
    threads=1
    scenarios="mixed_70_30"
    ;;
  load)
    duration="${LOAD_SECONDS:-30}"
    warmup=5
    repeats=3
    dataset=16384
    threads="1,${cpu_threads}"
    scenarios="get,put,mixed_70_30"
    ;;
  stress)
    duration="${STRESS_SECONDS:-60}"
    warmup=5
    repeats=2
    dataset=100000
    threads="${cpu_threads}"
    scenarios="mixed_50_50,eviction,random_writes"
    ;;
  soak)
    duration="${SOAK_SECONDS:-3600}"
    warmup=10
    repeats=1
    dataset=100000
    threads="${cpu_threads}"
    scenarios="mixed_70_30,ttl"
    ;;
  *)
    echo "usage: $0 [smoke|load|stress|soak]" >&2
    exit 2
    ;;
esac

cargo run --release -- benchmark \
  --engines ultrakv \
  --scenarios "$scenarios" \
  --dataset "$dataset" \
  --value-size 256 \
  --threads "$threads" \
  --duration-secs "$duration" \
  --warmup-secs "$warmup" \
  --repeats "$repeats" \
  --output "$output"
