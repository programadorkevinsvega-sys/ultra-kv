#!/usr/bin/env bash
#
# run_benchmarks_ultraKV.sh
# Ejecuta los benchmarks de ultra-kv (engine ultrakv_ram) en secuencia
# (get -> put -> delete -> ttl) esperando 60s entre cada uno.
# Si alguno falla, se detiene y reporta el error.
#
# Uso:
#   chmod +x run_benchmarks_ultraKV.sh
#   ./run_benchmarks_ultraKV.sh
#
# Log completo en: logs/run_benchmarks_ultraKV_<timestamp>.log

set -uo pipefail

# ---------------------------
# Configuración común
# ---------------------------
export ULTRA_KV_RUNTIME_WORKER_THREADS=logical
export ULTRA_KV_RUNTIME_WORKER_AFFINITY=logical
export ULTRA_KV_BENCH_PERF_MODE=off

BINARY=./target/release/ultra-kv

DATASET=10000000
VALUE_SIZE=256B
CONCURRENCY=1,2,4,8,16,32
PIPELINE_DEPTH=200
WARMUP_SECS=5
DURATION_SECS=10
REPEATS=3
ULTRAKV_RAM_ENDPOINT=10.32.0.33:6380
ULTRAKV_RAM_METRICS_ENDPOINT=10.32.0.33:6410
SLEEP_BETWEEN=60

# Escenarios a correr, en orden
SCENARIOS=(get put delete ttl)

# ---------------------------
# Logging
# ---------------------------
mkdir -p logs reports
TIMESTAMP=$(date +%Y%m%d_%H%M%S)
LOGFILE="logs/run_benchmarks_ultrakv_${TIMESTAMP}.log"

log() {
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] $*" | tee -a "$LOGFILE"
}

# ---------------------------
# Verificar que el binario exista
# ---------------------------
if [ ! -x "$BINARY" ]; then
    log "ERROR: no se encontro el binario ejecutable en ${BINARY}."
    log "Compila primero con: cargo build --release"
    exit 1
fi

# ---------------------------
# Loop de ejecucion
# ---------------------------
TOTAL=${#SCENARIOS[@]}
INDEX=0

for SCENARIO in "${SCENARIOS[@]}"; do
    INDEX=$((INDEX + 1))
    OUTPUT="reports/aws_placement_c5a_ultrakv_v2_logical_${SCENARIO}_p200"

    log "==================================================================="
    log "[$INDEX/$TOTAL] Iniciando benchmark: scenario=${SCENARIO}"
    log "Output: ${OUTPUT}"
    log "==================================================================="

    "$BINARY" benchmark \
        --engines ultrakv_ram \
        --scenarios "$SCENARIO" \
        --dataset "$DATASET" \
        --value-size "$VALUE_SIZE" \
        --concurrency "$CONCURRENCY" \
        --pipeline-depth "$PIPELINE_DEPTH" \
        --warmup-secs "$WARMUP_SECS" \
        --duration-secs "$DURATION_SECS" \
        --repeats "$REPEATS" \
        --reuse-prepared-dataset true \
        --ultrakv-ram-endpoint "$ULTRAKV_RAM_ENDPOINT" \
        --ultrakv-ram-metrics-endpoint "$ULTRAKV_RAM_METRICS_ENDPOINT" \
        --output "$OUTPUT" 2>&1 | tee -a "$LOGFILE"

    EXIT_CODE=${PIPESTATUS[0]}

    if [ "$EXIT_CODE" -ne 0 ]; then
        log "ERROR: benchmark '${SCENARIO}' fallo con codigo de salida ${EXIT_CODE}. Deteniendo script."
        exit "$EXIT_CODE"
    fi

    log "Benchmark '${SCENARIO}' completado exitosamente."

    # No esperar despues del ultimo escenario
    if [ "$INDEX" -lt "$TOTAL" ]; then
        log "Esperando ${SLEEP_BETWEEN}s antes del siguiente benchmark..."
        sleep "$SLEEP_BETWEEN"
    fi
done

log "==================================================================="
log "Todos los benchmarks (${TOTAL}) se completaron exitosamente."
log "==================================================================="