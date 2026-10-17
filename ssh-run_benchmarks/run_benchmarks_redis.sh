#!/usr/bin/env bash
#
# run_benchmarks_redis.sh
# Ejecuta los benchmarks de ultra-kv en secuencia (get -> put -> delete -> ttl)
# esperando 60s entre cada uno. Si alguno falla, se detiene y reporta el error.
#
# Uso:
#   chmod +x run_benchmarks_redis.sh
#   ./run_benchmarks_redis.sh
#
# Log completo en: logs/run_benchmarks_redis_<timestamp>.log

set -uo pipefail

# ---------------------------
# Configuración común
# ---------------------------
export ULTRA_KV_ENV_FILE=.env.aws-cliente
export ULTRA_KV_RUNTIME_WORKER_THREADS=logical
export ULTRA_KV_RUNTIME_WORKER_AFFINITY=logical
export ULTRA_KV_BENCH_TARGETED_HOT=off
export ULTRA_KV_BENCH_TMPDIR=/home/ubuntu/ultra-kv-bench-data

DATASET=10000000
VALUE_SIZE=256B
CONCURRENCY=1,2,4,8,16,32
PIPELINE_DEPTH=200
WARMUP_SECS=5
DURATION_SECS=10
REPEATS=3
REDIS_ENDPOINT=10.32.0.33:6379
REDIS_METRICS_AGENT_ENDPOINT=10.32.0.33:6411
SLEEP_BETWEEN=60

# Escenarios a correr, en orden
SCENARIOS=(get put delete ttl)

# ---------------------------
# Logging
# ---------------------------
mkdir -p logs
TIMESTAMP=$(date +%Y%m%d_%H%M%S)
LOGFILE="logs/run_benchmarks_${TIMESTAMP}.log"

log() {
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] $*" | tee -a "$LOGFILE"
}

# ---------------------------
# Compilar una sola vez antes de arrancar (evita recompilar en cada escenario)
# ---------------------------
log "Compilando en modo release..."
if ! cargo build --release >> "$LOGFILE" 2>&1; then
    log "ERROR: fallo la compilacion. Revisa $LOGFILE"
    exit 1
fi
log "Compilacion completada."

# ---------------------------
# Loop de ejecucion
# ---------------------------
TOTAL=${#SCENARIOS[@]}
INDEX=0

for SCENARIO in "${SCENARIOS[@]}"; do
    INDEX=$((INDEX + 1))
    OUTPUT="reports/aws_placement_c5a_redis_1_${SCENARIO}_io_threads_4_p200"

    log "==================================================================="
    log "[$INDEX/$TOTAL] Iniciando benchmark: scenario=${SCENARIO}"
    log "Output: ${OUTPUT}"
    log "==================================================================="

    cargo run --release -- benchmark \
        --engines redis_memory \
        --scenarios "$SCENARIO" \
        --dataset "$DATASET" \
        --value-size "$VALUE_SIZE" \
        --concurrency "$CONCURRENCY" \
        --pipeline-depth "$PIPELINE_DEPTH" \
        --warmup-secs "$WARMUP_SECS" \
        --duration-secs "$DURATION_SECS" \
        --repeats "$REPEATS" \
        --reuse-prepared-dataset true \
        --redis-endpoint "$REDIS_ENDPOINT" \
        --redis-metrics-agent-endpoint "$REDIS_METRICS_AGENT_ENDPOINT" \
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