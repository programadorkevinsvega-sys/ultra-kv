---
title: Configuración rápida
description: Configura los parámetros esenciales del servidor UltraKV mediante variables de entorno.
---

Toda la configuración del servidor se expone a través de variables de entorno,
documentadas en `.env.example`. A continuación se describen los ajustes
esenciales para una primera puesta en marcha.

## Variables de entorno principales

| Variable | Descripción |
|----------|-------------|
| `ULTRA_KV_ENGINE` | Motor de almacenamiento: `hot`, `shared_nothing`, `warm`, `cold`, `persistent`, `gateway` o `all`. |
| `ULTRA_KV_CACHE_MAX_ENTRIES` | Límite de entradas en RAM. `auto` significa admisión gobernada por memoria, nunca RAM ilimitada. |
| `ULTRA_KV_MEMORY_RESERVE` | Reserva de memoria a mantener libre del presupuesto global. |
| `ULTRA_KV_DIRECT_IO_FALLBACK` | Política de fallback de E/S directa (`deny` para NVMe en producción). |
| `ULTRA_KV_ALLOW_BUFFERED_STORAGE` | Permite almacenamiento con buffer del kernel (solo benchmark/test). |

## Configuración del runtime

El perfil oficial para producción general debe declararse explícitamente:

```dotenv
ULTRA_KV_RUNTIME_WORKER_THREADS=auto
ULTRA_KV_RUNTIME_WORKER_AFFINITY=physical
```

Detecta los núcleos físicos permitidos por el proceso/cgroup y fija un worker
Tokio por núcleo. Fue el perfil con mejor combinación de throughput, p99 y
cambios de contexto desde C1 hasta C64 en la campaña AWS de afinidad.
UltraKV no aplica fallback: si falta cualquiera de las dos variables, el
arranque falla de forma explícita.

El arranque informa los workers Tokio creados, afinidad efectiva y CPU
permitidas. En benchmarks remotos, el endpoint de metricas embebido valida esos
workers por nombre y el reporte schema 13 separa host, generador, motor y numero
total de threads del proceso. Usa `Tokio workers created` para evaluar el
runtime; `Engine total process threads` tambien incluye main, auxiliares y
blocking threads.

Para cargas dedicadas y sostenidas alrededor de C124 puede evaluarse
`logical + logical`. Alcanzó 2,165 millones GET/s, pero consumió más CPU y
generó aproximadamente nueve veces más cambios de contexto que `auto + none`.
No es el perfil oficial y debe validarse de nuevo en el hardware y carga
objetivo. La afinidad también acepta `none` o un cpuset explícito.

## Ejecución de benchmarks

```bash
cargo run --release -- benchmark --help
```

La preparación de datos y la verificación de correctitud se ejecutan fuera de la
ventana medida. Mantén `ULTRA_KV_BENCH_PREFILL_CONCURRENCY` idéntica entre
ejecuciones comparadas.

Para medir un backend remoto sin sidecar, habilita el endpoint dentro de la VM
UltraKV. Deshabilitado no crea listener ni tareas:

```dotenv
ULTRA_KV_BENCH_EMBEDDED_METRICS_ENABLED=true
ULTRA_KV_BENCH_EMBEDDED_METRICS_BIND_ADDR=10.0.0.212:6410
ULTRA_KV_BENCH_EMBEDDED_METRICS_TOKEN=<secreto-de-al-menos-32-bytes>
ULTRA_KV_BENCH_EMBEDDED_METRICS_DISK_DEVICE=
ULTRA_KV_BENCH_EMBEDDED_METRICS_MAX_CONNECTIONS=16
ULTRA_KV_BENCH_EMBEDDED_METRICS_SESSION_TIMEOUT_SECS=120
```

El cliente usa el mismo token y `--ultrakv-ram-metrics-endpoint`. Los agentes
separados quedan reservados para Redis y otros motores externos.

## En producción (NVMe)

```text
ULTRA_KV_DIRECT_IO_FALLBACK=deny
ULTRA_KV_ALLOW_BUFFERED_STORAGE=false
```

Nunca se debe forzar un límite de capacidad fijo solo para que una prueba
pase: los límites son operativos.
