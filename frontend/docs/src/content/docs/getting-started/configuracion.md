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

- `ULTRA_KV_RUNTIME_WORKER_THREADS=auto`: detecta núcleos físicos acotados por
  el presupuesto lógico de CPU del proceso/cgroup.
- `ULTRA_KV_RUNTIME_WORKER_AFFINITY`: `none`, `physical`, `logical` o un
  cpuset explícito.

## Ejecución de benchmarks

```bash
cargo run --release -- benchmark --help
```

La preparación de datos y la verificación de correctitud se ejecutan fuera de la
ventana medida. Mantén `ULTRA_KV_BENCH_PREFILL_CONCURRENCY` idéntica entre
ejecuciones comparadas.

## En producción (NVMe)

```text
ULTRA_KV_DIRECT_IO_FALLBACK=deny
ULTRA_KV_ALLOW_BUFFERED_STORAGE=false
```

Nunca se debe forzar un límite de capacidad fijo solo para que una prueba
pase: los límites son operativos.
