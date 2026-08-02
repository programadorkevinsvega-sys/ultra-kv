---
title: Gestión de memoria RAM
description: Cómo UltraKV administra la memoria RAM y previene picos de latencia (p99).
---

UltraKV gestiona la RAM de forma deliberada para evitar picos de latencia y
pérdidas de rendimiento.

## Presupuesto de memoria

- `ULTRA_KV_CACHE_MAX_ENTRIES=auto` significa admisión **gobernada por
  memoria**, nunca RAM ilimitada.
- El presupuesto global de RAM respeta el menor entre la capacidad del host y
  del cgroup, y mantiene `ULTRA_KV_MEMORY_RESERVE` libre.
- Los tamaños en bytes aceptan decimales (`KB`, `MB`, `GB`) y binarios
  (`KiB`, `MiB`, `GiB`); `%` y `auto` solo para el presupuesto global.

## Evicción y promoción

- Evicción por aproximación LFU/LRU mediante muestreo, con `persist-before-remove`
  para no perder datos entre clases.
- Promoción de disco a RAM por umbral de lecturas configurable.
- TTL con limpieza perezosa (lazy sweeper) tanto en RAM como en el KeyDir de disco.

## Prevención de picos de latencia (p99)

- Caminos de lectura sin escrituras exclusivas al shard (atómicos alineados).
- Pipeline WARM acotado: la cola llena o con timeout genera backpressure
  (rechazo/retry) en lugar de degradar el servicio.
- Buffer pool de E/S directa reutilizado: cero asignaciones tras el warmup.
- `mimalloc` como asignador global para reducir fragmentación del heap.

## Interpretación de métricas de memoria

- El RSS medido en benchmarks corresponde a RAM **retenida post-reset**, no a
  eficiencia por registro. No inferir eficiencia por clave del RSS cargado
  únicamente.
