# Estrategias de Almacenamiento — UltraKV

Estado de código auditado el 2026-10-17: estas estrategias describen el camino
KV single-node; no certifican el cierre de sus fases. Cluster, Document DB y
realtime tienen prototipos sin integración al runtime. Ver
`roadmap/auditoria_codigo_estado_fases_2026-10-17.md`.

## 1. RAM Cache (`DashMap` sharded)
- Capa en memoria con expiración lazy + sweeper batch.
- Aproximación LFU/LRU por sampling para guiar evicción.
- Sin mutex global, concurrencia por shard.
- **ACK inmediato**, sin I/O de por medio.

## 2. Bitcask (Disco, append-only)
- Persistencia en disco con segmentos append-only + CRC32.
- `KeyDir` en memoria mapea clave → `(file, offset, length, timestamp)`.
- Rotación y compactación por stale ratio.
- `sync_data` antes del ACK para operaciones durables.

## 3. Clases de Almacenamiento: HOT / WARM / COLD / PERSISTENT

| Clase       | Medio      | ACK        | I/O               | Uso típico               |
|-------------|------------|------------|-------------------|--------------------------|
| **HOT**     | Solo RAM   | Inmediato  | No                | Caché rápida, sesiones   |
| **WARM**    | RAM + cola async | Tras enqueue | Escritura diferida (pipeline acotado) | Datos semi-activos |
| **COLD**    | Solo disco | Tras append | Escritura eventual | Datos fríos, archivados  |
| **PERSISTENT** | Disco + sync | Tras sync_data | Escritura síncrona | Datos críticos, transaccionales |

- SET/ACK varía por clase: RAM-only, async-enqueue, append-eventual, append-sync.
- DELETE conoce la clase: HOT sin I/O, WARM tombstone ordenado, COLD/PERSISTENT tombstone durable.
- TTL independiente por clase.

## 4. WARM Write Pipeline (async bounded)
- Workers particionados por hash FNV-1a (stable partitioning).
- Flujo: `reserve → RAM → enqueue → ACK`.
- Backpressure: cola llena o timeout → rechazo/retry.
- Backend dual:
  - **`io_uring` + `O_DIRECT`** para NVMe (sin page cache del kernel, buffers alineados con pool).
  - **POSIX** solo como backend explícito de test/benchmark; producción puede
    exigir direct I/O con `fallback=deny`.
- Cero asignaciones después del warmup (buffer pool reutilizado).
- Shutdown: drenaje exacto de cola, replay preserva última versión en recuperación.

## 5. Política de Evicción y Promoción
- **Evicción batch**: persiste antes de remover, sin writes laterales entre clases.
- **Promoción**: disco → RAM por umbral de reads configurable.
- **Matriz 4×4** de transiciones entre HOT/WARM/COLD/PERSISTENT.
- Lock por stripe (256 stripes) para concurrencia fina sin contención global.

## 6. TTL por Clase
- Cada clase tiene su propia política de TTL.
- Lazy sweeper actúa tanto en cache (RAM) como en KeyDir (disco).

## 7. Write Durability: Eventual vs Durable
- **Eventual**: ACK sin esperar disco (HOT, WARM, COLD).
- **Durable**: ACK después de `sync_data` (PERSISTENT, group commit por count/interval).

---

## Resumen de la Jerarquía

```
                     ┌──────────────────────────────────┐
                     │         RAM (DashMap)            │  ← HOT
                     │    LFU/LRU sampling, TTL lazy    │
                     └──────────┬───────────────────────┘
                                │ promoción (por reads)
                     ┌──────────▼───────────────────────┐
                     │    WARM Pipeline (bounded)       │  ← WARM
                     │  io_uring/O_DIRECT o POSIX       │
                     │  backpressure, buffer pool       │
                     └──────────┬───────────────────────┘
                                │ escritura eventual
                     ┌──────────▼───────────────────────┐
                     │  Bitcask (append-only disk)      │  ← COLD / PERSISTENT
                     │  segmentos, CRC32, KeyDir        │
                     │  rotación, compactación, sync    │
                     └──────────────────────────────────┘
```
