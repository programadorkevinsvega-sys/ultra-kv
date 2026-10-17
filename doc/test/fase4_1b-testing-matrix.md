# Matriz de testing de Fase 4.1.B

**Estado de código auditado 2026-10-17:** subfase implementada; gate focal
latest `ok` de 2026-07-27. No certifica cierre de Fase 4.1 ni del árbol actual.
Ver `roadmap/auditoria_codigo_estado_fases_2026-10-17.md`.

## Alcance

Esta matriz cubre la cola WARM bounded, particionado estable, workers
persistentes, batching, backpressure, retry, degradacion, metricas y el sink
de disco. El gate principal es `./scripts/verify_fase4_1b.sh`; el hardening usa
`./scripts/verify_fase4_1b_testing.sh full`.

| Categoria | Evidencia | Garantia |
|---|---|---|
| Unitarias | `fase4_1b_warm_pipeline.rs` | hash, capacidades y presupuesto de batch |
| Integracion | pipeline con sink controlado | FIFO por clave y limites ops/bytes/tiempo |
| Disco real | `DiskWarmBatchSink` + Bitcask temporal | delegacion de backend y upsert/tombstone ordenados |
| Property-based | hash y `WarmBatchBudget` | particion valida y batch dentro de limites |
| Concurrencia | 8 productores, 4 particiones, 256 comandos | cero perdida o duplicacion admitida |
| Backpressure | sink bloqueado con semaforo | full/timeout tipados y profundidad bounded |
| Fault injection | EIO antes y despues de retries | retry acotado o estado `Degraded` |
| Tiempo | reloj Tokio pausado | 1 ms en baja carga, flush inmediato por capacidad y maximo acotado |
| Observabilidad | snapshots globales/particion | depth, lag, modo/delay adaptativo, reject, retry y persist |
| Loom/Miri | gates focalizados | estado terminal y rutas puras sin UB |
| Fuzzing | `warm_pipeline_batch` | presupuestos y particiones arbitrarios sin panic |
| Mutation | `test_fase4_1b_mutation.sh` | sensibilidad de limites, hash y retry |
| SAST/SCA | Clippy y `cargo deny` | lints, advisories, licencias y fuentes |

## Criterio de aprobacion

La suma de capacidades debe coincidir exactamente con el limite global. Una
clave solo puede alcanzar un worker; ningun batch supera operaciones o bytes;
el deadline adaptativo permanece entre `MIN_MS` y `MAX_MS`. Saturacion, cierre y degradacion rechazan
con errores tipados. Un fallo persistente ejecuta como maximo
`1 + max_retries` intentos, publica metricas y bloquea nueva admision WARM.

Este gate no certifica drenaje/sync de shutdown (4.1.C), `io_uring`/`O_DIRECT`
(4.1.D), cero asignaciones ni presupuestos p99 (4.1.E).
