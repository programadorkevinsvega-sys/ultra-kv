# Matriz de testing de Fase 4.1.A

**Estado de código auditado 2026-10-17:** subfase implementada; gate focal
latest `ok` de 2026-07-27. No certifica cierre de Fase 4.1 ni del árbol actual.
Ver `roadmap/auditoria_codigo_estado_fases_2026-10-17.md`.

## Alcance

Esta matriz cubre contratos, secuencia, replay, admision, salud y limites de
configuracion WARM. El gate principal es `./scripts/verify_fase4_1a.sh`; el
hardening usa `./scripts/verify_fase4_1a_testing.sh full`.

| Categoria | Evidencia | Garantia |
|---|---|---|
| Unitarias | `fase4_1a_warm_contract.rs` | comandos, tamanos y transiciones validas |
| Fallos | secuencia cero, key vacia y limites invalidos | rechazo tipado sin panic |
| Property-based | orden numerico de secuencias | freshness estricta para replay |
| Idempotencia | `WarmReplayCursor` | duplicados/viejos no revierten una version |
| Concurrencia | 16.000 secuencias paralelas | identidad unica sin wrap silencioso |
| Loom | cierre contra degradacion | `Closed` es terminal bajo interleavings |
| Miri | contratos focalizados | ausencia de UB en rutas ejercitadas |
| Fuzzing | `warm_write_contract` | comandos/config arbitrarios sin panic |
| Mutation | `test_fase4_1a_mutation.sh` | asserts sensibles a limites y estados |
| SAST/SCA | Clippy y `cargo deny` | lints, advisories, licencias y fuentes |

Los tests no usan sleeps ni puertos. Batching efectivo, queue full, workers,
fallos de I/O y drenaje pertenecen a 4.1.B-C porque 4.1.A define las
precondiciones que esas etapas deben consumir.

## Criterio de aprobacion

No se acepta ACK antes de `reserve -> publish -> enqueue`, rollback ambiguo,
secuencia repetida aplicada, overflow, reapertura tras cierre ni configuracion
que permita memoria sin limite. Los gates generan evidencia en
`artifacts/verify/fase4_1a*`.

