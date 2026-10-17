# Matriz de testing de Fase 4.B

**Estado de código auditado 2026-10-17:** semántica KV/pipeline implementada;
gate focal latest `ok` de 2026-07-27, no es cierre de Fase 4 ni evidencia
actual. Ver `roadmap/auditoria_codigo_estado_fases_2026-10-17.md`.

## Alcance

Esta matriz valida la integracion real de HOT/WARM con `KvUseCase`, la admision
de RAM bounded, el ACK WARM posterior al enqueue, rollback condicional y
eviction por clase/version. El gate principal es `./scripts/verify_fase4b.sh`;
el hardening usa `./scripts/verify_fase4b_testing.sh full`.

| Categoria | Evidencia | Garantia |
|---|---|---|
| Unitarias | cache DashMap + `fase4b_kv_use_case.rs` | replace/remove condicional y errores tipados |
| Integracion | `KvUseCase` + pipeline controlado | reservar -> RAM -> enqueue -> ACK |
| HOT | disco contador y capacidad saturada | cero set/delete/sync; rechazo sin estado parcial |
| WARM | sink bloqueado por semaforo | ACK no espera I/O y RAM conserva la version pendiente |
| Versionado | dos secuencias de una clave | persistir N no permite expulsar N+1 |
| Eviction | mezcla HOT/WARM | HOT excluido; WARM sale solo tras confirmacion |
| Fault injection | comando mayor al batch y sink fallido | rollback o `Degraded`, sin publicacion silenciosa |
| Concurrencia | 256 admisiones HOT, capacidad 64 | limite estricto y exactamente 64 aceptadas |
| Property-based | limites/workloads generados | `len <= max_entries` y cero I/O HOT |
| Shutdown | gate de Fase 2 reutilizado | cola WARM vacia antes del sync final |
| Miri/Loom | gate profundo | rutas focales sin UB y salud terminal del pipeline |
| Fuzzing | `phase4b_cache_admission` | rollback/seleccion filtrada sin panic |
| Mutation | `test_fase4b_mutation.sh` | sensibilidad de admision, rollback y eviction |
| SAST/SCA | Clippy y `cargo deny` | lints, advisories, licencias y fuentes |

## Criterio de aprobacion

HOT nunca invoca el puerto de disco. Una WARM sin pipeline falla cerrada; con
pipeline solo responde despues de reservar, publicar RAM y consumir el permiso
de cola. Un enqueue fallido restaura el valor anterior mediante comparacion. La
presion de capacidad no retira HOT ni una secuencia WARM pendiente, y nunca
escribe lateralmente a disco desde eviction.

Este gate cierra 4.B, no las 16 transiciones, DELETE/TTL ordenados de 4.C ni la
telemetria completa por clase de 4.D. El drenaje/recovery integral y backends
directos siguen perteneciendo a 4.1.C-D.
