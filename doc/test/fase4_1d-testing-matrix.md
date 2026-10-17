# Fase 4.1.D Testing Matrix

**Estado de código auditado 2026-10-17:** rutas POSIX/direct I/O están
implementadas y el gate focal latest `ok` es de 2026-07-28. No es recertificación
del árbol actual ni cierre global. Ver
`roadmap/auditoria_codigo_estado_fases_2026-10-17.md`.

Estado vigente: implementacion, integracion real, Miri y fuzz estan verdes. El
artefacto profundo actual no registra mutation, por lo que el cierre exige
repetir `verify_fase4_1d_testing.sh full` con cero sobrevivientes.

| Riesgo | Nivel | Evidencia ejecutable |
|---|---|---|
| Alignment, limites y pool bounded | Unit/property | `direct_io::tests`, `direct_io_contract` |
| Short write, EAGAIN y errno CQE | Fault injection | `direct_io::tests` |
| O_DIRECT/io_uring real | Integration | `fase4_1d_direct_io` |
| Offset no alineado y cruce de bloque | Integration/recovery | `io_uring_odirect_persists_unaligned_batches_and_recovers` |
| Publicacion parcial | Failure path | `direct_batch_validation_fails_before_publishing_partial_state` |
| Rotacion y compactacion | Integration/recovery | `direct_writer_reopens_after_rotation_and_compaction` |
| Metricas, buffers y fallback | Observability | `warm_pipeline_exposes_direct_io_backend_and_pool_metrics` |
| Reutilizacion sin alloc | Allocation | `direct_io_buffer_pool_reuse_has_zero_allocations_after_warmup` |
| UB en allocacion alineada | Miri | test focal del pool |
| Fuerza de asserts | Mutation | `test_fase4_1d_mutation.sh` |

Los tests no usan esperas reales. El backend directo se abre con fallback
denegado, por lo que una corrida verde certifica que `io_uring` y `O_DIRECT`
fueron ejecutados realmente.
