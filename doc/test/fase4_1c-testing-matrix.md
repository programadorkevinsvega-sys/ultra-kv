# Matriz de testing de Fase 4.1.C

**Estado de código auditado 2026-10-17:** subfase implementada; gate focal
latest `ok` de 2026-07-27. No certifica cierre de Fase 4.1 ni del árbol actual.
Ver `roadmap/auditoria_codigo_estado_fases_2026-10-17.md`.

## Alcance

Valida cierre de admision, drenaje exacto, sync del backend y Bitcask,
detencion de workers y recuperacion WARM. El gate principal es
`./scripts/verify_fase4_1c.sh`; el profundo es
`./scripts/verify_fase4_1c_testing.sh full`.

| Categoria | Evidencia | Garantia |
|---|---|---|
| Admision | permiso retenido durante cierre | el drain cuenta reservas no enviadas |
| Timeout | reloj Tokio pausado | error tipado, nunca exito falso |
| Productores | 64 productores durante shutdown | todo ACK se recupera exactamente una vez |
| Sync | sink con fallo inyectado | EIO se propaga y cancela workers |
| Batch fallido | persistencia con EIO | `in_flight` no baja antes de publicar fallo |
| Espera de secuencia | fallo seguido de cierre | `Degraded` prevalece y no termina en timeout falso |
| Recovery | SET/SET/DELETE/SET WARM | replay conserva solo la ultima version |
| Crash window | sink detenido antes de I/O | ACK WARM puede perderse antes de persistir |
| Transicion | WARM a COLD con backend detenido | timeout conserva el WARM anterior |
| Loom | cierre contra reserva | no existe admision fuera del contador |
| Miri | cierre focal | rutas ejercitables sin UB |
| Fuzz/Property | stateful y secuencias generadas | orden y estado logico sin panic |
| Mutation | lifecycle y barreras WARM | los tests detectan cambios semanticos |

## Criterio de aprobacion

El cierre bloquea nueva admision, espera permisos, cola e in-flight, sincroniza
el sink y Bitcask, y detiene todos los workers dentro del presupuesto. Un fallo
o timeout se devuelve al llamador. Solo las secuencias que alcanzaron el backend
antes del crash son recuperables; un shutdown exitoso elimina esa ventana.

Este gate cierra 4.1.C, no `io_uring`/`O_DIRECT` de 4.1.D ni los presupuestos
de asignacion y p99 de 4.1.E.

Los scripts usan un trabajo de compilacion, `nice 19` e I/O idle por defecto.
Esto reduce presion sobre el escritorio sin omitir pruebas; puede desactivarse
con `ULTRAKV_VERIFY_LOW_IMPACT=0`.
