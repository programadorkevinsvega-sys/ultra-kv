# Matriz de testing de Fase 4.C

**Estado de código auditado 2026-10-17:** serialización/transiciones
implementadas; gates focales latest `ok` son de 2026-07-28. No certifican el
árbol actual ni Fase 4 completa. Ver
`roadmap/auditoria_codigo_estado_fases_2026-10-17.md`.

## Alcance

Valida las 16 transiciones HOT/WARM/COLD/PERSISTENT, DELETE, TTL y orden de
mutaciones por clave. El gate principal es `./scripts/verify_fase4c.sh`; el
profundo es `./scripts/verify_fase4c_testing.sh full`.

| Categoria | Evidencia | Garantia |
|---|---|---|
| Matriz 4x4 | 16 transiciones reales | clase y placement finales correctos |
| Identidad | diagonal de la matriz | SET_POLICY conserva valor y contrato |
| DELETE | cuatro clases | HOT sin I/O; WARM ordenado; COLD/PERSISTENT durable |
| Tombstone WARM | DELETE seguido de GET | no hay resurreccion durante persistencia |
| TTL | cuatro clases y reemplazo | durabilidad por clase y no borra version nueva |
| Serializacion | disco bloqueable | SET/DELETE/SET_POLICY no se solapan por clave |
| Escalabilidad | dos stripes distintos | claves independientes progresan |
| Fault injection | fallo de append/delete | la transicion restaura estado anterior |
| Limpieza interna | secuencia/tombstone/version confirmados | no quedan metadatos por clave |
| Property-based | 48 secuencias de hasta 47 ops | modelo y motor coinciden en cada paso |
| Fuzz stateful | hasta 32 ops por entrada | invariantes bajo input arbitrario |
| Loom/Miri | admision y rollback focal | interleavings y memoria validos |
| Mutation | transiciones/TTL/delete | sensibilidad real de asserts |

## Criterio de aprobacion

Cada mutacion de una clave cruza un lock alineado por hash estable. Las
operaciones directas esperan la ultima secuencia WARM antes de tocar disco.
HOT solo usa disco para limpiar una clase persistida durante una migracion;
SET/DELETE HOT normales siguen en RAM. TTL revalida la version bajo el mismo
lock antes de emitir el borrado correspondiente a su clase.

El gate solo cierra 4.C cuando mutation termina sin sobrevivientes no
equivalentes. No cubre la telemetria por clase y percentiles de 4.D.
