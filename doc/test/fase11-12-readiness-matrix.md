# Fases 11 y 12 — Matriz de implementación y readiness

Auditoría estática: 2026-10-17. Se mantienen las fases 11 y 12 y sus objetivos
originales en `roadmap/roadmap_01.md`; ambas están **no implementadas como
funciones de producto**. No se ejecutaron pruebas. Ver el
[informe maestro](../../roadmap/auditoria_codigo_estado_fases_2026-10-17.md).

| Fase/área | Código encontrado | Estado | Prerequisitos/falta |
|---|---|---|---|
| 11 — Ingesta analítica | No se encontraron módulos de producto | No implementada | Definir contrato de eventos confirmados, orden, idempotencia, retención y backpressure |
| 11 — Agregaciones/vistas/ventanas | No se encontraron módulos de producto | No implementada | Planner, count/sum/avg/min/max/group by, vistas incrementales y ventanas con replay |
| 11 — DSL/columnar/distribución | No se encontraron módulos de producto | No implementada | ADR, parser/optimizer, almacenamiento columnar opcional y scatter/gather si cluster se certifica |
| 12 — Contrato RESP | No se encontró parser ni servidor RESP bajo `src/` | No implementada | Decidir subset y errores; implementar RESP con límites, golden tests, fuzz y mutation |
| 12 — Comandos Redis | No se halló Command Layer RESP | No implementada | Definir strings/TTL/introspection y estructuras seleccionadas, preservando policy y durabilidad |
| 12 — Estructuras hashes/sorted sets | No se encontraron implementaciones de producto | No implementada | ADRs, semántica por storage target, persistencia, recovery y contratos |
| 12 — Compatibilidad/seguridad | Benchmark contra Redis no es compatibilidad de servidor; gateway Native v2 ya tiene controles propios de Fase 5.1 | No implementada como contrato RESP | Compatibilidad con clientes reales, adaptar/autenticar comandos RESP, límites, benchmarks equivalentes y release |

La biblioteca `redis` y los runners de benchmark son clientes/adaptadores de
comparación. No cuentan como servidor Redis compatible. El protocolo activo de
UltraKV es Native v2; no afirmar RESP/paridad hasta que exista implementación y
gates propios.
