# Matriz de Testing y Observabilidad de Fase 1

**Estado de código auditado 2026-10-17:** KV RAM/TCP v2 y SDK están integrados;
los latest `ok` son de 2026-07-27 y preceden la recertificación del alcance
actual. No es cierre vigente. Ver
`roadmap/auditoria_codigo_estado_fases_2026-10-17.md`.

Esta matriz adapta `testing-observabilidad-backend-guia.md` al KV RAM/TCP
single-node. Solo se marca como cubierta una categoria con evidencia
ejecutable.

## Testing

| Categoria | Estado | Evidencia |
|---|---|---|
| Unitarias | Cubierta | TTL/cache, `KvLimits` y `TcpServerConfig` |
| Integracion | Cubierta | `tests/tcp_integration.rs` sobre TCP real |
| Property-based | Cubierta | Limites de key/value/TTL y decoder arbitrario |
| Idempotencia/replay | Cubierta en alcance | SET/DEL repetidos y replay de Fase 0 |
| Snapshot/contrato | Cubierta | Golden Bincode de todas las variantes |
| Concurrencia | Cubierta | 16 clientes TCP, 1.024 requests y Loom de atomicos |
| Mutation testing | Automatizada | `scripts/test_fase1_mutation.sh` |
| Fuzzing | Automatizada | `protocol_v2_decode` sobre cabeceras directas/gateway, SET prestado y respuestas |
| Miri | Cubierta en alcance | Fase 1 no introduce `unsafe`; direct I/O posterior se valida en 4.1.D y pre-5 |
| Load/stress/soak | Automatizada | Smoke TCP + `scripts/test_load_profiles.sh` |
| Chaos/fallos | Cubierta | Desconexion, frame excesivo, capacidad, idle y shutdown |
| Integridad | Cubierta | Modelo aleatorio y roundtrip concurrente exacto |
| SAST/dependencias | Cubierta | Clippy estricto y `cargo-deny` |
| Smoke/E2E | Cubierta | Cliente SDK -> TCP -> caso de uso -> almacenamiento |

Restore de disco pertenece a Fase 2. Los flujos de usuarios, pagos, S3, NATS,
PostgreSQL, Qdrant y UI de la guia general no existen en este repositorio.

## Observabilidad

- Spans estructurados `tcp.connection`, `tcp.request` y `kv.*`.
- Correlacion local por `connection_id` y `request_id`, sin registrar keys o
  values.
- Contadores monotonicamente atomicos de conexiones, requests, errores,
  timeouts, bytes y latencia maxima/acumulada.
- Snapshot verificable mediante `TcpServerTelemetry`.
- Metricas de cache, disco, WAL, promotion y eviction mediante `EngineStats`.

El exporter OpenTelemetry, dashboards, exemplars, SLO/error budget, alertas y
runbooks operativos son gates de Fase 6/release. No se presentan como
implementados por esta fase.

## Ejecucion

- Gate principal: `scripts/verify_fase1.sh`.
- Gate ampliado: `scripts/verify_fase1_testing.sh quick`.
- Gate profundo: `scripts/verify_fase1_testing.sh full`.
- Soak prolongado: `SOAK_SECONDS=21600 scripts/test_load_profiles.sh soak`.

Las pruebas no usan pausas fijas como sincronizacion. Esperan estado observable
con deadlines y usan puertos/directorios efimeros.
