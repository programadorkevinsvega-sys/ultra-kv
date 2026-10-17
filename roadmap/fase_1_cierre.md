# FASE 1 - CIERRE TECNICO

Estado de codigo al 2026-10-17: IMPLEMENTADA E INTEGRADA; CIERRE GLOBAL NO RECERTIFICADO
Ultima certificacion historica: 2026-07-27  
Ultima cobertura estructural historica: 2026-07-29 (`pre5-coverage`, `full`, `ok`)  
Gate principal: `scripts/verify_fase1.sh`  
Gate profundo: `scripts/verify_fase1_testing.sh full`

> El cierre anterior queda suspendido por
> `roadmap/fase_pre5_recertificacion_cierre.md`. El reporte full verde del
> 2026-07-29 pertenece a un alcance anterior. La integracion posterior del segundo motor
> RAM requiere nueva cobertura/mutation; exportacion OTEL end-to-end y el gate
> global tambien siguen pendientes. Ver `roadmap/auditoria_codigo_estado_fases_2026-10-17.md`.

## Actualizacion 2026-08-08

Fase 1 queda como cierre historico del KV RAM/TCP original. El transporte
nativo activo ya no es el MVP Bincode/v1: el contrato nativo vigente es
Native v2-only, sin Wincode, CRC, magic/version ni `request_id` por frame.

Estado actual:

- 100% implementado en alcance historico: KV RAM, TTL, TCP persistente,
  limites, shutdown, telemetria local y SDK inicial.
- Implementado despues del cierre historico: Native v2-only, endpoints directos
  por motor, gateway unificado y SDK Rust v2 funcional.
- Incompleto para cierre vigente: coverage/mutation del alcance actual, SDK
  release, SDK Node completo, observabilidad E2E, seguridad de red y gate
  global.

## 1) Alcance cerrado

Fase 1 entrega un KV RAM/TCP single-node para redes controladas:

- `GET`, `SET`, `DEL`, TTL y cambio de politica.
- Runtime DashMap hibrido y runtime shared-nothing RAM/HOT seleccionables.
- DashMap usa expiracion lazy y sweeper por lotes; shared-nothing usa
  expiracion lazy, capacidad estricta y un `HashMap` local por owner thread.
- TCP persistente historico length-prefixed con Bincode y decode borrowed; el
  contrato nativo activo del producto es Native v2-only.
- `KvClient` de una conexion para DashMap y `ShardedKvClient` con routing
  estable para shared-nothing.
- Limites, admision, timeouts, telemetria y apagado ordenado.

No pertenecen a este cierre: auth/TLS, multiplexacion, pool/retries del SDK,
RCU lock-free, `io_uring` o durabilidad final. El
exporter OpenTelemetry se implemento de forma transversal en la
recertificacion pre-5, pero su E2E sigue bloqueante.

## 2) Garantias funcionales

- Key no vacia y limites configurables de key, value y TTL en `KvUseCase`.
- Frame entrante/saliente acotado por el maximo absoluto de 8 MiB.
- Configuracion invalida falla al iniciar; no usa defaults ocultos en runtime.
- Una conexion procesa multiples comandos sin reconectar.
- Payload invalido devuelve error estable; un frame excesivo cierra solo al
  cliente infractor.
- Los errores internos se registran con `tracing` sin filtrar paths al cliente.

## 3) Recursos, lifecycle y observabilidad

- Semaforo bounded limita tareas TCP; exceso se rechaza deterministicamente.
- Idle e I/O timeout son configurables y liberan capacidad.
- `TCP_NODELAY` evita demora de Nagle en solicitudes pequenas.
- SIGINT/SIGTERM detienen admision, cancelan conexiones, drenan tareas dentro
  del grace period y finalizan el sweeper sin `abort` en runtime.
- Spans `tcp.connection`, `tcp.request` y `kv.*` correlacionan IDs locales sin
  registrar keys ni values.
- Metricas atomicas alineadas cubren conexiones, requests, errores, timeouts,
  bytes y latencias; `TcpServerTelemetry` expone snapshots verificables.

## 4) Cumplimiento aplicable de `reglas.md`

| Regla | Estado Fase 1 | Evidencia/propietario posterior |
|---|---|---|
| Alineacion 64B y orderings justificados | CUMPLE | Atomicos compartidos + Loom |
| Allocator dedicado | CUMPLE | `mimalloc` global |
| Unsafe con prueba formal | CUMPLE EN ALCANCE | Fase 1 no introduce `unsafe`; direct I/O de 4.1 se valida por separado |
| TCP persistente binario | CUMPLE EN ALCANCE | Bincode MVP historico; Native v2-only es el contrato actual |
| Recursos y timeouts configurables | CUMPLE | `.env.example` + validacion |
| Cero print debugging/placeholders | CUMPLE | Gate de higiene runtime |
| Fallos y concurrencia | CUMPLE | Suite `fase1_tcp_hardening` |
| Tracing estructurado | CUMPLE | Spans y campos de baja cardinalidad |
| OpenTelemetry end-to-end | PARCIAL PRE-5 | Exporter/stack implementados; E2E y overhead pendientes |
| Auth, TLS y multi-tenant | DIFERIDO | Fases 5.1 y 7 |
| Hot path RCU lock-free | DIFERIDO OBLIGATORIO | Fase 6 |
| O_DIRECT/io_uring | NO APLICA A RAM/TCP | Fase 4.1 |

`DashMap` usa sharding, pero no se describe como lock-free. El servidor tiene
controles defensivos profesionales para red confiable; no es seguro exponerlo
a Internet antes de Fase 5.1.

Shared-nothing tampoco se presenta como reemplazo universal: solo admite HOT,
requiere todos sus endpoints y rechaza claves mal enrutadas. Su implementation,
puerto local y topologia estan aislados conforme a ADR 0007/0008.

## 5) Testing y gates

La cobertura adaptada vive en `doc/test/fase1-testing-matrix.md`:

- Unitarias y properties de limites; snapshots del contrato completo.
- Integracion y E2E por TCP real.
- 16 clientes/1.024 requests concurrentes con estado y metricas exactos.
- Fallos por desconexion, frame excesivo, saturacion, idle y shutdown.
- Loom, Miri, fuzz, mutacion, SAST/dependencias, smoke y carga.
- Ningun test de Fase 1 usa `sleep` fijo para sincronizar.
- `tests/ram_engine_contract.rs` aplica el mismo contrato HOT a ambos motores;
  el gate focal vive en `scripts/verify_shared_nothing_engine.sh`.

El gate principal ejecuta formato, check, suite focalizada, workspace, Loom,
`cargo-deny` y Clippy estricto. El gate profundo agrega Miri, fuzz dinamico,
mutation testing y load smoke.

## 6) Evidencia cuantitativa

Gate profundo:

- Latest: `artifacts/verify/fase1-testing/latest.json`.
- Inmutable: `artifacts/verify/fase1-testing/20260727T002443Z.json`.
- Log: `artifacts/verify/fase1-testing/20260727T002443Z.log`.
- Estado `ok`; duracion `318423 ms`.
- `31 passed`, `0 failed`, `0 ignored`, `0 measured`, `46 filtered out`.
- Fuzz: `2,010,831` ejecuciones sin crash.
- Mutacion: 35 mutantes, 19 detectados, 16 no compilables, 0 sobrevivientes.
- Load smoke RAM: `25170.03 ops/s`, p99 `97 us`, 13.00 MiB aprox.
- Reporte load: `artifacts/load/smoke/1785112198619/report.json`.

Gate principal:

- Latest: `artifacts/verify/fase1/latest.json`.
- Inmutable: `artifacts/verify/fase1/20260727T003103Z.json`.
- Log: `artifacts/verify/fase1/20260727T003103Z.log`.
- Estado `ok`; duracion `6763 ms`.
- `59 passed`, `0 failed`, `0 ignored`, `0 measured`, `13 filtered out`.
- Workspace: `50 passed`; suite focalizada: `8 passed`; Loom: `1 passed`.
- Workspace `4405 ms`; cargo-deny `772 ms`; Clippy `243 ms`.

Gate posterior del motor shared-nothing:

- Latest: `artifacts/verify/shared-nothing-engine/latest.json`.
- Inmutable: `artifacts/verify/shared-nothing-engine/20260730T061211Z.json`.
- Estado `ok`; duracion `11.958 ms`.
- `21 passed`, `0 failed`, `0 ignored`, `0 measured`.
- Incluye unidades de motor/routing/SDK/puerto/metodologia, contrato HOT comun,
  validacion GET bloqueante, ambos composition roots, formato, check y Clippy.
- Regresion GET postintegracion:
  `reports/ultrakv_ram_ultrakv_ram_shared_nothing_redis_memory_valkey_dragonfly_dataset_16384_get/1785390253438/report.json`.
- Shared-nothing conservo el throughput previo dentro de `+1,03%/-1,64%`,
  gano a DashMap en C4/C8, uso 35-41% menos RAM y no registro fallos de
  comando. Ese reporte schema 6 precede la correccion. Schema 7 verifica toda
  la precarga y cada GET medido byte a byte, abortando ante `None`, corrupcion
  o transporte; falta reejecutar GET y luego PUT/Mixed postintegracion.

Mutation testing detecto inicialmente que la frontera inclusiva de TTL dependia
de generacion aleatoria. Se agrego una regresion determinista para `max-1`,
`max` y `max+1`; la repeticion completa cerro con cero sobrevivientes.

## 7) Criterio definitivo

El alcance historico de Fase 1 conserva sus gates funcionales y profundos
verdes. El baseline de cobertura al 100% precede las integraciones
shared-nothing y BitcaskEngine, por lo que no certifica el alcance actual. La
fase recupera el estado `IMPLEMENTADA Y CERRADA` solo despues de cobertura,
mutation, regresion de rendimiento y gate global pre-Fase 5 vigentes.

`verify_fase1.sh` conserva una prohibicion historica de `unsafe` sobre toda
`src/infrastructure`; debe hacerse scope-aware antes de recertificar para no
rechazar el backend directo autorizado de Fase 4.1.

Solo se reabre por una regresion en estas garantias. Los requisitos diferidos
no reabren Fase 1: bloquean sus fases propietarias y `PRODUCTION-READY`.
