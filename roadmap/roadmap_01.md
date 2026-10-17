# ROADMAP_01 - UltraKV Hybrid Storage Engine (Rust)

Estado del documento: FUENTE DE VERDAD TECNICA  
Ultima auditoria documental anterior: 2026-08-08
Auditoria estatica de codigo: 2026-10-17 — ver
`roadmap/auditoria_codigo_estado_fases_2026-10-17.md`.
Alcance observado en runtime: KV single-node con dos runtimes RAM oficiales,
Bitcask, TCP nativo v2-only, SDK y gateway. Cluster, Document DB y realtime
tienen componentes de biblioteca, pero no estan integrados al runtime.

Bloqueo actual: Fase 5 no puede declararse cerrada ni pasar a release hasta
cerrar `roadmap/fase_pre5_recertificacion_cierre.md`.

## 1. Objetivo

Construir un motor KV hibrido en Rust que evolucione desde un single-node
profesional hacia un producto durable, seguro, observable y comparable con
Redis. Cada estado del roadmap debe corresponder a codigo, pruebas y evidencia
presentes; ningun objetivo futuro se declara implementado por anticipado.

## 2. Como interpretar los estados

- `IMPLEMENTADA, NO RECERTIFICADA`: el alcance existe, pero no satisface aun
  la politica integral de cobertura, trazabilidad y observabilidad.
- `IMPLEMENTADA Y CERRADA`: solo se permite con el gate pre-Fase 5 vigente.
- `EN HARDENING`: funciona, pero faltan garantias para produccion.
- `EN PROGRESO`: existe una implementacion parcial util.
- `NO INICIADA`: solo existe especificacion.
- `PRODUCTION-READY`: solo se usa cuando pasan todos los gates de la seccion 9.

Una fase cerrada puede mantener mejoras compatibles. Solo se reabre si falla
una garantia que pertenecia expresamente a su alcance.

## Actualizacion 2026-08-08

Estado funcional nuevo ya integrado:

- Native TCP v1 fue retirado del alcance activo. El contrato nativo canonico es
  Native v2 directo/gateway segun ADR 0003 y ADR 0012.
- Native v2 no usa magic, version, flags, CRC, Wincode ni `request_id` por
  frame. Endpoint directo: request `opcode:u8 | payload_len:u32-le | payload`;
  gateway: `target:u8 | opcode:u8 | payload_len:u32-le | payload`; response:
  `status:u8 | payload_len:u32-le | payload`.
- HOT vuelve a ser exclusivamente DashMap en `main`. El experimento SCC queda
  descartado para el estado actual por peor RSS y sin ventaja sostenida.
- El SDK Rust, benchmark y servidor usan Native v2 como contrato nativo unico.

Implementado al 100% en alcance funcional actual: eliminacion de v1 nativo,
configuracion `ULTRA_KV_TCP_V2_*`, path HOT v2 directo, benchmark schema 13 y
SDK Rust v2 funcional. Incompleto para cierre de producto: recertificacion
pre-Fase 5, cobertura canonica vigente, mutation/soak globales, observabilidad
E2E, seguridad de red, release SDK y SDK Node con paridad completa.

## Auditoria de codigo 2026-10-17

La inspeccion del codigo corrige los estados de varias fases posteriores que
se habian marcado como no iniciadas o completadas sin integracion. Cluster,
Document DB y realtime tienen prototipos; no se deben describir como fases
completadas del producto. La cobertura full disponible es de 2026-07-29 y los
fuentes de Document DB/realtime tienen cambios posteriores. No se marco ninguna
fase como cerrada al 100% porque no hay gate global vigente que cubra el arbol
actual. El informe detallado enumera codigo, wiring, pruebas y faltantes por
fase: `roadmap/auditoria_codigo_estado_fases_2026-10-17.md`.

## 3. Estado ejecutivo

| Fase | Estado de código al 2026-10-17 | Implementado observado | Falta principal |
|---|---|---|---|
| 0 - Arquitectura | IMPLEMENTADA; RECERTIFICACION PENDIENTE | Capas y composition root presentes | Cobertura/trazabilidad full actual y gates globales |
| 1 - KV RAM/TCP | IMPLEMENTADA E INTEGRADA; RECERTIFICACION PENDIENTE | Motores RAM, TCP v2, SDK Rust, gateway y modo `all` | Gates actuales para nuevo alcance, seguridad, telemetria y regresion |
| 2 - Bitcask | IMPLEMENTADA E INTEGRADA; RECERTIFICACION PENDIENTE | Repositorio, motores de disco, recovery y lifecycle | Evidencia vigente de durability, errores, soak y observabilidad |
| 3 - Hibrido | IMPLEMENTADA EN EL CAMINO HIBRIDO; RECERTIFICACION PENDIENTE | Cache, placement, eviction, promotion y TTL | Certificar el camino actual junto a motores autonomos |
| 4 - Policy Engine | IMPLEMENTADA FUNCIONALMENTE; ABIERTA | Policy y clases de storage usadas por motores | Resolver gates profundos fallidos y recertificar globalmente |
| 4.1 - Escritura | IMPLEMENTADA FUNCIONALMENTE; ABIERTA | Pipeline bounded, batching y backends POSIX/io_uring/O_DIRECT | Soak/comparativa/mutation/cobertura actuales y gate global |
| Pre-5 - Recertificacion | BLOQUEANTE; PARCIAL | Gates especializados historicos, cobertura full de alcance anterior | Seguridad fallida, gates profundos fallidos y falta gate global vigente |
| 5 - SDK | RUST IMPLEMENTADO; OTROS SDKs DESIGUALES; RELEASE PENDIENTE | Clientes/pools Rust; codigo Go, Node y Python | Paridad, tests por lenguaje, versionado/publicacion y recertificacion |
| 5.1 - Gateway | IMPLEMENTACION SUSTANCIAL; CIERRE PARCIAL | Native v2, AUTH/HEALTH/READY, TLS, ACL/cuotas y rate limit | Seguridad E2E, telemetry/overhead, release; RESP no encontrado |
| 6 - Performance | FRAMEWORK IMPLEMENTADO; CAMPAÑA PARCIAL | Criterion, framework, métricas de proceso/topología y reportes | A/B actual reproducible, equivalencia de protocolo y evidencia de cierre |
| 7 - Cluster | PROTOTIPO PARCIAL, NO INTEGRADO | Código de shard map, RPC, routing, replicación y migración | ACK/quorum, runtime, mTLS/identidad, failover y rebalancing probados |
| 8 - Release base | NO IMPLEMENTADA COMO PROCESO | Runbooks y scripts de verificación | CI/release, SBOM/firma, soporte, despliegue/rollback y gates previos |
| 9 - Document DB | PROTOTIPO CRUD/QUERY EN MEMORIA | Servicio, índices y optimizador exportados como biblioteca | Persistencia, policy real, wiring, API de red y recuperación |
| 10 - Realtime DB | PROTOTIPO EN MEMORIA | Bus, suscripciones, presencia, replay limitado y codec | Log durable real, conexión a writes, transporte y runtime |
| 11 - Analytics/OLAP | NO IMPLEMENTADA | No se hallaron módulos productivos | Diseñar contrato y luego construir ingestion/aggregation/storage |
| 12 - Redis Parity selectiva | NO IMPLEMENTADA COMO SERVIDOR RESP | Native v2 nativo; Redis usado como referencia de benchmark | ADR/alcance, servidor RESP, comandos y gates de compatibilidad |

## 4. Madurez real del producto

| Dimension | Nivel actual | Evaluacion |
|---|---|---|
| Arquitectura | Alta para MVP | Capas y contratos permiten evolucion sin reescribir todo |
| Funcionalidad single-node | Alta para MVP | Operaciones KV, TTL, RAM, disco e hibrido funcionan |
| Memory safety | Alta | Rust safe por defecto; `unsafe` queda acotado a direct I/O/pools y tests, con invariantes documentadas |
| Integridad local | Alta para MVP | Modelo aleatorio, CRC, replay, compaction, corrupcion y restore probados |
| Durabilidad PERSISTENT | Alta local | ACK posterior a `sync_data`, `SIGKILL` y replay verificados |
| Seguridad de red | Media en gateway Native v2, no certificada E2E | Gateway Native v2 con auth, TLS nativo, autorizacion por identidad, cuotas y rate limits; faltan export E2E, fuzz/soak adversarial, hardening de deployment e integracion RESP si se mantiene |
| Optimizacion | Media-alta single-node | Bytes, borrowing, mimalloc, DashMap, shared-nothing owner-thread, prototipo Bitcask directo, atomicos alineados, pool directo e `io_uring`; faltan soak y regression gates finales |
| Observabilidad | Alta en implementacion, no certificada | OTLP, Prometheus, Tempo, Loki, Grafana, Pyroscope, exemplars, fast path TCP y A/B OTEL con presupuestos; faltan E2E y evidencia `full` de overhead |
| Operacion/Release | Parcial | Shutdown graceful, runbooks y CI de calidad (`.github/workflows/quality.yml`); falta release, SBOM/firma, empaquetado y despliegue/rollback |

Conclusion: UltraKV es un motor single-node serio, modular y medible, con
PERSISTENT durable en almacenamiento local. Todavia no es correcto llamarlo
seguro para Internet ni production-ready.

## 5. Arquitectura actual y arquitectura objetivo

Flujo implementado por ADR 0011:

```text
UltraKvClient direct/unified
  ├── HOT            -> HotEngine
  ├── SHARED_NOTHING -> owner-thread shards
  ├── WARM           -> RAM + pipeline + Bitcask eventual
  ├── COLD           -> Bitcask eventual disk-only
  └── PERSISTENT     -> Bitcask durable disk-only

UnifiedGateway -> cinco pools bounded -> mismos endpoints
```

`ULTRA_KV_ENGINE` se decide solo en bootstrap. `all` inicia los cinco motores
y el gateway simultáneamente; cada motor conserva namespace, endpoint,
presupuesto, directorio y shutdown independientes. No existe fallback,
`SET_POLICY` v2 ni búsqueda cruzada. DashMap/KvUseCase y BitcaskEngine quedan
como baselines históricos de pruebas y benchmark, no como selectores de
producción.

Objetivo de Fase 5.1: RESP y otros gateways traducen al mismo contrato dirigido
sin introducir una segunda semántica de almacenamiento. El motor nunca depende
de RESP, HTTP ni detalles de autenticación del gateway.

Flujo objetivo posterior a Fase 8:

```text
Client SDK / Gateway
        |
        v
Command + Document API
        |
        +--> Query / Index Engine
        +--> Event Bus / Subscriptions
        +--> Analytics Pipeline
        |
        v
Hybrid Storage Engine
        |
        v
Cluster Router + Shard Nodes
```

Invariante posterior: Document DB, realtime y analytics consumen contratos del
Command Layer y del motor KV; no duplican parsers, seguridad ni durabilidad.

## 6. Garantias ya implementadas

- Cache concurrente por shards, sin mutex global para toda la RAM.
- TTL lazy + sweeper por lotes para registros residentes en cache.
- Bitcask segmentado con CRC, KeyDir, replay y truncado de cola parcial.
- Rotacion y compactacion runtime con conservacion del ultimo estado vivo.
- ACK durable, flush autonomo, sync de shutdown y fsync de directorio.
- Replay con limites previos a reserva y recovery verificado por `SIGKILL`.
- Eviction RAM -> disco y promotion disco -> RAM por acceso.
- Eviction persiste antes de retirar RAM y revierte admisiones fallidas.
- Promotion concurrente publica una sola copia y falla sin romper GET.
- TTL barre RAM y KeyDir; `items` cuenta claves logicas unicas.
- Configuracion por entorno y validacion de valores principales.
- Seleccion explicita `dashmap|shared_nothing|bitcask`; el tercero es un
  prototipo opt-in no recertificado. Cliente sharded oficial, routing estable
  y rechazo de claves mal enrutadas para shared-nothing.
- Protocolo binario persistente con parser sometido a property testing.
- Limite defensivo de frame de 8 MiB para decode y encode.
- Limites de key/value/TTL, conexiones bounded, timeouts idle/I/O y errores
  publicos sin detalles internos.
- Shutdown graceful de listener, conexiones y sweeper ante SIGINT/SIGTERM.
- Tests unitarios, integracion, propiedades, replay, E2E, Loom, Miri, fuzz,
  mutacion, restore, fallos locales y cero asignaciones en cache aislada.
- Telemetria de cache, disco, WAL, segmentos, promotion y eviction.
- Benchmarking con percentiles de cola y artefactos en varios formatos.

## 7. Riesgos y correcciones prioritarias

### P0 - Correctitud de policy (cerrado)

- HOT produce cero I/O de disco y queda excluido de eviction persistente.
- WARM usa cola bounded y documenta su ventana de perdida.
- Las decisiones por clase viven en una policy declarativa y testeable.

### P1 - Concurrencia e I/O

1. GET Bitcask ya evita open/seek/asignacion por petición mediante
   descriptores persistentes y pread; falta hacer asíncrona la espera del I/O.
2. La compactación ya se agenda fuera del append; falta reducir el tiempo de
   publicación bajo el mutex principal del writer.
3. Recertificar `io_uring`/`O_DIRECT` con mutation vigente, soak mayor que RAM
   y presupuestos p99 finales.
4. Recertificar metricas por clase, histogramas y spans con mutation 4.D en
   cero sobrevivientes.
5. Repetir GET/PUT/Mixed despues de la integracion shared-nothing y bloquear
   regresiones de throughput, p99/p99.9, CPU, RAM y errores.

### P2 - Seguridad y producto

1. Crear Command Layer independiente del transporte.
2. Implementar RESP sobre el mismo Command Layer que consume Native v2.
3. Agregar autenticacion, capability handshake externo y TLS donde aplique,
   sin reintroducir CRC ni versionado por frame nativo.
4. Definir TLS, rate limiting y cuotas por identidad autenticada.
5. Implementar SDK con pool, retries, reconexion y observabilidad.
6. Formalizar Document DB, Realtime DB y Analytics como capas posteriores, no
   como cambios implicitos dentro del KV core.
7. Formalizar paridad selectiva con Redis para evitar scope creep: comandos
   RESP soportados, estructuras core, ACL/rate limiting y exclusiones del
   release inicial.

## 8. Plan por fases

### Fase 0 - Diseno base

Estado: IMPLEMENTADA, NO RECERTIFICADA

Implementado:

- Modelo KV, limites de capa y puertos.
- DDD/Clean practico en `src/domain`, `application`, `infrastructure`,
  `interfaces`, `sdk` y `bootstrap`.
- Bitcask-like seleccionado para el MVP.
- Matriz de testing desde unitarios hasta fuzz, mutacion, E2E y carga.

Fuente de cierre: `roadmap/fase_0_cierre.md`.

Evidencia final:

- `artifacts/verify/fase0/latest.json`.
- Corrida principal: `artifacts/verify/fase0/20260726T230842Z.json`.
- Gate profundo: `artifacts/verify/fase0-testing/20260726T230415Z.json`.
- 37 tests workspace, Loom, Miri, fuzz y mutacion sin sobrevivientes.

### Fase 1 - KV en memoria y TCP nativo MVP

Estado: IMPLEMENTADA, NO RECERTIFICADA

Implementado:

- GET/SET/DEL, TTL, DashMap, servidor async y SDK basico.
- Frames length-prefixed, Bincode y decode con borrowing.
- Limites de key/value/TTL/frame, conexiones bounded y timeouts.
- Telemetria TCP correlacionada y shutdown graceful de runtime.
- Matriz con properties, contrato, E2E, concurrencia, chaos local, Loom, Miri,
  fuzz, mutacion, SAST, smoke y carga.

No incluido: auth/TLS, multiplexacion, protocolo versionado y pool/retries del
SDK se cierran en Fases 5/5.1; RCU y regresion avanzada se cierran en Fase 6.

Fuente de cierre: `roadmap/fase_1_cierre.md`.

Evidencia:

- `artifacts/verify/fase1/latest.json`.
- `artifacts/verify/fase1-testing/latest.json`.
- Gate profundo `20260727T002443Z`: 31 tests, 2.010.831 fuzz runs,
  35 mutantes sin sobrevivientes y load smoke verde.

### Fase 2 - Persistencia Bitcask durable

Estado: IMPLEMENTADA, NO RECERTIFICADA

Implementado:

- Segmentos append-only, KeyDir, CRC, replay acotado, rotacion y compaction.
- API eventual/durable; PERSISTENT confirma despues de `sync_data`.
- Flush por umbral y timer, sync coordinado al apagar y fallback en `Drop`.
- Protocolo de fsync de directorio para create/rotate/rename/delete.
- Recovery por `SIGKILL`, rollback de append, limpieza de temporales y
  telemetria de fallos.
- Property tests, Miri, fuzz, mutacion y restore drill verdes. Carga NVMe
  ejecutada como sonda smoke (1 s, sin warm-up, una repeticion); no es un
  baseline de capacidad. Ver condiciones completas y variacion entre
  corridas en `roadmap/fase_2_cierre.md`.

Fuera de alcance: pipeline async, `io_uring`/`O_DIRECT` (Fase 4.1),
encryption-at-rest (Fase 5.1/8) y replicacion (Fase 7).

Fuente de cierre: `roadmap/fase_2_cierre.md`.

Evidencia:

- `artifacts/verify/fase2/latest.json`.
- `artifacts/verify/fase2-testing/latest.json`.
- Gate profundo `20260727T011154Z`: 24 tests, 1.947 fuzz runs, 23 mutantes
  sin sobrevivientes.
- Load smoke NVMe verde en la sonda de 1 segundo descrita arriba; pendiente
  un benchmark reproducible (warm-up, repeticiones, concurrencia variable,
  dataset mayor a RAM) antes de comparar Disk vs Hybrid como capacidad real.

### Fase 3 - Motor hibrido RAM + disco

Estado: IMPLEMENTADA, NO RECERTIFICADA

Implementado:

- Approx-LFU/LRU, eviction persist-before-remove y capacidad acotada.
- Promotion por umbral con publicacion unica bajo concurrencia.
- Rollback ante fallo de eviction/promotion y orden disk-first por placement.
- TTL proactivo en RAM/KeyDir e `items` logicos sin duplicados.
- Telemetria de latencias, fallos y remociones TTL.
- Matriz con properties, Loom, Miri, SCA, fuzz, mutacion, smoke y carga.

Fuera de alcance: HOT estrictamente RAM-only, WARM async, `io_uring`, seguridad
de red y comparaciones de producto. Se cierran en Fases 4-6.

Fuente de cierre: `roadmap/fase_3_cierre.md`.

Evidencia:

- `artifacts/verify/fase3/latest.json`: `20260727T021536Z`, 79 tests
  contabilizados, 0 fallos.
- `artifacts/verify/fase3-testing/latest.json`: `20260727T021601Z`, 23 tests,
  23.001 fuzz runs y 20 mutantes sin sobrevivientes.
- `artifacts/load/fase3-full/1785119025778/report.json`: 12 corridas Hybrid,
  0 operaciones fallidas y eviction real en las seis corridas del escenario.

### Fase 4 - Policy Engine estricto

Estado: IMPLEMENTADA, NO RECERTIFICADA; 4.A-4.D DEBEN PASAR EL GATE PRE-FASE 5

Contrato obligatorio:

- `HOT`: `SET -> RAM -> ACK`; cero disk writes/tombstones/sync.
- `WARM`: `SET -> RAM -> enqueue -> ACK`; persistencia eventual async.
- `COLD`: disco como fuente primaria; promotion solo por regla explicita.
- `PERSISTENT`: `SET -> append -> sync_data -> publish/ACK`.

Entregables:

- Policy decisions fuera de branches ad-hoc del caso de uso (4.A cerrado).
- HOT con capacidad estricta y cero I/O; WARM con
  `reserve -> RAM -> enqueue -> ACK`, rollback y eviction por version
  (4.B cerrado).
- Matriz 4x4, DELETE/TTL class-aware y serializacion por clave cerrados en
  4.C con gate profundo y mutation sin sobrevivientes.
- Tracking de frecuencia y promotion/demotion configurables.
- Metricas por clase: accepted, rejected, queued, persisted, promoted,
  demoted, deleted, expired, durable ACK y lag.
- Histogramas p50/p90/p99/p99.9/p99.99, spans comando->policy->cache->WARM->WAL,
  alertas tipadas y runbook operativo (4.D implementada).

Tests obligatorios:

- `hot_set_has_zero_disk_writes`.
- `hot_capacity_pressure_never_persists_hot`.
- `warm_set_ack_before_durable_flush`.
- `warm_queue_eventually_persists`.
- `warm_crash_window_is_explicit`.
- `persistent_use_case_set_requires_sync_before_ack` (cubierto en Fase 2).
- `durable_ack_survives_sigkill_and_replay` (cubierto en Fase 2).
- `cold_delete_reports_existing_key` (cubierto en 4.C).
- `stats_count_unique_logical_items` (cubierto en Fase 3).
- `expired_disk_record_is_removed_from_live_index` (cubierto en Fase 2).

DoD:

- Todos los tests anteriores pasan.
- `artifacts/verify/fase4/` contiene JSON, log y `latest.json`.
- El contrato publico documenta consistencia y ventana de perdida por clase.

Documento de cierre: `roadmap/fase_4_cierre.md`.

Evidencia 4.A:

- `artifacts/verify/fase4a/latest.json`: `20260727T034020Z`, 19.788 ms,
  90 tests contabilizados, 0 fallos.
- `artifacts/verify/fase4a-testing/latest.json`: `20260727T025232Z`,
  148.942 ms, Miri/SCA/mutation verdes y 0 mutantes sobrevivientes.

Evidencia 4.B:

- `artifacts/verify/fase4b/latest.json`: `20260727T080204Z`, 134 tests
  contabilizados, 0 fallos y 1 ignorado.
- `artifacts/verify/fase4b-testing/latest.json`: `20260727T080233Z`, 25 tests,
  47.884 fuzz runs y 36 mutantes sin sobrevivientes ni timeouts.

Evidencia 4.C cerrada:

- `artifacts/verify/fase4c/latest.json`: `20260727T225749Z`, 115.488 s,
  149 tests contabilizados, 0 fallos y 1 fixture ignorado.
- `artifacts/verify/fase4c-testing/latest.json`: `20260727T230151Z`,
  104.263 s; matriz, Loom, Miri, SCA y 4.925 ejecuciones fuzz sin crashes.
- `artifacts/verify/fase4c-mutation/latest.json`: `20260727T230143Z`, 68
  mutantes, 8 capturados, 60 no viables, 0 sobrevivientes y 0 timeouts; el
  SHA-256 del alcance es validado por el gate profundo.

Evidencia 4.D implementada:

- `artifacts/verify/fase4d/latest.json`: `20260728T020240Z`, 13.882 s,
  173 tests contabilizados, 0 fallos y 1 ignorado.
- `artifacts/verify/fase4d-testing/latest.json`: `20260728T030446Z`,
  fallo en mutation; unitarias, integracion, Miri, SAST/SCA y fuzz pasaron.
  Mutation reporto 143 mutantes, 63 capturados, 23 no viables y 57
  sobrevivientes antes del hardening de tests. Falta repetir el gate profundo
  con los cambios actuales.
- `artifacts/verify/fase4-testing/latest.json`: `20260728T024018Z`, fallo
  por arrastrar `fase4d-testing`; no cierra Fase 4.

### Fase 4.1 - Pipeline de escritura optimizado

Estado: IMPLEMENTADA, NO RECERTIFICADA; 4.1.A-4.1.E DEBEN PASAR EL GATE PRE-FASE 5

Ya existe:

- Contratos de comando, secuencia, replay idempotente, admision y salud WARM.
- Cola bounded particionada, workers persistentes, batching adaptativo
  ops/bytes/tiempo, backpressure tipado, retry/degradacion, metricas y
  `DiskWarmBatchSink` independiente del backend.
- Seis variables bounded cargadas y validadas desde `.env`.
- `ULTRA_KV_WAL_SYNC_EVERY_N_WRITES`.
- `ULTRA_KV_WAL_SYNC_MAX_INTERVAL_MS`.
- Telemetria de flush y profundidad maxima observada.
- Timer real independiente de nuevas escrituras.
- Admision terminal, drain de permisos/cola/in-flight, sync final y detencion
  acotada de workers.

Pendiente:

- Mutation vigente de 4.1.D con 0 sobrevivientes.
- Reporte 4.1.E schema v2 con cinco repeticiones, budgets p99 y soak mayor
  que RAM.
- Gate global `./scripts/verify_fase4_1_testing.sh full` en estado `ok`.

Variables implementadas en 4.1.A:

- `ULTRA_KV_WARM_WORKER_THREADS`.
- `ULTRA_KV_WARM_QUEUE_CAPACITY`.
- `ULTRA_KV_WARM_ENQUEUE_TIMEOUT_MS`.
- `ULTRA_KV_WARM_PERSISTENCE_TIMEOUT_MS`.
- `ULTRA_KV_WAL_BATCH_MAX_OPS`.
- `ULTRA_KV_WAL_BATCH_MAX_BYTES`.
- `ULTRA_KV_WAL_BATCH_MIN_MS`.
- `ULTRA_KV_WAL_BATCH_MAX_MS`.

Documento de cierre: `roadmap/fase_4_1_cierre.md`.

Evidencia 4.1.A:

- `artifacts/verify/fase4_1a/latest.json`: `20260727T034040Z`, 9.077 ms,
  100 tests contabilizados y 0 fallos.
- `artifacts/verify/fase4_1a-testing/latest.json`: `20260727T032937Z`,
  629.468 ms, 3.749.795 fuzz runs, Loom/Miri verdes y 0 mutantes
  sobrevivientes.

Evidencia 4.1.B:

- `artifacts/verify/fase4_1b/latest.json`: `20260727T064646Z`, 127 tests
  contabilizados y 0 fallos.
- `artifacts/verify/fase4_1b-testing/latest.json`: `20260727T063751Z`,
  430.268 fuzz runs y 69 mutantes sin sobrevivientes.

Evidencia 4.1.C:

- `artifacts/verify/fase4_1c/latest.json`: `20260727T205542Z`, 149 tests,
  0 fallos y 1 ignorado.
- `artifacts/verify/fase4_1c-testing/latest.json`: `20260727T210005Z`,
  Loom/Miri/SCA verdes, 16.034 fuzz runs y 51 mutantes sin sobrevivientes.

Evidencia 4.1.D implementada:

- `artifacts/verify/fase4_1d/latest.json`: `20260728T020310Z`, 9.914 s,
  178 tests contabilizados, 0 fallos y 1 ignorado.
- `artifacts/verify/fase4_1d-testing/latest.json`: `20260727T235144Z`,
  4.278.488 ms, Miri verde y fuzz `direct_io_contract` con 4.214 ejecuciones
  sin crashes. El JSON vigente no registra mutation; falta recertificar.

Evidencia 4.1.E implementada:

- `artifacts/verify/fase4_1e/latest.json`: `20260728T020337Z`, 43.582 s,
  allocation gate, benchmark compilable, soak compilable y Clippy verde.
- `artifacts/verify/fase4_1e-testing/latest.json`: `20260727T234159Z`,
  46.670 s y comparacion Criterion POSIX/io_uring ejecutada.
- `reports/fase4_1e/latest.json`: NVMe `<NVME_DATA_ROOT>`,
  ext4, payload 256 B, batch de 16 operaciones, 50 muestras, warm-up 2 s y
  medicion 8 s. Falta schema v2, cinco repeticiones y soak mayor que RAM con
  el script actual.

### Fase 5 - SDK Rust profesional

Estado de codigo al 2026-10-17: SDK RUST IMPLEMENTADO; RELEASE NO CERTIFICADO; SDKs NO RUST DESIGUALES

La separación de destinos y el SDK común se ejecuta mediante
`roadmap/motores_independientes_sdk_unificado.md` y ADR 0011. MI.0 está cerrada;
MI.1-MI.7 están funcionalmente implementadas y no recertificadas globalmente.

Ya existe:

- `UltraKvClient` con `hot`, `shared_nothing`, `warm`, `cold` y `persistent`.
- Builders publicos `UltraKvClientConfig::direct` y
  `UltraKvClientConfig::unified` para configurar clientes release sin depender
  exclusivamente de `.env`.
- Selector `UltraKvClient::pool_for(EngineTarget)` para codigo generico por
  destino.
- Cinco pools persistentes bounded, cancel-safe y con timeout tipado.
- Contrato Native v2-only: endpoint directo de 5 bytes, gateway de 6 bytes,
  respuestas ordenadas por conexion y errores tipados.
- Endpoints Native v2 independientes para los cinco motores.
- HotEngine y SharedNothingEngine RAM-only con targets y topologías distintas.
- Shared-Nothing sirve el mismo protocolo Native v2 sin selector de versión.
- Cliente `ShardedKvClient` que conserva routing por hash y ejecución
  en el worker propietario.
- WarmEngine con RAM/pipeline/Bitcask propios, ColdEngine eventual disk-only y
  PersistentEngine durable disk-only.
- `UnifiedGateway` stateless con pool bounded por destino y backpressure.
- Runtime `all` y E2E que prueban cinco valores independientes para la misma
  clave mediante rutas directas y unificadas.
- Evidencia focal verde en `artifacts/verify/mi1-protocol-foundation/latest.json`
  y `artifacts/verify/mi2-hot-engine/latest.json`.
- Documentacion de release versionada en `sdks/rust/README.md`.
- Hay clientes/bindings Go, Node.js y Python en `sdks/`; Go y Python son
  clientes HOT directos en el código observado, mientras Node expone wrapper
  TypeScript con modo direct/unified. Ninguno se puede equiparar a paridad
  completa del SDK Rust sin ejecutar y completar sus matrices de plataforma,
  contrato y release. No son clientes Redis por RESP.

Pendiente:

- Para declarar release técnico del SDK Rust todavía falta evidenciar
  compatibilidad, packaging y gates del alcance actual: health/readiness del
  gateway, RED/USE SDK/gateway, caos, cobertura canónica, mutation MI.3-MI.7,
  fuzz, recovery, soak NVMe y overhead directo/unificado.
- Sigue bloqueando el release production-ready del producto completo:
  recertificacion Pre-5, seguridad de red, auth/TLS/rate limiting y
  observabilidad E2E.

### Fase 5.1 - Gateway publico y seguridad

Estado: PARCIAL ALTA

Puertos por defecto:

- RESP: `6379`, configurable con `ULTRA_KV_RESP_BIND_ADDR`.
- Native v2: endpoints directos por motor y gateway unificado existentes.

Comandos comunes minimos:

- `PING`, `GET`, `SET`, `DEL`, `INFO`.

RESP (objetivo aún no implementado en el árbol auditado):

- Se conserva como objetivo de compatibilidad con clientes Redis para el
  subconjunto que se apruebe.
- Respuestas objetivo: OK, bulk string, nil, integer y error.
- Parser incremental con limites y fuzzing requeridos antes de implementarlo.
- No hay parser/servidor RESP en `src/`; Redis no puede conectarse a UltraKV
  mediante su protocolo actual. El contrato disponible es Native v2.

Native v2:

- Contrato activo ya implementado: direct request
  `opcode:u8 | payload_len:u32-le | payload`, gateway request
  `target:u8 | opcode:u8 | payload_len:u32-le | payload`, response
  `status:u8 | payload_len:u32-le | payload`.
- No hay `request_id`, CRC, magic, version ni Wincode en el frame activo.
- Las respuestas se correlacionan por orden estricto dentro de cada conexion.
- Cualquier negociacion de capacidades/auth debe vivir antes o encima del
  contrato v2, no dentro de cada frame.
- SET avanzado con attrs queda pendiente en Command Layer futuro, no en el
  frame v2 actual:
  `storage`, `ttl`, `compression`, `encrypt`, `replicas`, `priority`.

Seguridad minima:

- Implementado: auth obligatoria configurable en gateway Native v2 mediante
  opcode `AUTH`, comparacion resistente a timing y cierre tras credencial
  invalida.
- Implementado: identidad autenticada opcional mediante payload
  `identity:token`, ACL por comando, ACL por prefijo de key y cuotas por
  identidad compartidas entre conexiones.
- Implementado: `HEALTH` local del gateway y `READY` autenticado/autorizado por
  `EngineTarget` usando el mismo pool bounded del trafico real.
- Implementado: rate limit por conexion y ventana fija; el modo publico falla
  al iniciar si no declara auth, rate limit y proteccion TLS.
- Implementado: codigos de error deterministicos para auth y rate limit sin
  filtrar paths o detalles internos.
- Implementado segun ADR-0013: TLS nativo con `rustls`, carga PEM de cert/key,
  fail-closed ante configuracion incompleta, test de handshake real y pruebas
  negativas de certificado/llave/cliente incorrecto.
  `ULTRA_KV_GATEWAY_TLS_MODE=external` queda como escape explicito para
  Envoy/NGINX/ALB, y `off` solo para desarrollo/redes no publicas.
- Implementado: metricas internas del gateway activadas por
  `ULTRA_KV_METRICS_ENABLED`, incluyendo TLS ok/fail, auth ok/fail, rate limit,
  errores por categoria, requests por target y latencia global/por target.
- Implementado: runbook operativo
  `doc/operations/gateway-security-runbook.md` para TLS native/external/off,
  generacion y rotacion de certificados y diagnostico de handshake.
- Pendiente: export OTEL/Prometheus y dashboards del gateway, hot reload de
  certificados si se adopta, handshake de capacidades y contrato publico RESP
  si se mantiene como superficie externa.

Contract tests:

- Implementado: contrato Native v2 para opcodes de control, auth invalida,
  health/readiness, ACL/cuotas por identidad, TLS negativo, saturacion de pools
  y limites de frame actuales.
- Pendiente: RESP y Native produciendo el mismo estado mediante un Command
  Layer comun; capability mismatch y fuzzing combinado RESP/Native
  sin panic ni asignaciones no acotadas.

### Fase 6 - Concurrencia, observabilidad y performance

Estado: EN PROGRESO PARCIAL

Ya existe:

- Criterion, tests de asignacion y framework de escenarios.
- Percentiles p50/p90/p95/p99/p99.9 y reportes JSON/CSV/HTML/Markdown/SVG.
- Comparaciones historicas contra Redis-like engines.
- Un unico `benchmark_framework`; el runner legado fue retirado y
  `scripts/run_benchmarks.sh` conserva compatibilidad de flags/artefactos.
- Esquema de reporte v13 con operaciones por tipo, bytes logicos, contadores
  completos de WAL/segmentos/recovery/compaction, gauges finales y metricas
  derivadas de almacenamiento sin instrumentacion por operacion. Declara el
  ciclo de preparacion, mantiene checkpoints atomicos y reutiliza un baseline
  verificado solo cuando las escrituras pueden restaurarse completamente.
- Perfiles BitcaskEngine eventual/COLD y durable/PERSISTENT comparables con
  Disk/Persistent. PUT no expirante usa valores deterministas y relee fuera de
  la ventana medida cada clave que recibio ACK; fallos o corrupcion invalidan
  el caso.
- BitcaskEngine microagrupa SET por clave con cola bounded, usa un sync por
  lote durable, mantiene lectores persistentes con pool alineado y ejecuta el
  check de compactación en background. Los tamaños de segmento 8/64/256 MiB y
  POSIX/io_uring siguen pendientes de evidencia comparativa actual.

Pendiente:

- Corregir paths relativos que generan reportes anidados.
- Comparar UltraKV vs Redis usando RESP en ambos.
- Comparar RESP vs Native dentro de UltraKV con la misma matriz.
- Repeticiones suficientes, intervalos de confianza y datasets mayores a RAM.
- Perf/Flamegraph, contention profiling y regresion automatica de p99.
- Extender los spans OpenTelemetry existentes a los gateways futuros y cerrar
  presupuestos de overhead bajo carga.

### Fase 7 - Escalabilidad y cluster

Estado de codigo: PROTOTIPO PARCIAL, NO INTEGRADO AL RUNTIME, NO CERRADO
Auditoria: 2026-10-17; ver `roadmap/auditoria_codigo_estado_fases_2026-10-17.md`.

Objetivo: convertir el single-node en un cluster con ownership de keys,

routing transparente y red privada verificable, sin fingir memoria compartida
fisica ni duplicar todo en todos los nodos.

Subfases obligatorias:

- 7.A Node identity y VPC-only: `node_id`, private IP, region, zone, capacity,
  health local y rechazo de trafico publico node-to-node.
- 7.B Shard map global: consistent hashing o hash slots, ownership de keys,
  versionado de mapa y cache de routing en memoria.
- 7.C Routing/RPC: resolver local/remoto, forwarding GET/PUT, redirecciones,
  pooling entre nodos y errores deterministas cuando el owner no esta
  disponible.
- 7.D Replication/failover: primary/replica, quorum o consenso, selective
  replication para hot/critical/session data y promocion controlada.
- 7.E Rebalancing: migracion de shards online, background sync, validacion de
  checksums y zero downtime expansion.
- 7.F Unified Memory Fabric: namespace logico global, `GlobalKeySpace`, shard
  resolver, co-location de requests por nodo, locality awareness y hot-key
  replication.
- 7.G Cluster observability/chaos: metricas por nodo de CPU, RAM, NVMe,
  request rate, lag de replication, routing latency, partitions y recovery.

Entregables generales:

- Sharding estable y rebalancing.
- Membresia/descubrimiento.
- Replicacion y consenso con quorum.
- Backpressure de replicacion y recovery de snapshots.
- mTLS o identidad de nodo, rotacion de credenciales y autorizacion.
- Aislamiento de tenant desde la derivacion de clave.
- Chaos tests deterministas: crash, partition y latency.

Implementacion observada en codigo: existen tipos/configuracion de identidad,
hash slots, shard map, router, RPC server/client/pool, replication manager y
slot migration manager, ademas de `tests/cluster_shard_map.rs`,
`tests/cluster_rpc_routing.rs` y `tests/cluster_chaos.rs`. Por tanto, no es
correcto describir la fase como “sin código”.

Limites encontrados: `src/main.rs` no crea `ClusterConfig`, `ClusterRouter` ni
`ClusterRpcServer`; la selección oficial del runtime sigue siendo single-node.
El handler de replica no registra ACK en `ReplicationManager`, aunque el
camino de quorum espera esos ACK. El filtro de IP privada no equivale a
autenticación de nodo o mTLS. Por tanto, la fase sigue siendo prototipo: no se
declara routing de producto, quorum, failover o rebalancing cerrado. Mantener
todos los objetivos 7.A-7.G anteriores como alcance pendiente hasta integrar
y validar cada uno.

### Fase 8 - Release de producto base

Estado: NO INICIADA COMO FASE DE RELEASE; CI DE CALIDAD PARCIAL EXISTENTE

Resultado esperado:

- Single-node production-ready antes de habilitar cluster por defecto.
- Documentacion operativa, migraciones, backup/restore y compatibilidad.
- Matriz de soporte Linux/filesystem/hardware.
- SLO de disponibilidad, durabilidad y p99.
- Release reproducible con SBOM, auditoria de dependencias y artefactos firmados.

### Fase 9 - Document DB / Mongo-like layer

Estado de codigo: PROTOTIPO CRUD/QUERY EN MEMORIA, NO INTEGRADO AL RUNTIME
Auditoria: 2026-10-17; ver `roadmap/auditoria_codigo_estado_fases_2026-10-17.md`.

Objetivo: agregar una capa documental sobre el motor KV sin romper el core ni

duplicar el Command Layer.

Entregables:

- Collections (`users`, `orders`, `sessions`) con namespace estable.
- Modelo `Document { id, data }` basado en `serde_json::Value` inicialmente.
- API documental: `insert`, `get(collection, id)`, `delete` y update parcial.
- Modos por documento: `Cache`, `Database` y `Hybrid`, mapeados a las clases
  HOT/WARM/COLD/PERSISTENT sin saltarse policy.
- Index registry por `collection.field`.
- Hash index para igualdad, BTree/range index para comparaciones y composite
  index como extension posterior.
- Query JSON con `$eq`, `$gt`, `$lt`, `$in`, `$and` y `$or`.
- Query optimizer con seleccion de indice y fallback controlado a scan.
- Escrituras atomicas por documento, WAL/retry a nivel documento y recovery.
- En cluster, fan-out queries, merge, sort, paginate y deduplicate.

Gates minimos: contract tests KV/document, property tests de queries, fuzz de
parser JSON, mutation de optimizer, recovery de indices y benchmarks con y sin
indice.

Implementacion observada en codigo: `DocumentService`, `DocumentEngine`,
`IndexRegistry` y `QueryOptimizer` implementan CRUD, actualizacion parcial,
consultas, indices hash/BTree, ordenamiento y paginacion. Hay tests internos y
`tests/document_db_e2e.rs`; los tipos se exportan en `src/lib.rs`.

Limites encontrados: `DocumentEngine` guarda en un `DashMap`, no en Bitcask ni
en los motores autonomos; el modo documental no enruta por la policy KV. No hay
wiring en `src/bootstrap/wiring.rs`, seleccion en `src/main.rs` ni protocolo
de red para documentos. Atomicidad frente a concurrencia, persistencia/recovery,
fuzz/mutation y cobertura actual siguen pendientes. La prueba E2E disponible es
de biblioteca, no de servidor/SDK. Los objetivos anteriores de esta fase se
conservan y no se consideran satisfechos por el prototipo actual.

### Fase 10 - Realtime DB / Subscriptions

Estado de codigo: PROTOTIPO DE BIBLIOTECA EN MEMORIA, NO INTEGRADO A WRITES NI
TRANSPORTE
Auditoria: 2026-10-17; ver `roadmap/auditoria_codigo_estado_fases_2026-10-17.md`.

Objetivo: convertir writes documentales en eventos consumibles por clientes

sin confundir observabilidad interna con realtime de producto.

Entregables:

- Event model `Insert`, `Update`, `Delete` con collection, document id,
  version y timestamp logico.
- Event Bus interno conectado a cada write confirmado.
- Subscription engine por documento, collection y query.
- WebSocket o streaming layer con backpressure, limites y auth.
- Event log durable y replay on reconnect para eventos no entregados.
- Live queries: query inicial, watch de cambios y reevaluacion incremental.
- Registry de subscribers local y, en cluster, registry global por shard/nodo.
- Presence, heartbeat, session tracking y expiracion de sesiones.
- Ordering por key/documento y estrategia explicita para orden distribuido.

Gates minimos: tests de entrega exacta/duplicada, reconnect replay, backpressure
de clientes lentos, fuzz de mensajes, chaos de desconexion y metricas de lag.

Implementacion observada en codigo: existen `RealtimeService`, bus de
broadcast, subscription engine, session/presence manager, replay y codec, con
pruebas en `tests/realtime_subscriptions_e2e.rs`.

Limites encontrados: el servicio no se invoca desde `DocumentService`, el
camino KV ni `main.rs`; no hay servidor WebSocket/streaming conectado. Aunque
la estructura se llama `DurableEventLog`, usa `RwLock<VecDeque<_>>` en memoria,
con capacidad acotada, y se pierde al reiniciar. El replay solo opera sobre lo
que permanece en ese buffer. Backpressure/autenticacion/transporte/recovery
durable y gates integrales siguen pendientes. Se conservan todos los objetivos
10.A y gates anteriores como requisitos, no como funciones completadas.

### Fase 11 - Analytics / Aggregations Engine

Estado: NO INICIADA

Objetivo: separar OLTP y OLAP para consultas agregadas y analitica en tiempo
real alimentada por eventos confirmados.

Entregables:

- Separacion de ruta OLTP (`DB Engine`) y OLAP (`Analytics Engine`).
- Event mirror desde writes/realtime hacia ingestion analitica.
- Pipeline de ingestion con orden, idempotencia y backpressure.
- Aggregation engine: `count`, `sum`, `avg`, `min`, `max` y `group by`.
- Materialized views con actualizaciones incrementales.
- Streaming aggregations con sliding y tumbling windows.
- DSL tipo SQL-lite con parser, execution engine y optimizer basico.
- Columnar storage opcional para scans analiticos.
- En cluster, scatter/gather, parallel aggregation por shard y merge final.

Gates minimos: property tests de agregaciones, replay idempotente, mutation de
planner, benchmarks de vistas materializadas, fuzz de DSL y soak con eventos
continuos.

### Fase 12 - Paridad selectiva con Redis y estrategia de producto

Estado: NO INICIADA

Fuente: `promt/Roadmap09.md`.

Objetivo: definir y ejecutar un subconjunto deliberado de compatibilidad Redis
sin perseguir paridad total ni diluir el foco de UltraKV como motor hibrido
con durabilidad por clave.

Dependencias: Fase 5.1 cerrada para Command Layer, RESP/Native, auth basica y
TLS; Fase 4 cerrada para contrato por clase; Fase 8 antes de compromisos
comerciales publicos.

#### 12.A - Decisiones de producto y alcance

Estado: NO INICIADA

Entregables:

- ADR de licencia y sostenibilidad: BSL/FSL u otra licencia con estrategia
  anti-SaaS, alternativas consideradas y revision legal pendiente explicita.
- Modelo open core: motor base autohosted, cluster/quorum, ACL avanzadas,
  rate limiting empresarial y dashboards como posibles capas comerciales.
- Registro de marca "UltraKV" y regla de uso para forks/servicios externos.
- Plan de servicio administrado propio UltraKV Cloud condicionado al cierre
  tecnico de Fase 5.1 y a revision legal/comercial.
- Documento publico de durabilidad por clave para HOT/WARM/COLD/PERSISTENT:
  garantias, ventanas de perdida, ACK y eleccion por operacion.
- Lista cerrada del subconjunto RESP inicial: strings, expiracion e introspection
  basica (`PING`, `INFO`, `COMMAND`) antes de agregar estructuras nuevas.
- ADR de alcance: se priorizan hashes y sorted sets; se excluye paridad total.

DoD: ADRs en `roadmap/adr/`, referencias desde Fase 5.1/Fase 4, y ningun
documento publico promete garantias no cerradas por gates.

#### 12.B - Estructuras Redis core acotadas

Estado: NO INICIADA

Alcance:

- Hashes: `HSET`, `HGET`, `HDEL`, `HGETALL`, `HEXISTS` y expiracion por campo
  solo si el contrato de clase lo permite sin ambiguedad.
- Sorted sets: `ZADD`, `ZRANGE`, `ZRANGEBYSCORE`, `ZREM`, `ZSCORE`, `ZCARD`.
- Cada hash/sorted set respeta HOT/WARM/COLD/PERSISTENT igual que una clave
  string; no hay bypass de policy ni de durabilidad.
- Limites configurables por entorno: campos/miembros, valor por campo,
  miembros por sorted set y bytes maximos antes de asignar.
- Command Layer traduce RESP/Native sin filtrar detalles de protocolo a
  domain/application.

Gates minimos: `hash_operations_respect_storage_class`,
`sorted_set_range_query_matches_reference_model`,
`hash_field_limits_enforced_before_allocation`,
`sorted_set_persistent_survives_sigkill_and_replay`, fuzz de RESP/Native y
mutation de comparacion de scores.

#### 12.C - ACL granular y rate limiting nativo

Estado: NO INICIADA

Alcance:

- ACL por identidad autenticada, patron de key, comando y categoria
  (`read`, `write`, hashes, sorted sets) acotada al subconjunto soportado.
- Evaluacion de ACL en Command Layer antes de tocar domain/application.
- Rate limiting nativo por identidad y patron de key, con ventana deslizante
  configurable, rechazo determinista y sin sleeps en hot path.
- Errores de ACL/rate limit deterministas y sin filtrar paths, reglas internas
  ni existencia de claves no autorizadas.

Gates minimos: `acl_denies_command_outside_granted_pattern`,
`acl_category_covers_new_data_structures_from_fase12`,
`rate_limiter_rejects_deterministically_under_window_pressure`,
`rate_limiter_never_uses_sleep_for_synchronization` y fuzz de patrones ACL.

#### 12.D - Backlog explicito fuera del release RESP inicial

Estado: NO INICIADA DOCUMENTAL

Excluido del release RESP inicial salvo ADR nuevo con demanda real:

- Lua scripting/functions.
- Pub/Sub.
- Streams con NACK y consumer groups.
- Motor de busqueda/query tipo Redis Search.
- Vector sets/vector search.
- JSON nativo compatible RedisJSON y mutaciones por path; no bloquea la Fase
  9 Document DB, que tiene su propio contrato.
- Time series.
- Estructuras probabilisticas: Bloom, Cuckoo, Count-min, Top-k, t-digest.
- Array de proposito general tipo Redis 8.8.

Regla: ningun item excluido se implementa por "paridad de features". Se
reabre solo con ADR que justifique prioridad sobre cluster, seguridad,
operacion y cierre de producto.

Nota: el motor de busqueda/query excluido aqui es paridad tipo Redis Search
full-text/vector. No invalida el query engine documental basico de Fase 9.

## 9. Gates obligatorios de production-ready

Estos gates aplican primero al release single-node de Fase 8. Las fases 9-12
agregan sus propios gates antes de poder llamarlas production-ready. Fase 12
incluye compatibilidad Redis y seguridad de producto.

### Correctitud

- Semanticas HOT/WARM/COLD/PERSISTENT completas.
- DEL, TTL, stats y transitions cubiertos por tests.
- Fuzzing de disco y red con limites de memoria.

### Durabilidad

- ACK PERSISTENT posterior a sync verificable.
- Crash-recovery por proceso real, incluyendo compaction y shutdown abrupto.
- Backup/restore y compatibilidad de formato versionada.

### Seguridad

- Threat model documentado.
- Auth, TLS, limites, timeouts y manejo seguro de errores.
- ACL por comando/patron e identidad, y rate limiting nativo si Fase 12 esta
  incluida en el release.
- `cargo audit`/deny y politica de actualizacion de dependencias.
- Sin secretos en repo o reportes.

### Performance

- Benchmark mismo protocolo contra Redis.
- Baseline estable con repeticiones y regresion automatica.
- Presupuestos p99/p99.9 por clase y hardware documentado.

### Operacion

- Shutdown graceful, health/readiness y configuracion validada.
- Tracing + OpenTelemetry, metricas y alertas.
- Runbook de disco lleno, corrupcion, recovery y saturacion.

### Evidencia

- `cargo fmt`, `cargo check`, `cargo test` y Clippy estricto en verde.
- Miri/fuzz/chaos ejecutados donde corresponda.
- Artefactos JSON/log inmutables y `latest.json` por fase.

## 10. Orden recomendado de implementacion

1. Cerrar health/readiness, degradación y observabilidad de pools/gateway.
2. Ejecutar cobertura y mutation focal de MI.3-MI.7 con el alcance vigente.
3. Completar recovery/chaos y soak NVMe de WARM/COLD/PERSISTENT.
4. Versionar el frame Bitcask y crear exportación/importación explícita MI.8.
5. RESP, auth, TLS, limites y health/readiness encima del contrato Native
   v2-only.
6. Unificar benchmarks y ejecutar comparaciones direct/unified y RESP justas.
7. Repetir gates globales de Fase 4/4.1 y recertificación MI.9.
8. Hardening de release single-node.
9. Fase 12 Redis Parity selectiva: ADRs de producto, subconjunto RESP inicial,
   hashes/sorted sets, ACL granular, rate limiting y backlog excluido.
10. Fase 7.A-G cluster: node identity, VPC-only, shard map, routing, RPC,
   replication/failover, rebalancing y unified memory fabric.
11. Fase 9 Document DB: collections, documents, modes, indexes y queries.
12. Fase 10 Realtime DB: event bus, subscriptions, streaming y replay.
13. Fase 11 Analytics/OLAP: ingestion, aggregations, materialized views,
    streaming windows y DSL.

## 11. Evidencia actual auditada

Auditoria local 2026-07-29:

- `cargo fmt --check`: OK.
- La suite instrumentada del gate de cobertura finalizo sin tests fallidos;
  la fixture de `SIGKILL` permanece ignorada en el target normal porque el
  test padre la ejecuta como subproceso.
- Clippy estricto global: OK.
- `artifacts/verify/pre5-coverage/20260729T062627Z.json`: baseline anterior a
  las integraciones shared-nothing y BitcaskEngine, modo `full`, estado `ok`;
  cubria 991/991 funciones, 8.237/8.237 lineas, 14.304/14.304 regiones,
  1.032/1.032 ramas y 42/42 archivos canonicos. Ya no certifica el alcance
  actual.
- `artifacts/verify/shared-nothing-engine/latest.json`: gate focal del motor
  owner-thread; no sustituye cobertura, mutation ni recertificacion global.
- `artifacts/verify/mi1-mutation/latest.json`: cero sobrevivientes en el scope
  registrado de protocolo MI.1.
- Los contratos focales de cinco motores, pools SDK, gateway y runtime `all`
  están verdes en
  `artifacts/verify/mi3-mi7-independent-engines/latest.json`; fueron añadidos
  después del baseline canónico pre-Fase 5.
- Loom, Miri, cargo-deny, fuzz, E2E funcional por fase y load smoke: OK donde
  hay artefactos; el E2E del stack operacional sigue pendiente.
- Mutation global 4.D y gate profundo Fase 4: pendientes de recertificacion.
- `artifacts/verify/fase0/latest.json`: corrida verde disponible.
- `artifacts/verify/fase0-testing/latest.json`: gate profundo verde disponible.
- `artifacts/verify/fase1/latest.json`: corrida principal verde disponible.
- `artifacts/verify/fase1-testing/latest.json`: gate profundo verde disponible.
- `artifacts/verify/fase2/latest.json`: corrida principal verde disponible.
- `artifacts/verify/fase2-testing/latest.json`: gate profundo verde disponible.
- `artifacts/verify/fase3/latest.json`: corrida principal verde disponible.
- `artifacts/verify/fase3-testing/latest.json`: gate profundo verde disponible.
- `artifacts/verify/fase4c/latest.json`: corrida principal verde disponible.
- `artifacts/verify/fase4c-testing/latest.json`: gate profundo verde disponible.
- `artifacts/verify/fase4c-mutation/latest.json`: mutation sin sobrevivientes.
- `artifacts/verify/fase4d/latest.json`: gate estructural verde disponible.
- `artifacts/verify/fase4d-testing/latest.json`: ultimo gate profundo fallido
  por mutantes sobrevivientes.
- `artifacts/verify/fase4_1d/latest.json`: gate estructural verde disponible.
- `artifacts/verify/fase4_1d-testing/latest.json`: tests/Miri/fuzz verdes,
  mutation vigente pendiente.
- `artifacts/verify/fase4_1e/latest.json`: tooling y allocation gate verdes.
- `artifacts/verify/fase4_1e-testing/latest.json`: benchmark inicial verde;
  schema v2/soak pendiente con script actual.
- `artifacts/load/fase3-full/1785119025778/report.json`: baseline Hybrid con
  condiciones reproducibles y eviction verificada por contadores.
- El snapshot no es un worktree Git reconocible; no hay historial local para
  validar convenciones de commit o trazabilidad de cambios.

Fases 0-3, 4.C y 4.1.C no mantienen defectos funcionales conocidos dentro de
sus alcances. Para recertificarlas falta hacer scope-aware los gates historicos
de Fases 0/1, recertificar 4.D, 4.1.D y 4.1.E, cerrar E2E/seguridad/soak y
ejecutar los gates globales de Fase 4, Fase 4.1 y pre-Fase 5.
