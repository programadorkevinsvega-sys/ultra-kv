# Roadmap de Motores Independientes y SDK Unificado

## Estado

**EN PROGRESO. MI.0 CERRADA; MI.1-MI.7 FUNCIONALMENTE IMPLEMENTADAS,
NO RECERTIFICADAS GLOBALMENTE. Native TCP v2-only es el contrato nativo
vigente. Auditoría estática 2026-10-17: los gates MI disponibles son focales y
de julio/agosto, `mi1-mi2-deep` está `failed`, y la cobertura full es anterior
a fuentes posteriores. Ver `roadmap/auditoria_codigo_estado_fases_2026-10-17.md`.**

Este documento define la migración desde el runtime híbrido actual hacia
cinco motores autónomos. No reemplaza los cierres históricos ni permite
declarar una fase terminada sin evidencia verde vigente.

Fuentes normativas:

- `reglas.md`
- `doc/test/testing-observabilidad-backend-guia.md`
- `roadmap/testing_observabilidad_backend_gaps.md`
- ADR 0003, ADR 0008, ADR 0009, ADR 0011 y ADR 0012.

## Actualizacion 2026-08-08

Estado implementado al 100% dentro del alcance funcional actual:

- Native TCP v1 fue retirado. No hay selector de version ni ruta de
  compatibilidad v1 en el contrato nativo activo.
- Native v2 se modifico en sitio porque no existen consumidores externos en
  produccion.
- El path Native v2 activo no usa Wincode, CRC, magic/version, flags ni
  `request_id` por frame.
- HOT actual es DashMap; el A/B con SCC queda como experimento rechazado para
  el estado principal por mayor RSS y sin mejora sostenida.

Pendiente para declarar cierre global: cobertura canonica vigente,
mutation/fuzz/soak de MI.3-MI.7, health/readiness por destino,
observabilidad SDK/gateway, seguridad de red, release SDK y SDK Node con
paridad completa v2.

## Objetivo

UltraKV ofrece un solo SDK y un solo protocolo canónico, pero cinco
motores con estado, recursos, configuración y ciclos de vida independientes:

```text
UltraKv SDK
├── kv.hot            -> HotEngine
├── kv.shared_nothing -> SharedNothingEngine
├── kv.warm           -> WarmEngine
├── kv.cold           -> ColdEngine
└── kv.persistent     -> PersistentEngine
```

El desarrollador siempre utiliza las mismas operaciones:

```rust
kv.hot.set(key, value, ttl).await?;
kv.shared_nothing.set(key, value, ttl).await?;
kv.warm.set(key, value, ttl).await?;
kv.cold.set(key, value, ttl).await?;
kv.persistent.set(key, value, ttl).await?;
```

Seleccionar dónde vive un dato no debe exigir aprender otro protocolo, cliente
o modelo de errores.

## Invariantes Arquitectónicos

1. No existirá `MultiTierEngine`: ningún motor buscará, copiará o eliminará
   datos en otro motor.
2. HOT no abrirá disco, WAL ni pipeline WARM.
3. Shared-Nothing tendrá owner threads, listeners y mapas locales propios; no
   será un backend interno de HOT ni usará canales por petición.
4. WARM tendrá RAM, cola y persistencia propias; no utilizará `HotEngine`.
5. COLD será disk-only con ACK eventual y sin promoción, eviction ni reglas
   PERSISTENT.
6. PERSISTENT será disk-only y solo confirmará después del límite durable
   configurado.
7. La misma clave podrá existir de forma independiente en varios motores. Su
   motor forma parte de su namespace.
8. No habrá fallback implícito: una lectura nunca consultará otro motor.
9. HOT y Shared-Nothing no almacenarán `StorageClass`. El discriminador fijo
   que aún conserva el frame Bitcask se retirará mediante migración versionada.
10. La selección de motor permanecerá en SDK, protocolo y composition root; no
   habrá condicionales de motor dispersos en la lógica interna.
11. Observabilidad seguirá siendo opt-in y no podrá añadir asignaciones, tareas
    o spans cuando esté desactivada.

## Despliegues Soportados

### Acceso directo

El SDK conserva pools independientes y conecta cada API con su endpoint:

```env
ULTRA_KV_SDK_ROUTING_MODE=direct
ULTRA_KV_HOT_ENDPOINT=127.0.0.1:6380
ULTRA_KV_SHARED_NOTHING_ENDPOINTS=127.0.0.1:6400,127.0.0.1:6401,127.0.0.1:6402,127.0.0.1:6403
ULTRA_KV_WARM_ENDPOINT=127.0.0.1:6381
ULTRA_KV_COLD_ENDPOINT=127.0.0.1:6382
ULTRA_KV_PERSISTENT_ENDPOINT=127.0.0.1:6383
```

Este modo evita un salto de red y será la referencia de rendimiento. Los
puertos coinciden con servicios del compose de benchmark actual; ambos perfiles
no podrán levantarse simultáneamente sin remapeo explícito.

### Puerto unificado

Un gateway stateless expone todos los motores por un solo puerto:

```env
ULTRA_KV_SDK_ROUTING_MODE=unified
ULTRA_KV_UNIFIED_ENDPOINT=127.0.0.1:6390
ULTRA_KV_GATEWAY_AUTH_TOKEN=
```

```text
SDK -> UnifiedGateway :6390
          ├── target=HOT        -> HotEngine :6380
          ├── target=SHARED_NOTHING -> SharedNothingEngine :6400..N
          ├── target=WARM       -> WarmEngine :6381
          ├── target=COLD       -> ColdEngine :6382
          └── target=PERSISTENT -> PersistentEngine :6383
```

`UnifiedGateway` no es un motor: no contiene registros, políticas, WAL ni
estado durable. Mantiene pools bounded, aplica backpressure y devuelve errores
tipados. En Native v2 tambien expone `AUTH`, `HEALTH` y `READY`: `HEALTH`
comprueba que el gateway responde; `READY` valida el backend solicitado por
target usando el mismo pool que el trafico de datos.
tipados por destino. La caída de WARM no debe impedir operaciones HOT.

`ULTRA_KV_ENGINE=all` inicia los cinco motores y el gateway en una sola unidad
de despliegue. También se puede iniciar cada runtime por separado. En ambos
casos cada motor conserva endpoint, estado, presupuesto y ciclo de vida propios.

## Contrato De Protocolo

Todos los destinos usan Native v2-only como contrato nativo:

```text
Direct endpoint:
opcode:u8 | payload_len:u32-le | payload

Gateway:
target:u8 | opcode:u8 | payload_len:u32-le | payload

Response:
status:u8 | payload_len:u32-le | payload
```

El `target` solo aparece en el gateway. Un endpoint directo ya esta ligado a un
motor y no transmite un target redundante. Las respuestas se correlacionan por
orden estricto dentro de cada conexion persistente; Native v2 no soporta
respuestas fuera de orden ni multiplexing por `request_id`.

Las respuestas, errores, limites, TTL y semantica de `GET`, `SET`, `DELETE`,
`EXISTS` y `STATS` comparten contrato. GET/DELETE/EXISTS usan la key como
payload directo. SET usa `key_len:u32-le`, `ttl_present:u8`, `ttl_ms:u64-le`,
key y value.

La API nueva no ofrecerá `SET_POLICY`. Una migración futura será una operación
explícita del SDK con copia, verificación y eliminación. No se prometerá
atomicidad entre motores sin un protocolo transaccional diseñado para ello.

RESP y otros gateways futuros traducirán al mismo Command Layer. No crearán
una segunda semántica de almacenamiento.

## Fases de Implementación

### Fase MI.0 - Decisiones y baseline

**Estado: CERRADA.**

**Alcance**

- Crear ADR de motores por destino, gateway stateless y namespace por motor.
- Enmendar ADR 0008/0009 y actualizar el mapa arquitectónico.
- Congelar contratos, consumo de RAM, throughput, p99/p99.9 y recuperación del
  runtime actual.
- Definir compatibilidad y retirada del modelo híbrido legado.

**Cierre**

- ADR aceptado, matriz requisito-código-test-telemetría creada y baseline
  reproducible con artefactos inmutables.

**Evidencia**

- `artifacts/verify/mi0-independent-engines/latest.json`
- Corrida `20260731T042119Z`: estado `ok`, 277 ms, reportes competitivos y
  funcionales validados sin ejecutar benchmarks nuevos.

### Fase MI.1 - Protocolo y contrato común

**Estado: IMPLEMENTACIÓN FUNCIONAL COMPLETA; CIERRE PROFUNDO PENDIENTE.**

**Alcance**

- Introducir `EngineTarget` y el envelope canónico versionado.
- Separar operaciones comunes de capacidades específicas.
- Añadir errores `TargetMismatch`, `EngineUnavailable`,
  `UnsupportedOperation` y `Backpressure`.
- Mantener despacho estático dentro de cada motor.

**Cierre**

- Golden snapshots, property tests, fuzzing y
  mutation con cero sobrevivientes.
- Ninguna regresión en Native v2-only frente al baseline.

**Implementado**

- `EngineTarget` con IDs binarios estables para los cinco motores.
- `EngineRequest` sin `StorageClass` ni `SET_POLICY`.
- `EngineResponse` con códigos de error estables.
- Cabecera Native v2-only directa de 5 bytes y cabecera gateway de 6 bytes.
- Parser prestado con rechazo de límites, target/opcode invalido y longitud
  invalida.
- `KvClient` dirigido con conexión persistente, pipeline ordenado y
  correlación por orden de respuesta.
- `TcpKvServer` sirve exclusivamente Native v2 y fija exactamente un
  `EngineTarget` en endpoints directos.
- Rechazo tipado de destino incorrecto, `EXISTS`, timeout y traducción acotada
  de errores sin exponer detalles internos.
- Respuestas Native v2 correlacionadas por orden de conexion, reutilizando
  buffers de payload y header.
- Gate de cero asignaciones después de warm-up para routing Native v2.
- Harness `protocol_v2_decode` compilado para fuzz del envelope y payload.
- Gates acotados de fuzz y mutation disponibles en
  `scripts/test_mi1_fuzz.sh` y `scripts/test_mi1_mutation.sh`.

**Evidencia focal**

- `artifacts/verify/mi1-protocol-foundation/latest.json`
- Corrida `20260731T045154Z`: estado `ok`, 3.941 ms contabilizados, 25
  pruebas, 0 fallos, formato, check y Clippy verdes.

**Pendiente para cerrar MI.1**

- Ejecutar la campaña dedicada de fuzz, no solo compilar el harness.
- Mantener vigente la evidencia mutation de cero sobrevivientes después de
  cualquier cambio dentro de su scope.
- Regenerar cobertura canónica y obtener 100% del alcance actual.
- Mantener los presupuestos de throughput, p99 y asignaciones de Native v2.

### Fase MI.2 - HotEngine autónomo

**Estado: IMPLEMENTACIÓN FUNCIONAL COMPLETA; CIERRE PROFUNDO PENDIENTE.**

**Alcance**

- Extraer HOT sin `KvUseCase`, Bitcask, pipeline ni metadatos de otras clases.
- Mantener HotEngine y SharedNothingEngine como motores oficiales separados,
  ambos RAM-only pero con targets y topologías diferentes.
- Crear un registro HOT compacto; evaluar TTL sparse y metadatos de eviction
  compactados por shard.
- Aplicar presupuesto real de RAM por backend, no un overhead fijo común.

**Implementado**

- `HotEngine` autónomo sin `KvUseCase`, Bitcask, `DiskRepository`, WAL
  ni pipeline WARM.
- Store DashMap exclusivo con registro HOT compacto; no almacena
  `StorageClass`, `ValueRecord` ni metadatos de eviction.
- Shared-Nothing utiliza su propio registro HOT local sin `ValueRecord` ni
  clase almacenada.
- Semántica RAM común probada sobre ambos motores sin compartir implementación.
- Admisión estricta por entradas y bytes bajo productores concurrentes.
- Admisión HOT mediante contadores CAS bounded y lock por shard, sin mutex
  global ni await en SET; los rechazos nunca publican estado parcial.
- Limpieza lazy de TTL y barrido global solo cuando la admisión necesita
  recuperar capacidad.
- Endpoint TCP Native v2 HOT real sobre el motor autónomo.
- Native v2 en el servidor owner-thread Shared-Nothing sin MPSC, oneshot ni
  migración de tareas por petición.
- `ShardedKvClient` con routing por hash estable, pipeline ordenado por
  conexión y agregación de estadísticas.
- Un único contrato Native v2, sin selector ni ruta de compatibilidad.
- Runtime desplegable `ULTRA_KV_ENGINE=hot` con configuración RAM/TCP propia,
  sweeper y shutdown, sin validar ninguna variable de almacenamiento.
- GET directo con cero asignaciones después de warm-up.
- Buffers de respuesta TCP reutilizados por conexión y framing Native v2 sin perder
  capacidad después de cada envío.
- Workers Tokio configurables y fijables a CPUs permitidas mediante
  `ULTRA_KV_RUNTIME_WORKER_AFFINITY`; el generador benchmark conserva afinidad
  independiente.
- `ULTRA_KV_RUNTIME_GLOBAL_QUEUE_INTERVAL=auto|N` permite medir el intervalo de
  consulta de la cola global sin afirmar que desactiva work-stealing.
- SDK y servidor Native v2 ejecutan pipeline ordenado con límites estrictos por
  operaciones, bytes y tiempo; el servidor drena solo entrada ya disponible y
  hace un `flush` por lote bounded.
- Telemetría opt-in de lotes Native v2: cantidad, errores, operaciones y bytes, con
  máximos locales y dimensiones OTEL de cardinalidad fija.
- HOT guarda un owner intrusivo pointer-sized como clave de
  `DashMap<PackedHotKey, ()>` y separa el payload en una asignación de tamaño
  exacto; conserva GET sin copia y no introduce arena, slab, otro motor ni otro
  perfil.
- El allocator conserva `mimalloc` con su backend v2 y HOT usa una potencia de
  dos de shards ajustada al paralelismo disponible, en lugar del multiplicador
  interno de cuatro shards por CPU de DashMap. La campaña schema 11
  `1785626761354` midió 322,73 B/clave con un millón de registros, sin purga
  agresiva: 11,08% menos que el A/B anterior y 13,74% menos que Redis.
- `EngineValue` mantiene codificación wire idéntica a `Bytes`; los demás
  motores siguen respaldándolo con `Bytes` y el SDK recupera `Bytes` sin copia
  después de decodificar.
- El benchmark schema 11 aplica una profundidad idéntica a HOT Native v2 y RESP,
  valida valores exactos y declara que la latencia pipeline es RTT de lote por
  operación.
- Gate estructural que rechaza dependencias de disco o del orquestador híbrido.

**Evidencia focal**

- `artifacts/verify/mi2-hot-engine/latest.json`
- Corrida `20260731T052043Z`: estado `ok`, 9.044 ms contabilizados, 22
  pruebas y 0 fallos.

**Pendiente**

- Completar cobertura, Loom/Miri aplicables, mutation y benchmark de regresión.
- Regenerar el gate MI.2 porque el artefacto `latest.json` anterior no incluye
  pipeline v2, telemetría de lotes, profundidad justa ni asignación fusionada.
- Repetir el A/B de 8.000.000 de claves, valores de 256 bytes y pipeline 8; no
  extrapolar a ese perfil la aprobación de memoria obtenida con 1.000.000 de
  claves. También falta PUT y `ULTRA_KV_BENCH_PERF_MODE=required`. El criterio
  de memoria es `<=330 B/clave` incremental sin compresión ni deduplicación.
- Rechazar el ajuste de allocator o shards si el A/B degrada throughput, p99,
  p99.9, operaciones por núcleo o cambios de contexto en C1/C2/C4/C8.

**Cierre**

- Contrato HOT completo sobre ambos backends.
- Cero I/O de disco demostrado por fault injection.
- Cobertura 100%, Loom/Miri aplicables, mutation sin sobrevivientes y pruebas
  de cero asignaciones después de warm-up.
- Benchmark GET/PUT/Mixed con RAM por clave, p99, CPU y escalabilidad sin
  degradación no aceptada.

### Fase MI.3 - WarmEngine autónomo

**Estado: IMPLEMENTACIÓN FUNCIONAL COMPLETA; CIERRE PROFUNDO PENDIENTE.**

**Alcance**

- Encapsular publicación RAM, pipeline bounded, batching adaptativo, retry,
  backpressure, drain, shutdown y recovery.
- Mantener orden por clave y ACK después de admisión, sin depender de
  `HotEngine`.
- Usar su propio layout RAM y su backend Bitcask/io_uring.

**Implementado**

- Estado RAM, admisión, locks por partición, secuenciador, tombstones y
  repositorio Bitcask exclusivos del motor.
- Publicación RAM antes del ACK eventual, rollback transaccional al fallar la
  admisión, eviction solo después de persistencia y lectura desde su propio
  disco.
- Pipeline bounded con orden por clave, batching adaptativo, retry acotado,
  drain, sync y shutdown.
- Runtime y endpoint v2 propios; no consulta ni inicia HOT, Shared-Nothing,
  COLD o PERSISTENT.

**Cierre**

- Pruebas de saturación, rollback, crash window, orden, TTL, DELETE, recovery,
  EAGAIN, short writes y CQE.
- RED/USE para requests, cola, lag, batches y persistencia.
- Mutation, soak NVMe y observabilidad E2E verdes.

### Fase MI.4 - ColdEngine autónomo

**Estado: IMPLEMENTACIÓN FUNCIONAL COMPLETA; CIERRE PROFUNDO PENDIENTE.**

**Alcance**

- Motor disk-only con Bitcask como fuente única.
- ACK eventual después del append aceptado.
- Sin caché, promoción, eviction, pipeline WARM ni sincronización durable por
  registro.
- Lectura con descriptores persistentes, `pread` o io_uring y pools bounded.

**Implementado**

- Bitcask y pipeline eventual privados, sin caché, promoción ni eviction.
- GET, SET, DELETE, EXISTS, TTL, estadísticas, sync y shutdown sobre su propio
  endpoint y directorio.
- El ACK espera la secuencia anexada, pero no exige el sync durable de
  PERSISTENT.

**Cierre**

- Integridad byte a byte, replay, corrupción, rotación, compactación,
  tombstones y reinicio cubiertos.
- Benchmark POSIX explícito frente a io_uring/O_DIRECT; producción rechaza page
  cache cuando así lo exige la configuración.
- Cobertura, mutation, recovery y soak verdes.

### Fase MI.5 - PersistentEngine autónomo

**Estado: IMPLEMENTACIÓN FUNCIONAL COMPLETA; CIERRE PROFUNDO PENDIENTE.**

**Alcance**

- Motor durable disk-only con ACK posterior a `sync_data`/CQE durable.
- Batching con un sync por lote y orden estable por clave.
- Recovery con RPO local declarado y errores de sync fail-closed.

**Implementado**

- Bitcask y pipeline durable privados, sin RAM cache ni reglas de otros
  motores.
- SET y DELETE esperan la secuencia durable antes del ACK; errores de sync se
  propagan de forma tipada.
- Runtime, endpoint, directorio, TTL, estadísticas y shutdown propios.

**Cierre**

- SIGKILL después de ACK sin pérdida, fallos de fsync, ENOSPC, corrupción,
  tombstones durables, restore y compaction probados.
- Comparación eventual/durable con throughput, p99, write amplification e I/O.
- Cobertura, Miri, mutation y soak verdes.

### Fase MI.6 - SDK único

**Estado de código al 2026-10-17: implementada en el crate; release técnico
no certificado; cierre profundo de producto pendiente.**

**Alcance**

- Exponer `kv.hot`, `kv.shared_nothing`, `kv.warm`, `kv.cold` y
  `kv.persistent`.
- Implementar pools persistentes bounded, multiplexación, timeouts,
  reconexión y cancelación.
- Soportar routing `direct` y `unified` sin cambiar la API pública.
- Permitir `KvClient` para un destino o `UltraKvClient` para los cinco.

**Implementado**

- Cinco pools persistentes, bounded y separados por destino.
- Builders publicos `UltraKvClientConfig::direct` y
  `UltraKvClientConfig::unified`, validando solo la superficie de routing
  seleccionada.
- `UltraKvClient::pool_for(EngineTarget)` para codigo generico por destino.
- Adquisición con timeout tipado, lease RAII cancel-safe, reconexión al mismo
  destino y rechazo de endpoints Shared-Nothing duplicados.
- API idéntica en routing directo y unificado, sin fallback entre destinos.
- Documentacion de release versionada en `sdks/rust/README.md`.
- Hay clientes/bindings Go, Node y Python, pero no ofrecen la misma superficie:
  Go/Python conectan al HOT directo y Node tiene un wrapper con discrepancia de
  serialización de `Buffer`. Ver `sdks/sdk.md`; ninguno equivale a paridad
  completa ni a compatibilidad RESP.

**Cierre**

- Revalidar el release tecnico del SDK Rust sobre el árbol actual: builders
  direct/unified, contract tests de ambos modos, reconexion al mismo target,
  backpressure tipada, no fallback, docs de uso y gate local
  check/test/clippy/build. La auditoría estática no ejecutó esos comandos.
- Cierre profundo de producto: snapshots publicos de compatibilidad SemVer,
  RED/USE para pools, retries, reconnect, saturacion y latencia por target,
  observabilidad E2E y recertificacion global.

### Fase MI.7 - UnifiedGateway

**Estado: IMPLEMENTACIÓN FUNCIONAL COMPLETA; CIERRE PROFUNDO PENDIENTE.**

**Alcance**

- Escuchar en `ULTRA_KV_UNIFIED_ENDPOINT`.
- Validar envelope y enrutar por `EngineTarget`.
- Mantener pools y límites separados para evitar que un motor monopolice el
  gateway.
- Implementar health, readiness, auth de gateway y rate limiting base.

**Implementado**

- Routing v2 por los cinco `EngineTarget`, sin `KvUseCase`, repositorio ni
  estado de usuario.
- Pool bounded independiente por destino, backpressure tipada, lease RAII
  cancel-safe y reconexión únicamente al backend original.
- `AUTH` configurable por conexion, errores deterministas y comparacion de
  token resistente a timing.
- Identidad autenticada mediante payload `identity:token`, ACL por comando,
  ACL por prefijo de key y cuotas por identidad compartidas entre conexiones.
- `HEALTH` local, `READY` autenticado/autorizado por destino y rate limit por
  conexion con ventana configurable.
- TLS nativo con `rustls` por defecto segun ADR-0013, carga PEM validada,
  handshake real positivo y pruebas negativas para certificados, llaves y
  clientes con modo de transporte incorrecto.
- Metricas internas del gateway para conexiones, TLS, auth, autorizacion, rate
  limit, errores por categoria, requests por target y latencia global/por
  target.
- Runbook operativo en `doc/operations/gateway-security-runbook.md`.
- Gate focal de saturación y E2E directo/unificado con los cinco motores; el
  proceso real `all` también está cubierto.

**Pendiente funcional antes del cierre**

- Export OTEL/Prometheus, dashboards y alertas especificas del gateway.
- Benchmarks comparando Native v2 claro, Native v2 sobre `rustls` y TLS externo.
- Hot reload de certificados si se adopta como requisito operativo.
- RESP/Command Layer publico si se mantiene como contrato externo.
- Pruebas de aislamiento ante caida y recertificacion profunda del alcance.

**Evidencia focal MI.3-MI.7**

- `artifacts/verify/mi3-mi7-independent-engines/latest.json`: estado `ok`,
  ocho pruebas, cero fallos, runtime `all`, rutas direct/unified, pools bounded,
  formato, workspace check y Clippy estricto.
- Este artefacto certifica la integración funcional focal; no sustituye los
  gates profundos enumerados en los criterios de cierre.

**Cierre**

- Ningún almacenamiento ni estado de negocio dentro del gateway.
- Caos de caída, timeout, saturación y recuperación de cada backend sin
  contaminación cruzada.
- Comparación directa/unificada con overhead de throughput, p99, CPU y RAM
  explícito.
- Propagación de `trace_id` y correlacion operacional por conexion/operacion,
  cardinalidad acotada y E2E OTEL, Prometheus, Tempo, Loki y Grafana.

### Fase MI.8 - Formato de disco y retirada del híbrido legado

**Alcance**

- Crear herramienta de exportación/importación por motor.
- Definir la semántica opcional de migración explícita entre motores.
- Versionar el frame Bitcask para retirar el discriminador `StorageClass` fijo
  de WARM, COLD y PERSISTENT después de comprobar recovery.

**Cierre**

- Exportación/importación interrumpible e idempotente con verificación byte a
  byte; no se añade fallback ni rollback de runtime.
- Las 16 transiciones históricas quedan disponibles solo en herramientas de
  compatibilidad hasta existir una migración explícita equivalente.

### Fase MI.9 - Recertificación global

**Alcance**

- Ejecutar gates focales y globales de arquitectura, protocolo, SDK, motores,
  gateway, seguridad, observabilidad y rendimiento.
- Actualizar roadmaps, ADR, runbooks y configuración `.env.example`.

**Cierre**

- 100% de archivos, funciones, líneas, regiones y ramas del alcance.
- Cero mutantes sobrevivientes.
- Fuzz, Miri, Loom, recovery, chaos, seguridad y soaks aplicables verdes.
- Observabilidad E2E y overhead dentro del presupuesto.
- Artefactos JSON/log inmutables y `latest.json` verdes para cada fase.

## Configuración Vigente

Toda clave se añadirá a `.env.example`, será validada al iniciar y tendrá
equivalente documentado:

```env
ULTRA_KV_SDK_ROUTING_MODE=direct
ULTRA_KV_HOT_ENDPOINT=127.0.0.1:6380
ULTRA_KV_SHARED_NOTHING_ENDPOINTS=127.0.0.1:6400,127.0.0.1:6401,127.0.0.1:6402,127.0.0.1:6403
ULTRA_KV_WARM_ENDPOINT=127.0.0.1:6381
ULTRA_KV_COLD_ENDPOINT=127.0.0.1:6382
ULTRA_KV_PERSISTENT_ENDPOINT=127.0.0.1:6383
ULTRA_KV_UNIFIED_ENDPOINT=127.0.0.1:6390
```

`ULTRA_KV_ENGINE=all` inicia todos los endpoints a la vez. Los valores `hot`,
`shared_nothing`, `warm`, `cold`, `persistent` y `gateway` permiten procesos
aislados. `UltraKvClient` es la fachada simultánea y conecta sus cinco pools;
para un solo destino se utiliza `KvClient`.

## Criterio Global de Aceptación

La migración se considerará terminada únicamente cuando:

- cada motor pueda desplegarse, detenerse, recuperarse y escalar sin iniciar
  los demás;
- acceso directo y unificado produzcan exactamente los mismos resultados;
- el SDK conserve una sola API y un solo modelo de errores;
- no existan búsquedas, fallback ni transiciones implícitas entre motores;
- el consumo de RAM se mida por registro y respete el límite real del proceso;
- cada reporte separe RSS vacío/cargado, bytes incrementales por clave y
  ops/s por núcleo del motor y total; la selección `auto|logical|N` de workers y
  la afinidad `none|physical|logical|cpuset` deben conservar throughput, p99 y
  corrección antes de promoverse;
- los cambios de un motor no requieran recompilar su implementación dentro de
  otro crate, salvo contratos compartidos versionados;
- todos los gates normativos tengan evidencia verde del alcance vigente.
