# Auditoría de implementación por código — 2026-10-17

## Alcance y método

Esta auditoría contrasta las fases del roadmap con el código presente en el
árbol de trabajo el 17 de octubre de 2026. La evidencia principal es el flujo
de arranque en `src/main.rs`, la composición en `src/bootstrap/`, los módulos
de dominio/aplicación/infraestructura/interfaces/SDK, los tests presentes en
`tests/` y los manifiestos de gates en `artifacts/verify/`.

Es una revisión estática: no se ejecutaron compilación, tests, fuzzers,
mutación, benchmarks ni gates. La presencia de un test o de un artefacto
histórico no prueba que pase sobre el árbol actual. Los gates guardados tienen
fechas entre julio y agosto de 2026; los fuentes de Document DB y realtime
fueron modificados después de la cobertura full del 29 de julio. Por ello no
se atribuye a esos artefactos cobertura de código posterior.

Se conservan todos los nombres, números y objetivos de las fases. Los estados
de implementación describen código; “cerrada al 100%” exige además el gate
vigente correspondiente, cobertura del alcance actual y evidencias requeridas
por la política del repositorio.

### Leyenda

- **Implementada e integrada:** hay implementación y el runtime principal la
  construye/expone en la ruta operativa prevista.
- **Implementada parcialmente:** existen componentes ejecutables, pero faltan
  partes expresas del alcance, integración, durabilidad, operación o contrato.
- **Prototipo aislado:** hay código y/o pruebas desde la biblioteca, pero no se
  integra al runtime o servicio de producto.
- **No implementada:** no se encontró implementación de producto en el árbol.
- **Cerrada al 100%:** no se asigna a ninguna fase en esta auditoría; faltan
  recertificación/evidencia actual suficiente para afirmarlo.

## Resultado ejecutivo

| Fase | Estado observado en código | ¿Integrada al runtime de producto? | ¿Cerrada al 100%? |
|---|---|---:|---:|
| 0 — Arquitectura | Implementada | Sí, es la estructura base | No recertificada actualmente |
| 1 — KV RAM/TCP | Implementada | Sí | No |
| 2 — Persistencia Bitcask | Implementada | Sí | No |
| 3 — KV híbrido RAM/disco | Implementada en el camino híbrido legado | Sí, vía composición híbrida | No |
| 4 — Policy Engine | Implementada funcionalmente | Sí, en rutas híbridas y motores autónomos | No |
| 4.1 — Pipeline de escritura | Implementada funcionalmente | Sí, WARM/Bitcask y backends de disco | No |
| Pre-5 — Recertificación | Parcial y bloqueante | No es una función de runtime | No; no hay gate global vigente verde |
| 5 — SDK | Rust integrado en el crate; otros SDKs desiguales | Los clientes están implementados; release/paridad incompletos | No |
| 5.1 — Gateway/seguridad | Implementada parcialmente, con controles concretos | Sí para gateway nativo v2 | No |
| 6 — Performance | Framework implementado; campaña comparable incompleta | Herramientas conectadas a los motores | No |
| 7 — Cluster | Prototipo parcial con fallas de integración/replicación | No | No |
| 8 — Release base | No implementada como proceso de release verificable | No | No |
| 9 — Document DB | Prototipo funcional en memoria | No | No |
| 10 — Realtime DB | Prototipo funcional en memoria | No | No |
| 11 — Analytics/OLAP | No implementada | No | No |
| 12 — Paridad Redis selectiva | No implementada como protocolo/servicio compatible | No | No |

“Implementada” en las fases 0–6 se refiere a presencia funcional del alcance
central, no a que toda condición de cierre, operación, compatibilidad,
cobertura o seguridad esté satisfecha.

## Hallazgos por fase

### Fase 0 — Arquitectura

**Estado de código: implementada. Cierre vigente: no demostrado.**

La separación existe en `src/domain/`, `src/application/`,
`src/infrastructure/`, `src/interfaces/`, `src/sdk/` y `src/bootstrap/`.
`src/main.rs` compone runtimes y `src/bootstrap/wiring.rs` compone los motores
de disco y la aplicación híbrida. Hay tests de arquitectura, bootstrap,
contrato, replay y recuperación en `tests/fase0_*`.

Falta volver a ejecutar el inventario/trazabilidad/cobertura sobre todos los
fuentes actuales y revisar las exclusiones de cobertura. Los módulos añadidos
después del reporte full de julio no quedan certificados por ese reporte.

### Fase 1 — KV en RAM y TCP

**Estado de código: implementada e integrada. Cierre vigente: no demostrado.**

`HotEngine` y `SharedNothingEngine` tienen infraestructura propia; los
servidores TCP y DTOs v2 están en `src/interfaces/tcp/` y
`src/interfaces/dto/v2_wire.rs`. `main.rs` arranca `hot`, `shared_nothing` y
`all`; `all` levanta cinco motores y el gateway. El SDK tiene clientes v2,
pools acotados y enrutamiento explícito en `src/sdk/`. Existen contratos y E2E
en `tests/ram_engine_contract.rs`, `tests/tcp_integration.rs`,
`tests/unified_five_engine_e2e.rs` y `tests/main_binary.rs`.

Pendiente para cierre: volver a validar cobertura/mutation/fuzz del contrato
activo y el alcance multi-engine, más la regresión de rendimiento y los gates
globales. Los resultados focales existentes son de julio/agosto, no actuales.

### Fase 2 — Persistencia Bitcask

**Estado de código: implementada e integrada. Cierre vigente: no demostrado.**

`src/infrastructure/disk/bitcask_disk_repository.rs` implementa el repositorio;
`direct_io.rs` implementa las rutas de I/O; `src/application/bitcask_engine.rs`
y los motores COLD/PERSISTENT lo usan. `src/bootstrap/wiring.rs` inicia
flusher, sweeper y compactor y espera el cierre ordenado. Hay cobertura
específica en `tests/fase2_storage_hardening.rs`, pruebas de recuperación y
gates históricos de persistencia.

Los `latest.json` de Fase 2 son `ok` de julio, pero registran tests ignorados y
no cubren automáticamente cambios posteriores. Falta evidencia vigente de
recovery, corrupción, fallos de I/O, durabilidad y observabilidad para el
alcance actual.

### Fase 3 — Motor híbrido RAM + disco

**Estado de código: implementada para el camino híbrido existente. Cierre
vigente: no demostrado.**

`KvUseCase`, `DashMapCacheRepository` y la política de almacenamiento
implementan placement, eviction y promoción; `build_app` en
`src/bootstrap/wiring.rs` compone esta ruta. La evidencia de código está en
`tests/hybrid_engine_phase3.rs`, `tests/use_case_concurrency.rs` y las pruebas
de recuperación.

La ruta híbrida no debe confundirse con los motores autónomos introducidos
después. Requiere recertificación contra el árbol y contrato actuales; el gate
histórico registró un test ignorado.

### Fase 4 — Policy Engine

**Estado de código: implementada funcionalmente. Cierre vigente: no demostrado.**

Las entidades/políticas están en `src/domain/entities/policy.rs` y
`src/domain/services/`; el comportamiento se ejerce desde `KvUseCase` y los
motores WARM/COLD/PERSISTENT. Las pruebas focales están en
`tests/fase4a_policy_contract.rs`, `fase4b_kv_use_case.rs`, transiciones y
serialización de claves. La telemetría operativa local existe.

El `latest.json` de `fase4-testing` está en estado `failed`; el de
`fase4d-testing` también está `failed` aunque registra 19 tests y 0 fallos de
test (el gate puede fallar por otras condiciones). El mutation focal de 4.C
quedó verde en julio, pero eso no cierra toda la fase. Se debe inspeccionar la
causa exacta al volver a ejecutar los gates.

### Fase 4.1 — Pipeline de escritura

**Estado de código: implementada funcionalmente. Cierre vigente: no demostrado.**

`WarmPipeline`, `DiskWarmBatchSink`, `BitcaskDiskRepository` y
`direct_io.rs` contienen admisión acotada, batching, backpressure, shutdown y
rutas POSIX/io_uring/O_DIRECT. Las pruebas se distribuyen entre
`tests/fase4_1a_warm_contract.rs`, `fase4_1b_warm_pipeline.rs`,
`fase4_1c_shutdown_recovery.rs` y `fase4_1d_direct_io.rs`.

Los subgates A–E tienen artefactos `ok` de julio, pero la evidencia está
fechada, hay tests ignorados en gates funcionales y el test de 4.1.E registra
solo tres pruebas. No equivalen a soak prolongado, cobertura actual, mutation
completa ni comparación vigente de backends.

### Pre-Fase 5 — Recertificación

**Estado: parcial y bloqueante.**

Existen gates separados para cobertura, Miri, chaos, DR, alertas, observabilidad
y seguridad. Los latest guardados incluyen cobertura full `ok` del 29 de julio,
Miri/chaos/DR/observabilidad `ok`, pero seguridad `failed`; además, los gates
profundos de Fase 4 y MI.1–MI.2 tienen reportes `failed`. No hay un
`artifacts/verify/pre5-recertification/latest.json` que certifique el cierre
global. La cobertura es anterior a fuentes de Document DB y realtime fechados
en agosto/septiembre.

Bloqueo restante: actualizar cobertura/trazabilidad para todo el árbol,
resolver gates fallidos, ejecutar las técnicas aplicables en el alcance actual,
y producir evidencia global consistente. No cambiar estado a “cerrada” hasta
contar con ese artefacto verde.

### Fase 5 — SDK

**Estado: Rust implementado en el crate; ecosistema parcial; cierre/release no
demostrados.**

El Rust SDK de `src/sdk/` expone clientes directos/unificados y pools por motor.
`sdks/go/` contiene cliente, protocolo y pool con tests; `sdks/node/` contiene
binding Rust y API TypeScript; `sdks/python/` contiene binding Rust. La
existencia de bindings no demuestra paridad funcional, distribución publicada,
compatibilidad semántica ni release reproducible. `sdks/sdk.md` conserva la
clasificación por lenguaje y debe actualizarse con gates y versiones actuales.

Pendiente: matriz pública de capacidades, tests de integración por lenguaje,
política de versiones/compatibilidad, publicación y evidencias de uso real de
cada SDK. No hay que llamar “release-ready” al conjunto de SDKs.

Discrepancia concreta en Node: el método TypeScript acepta `Buffer`, pero
serializa todo valor no-string mediante `JSON.stringify`; no transmite los
bytes crudos del Buffer. El README anterior describía ese camino como binario
sin copia. Debe corregirse el código o el contrato antes de prometer valores
binarios en Node.

### Fase 5.1 — Gateway y seguridad

**Estado: implementación sustancial, cierre de producto parcial.**

`UnifiedGateway` implementa protocolo dirigido v2, AUTH/HEALTH/READY, TLS
nativo con rustls, validación fail-closed del modo público, ACL/cuotas por
identidad, rate limiting y métricas internas opcionales. `main.rs` inicia el
gateway en `gateway` o dentro de `all`. Runbook y pruebas focales existen.

No se encontró RESP ni otro gateway de compatibilidad; no se encontraron hot
reload de certificados ni exportación/validación E2E completa del gateway en
este árbol. Seguridad de superficie directa, despliegue, overhead, hardening y
gate actual siguen pendientes. No es una certificación de seguridad de
Internet.

### Fase 6 — Concurrencia, observabilidad y performance

**Estado: tooling sustancial; campaña/comparabilidad parcial.**

`src/benchmark_framework/` incluye CLI, escenarios, preparación, proceso/RSS,
CPU/topología, PMU opcional, endpoint de métricas embebido y reportes JSON/CSV/
HTML/Markdown. `benches/` y pruebas de asignación complementan el tooling.
Hay configuración para comparar motores y Redis.

Falta distinguir claramente smoke de campaña de cierre, ejecutar A/B actual con
las mismas condiciones, confirmar corrección de todas las operaciones,
intervalos/repeticiones, y conservar reportes vigentes para rendimiento y
overhead de telemetría. No se infiere rendimiento competitivo de la presencia
del framework.

### Fase 7 — Cluster

**Estado: prototipo parcial; no integrado al runtime; no cerrado.**

Hay código real para identidad/configuración, hash slots, shard map, routing,
RPC, pooling, migración y replicación en `src/application/cluster_router.rs`,
`src/bootstrap/cluster_config.rs` y `src/infrastructure/cluster/`. También hay
tests `cluster_shard_map.rs`, `cluster_rpc_routing.rs` y `cluster_chaos.rs`.

El selector/runtime en `src/main.rs` solo conoce `hot`, `shared_nothing`,
`warm`, `cold`, `persistent`, `gateway` y `all`; no arranca configuración,
router ni RPC de cluster. El RPC solo filtra IP privada; no implementa por sí
mismo identidad autenticada ni mTLS. En `ReplicationManager::replicate_write`,
las escrituras remotas se lanzan en tareas y el callback de éxito no registra
ACK (`// Mark replica ACK locally`), mientras la ruta de quorum espera ACKs.
Por lo tanto, replicación con quorum/failover no está probada como garantía de
producto. Falta corregir, integrar y validar membership, routing, durable
replication, failover, rebalancing, recovery y seguridad entre nodos.

### Fase 8 — Release base

**Estado: gates de CI básicos presentes; release de producto no implementado.**

`.github/workflows/quality.yml` corre fmt/check/test/Clippy/cargo-deny, gates
smoke de Fases 1–3, Miri, build de fuzzers y mutation semanal acotada. Es CI de
calidad, no un flujo de release. No se encontró automatización de publicación,
artefactos firmados, SBOM de release, matriz formal de plataformas ni
despliegue/post-deploy/rollback integrado. El paquete principal declara
`publish = false`. Esta fase requiere materializar distribución y pipeline de
release además de completar gates anteriores.

### Fase 9 — Document DB

**Estado: prototipo CRUD/query en memoria; no conectado a storage/runtime; no
cerrado.**

`DocumentService`, `DocumentEngine`, `IndexRegistry` y `QueryOptimizer` ofrecen
CRUD, actualización parcial, índices hash/BTree, filtros y paginación. Hay
pruebas de unidad y `tests/document_db_e2e.rs`; `lib.rs` exporta esos tipos.

La persistencia de `DocumentEngine` es un `DashMap<Vec<u8>, Document>` volátil.
El campo de modo de almacenamiento del documento no enruta las escrituras por
HOT/WARM/COLD/PERSISTENT. No hay composición en `bootstrap/wiring.rs`, selector
en `main.rs`, DTO/protocolo o ruta de cliente para documentos. No se encontraron
WAL/recovery de índices ni query API de producción. La descripción “E2E” del
test es E2E de la biblioteca, no E2E por red/runtime.

Pendiente: elegir e integrar backend y semántica por modo, atomicidad real de
índice/documento, persistencia/recovery, límites/validación de consultas,
contrato/API, fuzz/property/mutation y observabilidad.

Riesgo concreto para el CRUD concurrente: `DocumentEngine::insert` verifica
`contains_key` y luego inserta en una operación separada. Dos inserciones
concurrentes de la misma clave pueden pasar ambas la verificación y una
reemplazar a la otra, pese al comentario de “atomicidad”. Debe usarse una
inserción condicional atómica y probar el conflicto concurrente.

La actualización también publica el documento antes de actualizar sus índices,
de modo que lectores concurrentes pueden observar temporalmente un índice
desfasado. Además, `find_and_paginate` convierte `limit = 0` en `take(1)`;
fijar y probar la semántica de límite cero antes de ofrecer el API como contrato.

### Fase 10 — Realtime DB / Subscriptions

**Estado: prototipo de biblioteca en memoria; no conectado a writes ni
transporte de clientes; no cerrado.**

Hay entidades de eventos/sesiones, `RealtimeService`, bus, subscripciones,
presence y codec, con `tests/realtime_subscriptions_e2e.rs`. Los tipos se
exportan desde `lib.rs`.

`RealtimeService` se crea manualmente y no está conectado a los ACK de
`DocumentService` ni a las escrituras KV. `DurableEventLog` usa
`RwLock<VecDeque<RealtimeEvent>>`: es un ring buffer en memoria y se pierde al
reiniciar; el nombre “Durable” no significa persistencia en disco. El codec no
es un servidor WebSocket/streaming, y el runtime no inicia suscripciones ni
sesiones. El replay solo alcanza eventos aún retenidos en memoria.

Pendiente: persistir log/checkpoint, transactional outbox o equivalente,
conectar eventos a escrituras confirmadas, transporte y auth, backpressure y
reconnect real, orden/idempotencia, límites y gates de fallo/recovery.

### Fase 11 — Analytics / OLAP

**Estado: no implementada.**

No se encontraron módulos productivos bajo `src/` para ingestión analítica,
agregaciones, ventanas, vistas materializadas, DSL o almacenamiento columnar.
Los eventos realtime actuales no forman un pipeline analítico durable.

Pendiente: especificar contrato/ADR y separar OLTP/OLAP antes de implementar,
además de definir consistencia, retención, backpressure, recuperación y gates.

### Fase 12 — Paridad Redis selectiva

**Estado: no implementada como compatibilidad de protocolo.**

No se encontró parser/servidor RESP en `src/`. El contrato de producción
implementado es Native v2; la dependencia `redis` y los runners sirven como
cliente/adaptador de benchmark, no convierten a UltraKV en servidor Redis.

Pendiente: alcance selectivo aprobado, ADR, parser/encoder RESP, command layer,
errores, ACL y contratos de compatibilidad; luego tests golden/fuzz/mutation,
seguridad y benchmarks comparables. No anunciar compatibilidad Redis antes de
implementar y probar ese servidor.

## Evidencia de gates disponible y límites

Los `latest.json` inspeccionados no son recientes para certificar el árbol al
17 de octubre:

- `pre5-coverage`: `ok`, modo `full`, corrida 2026-07-29; es anterior a los
  fuentes actuales de Document DB y realtime.
- `pre5-security`: `failed`, 2026-07-29.
- `fase4-testing`: `failed`, 2026-07-28.
- `fase4d-testing`: `failed`, 2026-07-28.
- `mi1-mi2-deep`: `failed`, 2026-07-31.
- `pre5-miri`, `pre5-chaos`, `pre5-dr`, `pre5-observability` y `pre5-alerts`:
  `ok` en julio; son gates especializados, no el gate global.
- Gates MI focales y `mi3-mi7-independent-engines`: `ok` entre 2026-07-31 y
  2026-08-03; no certifican cluster, Document DB o realtime añadidos al árbol.
- Los gates básicos de Fases 0–4.1 tienen artefactos `ok`, con tests ignorados
  en varios y fechas de julio.
- No se encontró `artifacts/verify/pre5-recertification/latest.json` ni gates
  latest formales para fases 7, 9, 10, 11 o 12.
- `.github/workflows/quality.yml` es CI de calidad activo: fmt/check/test/
  Clippy/cargo-deny, smoke de Fases 1–3, Miri, build de fuzzers y mutation
  semanal acotada. No es un flujo de release y no cubre con sus comandos
  automáticos las fases 4/4.1, SDKs no Rust, cluster, Document DB o realtime.

## Contraste de ADR, documentación y benchmarks

Se leyeron los 13 ADR de `roadmap/adr/`, se inventariaron los Markdown de
`doc/` y se contrastaron las matrices, arquitectura y runbooks pertinentes a
las fases auditadas; también se revisaron las guías normativas como requisitos,
no como prueba de implementación. Se leyeron las 12 páginas de
`frontend/docs/src/content/docs/benchmarks/`. Para validar resultados se
leyeron los ocho `report.json` Redis referenciados por esas páginas. No se
ejecutaron campañas nuevas. La revisión documental no reemplaza una auditoría
de contenido línea por línea de cada recomendación genérica de seguridad o
testing.

### ADR y divergencias que afectan el estado

- ADR 0001–0005 fijan límites de capas, HOT, transporte, Bitcask, runtime y
  asignaciones; son decisiones de arquitectura, no evidencia de gate actual.
- ADR 0006 está explícitamente rechazado y removido; DashMap sigue siendo el
  backend productivo de HOT.
- ADR 0007 aprueba Shared-Nothing como modo HOT opt-in; su texto conserva como
  bloqueante el gate global pre-Fase 5.
- ADR 0008 y 0009 están supersedidos para selección productiva por ADR 0011.
- ADR 0010 está aceptado, con pruebas focales verdes, pero declara pendiente la
  recertificación global.
- ADR 0011 declara implementados los cinco motores, gateway, SDK unificado y
  `all`; también declara pendiente la recertificación profunda. Esto respalda
  el estado “implementado/integrado” de Fase 1 y parte de Fase 5, no “cerrado”.
- ADR 0012 establece Native v2 como único protocolo TCP nativo; no debe
  confundirse la dependencia/cliente Redis de benchmarks con servidor RESP.
- ADR 0013 acepta TLS nativo por defecto y registra pruebas focales concretas;
  el mismo ADR dice que TLS por sí solo no cierra Fase 5.1 y deja pendiente la
  comparación de rendimiento TLS y el gate integral.

No se eliminaron decisiones, fases ni requisitos históricos. Cuando un ADR
describe una meta o una decisión, el estado de implementación se deriva del
código y de artefactos fechados, no de esa declaración documental por sí sola.

### Revisión de benchmarks publicados

Los ocho JSON AWS Redis están presentes y usan schema 13. Cada motor fue
medido con 12M claves, valores de 256 B, concurrencias 1/2/4/8/16/32,
pipeline 200 y tres repeticiones. La campaña usa motores remotos y cliente con
4 CPUs lógicas; las concurrencias 8/16/32 sobresuscriben al generador. El
reporte define latencia como round-trip de lote atribuido a cada operación,
por lo que esas cifras no son RTT individual ni comparación aislada del motor
de almacenamiento. Los documentos ya explican esta limitación.

Las tablas Redis publicadas para GET, PUT, TTL y DELETE coinciden con los
valores resumidos por sus ocho JSON enlazados. El caso TTL de UltraKV es
inestable en concurrencia alta: a C=16/C=32 CV es 70.7%/141.2% y p99 es
933,488/1,629,311 µs; no debe presentarse como victoria de rendimiento a esa
carga. DELETE se mide sobre claves previamente pobladas y la campaña valida
los borrados fuera de la ventana medida.

Las páginas Valkey y Dragonfly muestran cifras y mencionan JSON/CSV/Markdown
canónicos en directorios `reports/isolated_*`, pero esos artefactos no están
presentes en este checkout. No se pueden reconciliar sus tablas ni reproducir
sus metadatos de máquina a partir del árbol actual; deben conservarse como
resultados publicados sin elevarlos a evidencia verificable de cierre hasta
recuperar y versionar los reportes fuente. La página resumen afirma publicación
de reportes canónicos para cada campaña; esa afirmación debe quedar condicionada
a disponibilidad real de los artefactos.

Se corrigió el índice Redis para incluir DELETE en su resumen ejecutivo; ya
existían la página, las tablas y los ocho reportes fuente de esa operación.
Las campañas de rendimiento prueban comportamiento bajo sus escenarios
concretos, no completitud funcional, cobertura, seguridad ni cierre de fase.

Al reejecutar, registrar también `failure_reason` y checks fallidos para no
interpretar `tests_failed: 0` como éxito si el estado general del reporte es
`failed`.

Las fallas históricas sí tienen detalles inspeccionables en sus pasos:

- `fase4-testing` y `fase4d-testing`: la mutation de observabilidad dejó **57
  mutantes sobrevivientes** de 143 (63 atrapados, 23 no viables); es un bloqueo
  real aunque el conteo de tests ordinarios sea cero fallidos.
- `pre5-security`: `cargo-deny` rechazó el advisory `RUSTSEC-2025-0141` porque
  `bincode 1.3.3` está sin mantenimiento. Clippy y el escaneo local de secretos
  sí pasaron en esa corrida.
- `mi1-mi2-deep`: el manifiesto global está `failed` aunque los pasos listados
  muestran gates focales `ok`; debe inspeccionarse el reporte/log completo al
  reejecutar antes de atribuir una causa.

## Orden recomendado para completar el inventario

1. Cerrar y conservar el alcance single-node: regenerar inventario/trazabilidad,
   coverage full actual y gates 0–4.1/pre-5; resolver todos los estados `failed`.
2. Confirmar los contratos de SDK/gateway y repetir seguridad/observabilidad y
   rendimiento sobre la configuración operativa vigente.
3. Mantener cluster como prototipo hasta que replicación, quorum y runtime pasen
   gates integrales; no mezclarlo con el cierre single-node.
4. Mantener Document DB y realtime como bibliotecas experimentales hasta
   integrarlas con persistencia, protocolos y composición del producto.
5. Definir ADRs/alcance para OLAP, RESP/paridad Redis y release antes de
   declararlos implementados.
