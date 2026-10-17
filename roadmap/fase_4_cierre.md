# FASE 4 - CIERRE TECNICO DEL POLICY ENGINE

Estado de codigo al 2026-10-17: IMPLEMENTADA FUNCIONALMENTE, ABIERTA Y NO RECERTIFICADA; 4.A-4.D REQUIEREN EL GATE PRE-FASE 5  \
Documento creado: 2026-07-26  \
Ultima auditoria: 2026-07-29  \
Objetivo: cerrar al 100% la semantica HOT/WARM/COLD/PERSISTENT sin confundir
este alcance con seguridad de red o release production-ready.

Auditoria del arbol: `roadmap/auditoria_codigo_estado_fases_2026-10-17.md`.
El `latest.json` de `fase4-testing` y el de `fase4d-testing` son `failed`
(2026-07-28); los subgates verdes no cierran la fase completa. La cobertura
full disponible es anterior al arbol actual.

## Actualizacion 2026-08-08

La semantica por clase sigue implementada funcionalmente. Native v2-only no
cambia el contrato de storage; solo elimina la ruta nativa v1 y fija el
transporte activo para servidor, SDK y benchmark.

Estado actual:

- 100% implementado en alcance funcional: policy declarativa,
  HOT/WARM/COLD/PERSISTENT, matriz 4x4, ACK por clase, rollback y telemetria
  local.
- Incompleto para cierre vigente: repetir mutation 4.D a cero sobrevivientes,
  coverage canonica del alcance actual, OTEL E2E y gate global pre-Fase 5.

## 1) Estado de partida auditado

Ya existe:

- `StorageClass`, `StoragePlacement`, `StoragePolicy` y policy por defecto.
- PERSISTENT con ACK posterior a `sync_data` y recovery por `SIGKILL`.
- COLD como fuente primaria en disco y promotion por umbral.
- TTL en RAM/KeyDir, `items` logicos unicos y eviction persist-before-remove.
- Limites, telemetria y gates de Fases 0-3.
- HOT con admision RAM estricta y cero I/O de disco.
- WARM integrado al pipeline async bounded con rollback y versionado de
  persistencia para eviction.

Resuelto en la implementacion de 4.C:

- DELETE es class-aware: HOT normal no toca disco, WARM encola tombstone y
  COLD/PERSISTENT confirman borrado durable.
- SET, DELETE, SET_POLICY y TTL se serializan por clave mediante 256 stripes
  alineados y hash estable.
- Existe una maquina comun de aplicacion de registros y una matriz 4x4
  ejecutable, con rollback ante fallos y barrera de secuencia WARM.

Pendiente actual:

- El baseline estructural transversal estaba verde al 100% canonico en
  `artifacts/verify/pre5-coverage/20260729T062627Z.json`; las integraciones
  shared-nothing y BitcaskEngine posteriores exigen regenerarlo para
  certificar el alcance actual.
- 4.D ya tiene metricas por clase, histogramas, spans, alertas y runbook
  implementados.
- El gate estructural `fase4d` paso verde, pero el gate profundo
  `fase4d-testing` fallo por mutantes sobrevivientes antes del hardening de
  tests. La fase no puede declararse cerrada hasta repetir mutation y el gate
  global `fase4-testing full` con 0 sobrevivientes.

## 2) Contrato final por clase

| Clase | SET y ACK | Fuente primaria | Presion/lectura | DELETE |
|---|---|---|---|---|
| HOT | RAM -> ACK | RAM | nunca se persiste; rechaza si no hay capacidad | solo RAM, cero tombstones |
| WARM | reservar cola -> RAM -> enqueue -> ACK | RAM con replica eventual | puede salir de RAM solo despues de persistir | RAM + tombstone ordenado en cola |
| COLD | append -> ACK eventual | disco | cache solo como copia promovible | append eventual del tombstone antes del ACK; no implica sync durable |
| PERSISTENT | append -> `sync_data` -> ACK | disco durable | cache solo si policy lo autoriza | tombstone durable antes del ACK |

Una admision o transicion fallida conserva el estado anterior. No se permite
ACK ambiguo, doble conteo, resurreccion silenciosa ni escritura lateral de HOT.
La ventana de perdida WARM termina cuando su secuencia queda sincronizada; un
crash anterior puede perderla y debe estar documentado y medido.

## 3) Implementacion por etapas

### 4.A - Policy declarativa

Estado historico: **IMPLEMENTADA; RECERTIFICACION PRE-FASE 5 PENDIENTE**.

- `StoragePolicyDecision` declara placement, write path, ACK, promotion,
  eviction y delete para cada clase.
- `StoragePolicy::validate` rechaza clases cruzadas y combinaciones
  incompatibles al construir `KvUseCase`.
- Escritura y promotion consumen `decision_for`; ya no hacen `match` sobre
  `StoragePlacement`.
- Los planes de eviction y delete estan declarados y validados; su activacion
  transaccional pertenece expresamente a 4.B y 4.C.

### 4.B - Escrituras y capacidad

Estado historico: **IMPLEMENTADA; RECERTIFICACION PRE-FASE 5 PENDIENTE**.

- HOT usa admision RAM atomica, rechazo tipado al saturarse y no consulta,
  escribe, borra ni sincroniza disco.
- WARM ejecuta `reserve -> RAM -> enqueue -> ACK` sobre el pipeline bounded;
  si falla enqueue restaura condicionalmente el registro y metadata anteriores.
- Cada clave WARM conserva la secuencia pendiente/confirmada. Persistir N no
  habilita retirar N+1.
- Eviction no escribe lateralmente: excluye HOT, descarta copias COLD/PERSISTENT
  y retira WARM solo si esa version fue confirmada por el backend.
- Bootstrap y benchmark runner inyectan `WarmPipeline` +
  `DiskWarmBatchSink`; un constructor sin pipeline rechaza WARM de forma
  fail-closed.
- Shutdown cierra admision, espera profundidad/in-flight cero dentro del timeout
  configurado y sincroniza Bitcask.

### 4.C - Transiciones, TTL y DELETE

Estado historico: **IMPLEMENTADA; RECERTIFICACION PRE-FASE 5 PENDIENTE**.

- La matriz 4x4 cubre las 16 transiciones, incluida identidad, y verifica clase
  y placement finales.
- SET, DELETE y SET_POLICY usan el mismo lock por clave; stripes distintos
  progresan de forma independiente.
- TTL revalida la version bajo el lock y ejecuta el borrado propio de HOT,
  WARM, COLD o PERSISTENT sin borrar reemplazos.
- Los tombstones logicos impiden resurreccion WARM y se retiran al confirmar
  su secuencia.
- Property testing modela SET/GET/DELETE/SET_POLICY/SWEEP y el fuzz stateful
  ejecuta hasta 32 operaciones por entrada.

### 4.D - Observabilidad y cierre

Estado: **IMPLEMENTADA; CIERRE PENDIENTE DE RECERTIFICACION PROFUNDA**.

- Contadores por clase: accepted, rejected, queued, persisted, promoted,
  demoted, deleted, expired y durable ACK.
- Histogramas p50/p90/p99/p99.9/p99.99 para ACK y transiciones.
- Spans correlacionados desde comando hasta cache, cola y WAL.
- La instrumentacion externa TCP es opt-in: con OTEL apagado no construye
  spans/contextos/atributos en la ruta critica y conserva RED local; con OTEL
  activo reutiliza atributos preconstruidos de cardinalidad fija.
- `scripts/benchmark_observability_overhead.sh` compara OTEL off/on sobre la
  misma matriz, alterna el orden por concurrencia y bloquea si pierde mas de
  10% de throughput o aumenta mas de 15% el p99. Falta una ejecucion `full`
  verde con el collector levantado.
- Gates reproducibles con JSON/log inmutable y `latest.json`.
- Snapshot de observabilidad con cardinalidad fija: 4 series por clase y 16
  celdas de transicion, sin key/value/request/sequence como labels.
- Alertas tipadas y runbook en `observability/fase4-alerts.yml` y
  `doc/operations/fase4-observability-runbook.md`.

## 4) Matriz de pruebas obligatoria

- Unitarias de cada decision de policy y sus limites.
- Integracion para las cuatro clases y las 16 transiciones.
- Concurrencia sobre la misma clave y sobre claves independientes.
- Property testing de secuencias SET/GET/DEL/SET_POLICY/TTL.
- Fault injection en cache, enqueue, append, sync y shutdown.
- Crash real: HOT no reaparece; WARM respeta su ventana; PERSISTENT sobrevive.
- Mutation testing sin sobrevivientes no equivalentes.
- Fuzzing stateful sin panic ni crecimiento no acotado.
- Loom para estado/contadores y Miri para rutas ejercitables.
- SCA con Clippy estricto y `cargo-deny`.
- Smoke, carga, stress y soak con cero operaciones silenciosamente perdidas.

Los tests no usan sleeps reales. Tiempo, cierre y fallos se controlan mediante
relojes pausados, barreras, canales o simuladores deterministas.

## 5) Gates y evidencia requerida

Gates existentes:

```bash
./scripts/verify_fase4.sh
./scripts/verify_fase4_testing.sh quick
./scripts/verify_fase4_testing.sh full
./scripts/verify_fase4d.sh
./scripts/verify_fase4d_testing.sh full
```

Gates cerrados de 4.B:

```bash
./scripts/verify_fase4b.sh
./scripts/verify_fase4b_testing.sh full
```

Artefactos obligatorios:

- `artifacts/verify/fase4/<timestamp>.json`, `.log` y `latest.json`.
- `artifacts/verify/fase4-testing/<timestamp>.json`, `.log` y `latest.json`.
- Baseline por clase con payload, dataset, concurrencia, warm-up, duracion,
  repeticiones, hardware, filesystem, ops/s y percentiles completos.

El documento solo podra cambiar a `CERRADA AL 100%` cuando incluya IDs,
duraciones y conteos reales de los JSON finales.

### Evidencia cerrada de 4.A

- `artifacts/verify/fase4a/latest.json`: corrida `20260727T034020Z`, estado
  `ok`, 19.788 ms, 90 tests contabilizados, 0 fallidos y 1 ignorado.
- `artifacts/verify/fase4a-testing/latest.json`: corrida
  `20260727T025232Z`, estado `ok`, 148.942 ms, 6 tests focales/Miri y 0
  fallidos.
- Mutation testing: 6 mutantes, 1 capturado, 5 no viables y 0
  sobrevivientes.
- Clippy estricto, Miri y `cargo deny` finalizaron verdes.

Estos artefactos cierran solo 4.A. No sustituyen los gates globales `fase4`,
que siguen bloqueados por 4.D.

### Evidencia cerrada de 4.B

- `artifacts/verify/fase4b/latest.json`: corrida `20260727T080204Z`, estado
  `ok`, 12.045 s, 134 tests contabilizados, 0 fallidos y 1 ignorado; incluye
  123 de la suite completa y 11 focales.
- `artifacts/verify/fase4b-testing/latest.json`: corrida
  `20260727T080233Z`, estado `ok`, 275.903 s, 25 tests contabilizados y 0
  fallidos; incluye tests focales, shutdown, Loom y Miri.
- Fuzz `phase4b_cache_admission`: 47.884 ejecuciones en 11 s, 0 crashes,
  cobertura `307/1776` y RSS final de 538 MB del proceso instrumentado.
- Mutation: 36 mutantes, 12 capturados, 24 no viables, 0 sobrevivientes y 0
  timeouts.
- Clippy estricto y `cargo deny` finalizaron verdes. La admision concurrente
  acepto exactamente 64 de 256 HOT con capacidad 64 y produjo cero I/O.

Estos artefactos cierran solo 4.B. No certifican por si solos las 16
transiciones, DELETE/TTL ordenados ni metricas completas por clase; tampoco
sustituyen los gates globales `fase4`.

### Evidencia cerrada de 4.C

- `artifacts/verify/fase4c/latest.json`: corrida `20260727T225749Z`, estado
  `ok`, 115.488 s, 149 tests contabilizados, 0 fallidos y 1 fixture ignorado;
  incluye suite workspace, 7 pruebas focales, Clippy estricto y `cargo-deny`.
- `artifacts/verify/fase4c-testing/latest.json`: corrida
  `20260727T230151Z`, estado `ok`, 104.263 s, matriz 4x4, concurrencia,
  property testing, Loom, Miri, SAST/SCA y fuzz dinamico verdes.
- Fuzz `phase4c_stateful`: 4.925 ejecuciones en 11 s, cobertura libFuzzer
  `cov=3216`, `ft=13154`, 0 crashes y RSS final de 404 MB.
- `artifacts/verify/fase4c-mutation/latest.json`: corrida
  `20260727T230143Z`, 68 mutantes: 8 capturados, 60 no viables por
  compilacion/tipos, 0 sobrevivientes y 0 timeouts.
- La evidencia de mutacion incluye SHA-256 del codigo, manifiestos y pruebas
  evaluados. El gate profundo rechaza su reutilizacion si cambia ese alcance.

Estos artefactos cierran 4.C en su alcance. No certifican las metricas e
instrumentacion de 4.D ni convierten la Fase 4 completa en cerrada.

### Evidencia implementada de 4.D

- `artifacts/verify/fase4d/latest.json`: corrida `20260728T020240Z`, estado
  `ok`, 13.882 s, 173 tests contabilizados, 0 fallidos y 1 ignorado; incluye
  inventario de observabilidad, cardinalidad/privacidad, formato, check,
  suite workspace, test focal, Clippy estricto y `cargo-deny`.
- `artifacts/verify/fase4d-testing/latest.json`: corrida
  `20260728T030446Z`, estado `failed`, 2.231.101 ms. Unitarias, integracion,
  Miri, SAST/SCA y fuzz pasaron; fuzz `phase4d_observability` ejecuto
  3.031.635 entradas en 11 s, 0 crashes y RSS final 433 MB.
- Mutation de esa corrida: 143 mutantes, 63 capturados, 23 no viables y 57
  sobrevivientes. Despues se reforzaron los tests de histogramas, alertas,
  umbrales y contadores, pero falta repetir el gate profundo y generar nuevo
  JSON verde.
- `artifacts/verify/fase4-testing/latest.json`: corrida `20260728T024018Z`,
  estado `failed` por arrastrar el fallo de `fase4d-testing`; 4.B y 4.C
  conservaron mutation sin sobrevivientes en esa ejecucion.

Estos artefactos prueban implementacion y cobertura funcional de 4.D, pero no
cierran la fase. El siguiente paso permitido es ejecutar
`./scripts/verify_fase4d_testing.sh full` y luego
`./scripts/verify_fase4_testing.sh full`, ambos con estado `ok`.

## 6) Definition of Done

- Todos los contratos de la tabla se cumplen en codigo y tests.
- HOT produce exactamente cero writes/tombstones/sync de disco.
- WARM no bloquea el ACK esperando I/O y nunca excede la cola configurada.
- COLD y PERSISTENT no publican estado parcial ante fallo.
- Las 16 transiciones son atomicas desde la perspectiva del cliente.
- No hay mutantes sobrevivientes, crashes de fuzz, UB en Miri ni advisories
  en el JSON final vigente.
- Los gates finalizan verdes y la evidencia cuantitativa queda documentada.

## 7) Fuera de alcance

El backend `io_uring`/`O_DIRECT`, batching avanzado y budgets de I/O se
certifican en Fase 4.1, aunque WARM dependa de ese pipeline. Auth, TLS,
cuotas por identidad y protocolo versionado pertenecen a Fase 5.1.
La exportacion OpenTelemetry se implemento en recertificacion pre-5 y todavia
requiere E2E/overhead; comparaciones RESP pertenecen a Fase 6, y cluster y
multi-tenant a Fase 7.
