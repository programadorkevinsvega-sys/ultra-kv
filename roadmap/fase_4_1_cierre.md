# FASE 4.1 - CIERRE TECNICO DEL PIPELINE DE ESCRITURA

Estado de codigo al 2026-10-17: IMPLEMENTADA FUNCIONALMENTE, ABIERTA Y NO RECERTIFICADA; 4.1.A-4.1.E REQUIEREN EL GATE PRE-FASE 5  \
Documento creado: 2026-07-26  \
Ultima auditoria: 2026-07-30  \
Objetivo: implementar persistencia WARM asincrona, bounded y observable, mas
un backend Linux `io_uring`/`O_DIRECT` verificable y con fallback controlado.

Auditoria del arbol: `roadmap/auditoria_codigo_estado_fases_2026-10-17.md`.
Los latest de 4.1.A-4.1.E son gates focales de julio, varios con tests
ignorados; 4.1.E reporta solo tres tests funcionales. No equivalen a soak,
comparativa de backend ni recertificacion actual.

## Actualizacion 2026-08-08

El pipeline WARM y los backends POSIX/io_uring siguen funcionales. El benchmark
actual usa Native v2-only y schema 13 para reportar throughput, p99, CPU/RAM,
ops/core, contexto y PMU opcional.

Estado actual:

- 100% implementado en alcance funcional: pipeline bounded, batching
  adaptativo, rollback, recovery local, POSIX, io_uring/O_DIRECT y fallback
  configurado.
- Incompleto para cierre vigente: soak mayor que RAM, comparacion
  POSIX/io_uring vigente, mutation/coverage actual, overhead OTEL y gate global
  pre-Fase 5.

## 1) Estado de partida auditado

Ya existe en el pipeline y Bitcask:

- Append eventual y durable con `WriteDurability`.
- Group commit por cantidad de writes.
- Flush autonomo por intervalo y sync coordinado durante shutdown.
- Metricas de pending writes, profundidad maxima, flush y fallos de sync.
- Segmentos, CRC, replay, rotacion, compactacion y fsync de directorio.
- Cola WARM bounded repartida exactamente entre particiones por FNV-1a
  estable, con un worker persistente por particion.
- Batching adaptativo por operaciones, bytes y reloj: 1 ms en baja carga,
  drenaje inmediato al alcanzar capacidad y ventana acotada mayor bajo carga
  sostenida; backpressure full/timeout tipado, retry acotado y degradacion
  terminal observable.
- Port `WarmBatchSink` y backend inicial `DiskWarmBatchSink` sobre Bitcask.
- `KvUseCase` consume permisos bounded y ejecuta
  `reserve -> RAM -> enqueue -> ACK`, con rollback y eviction por secuencia.
- Cierre coordinado con admision terminal, drenaje, sync del sink y Bitcask,
  detencion acotada de workers y errores tipados por etapa.

Resuelto despues de 4.1.C:

- Baseline historico de cobertura estructural transversal al 100% canonico:
  991/991 funciones,
  8.237/8.237 lineas, 14.304/14.304 regiones, 1.032/1.032 ramas y 42/42
  archivos en
  `artifacts/verify/pre5-coverage/20260729T062627Z.json`; no incluye las
  integraciones shared-nothing y BitcaskEngine posteriores y debe regenerarse.
- Backend directo `io_uring`/`O_DIRECT` detras del port de escritura.
- Buffers alineados, pool bounded, short writes, `EAGAIN`, CQE y fallback
  explicito.
- Allocation gate despues del warm-up y comparacion Criterion inicial
  POSIX/io_uring sobre NVMe.

Pendiente para cierre global:

- Reejecutar el gate global `fase4_1-testing full` con los scripts actuales.
- Ejecutar y registrar soak mayor que RAM con recovery en
  `reports/fase4_1e_soak/latest.json`.
- Congelar presupuestos p99 finales con el reporte schema v2 de 4.1.E.

## 2) Arquitectura objetivo

```text
SET WARM
   |
   v
reserve bounded permit -> publish RAM -> enqueue(sequence, key, record) -> ACK
                                      |
                                      v
                         partitioned ordered workers
                                      |
                                      v
                         batch(max ops/bytes/wait)
                                      |
                         io_uring/O_DIRECT backend
                                      |
                           WAL/Bitcask + telemetry
```

La cola se divide por hash estable de clave. Una clave conserva orden
SET/DELETE; particiones distintas progresan en paralelo. Memoria de cola,
buffers y retries permanece acotada por configuracion.

## 3) Implementacion por etapas

### 4.1.A - Contratos y configuracion

Estado historico: **IMPLEMENTADA; RECERTIFICACION PRE-FASE 5 PENDIENTE**.

- `WarmWriteCommand`, `WarmWriteSequence`, `WarmWriteResult`,
  `WarmPipelineHealthState` y `WarmAdmission` estan implementados.
- `WarmReplayCursor::commit_persisted` hace idempotente el reproceso y nunca
  revierte una secuencia mas nueva.
- La admision exige `reserved -> memory published -> enqueued -> ACK`; un
  enqueue fallido solo puede terminar en `RolledBack`.
- Se agregaron y validan sin defaults ocultos de runtime:
  `ULTRA_KV_WARM_WORKER_THREADS`,
  `ULTRA_KV_WARM_QUEUE_CAPACITY`,
  `ULTRA_KV_WARM_ENQUEUE_TIMEOUT_MS`,
  `ULTRA_KV_WAL_BATCH_MAX_OPS`,
  `ULTRA_KV_WAL_BATCH_MAX_BYTES` y
  `ULTRA_KV_WAL_BATCH_MIN_MS`,
  `ULTRA_KV_WAL_BATCH_MAX_MS`.
- 4.1.B agrego `ULTRA_KV_WARM_MAX_RETRIES`,
  `ULTRA_KV_WARM_RETRY_BASE_MS` y `ULTRA_KV_WARM_RETRY_MAX_MS`.
- 4.1.C agrego `ULTRA_KV_WARM_PERSISTENCE_TIMEOUT_MS`.

### 4.1.B - Cola, workers y backpressure

Estado historico: **IMPLEMENTADA; RECERTIFICACION PRE-FASE 5 PENDIENTE**.

- `WarmPipeline` reparte la capacidad global exactamente entre canales MPSC
  bounded; FNV-1a estable dirige una clave siempre al mismo worker FIFO.
- Existe un worker persistente por particion y ningun `spawn` por operacion.
- `WarmQueuePermit` separa reserva y envio para la futura secuencia
  `reserve -> RAM -> enqueue -> ACK`; full, timeout, closed, degraded, comando
  sobredimensionado y particion incorrecta tienen errores tipados.
- `WarmBatchBudget` aplica maximo de operaciones y bytes con aritmetica checked;
  cada worker calcula su deadline entre `MIN_MS` y `MAX_MS` a partir de
  profundidad actual y ocupacion suavizada del lote anterior. Una cola con
  capacidad disponible minima usa 1 ms; una cola o batch lleno se drena sin
  espera adicional.
- Fallos POSIX ejecutan `1 + max_retries` intentos con backoff exponencial,
  jitter determinista y cap; el agotamiento marca `Degraded` y rechaza nueva
  admision sin retry infinito.
- Contadores alineados a 64 bytes y sus snapshots exponen
  capacidad/profundidad, in-flight, lag, enqueued, rejected, timed out,
  batches/bytes, modo y delay adaptativo, persisted, retries y failed.
- `WarmBatchSink` desacopla persistencia; `DiskWarmBatchSink` aplica en orden
  upserts/tombstones eventuales sobre Bitcask y prepara el reemplazo 4.1.D.
- `stop_now` conserva la terminacion inmediata para abortos; el cierre normal
  coordinado se implemento en 4.1.C.

### 4.1.C - Shutdown y recuperacion

Estado historico: **IMPLEMENTADA; RECERTIFICACION PRE-FASE 5 PENDIENTE**.

- El bit terminal de admision y el contador de permisos activos comparten un
  estado atomico; una reserva queda antes del cierre o lo observa y falla.
- El drain espera permisos retenidos, profundidad e in-flight cero mediante
  `Notify`, sin polling ni espera ocupada.
- El orden es `close admission -> drain -> sync sink -> sync Bitcask -> stop
  workers`, bajo un timeout total y errores tipados por etapa.
- Cada clave puede esperar su secuencia persistida; un lote fallido se reporta
  como `Degraded` incluso si el pipeline ya esta `Closed`.
- Recovery conserva la ultima operacion WARM persistida y no resucita deletes.
  El test de crash antes de persistir documenta la ventana de perdida previa
  al sync; un shutdown exitoso la elimina.
- `WarmBatchSink::sync` es obligatorio para todos los backends; el POSIX lo
  implementa contra Bitcask.

### 4.1.D - `io_uring` y `O_DIRECT`

Estado: **IMPLEMENTADA; CIERRE PENDIENTE DE MUTATION/GATE GLOBAL VIGENTE**.

- Backend Linux con colas de submission/completion y buffers alineados.
- Manejar `EAGAIN`, short write, cancelacion, queue full y errores de CQE.
- Cada `unsafe` lleva `// SAFETY:` con invariantes de ownership, alignment y
  lifetime; Miri cubre la logica separable del syscall.
- Produccion exige `ULTRA_KV_ALLOW_BUFFERED_STORAGE=false` y
  `ULTRA_KV_DIRECT_IO_FALLBACK=deny`; POSIX o fallback buffered requieren un
  opt-in explicito y nunca se activan silenciosamente.
- Validar alignment de offset, longitud y bloque; preservar CRC y recovery.

### 4.1.E - Optimizacion medible

Estado: **IMPLEMENTADA; CIERRE FINAL PENDIENTE DE SOAK Y RECERTIFICACION**.

- Pool/slab preasignado para comandos y buffers.
- Cero asignaciones despues del warm-up en enqueue y hot path medido.
- Evitar mutex global entre particiones y false sharing entre contadores.
- Comparar POSIX vs `io_uring`/`O_DIRECT` con igual durabilidad y carga.

## 4) Observabilidad obligatoria

- Gauges: queue depth/capacity, in-flight, buffers libres y lag por particion.
- Counters: enqueued, rejected, timed out, batched, flush inmediato/minimo/
  sostenido, persisted, retried, failed, drained y fallback activations.
- Histogramas: enqueue, queue wait, target delay, batch size/bytes, submit, completion,
  flush, sync y end-to-end p50/p90/p99/p99.9/p99.99.
- Spans correlacionados por request/sequence sin registrar key/value/secretos.
- Logs estructurados por transicion de salud, batch y fallo, sin `println!`.
- Alertas propuestas para saturacion, lag, retries, sync failure y degraded.

## 5) Matriz de pruebas obligatoria

- Unitarias de particionado, limites, batching y maquina de estados.
- Property testing de orden por clave, bytes de batch y secuencias.
- Concurrencia con multiples productores/workers y capacidad estricta.
- Backpressure determinista: full, timeout, cierre y consumidor caido.
- Fault injection: `EAGAIN`, short write, ENOSPC, EIO, CQE fallida y fsync.
- Crash/restart antes y despues de flush, con checksum del estado esperado.
- Shutdown con productores activos y drenaje exacto.
- Loom para cola/estado, Miri para pools y fuzz para comandos/batches/replay.
- Mutation testing sin sobrevivientes no equivalentes.
- Allocation tests despues de warm-up.
- Load, stress y soak con profundidad/RSS acotadas y cero perdida silenciosa.

No se usan sleeps de tiempo real en tests; timers y completions se controlan
con reloj pausado, barreras o adaptadores deterministas.

## 6) Presupuestos de rendimiento

El gate reporta cada repeticion, no solo promedios:

- WAL `io_uring` en el NVMe objetivo: p99 < 100 us.
- Enqueue sin saturacion: presupuesto p99 definido tras baseline y congelado
  como regression gate.
- Reportar p50/p90/p99/p99.9/p99.99, ops/s, CV, CPU, RSS, IOPS, bytes y
  profundidad maxima.
- Payloads multiples, concurrencias crecientes, warm-up, al menos cinco
  repeticiones y dataset mayor que cache/RAM para la prueba sostenida.

Si el hardware no alcanza el presupuesto, el gate falla y el limite medido se
documenta; no se rebaja ni se oculta el objetivo.

## 7) Gates y evidencia requerida

Gates existentes:

```bash
./scripts/verify_fase4_1.sh
./scripts/verify_fase4_1_testing.sh quick
./scripts/verify_fase4_1_testing.sh full
```

Artefactos obligatorios:

- `artifacts/verify/fase4_1/<timestamp>.json`, `.log` y `latest.json`.
- `artifacts/verify/fase4_1-testing/<timestamp>.json`, `.log` y `latest.json`.
- Reportes comparativos POSIX/`io_uring` con hardware, kernel, filesystem,
  mount options, scheduler, payload, concurrencia, warm-up y repeticiones.

### Evidencia cerrada de 4.1.A

- `artifacts/verify/fase4_1a/latest.json`: corrida `20260727T034040Z`,
  estado `ok`, 9.077 ms, 100 tests contabilizados, 0 fallidos y 1 ignorado.
- `artifacts/verify/fase4_1a-testing/latest.json`: corrida
  `20260727T032937Z`, estado `ok`, 629.468 ms, 39 tests contabilizados, 0
  fallidos.
- Fuzz: 3.749.795 ejecuciones en 11 s, 0 crashes.
- Mutation: 82 mutantes, 57 capturados, 25 no viables, 0 sobrevivientes;
  cuatro mutantes adicionales del secuenciador fueron no viables.
- Loom valido que `Closed` es terminal frente a degradacion concurrente;
  Miri ejecuto 11 tests sin UB. Clippy y `cargo deny` quedaron verdes.

Estos artefactos corresponden solo a 4.1.A y no sustituyen la evidencia
independiente de las etapas posteriores.

### Evidencia cerrada de 4.1.B

- `artifacts/verify/fase4_1b/latest.json`: corrida `20260727T064646Z`,
  estado `ok`, 26.761 s, 127 tests contabilizados, 0 fallidos y 1 ignorado;
  incluye 111 de la suite completa y 16 focales.
- `artifacts/verify/fase4_1b-testing/latest.json`: corrida
  `20260727T063751Z`, estado `ok`, 529.433 s, 34 tests contabilizados y 0
  fallidos; incluye 16 focales, Loom, Miri y la repeticion de mutation.
- Fuzz `warm_pipeline_batch`: 430.268 ejecuciones en 11 s, 0 crashes y RSS
  final reportado de 120 MB.
- Mutation: 69 mutantes, 46 capturados, 23 no viables, 0 sobrevivientes y 0
  timeouts.
- Concurrencia determinista: 8 productores, 4 particiones y 256 comandos
  admitidos persistidos exactamente una vez. Clippy estricto y `cargo deny`
  quedaron verdes.

La activacion del pipeline en `KvUseCase` quedo cerrada por Fase 4.B con
`artifacts/verify/fase4b/latest.json` (`20260727T080204Z`) y
`artifacts/verify/fase4b-testing/latest.json` (`20260727T080233Z`).

### Evidencia cerrada de 4.1.C

- `artifacts/verify/fase4_1c/latest.json`: corrida `20260727T205542Z`,
  estado `ok`, 65.841 s, 149 tests contabilizados, 0 fallidos y 1 ignorado.
- `artifacts/verify/fase4_1c-testing/latest.json`: corrida
  `20260727T210005Z`, estado `ok`, 1.311.602 ms, 20 tests contabilizados y 0
  fallidos; incluye 9 focales, Loom y Miri.
- Fuzz stateful: 16.034 ejecuciones en 11 s, 0 crashes.
- Mutation: 51 mutantes, 30 capturados, 21 no viables, 0 sobrevivientes y 0
  timeouts.
- Clippy estricto y `cargo deny` finalizaron verdes.

Los artefactos 4.1.A-C y 4.B no cierran 4.1 completa. Las etapas 4.1.D y
4.1.E tienen evidencia propia abajo y todavia requieren recertificacion
global vigente.

### Evidencia implementada de 4.1.D

- `artifacts/verify/fase4_1d/latest.json`: corrida `20260728T020310Z`,
  estado `ok`, 9.914 s, 178 tests contabilizados, 0 fallidos y 1 ignorado;
  incluye arquitectura directa, configuracion, formato, check, suite
  workspace, test focal, Clippy estricto y `cargo-deny`.
- `artifacts/verify/fase4_1d-testing/latest.json`: corrida
  `20260727T235144Z`, estado `ok`, 4.278.488 ms, 16 tests contabilizados y
  0 fallidos; incluye unitarias, integracion real, allocation gate, Miri,
  fuzz compilable y fuzz dinamico.
- Fuzz `direct_io_contract`: 4.214 ejecuciones en 11 s, 0 crashes y RSS final
  381 MB.
- El JSON/log vigente de 4.1.D no registra resultado de mutation; por reglas
  de cierre, falta repetir `./scripts/verify_fase4_1d_testing.sh full` con el
  script actual y dejar mutantes no equivalentes en 0 sobrevivientes.

### Evidencia implementada de 4.1.E

- `artifacts/verify/fase4_1e/latest.json`: corrida `20260728T020337Z`,
  estado `ok`, 43.582 s, allocation gate verde, benchmark compilable,
  `warm_io_soak` compilable y Clippy estricto verde.
- `artifacts/verify/fase4_1e-testing/latest.json`: corrida
  `20260727T234159Z`, estado `ok`, 46.670 s, 7 tests contabilizados, 0
  fallidos y comparacion Criterion POSIX/io_uring ejecutada.
- `reports/fase4_1e/latest.json`: reporte `20260727T234559Z`, NVMe
  `<NVME_DATA_ROOT>`, ext4, kernel `7.0.0-28-generic`,
  payload 256 B, batch de 16 operaciones, 50 muestras, warm-up 2 s y
  medicion 8 s. En eventual, `io_uring_odirect` p99 54.223 us vs POSIX
  213.642 us; en sync, `io_uring_odirect` p99 1.495 ms vs POSIX 1.684 ms.

Limitacion vigente: la evidencia 4.1.E anterior no sustituye el gate actual
`./scripts/verify_fase4_1e_testing.sh full`, porque el script ahora exige
schema v2, cinco repeticiones y soak mayor que RAM. Hasta que ese gate y
`./scripts/verify_fase4_1_testing.sh full` pasen verdes, la Fase 4.1 completa
permanece abierta.

## 8) Definition of Done

- Cola, buffers, retries e in-flight permanecen bounded bajo stress.
- ACK WARM ocurre despues de enqueue y antes de I/O; fallo de admision no
  publica estado parcial.
- Orden por clave, drenaje y recovery pasan bajo concurrencia y crash.
- `io_uring`/`O_DIRECT` maneja errores y completions parciales sin corrupcion.
- No hay UB, mutantes sobrevivientes, crashes de fuzz ni advisories.
- Los presupuestos p99 se cumplen en el hardware documentado.
- Gates principal/profundo quedan verdes con evidencia cuantitativa real.

## 9) Fuera de alcance

La semantica de clases pertenece a Fase 4 y debe integrarse antes del cierre
conjunto. Auth/TLS es Fase 5.1; OpenTelemetry ya esta implementado
transversalmente pero su E2E/overhead pertenece al bloqueo pre-5; comparacion
justa RESP es Fase 6 y replicacion/consenso son Fase 7. El fallback POSIX no
autoriza declarar completado `io_uring` si el backend directo no fue ejecutado
y medido.
