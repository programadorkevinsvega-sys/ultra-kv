# RECERTIFICACION PRE-FASE 5

Estado: BLOQUEANTE - BASELINE DE COBERTURA HISTORICO; ALCANCE ACTUAL PENDIENTE

Inicio: 2026-07-28

## Auditoria de codigo 2026-10-17

La revisión del árbol encontró que el baseline full `ok` del 2026-07-29
precede al código de Document DB (fuentes modificados en agosto) y realtime
(fuentes modificados en septiembre). Además, el último `pre5-security` está
`failed` por `RUSTSEC-2025-0141` (bincode 1.3.3 sin mantenimiento), los gates
`fase4-testing`/`fase4d-testing` están `failed` con 57 mutantes sobrevivientes,
y no existe `artifacts/verify/pre5-recertification/latest.json`. Los gates
Miri, chaos, DR, alertas y observabilidad verdes son evidencia especializada,
no cierre global. El inventario de implementación está en
`roadmap/auditoria_codigo_estado_fases_2026-10-17.md`.

Alcance: todo el codigo y comportamiento creado en Fases 0, 1, 2, 3, 4 y
4.1.

## Actualizacion 2026-08-08

La recertificacion pre-Fase 5 ahora tambien debe cubrir el alcance posterior:
motores independientes, SDK Rust v2, gateway unificado, Native TCP v2-only,
benchmark schema 13 y retirada completa de Native TCP v1.

Completado funcionalmente:

- Servidor, SDK Rust y benchmark usan Native v2-only.
- Configuracion nativa activa migrada a `ULTRA_KV_TCP_V2_*`.
- HOT principal vuelve a DashMap; SCC queda fuera de `main`.
- Verificacion local del cambio v2-only: `cargo check`, `cargo test
  --workspace`, Clippy estricto y `cargo build --release --locked` en verde
  con endpoints remotos neutralizados durante tests.

Sigue bloqueante:

- Cobertura canonica full del alcance actual.
- Mutation/fuzz/soak vigentes, incluyendo 4.D y MI.3-MI.7.
- Observabilidad E2E y medicion de overhead full.
- Seguridad de red, auth/TLS/rate limiting y health/readiness.
- Evidencia inmutable actualizada para todos los gates historicos y globales.

## Objetivo

Recertificar el motor existente bajo la politica obligatoria de
`roadmap/testing_observabilidad_backend_gaps.md`. Fase 5 no puede declararse
cerrada ni pasar a release, y ninguna fase historica puede declararse cerrada
mientras falte trazabilidad, cobertura estructural total, testing aplicable,
telemetria operacional o evidencia verde.

La implementacion existente se conserva. Lo que se retira temporalmente es su
certificacion de cierre bajo el estandar nuevo.

## Invariante De Trazabilidad

Cada requisito debe enlazar:

```text
requisito -> archivos/simbolos -> tests -> metricas/logs/spans
          -> alertas/runbook -> gate -> artefacto inmutable
```

Cada archivo, funcion, linea, region, rama y transicion de produccion debe
aparecer en cobertura automatizada. Cada control de la guia backend debe estar
en `PASS`, `FAIL` o `N/A` justificado. Un porcentaje estimado o un test sin
assert sensible no constituye evidencia.

## Etapas Obligatorias

### R.A - Inventario Y Gates

- Inventario machine-readable de requisitos, codigo, tests y telemetria.
- Gate que rechaza archivos de produccion sin trazabilidad.
- `cargo-llvm-cov` para funciones, lineas, regiones y cobertura por archivo.
- Cobertura de ramas con toolchain nightly y validacion explicita del JSON.
- Cero exclusiones silenciosas y registro versionado de excepciones.

### R.B - Stack Operacional

- OpenTelemetry/OTLP para metricas, logs y trazas.
- Prometheus, Tempo, Loki y Grafana reproducibles con Docker Compose.
- Datasources, dashboards, alertas y runbooks provisionados como codigo.
- Health checks, limites de memoria, retencion local y cardinalidad acotada.
- Fallo del collector no puede interrumpir operaciones KV.

### R.C - Instrumentacion Del Motor Existente

- RED por operacion TCP/KV y USE para proceso, cache, disco y direct I/O.
- Telemetria de WARM, WAL, Bitcask, TTL, promotion, eviction y shutdown.
- Spans correlacionados desde request TCP hasta cache/WAL/sync.
- Logs estructurados sin keys, values, tokens, paths sensibles ni IDs como
  labels.
- Tests de nombres, unidades, labels, cardinalidad, redaccion y overhead.

### R.D - Testing Retroactivo

- Exito, error, limites e invariantes por funcion.
- Integration, contract, property, replay, snapshot, Loom, Miri, fuzz,
  mutation, recovery, allocation, load, soak y seguridad segun riesgo.
- Fault injection de disco, short writes, `EAGAIN`, timeouts, saturacion,
  shutdown y corrupcion.
- Cero mutantes sobrevivientes; no viables reportados separadamente.

### R.E - Recertificacion

- Ejecutar gates por fase y el gate global pre-Fase 5.
- Generar JSON/logs inmutables con hash del alcance y versiones.
- Actualizar matrices y roadmaps solo desde evidencia vigente.
- Rehabilitar Fase 5 unicamente cuando todas las filas aplicables esten verdes.

## Progreso Verificado

- R.A: manifiesto historico para 62 archivos Rust de produccion y gate de
  trazabilidad implementados. La matriz vigente registra 13 `FAIL`, 12 `PASS`
  y 4 `N/A`; las siete areas siguen pendientes.
- R.B: Compose provisiona OTEL Collector, Prometheus, Alertmanager, Blackbox,
  Tempo, Loki, Alloy, Pyroscope y Grafana con puertos locales, recursos
  acotados, credenciales externas y datos persistentes. Configuracion validada;
  falta ejecutar el modo `e2e`.
- R.C: OTLP batch exporta trazas y metricas; TCP emite RED por operacion,
  histogramas y `trace_id`; los snapshots O(1) emiten USE de proceso, cache,
  WARM, Bitcask, WAL e io_uring. Alloy ingiere logs JSON rotados sin labels
  dinamicos. Pyroscope esta integrado al proceso y spanmetrics genera
  exemplars acotados.
- R.C: el benchmark unificado usa esquema v8 y conserva operaciones por tipo,
  bytes logicos, contadores WAL/segmentos/recovery/compaction, gauges y
  metricas derivadas. `DetailedStats` se toma fuera de la ventana medida para
  no alterar la latencia de cada operacion. El esquema registra el ciclo de
  preparacion, reutiliza solo estados restaurables y publica checkpoints
  atomicos por caso.
- R.C: la configuracion manual del benchmark y de sus procesos UltraKV se
  carga obligatoriamente desde `.env`; las variables exportadas prevalecen y
  el runner solo sustituye aislamiento, capacidad y politica propios del caso.
- R.D parcial: Miri completo (20 pruebas), chaos single-node (11 pruebas), DR
  local y las 14 alertas/runbooks tienen evidencia verde.
- Evidencia vigente:
  `artifacts/verify/pre5-observability/latest.json` esta verde en modo
  `config`, con 59 tests Rust, Compose, formato, check, clippy y pruebas
  Prometheus de disparo/recuperacion.
- R.A cobertura: `artifacts/verify/pre5-coverage/20260729T062627Z.json`,
  modo `full`, estado `ok`, 115.266 ms. Ese baseline, anterior a las
  integraciones shared-nothing y BitcaskEngine, cubria 991/991 funciones,
  8.237/8.237 lineas, 14.304/14.304 regiones, 1.032/1.032 ramas y 42/42
  archivos. Debe regenerarse para el alcance actual.
- Integracion posterior: shared-nothing RAM/HOT oficial, SDK sharded, routing,
  runtime seleccionable, contrato comun y gate focal. Evidencia:
  `artifacts/verify/shared-nothing-engine/latest.json`; faltan cobertura full,
  mutation y benchmark de regresion post-integracion.
- Integracion posterior adicional: prototipo `BitcaskEngine`, contrato
  `KvEngine` estatico, runtime opt-in, targets `ultrakv_bitcask` y
  `ultrakv_bitcask_persistent`, verificacion posterior de PUT, lectores
  persistentes con pread/pool, microbatch ACK-aware, sync durable por lote y
  compactor periodico. Sus pruebas focales no sustituyen cobertura, mutation,
  observabilidad E2E, recovery abrupto ni recertificacion global; no se declara
  motor oficial todavia.
- La medicion usa `nightly-2025-06-15`, LLVM 20.1.5,
  `cargo-llvm-cov 0.8.7` y un hilo de exportacion. Los totales LLVM crudos se
  conservan en el JSON como diagnostico de monomorfizaciones duplicadas; no
  sustituyen ni rebajan el gate canonico.
- Pendiente bloqueante: `./scripts/verify_pre5_observability.sh e2e`,
  seguridad profunda, overhead, mutation global, soak largo y recertificacion
  de todos los gates historicos.
- Antes de reejecutar Fases 0 y 1, sus checks globales de `unsafe` deben
  limitarse al ownership original o validar una allowlist por simbolo. El
  backend directo de Fase 4.1 es `unsafe` autorizado, documentado y cubierto
  por Miri; no es una regresion de Fases 0/1.

Gates globales:

```bash
./scripts/verify_pre5_recertification.sh quick
./scripts/verify_pre5_recertification.sh e2e
./scripts/verify_pre5_recertification.sh full
```

Solo `full` escribe en `artifacts/verify/pre5-recertification/`; los modos
anteriores usan directorios separados y no constituyen cierre.

## Controles No Aplicables Todavia

RESP, REST/gRPC, auth/TLS/ACL, multi-tenant, Raft, particiones de red,
consistencia multi-nodo, Document DB, Realtime y Analytics se registran como
`N/A` para la recertificacion historica porque esas capacidades aun no existen.
Sus controles se vuelven bloqueantes en la fase que introduzca cada capacidad.

## Criterio De Cierre

La recertificacion solo cierra con:

1. Trazabilidad completa para todos los archivos de produccion.
2. 100% de funciones, lineas, regiones, ramas y archivos sin excepciones
   injustificadas.
3. Cero mutantes sobrevivientes en todo el alcance.
4. Stack OTEL/Prometheus/Tempo/Loki/Grafana probado end-to-end.
5. Alertas con dashboard, severidad, prueba y runbook.
6. Gates de Fases 0-4.1 y gate global verdes.
7. Artefactos vigentes en `artifacts/verify/pre5-recertification/`.

Hasta entonces el estado correcto es `IMPLEMENTADA, NO RECERTIFICADA`.
