# Gaps de Testing y Observabilidad Backend

Fuente auditada: `doc/test/testing-observabilidad-backend-guia.md`.
Fecha de actualización anterior: 2026-08-08.
Auditoría estática del árbol: 2026-10-17; ver
`roadmap/auditoria_codigo_estado_fases_2026-10-17.md`.

Este documento registra lo que UltraKV no cubre al 100% o no tiene
implementacion real frente a la guia backend. La base KV single-node ya tiene
buena cobertura local: unitarias, integracion, properties, replay, fuzz, Miri,
Loom, mutation por fases y gates con evidencia. Aun asi, la guia tambien exige
observabilidad operacional, pruebas distribuidas y practicas pre-produccion que
todavia no tienen certificacion end-to-end.

## Caracter Normativo

Este archivo es una politica obligatoria del repositorio, no solo un inventario.
Toda implementacion nueva o modificada debe clasificar y cerrar el 100% de los
controles aplicables de este documento y de
`doc/test/testing-observabilidad-backend-guia.md`. Un control puede quedar como
`N/A` unicamente con justificacion tecnica, evidencia y alcance exacto; `N/A`
tambien forma parte de la matriz auditable.

Las brechas registradas siguen abiertas hasta que exista implementacion, gate y
evidencia verde. La existencia de codigo, tests aislados o metricas internas no
autoriza a declarar cumplimiento ni cierre de fase.

## Resumen Ejecutivo

- Actualizacion 2026-08-08: Native TCP v1 fue retirado del contrato activo.
  Servidor, SDK Rust y benchmark usan Native v2-only; los nombres de
  configuracion activos son `ULTRA_KV_TCP_V2_*`.
- Auditoría estática 2026-10-17: el código de cluster, Document DB y realtime
  sí existe, pero es parcial/no integrado; no debe registrarse como “sin
  código” ni como fase cerrada. Ver
  `roadmap/auditoria_codigo_estado_fases_2026-10-17.md`.
- Evidencia al corte: `fase4-testing` y `fase4d-testing` fallan por 57
  mutantes sobrevivientes en histogramas; `pre5-security` falla porque
  `cargo-deny` bloquea `bincode 1.3.3` por `RUSTSEC-2025-0141`. Los `ok` de
  Miri/chaos/DR/observabilidad son especializados e históricos, no aprobación
  global ni certificación del árbol actual.
- La ultima verificacion local del cambio v2-only ejecuto `cargo check`,
  `cargo test --workspace`, Clippy estricto y `cargo build --release --locked`
  en verde con endpoints de benchmark remotos neutralizados para no contaminar
  tests locales. Eso no sustituye la recertificacion full ni cobertura
  canonica.
- La politica vigente no acepta pruebas ignoradas como cierre. Cualquier
  fixture historica ignorada queda como dato historico, no como evidencia de
  cierre actual.
- El stack OTEL/Prometheus/Tempo/Loki/Alloy/Pyroscope/Grafana y la
  instrumentacion Rust ya estan implementados; el gate de configuracion esta
  verde, pero falta ejecutar y conservar la prueba Docker end-to-end.
- La matriz machine-readable registra 13 controles `FAIL`, 12 `PASS` y 4
  `N/A`; las siete areas permanecen pendientes hasta el gate global.
- El ultimo baseline `full` cerro 991/991 funciones, 8.237/8.237 lineas,
  14.304/14.304 regiones, 1.032/1.032 ramas y 42/42 archivos, pero precede las
  integraciones shared-nothing y BitcaskEngine. La cobertura actual vuelve a
  `FAIL` hasta regenerar el reporte canonico.
- SLOs, burn-rate, 14 alertas/runbooks, Miri global aplicable, chaos local y
  restore DR local ya tienen gates verdes.
- Metricas, logging, OTEL y profiling son opt-in. Con los cuatro flags en
  `false`, el runtime no instala subscriber/exportadores, no abre logs, no
  inicia tareas de metricas y no asigna telemetria opcional en TCP, KvUseCase,
  WARM, Bitcask o direct I/O. El A/B on/off y sus presupuestos estan
  implementados, pero falta ejecutar `benchmark_observability_overhead.sh
  full`; Pyroscope conserva su medicion separada pendiente.
- No hay chaos distribuido porque no existe todavia un sistema multi-nodo.
- No hay contract testing externo para RESP, REST, gRPC/OpenAPI o SDKs.
- Fase 4.D tiene implementacion y gate funcional, pero el ultimo gate profundo
  de mutation sigue registrado como fallido en `artifacts/verify/fase4d-testing/latest.json`.
- Fase 4.1.E tiene tooling de benchmark/soak, pero el cierre completo depende
  de evidencia vigente del soak largo y comparacion POSIX/io_uring bajo el
  esquema actual.

## Matriz De Brechas

| Guia | Estado actual | Brecha para 100% | Fase sugerida |
|---|---|---|---|
| 1.1 Unitarias | FAIL temporal. El baseline anterior cubria 100%, y el motor shared-nothing tiene tests focales verdes. | Regenerar cobertura full para incluir puerto, motor, servidor, SDK, routing y composition root nuevos. | Pre-5 |
| 1.2 Integracion | Parcial alta single-node/TCP/disk y config OTEL. | Ejecutar exportacion end-to-end; luego integrar gateways, RESP, cluster y servicios futuros. | Pre-5, 5, 5.1, 7 |
| 1.3 Property-based | Parcial. Hay `proptest` en parser, almacenamiento y politicas. | Propiedades adicionales para RESP, ACL, cluster, realtime, documentos y analytics; auth/rate-limit Native v2 ya tiene cobertura determinista focal. | 5.1, 7, 9-11 |
| 1.4 Idempotency/replay | Parcial alta en Bitcask/WARM. | Idempotency por request/command externo, eventos, SDK retries y realtime. | 5, 5.1, 10 |
| 1.5 Snapshot | Parcial. Hay snapshots de contrato nativo v2. | Snapshots de RESP, API publica, SDK Node y formatos operativos versionados. | 5, 5.1 |
| 1.6 Loom/concurrencia | Parcial. Hay cobertura de atomics y pipeline WARM. | Modelar rutas nuevas: rate limit/auth bajo concurrencia real, pools SDK, cluster routing y replicacion. | 5-7 |
| 1.7 Mutation | Parcial. Muchas fases verdes. | Reejecutar 4.D hasta cero sobrevivientes y exigir mutation para fases nuevas. | 4.D, cada fase |
| 1.8 Fuzzing | Parcial alta en entradas KV actuales. | Fuzz para RESP, TLS framing si aplica, ACL, documentos, realtime y analytics. | 5.1, 9-11 |
| 1.9 Miri | PASS histórico: 20 pruebas en el gate del 2026-07-28 sobre el alcance ejercitado. | Repetir sobre el árbol actual y al introducir nuevo `unsafe` o contrato de memoria. | Pre-5/cada fase aplicable |
| 1.10 Contract testing | Parcial alta. Contrato nativo v2 local, opcodes gateway `AUTH`/`HEALTH`/`READY`, ACL/cuotas por identidad y negativos TLS focales cubiertos. | Contratos publicos para SDK Rust/Node, RESP compatibility y contratos entre SDK/gateway/servidor con export E2E. | 5, 5.1 |
| 1.11 Load/stress/soak | Parcial. Hay scripts y benchmarks. | Stress ceiling formal, soak largo reproducible, >RAM vigente y reportes comparables. | 4.1.E, 6 |
| 1.12 Chaos | Gate single-node histórico `ok`: fallos de I/O, saturación, SIGKILL y recovery dentro de su alcance. | Repetir con el árbol actual; chaos de red/particiones aplica cuando cluster se integre. | Pre-5, 7 |
| 1.13 Integridad de datos | Parcial alta local. | Reconciliacion periodica, cluster consistency, documentos, realtime y analytics. | 7, 9-11 |
| 1.14 Security testing | Parcial alta. `clippy`/`cargo-deny`, gates de fase, controles focales de auth/rate-limit gateway Native v2, TLS nativo `rustls`, pruebas negativas TLS, ACL granular por identidad y cuotas por identidad cubiertas. | `cargo-audit` explicito, `cargo-geiger`, fuzz/soak adversarial del gateway, secrets scanning y validacion E2E de deployment. | 5.1, 8 |
| 1.15 DR/restore drills | PASS local histórico (2 pruebas, artefacto 2026-07-28). | Repetir y certificar sobre el árbol actual, staging y backup externo cuando exista despliegue. | Pre-5, 8 |
| 1.16 Smoke post-deploy | Parcial local. | Smoke automatico post-deploy con version, entorno y rollback documentado. | 8 |
| 1.17 E2E | Parcial KV/TCP; smoke OTEL automatizado pero no ejecutado. | Ejecutar el smoke Docker y ampliar a capacidades futuras cuando existan. | Pre-5, 5.1, 8-11 |
| 2.1 OTEL/metricas/dashboards/alertas | Implementado, no certificado E2E. El fast path desactivado y el A/B on/off tienen tests y gate reproducible. | Ejecutar `verify_pre5_observability.sh e2e` y `benchmark_observability_overhead.sh full`, validar nombres reales y conservar evidencia. | Pre-5 |
| 2.2 SLO/error budget | Implementación y gate histórico presentes; no hay uso operacional certificado. | Repetir el gate actual y validar consumo con tráfico desplegado. | Pre-5, 8 |
| 2.3 Continuous profiling | Profiler Pyroscope integrado y configurable en el proceso. | Comprobar ingesta continua y medir overhead on/off. | Pre-5 |
| 2.4 Exemplars | Spanmetrics genera exemplars con limite de cardinalidad. | Verificar Prometheus -> Tempo end-to-end y probar muestreo. | Pre-5 |
| 2.5 Observabilidad de colas | WARM exporta depth, capacity, lag, batching, retries, fallos y latencias. | Validar series/alertas en stack real y medir overhead. | Pre-5 |
| 2.6 Observabilidad DB | Bitcask/WAL/io_uring exportan I/O, compaction, segmentos, sync y recursos. | Validar series, slow paths y alertas end-to-end. | Pre-5, 9 |
| 2.7 Cardinalidad/costo observabilidad | Labels acotados, atributos TCP preconstruidos, fast path OTEL desactivado y alerta de 500 series. | Medir series/logs reales, drops y overhead bajo carga con el A/B full. | Pre-5, 8 |
| 2.8 Synthetic monitoring | Blackbox y flujo externo PING/SET/GET/STATS/DELETE implementados para el contrato aplicable. | Ejecutarlos contra el stack actual y definir periodicidad operativa; no reintroducir `SET_POLICY` en el contrato nuevo. | Pre-5, 8 |
| 2.9 Dashboards de negocio | No implementado. | Definir solo cuando existan producto, planes, usuarios o pagos. | 8+ |
| 2.10 FinOps/costos | No implementado. | Costo por motor, disco, cloud, usuario/plan y alertas de anomalia. | 8+ |
| 2.11 On-call | No implementado. | Grafana OnCall/PagerDuty/Opsgenie, severidades y escalamiento. | 8 |
| 2.12 Runbooks por alerta | Gate histórico `ok`; reporta 14 alertas/runbooks probados en julio. | Repetir con métricas y nombres del árbol actual; reabrir por alerta nueva. | Pre-5/cada fase |

## Estado Del Stack OTEL, Prometheus, Loki Y Grafana

| Componente | Implementado al 100% | Evidencia actual | Falta para cerrar |
|---|---:|---|---|
| OpenTelemetry | No | SDK/exporter OTLP batch, spans correlacionados, RED/USE, fast path opt-in y A/B con presupuestos compilan y tienen tests focales. | Prueba de exportacion/resiliencia E2E, A/B full verde y propagacion futura entre servicios. |
| Prometheus | No | Collector exporter, reglas, SLO y 14 alertas pasan validacion y trigger/recovery. | Recargar el stack actual y validar nombres/tipos/exemplars reales E2E. |
| Loki | No | Logs JSON diarios, Alloy, Loki, redaccion estatica y enlace por `trace_id` estan configurados. | Confirmar ingesta/correlacion real, drops, retencion y privacidad E2E. |
| Grafana | No | Datasources y dashboard UltraKV estan provisionados como codigo. | Validar paneles/alertas contra datos reales y ampliar Bitcask/io_uring/SLO. |

Conclusion: existe un baseline histórico de cobertura estructural total,
fechado 2026-07-29 y anterior a fuentes actuales de Document DB/realtime. El
alcance actual no está certificado al 100%. Los componentes operacionales
tienen implementacion ejecutable, pero ninguno esta certificado al 100%
end-to-end porque faltan exportacion real, overhead y validacion operacional de
dashboards, alertas, profiling y correlacion.

## No Implementado Ni Cubierto

Estos puntos no tienen implementacion real en el repo actual:

- Consumo operativo del error budget con trafico de un entorno desplegado.
- Evidencia continua y presupuesto de overhead del profiler Pyroscope.
- Ejecucion periodica del synthetic transaccional fuera del proceso.
- Integracion on-call y escalamiento de incidentes.
- Dashboards de negocio y FinOps.
- Chaos distribuido con red controlada, particiones, latencia y disco saturado.
- Contract testing externo RESP/REST/gRPC/OpenAPI/SDK.
- Smoke post-deploy real de CI/CD contra entorno desplegado.

## Cubierto Parcialmente Pero No Al 100%

- Mutation testing: requiere evidencia verde vigente para Fase 4.D y mantener
  cero sobrevivientes en cada fase nueva.
- Load/stress/soak: existe tooling, pero faltan reportes largos y reproducibles
  bajo condiciones documentadas, incluyendo dataset mayor que RAM y NVMe real.
- Observabilidad WARM/Bitcask: exportacion, dashboard, trazas y runbook estan
  implementados, pero falta validarlos end-to-end y medir overhead/drops.
- E2E: existe cobertura KV/TCP y gateway Native v2 focal con auth/TLS/ACL, pero
  falta flujo completo con export observability, SDKs externos, RESP, cluster y
  capas futuras.
- Security: hay higiene Rust, controles focales de auth/rate-limit en gateway
  Native v2, TLS nativo `rustls` con carga PEM, handshake real, pruebas
  negativas TLS, ACL granular y cuotas por identidad; faltan pruebas E2E
  adversariales, fuzz/soak y secrets scanning.

## Regla De Cobertura Total

Cada cambio debe mantener una matriz trazable entre requisito, codigo, prueba,
telemetria y evidencia. La cobertura exigida se interpreta asi:

| Objeto | Regla obligatoria |
|---|---|
| Archivo de produccion | Debe estar incluido en el reporte de cobertura; se prohiben exclusiones globales o silenciosas. |
| Funcion o metodo | Debe ejercitarse al 100%, incluyendo exito, error, limites e invariantes observables. |
| Linea, rama y transicion de estado | Debe quedar cubierta al 100% por tests deterministas. Las ramas imposibles requieren exclusion puntual justificada. |
| Contrato publico, protocolo y configuracion | Requiere tests unitarios, integracion/contrato y compatibilidad segun aplique. |
| `unsafe`, atomics, concurrencia o persistencia | Requiere pruebas focales, failure paths y, segun riesgo, Miri, Loom, fuzz, mutation, recovery y fault injection. |
| Mutantes | Debe haber cero sobrevivientes. Los no viables se reportan separados y no cuentan como sobrevivientes ni como codigo corregible. |
| Operacion o request | Debe tener RED: tasa, errores y duracion; ademas de spans/logs correlacionados cuando cruce capas. |
| Recurso, cola o almacenamiento | Debe tener USE y señales propias: utilizacion, saturacion, errores, depth, lag, retries, bytes y persistencia, segun aplique. |
| Metrica, log, span o alerta | Requiere nombre/labels estables, cardinalidad acotada, privacidad, test de emision y presupuesto de overhead. |
| Alerta | Requiere regla versionada, dashboard, severidad, runbook y prueba de disparo/recuperacion. |

El 100% no significa instrumentar cada linea con una metrica o span. Eso queda
prohibido por costo, ruido, exposicion de datos y cardinalidad. Significa que
cada linea y rama tiene evidencia de test, mientras cada operacion, limite,
estado, dependencia y fallo observable tiene la telemetria necesaria para
detectarlo y diagnosticarlo.

La ultima evidencia canonica historica es
`artifacts/verify/pre5-coverage/20260729T062627Z.json`, modo `full`, estado
`ok`, toolchain `nightly-2025-06-15` y LLVM 20.1.5. Su scope hash no incluye
shared-nothing ni el prototipo BitcaskEngine, por lo que no certifica el codigo actual. El gate
canonico fusiona
monomorfizaciones Rust duplicadas por ubicacion de fuente sin reducir el
denominador de condiciones. Los totales LLVM crudos se conservan como
diagnostico (991/991 funciones, 10.782/10.869 lineas, 14.410/14.641 regiones
y 1.002/1.032 ramas), pero no representan codigo fuente distinto pendiente.

El stack operacional objetivo es OpenTelemetry para instrumentacion y
propagacion, Prometheus para metricas, Tempo para trazas, Loki para logs y
Grafana para dashboards/alertas. Hasta que la ruta de exportacion end-to-end,
sus fallos y su overhead esten probados, observabilidad no esta al 100%.

## Excepciones Controladas

Solo se aceptan exclusiones para codigo generado, ramas demostrablemente
inalcanzables o plataformas que el artefacto no soporta. Cada exclusion debe
registrar ruta y simbolo, motivo, prueba alternativa, responsable y fecha de
revision. No se aceptan exclusiones por dificultad, lentitud del gate o para
elevar artificialmente el porcentaje.

## Criterio De Cierre

Un item solo pasa a cerrado cuando tenga:

1. Implementacion versionada en `src/`, `scripts/`, `observability/` o `doc/operations/`.
2. Matriz requisito-codigo-test-telemetria sin controles aplicables pendientes.
3. Cobertura global y del diff al 100% en archivos, funciones, lineas y ramas.
4. Gate reproducible en `scripts/verify_*`, con cero mutantes sobrevivientes.
5. Evidencia `latest.json` verde o reporte equivalente en `artifacts/verify/` o `reports/`.
6. Exportacion, dashboard y runbook operativo si el item crea telemetria o alertas.
7. Limites honestos documentados: hardware, dataset, payload, concurrencia,
   duracion, versiones y condiciones de fallo.

Una fase previamente marcada como cerrada no se considera certificada bajo esta
politica hasta repetir su gate con estos criterios. Nunca se completa el
porcentaje a partir de estimaciones ni se sustituye evidencia faltante por texto
del roadmap.

## Orden Recomendado

1. Recargar manualmente el stack y cerrar E2E, exemplars, profiling y overhead.
2. Instalar y ejecutar `cargo-audit`, `cargo-geiger` y `gitleaks`.
3. Cerrar mutation 4.D y el soak > RAM sobre NVMe.
4. Hacer scope-aware los checks historicos de `unsafe` en Fases 0/1.
5. Reejecutar los gates historicos de Fases 0-4.1.
6. Ejecutar `verify_pre5_recertification.sh full` solo cuando la matriz no
   tenga controles aplicables en `FAIL`.
