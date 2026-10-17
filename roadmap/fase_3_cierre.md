# FASE 3 - CIERRE TECNICO

Estado de codigo al 2026-10-17: IMPLEMENTADA EN EL CAMINO HIBRIDO; CIERRE GLOBAL NO RECERTIFICADO  \
Fecha de cierre original: 2026-07-05  \
Ultima validacion integral: 2026-07-27  \
Cobertura estructural recertificada: 2026-07-29 (`pre5-coverage`, `full`, `ok`)  \
Madurez: motor RAM/Bitcask single-node correcto, medible y resistente a fallos
locales; no equivale a que el producto completo sea production-ready.

> La certificacion historica queda suspendida por
> `roadmap/fase_pre5_recertificacion_cierre.md`. El reporte full verde del
> 2026-07-29 es historico; RED/USE end-to-end y el gate global siguen pendientes.
> Ver `roadmap/auditoria_codigo_estado_fases_2026-10-17.md`.

## Actualizacion 2026-08-08

Fase 3 queda como cierre historico del motor hibrido RAM/Bitcask. El producto
actual tambien tiene motores independientes y Native v2-only; ese alcance
posterior exige recertificacion y no se cubre con el artefacto historico.

Estado actual:

- 100% implementado en alcance historico: eviction/promotion, TTL, items
  logicos unicos, fallos locales y carga reproducible.
- Incompleto para cierre vigente: RED/USE end-to-end, coverage/mutation actual,
  benchmark comparativo vigente y gate global.
- Las pruebas ignoradas registradas en evidencia historica no cuentan como
  cierre actual; la politica vigente exige que no haya pruebas ignoradas para
  declarar una fase recertificada.

## 1) Alcance cerrado

- Cache concurrente `DashMap` con seleccion aproximada LFU/LRU por muestreo.
- Limite de entradas y eviction por lotes desde RAM hacia Bitcask.
- Promotion desde disco por umbral configurable de lecturas.
- TTL lazy y barrido por lotes tanto en cache como en KeyDir.
- Conteo de claves logicas unicas, sin duplicar registros WARM presentes en
  RAM y disco.
- Configuracion validada para capacidad, lote, muestra y umbral de promotion.
- Telemetria de hits, misses, lecturas/escrituras, eviction, promotion, fallos
  y latencias de mantenimiento.

## 2) Invariantes de correctitud

La eviction selecciona una victima sin retirarla, persiste primero y elimina
la copia RAM solo si el registro no cambio. Un append fallido conserva el
valor aceptado previamente; la escritura nueva que no puede liberar capacidad
se rechaza y revierte, evitando crecimiento sin limite ante fallos repetidos.

Las clases con disco escriben antes de publicar o retirar la copia RAM. Una
promotion usa contador atomico por clave e `insert_if_absent`: accesos
simultaneos publican una sola copia. Si falla su mantenimiento, GET conserva
el valor recuperado desde disco y revierte solo esa admision.

La limpieza TTL usa `remove_if_record`, por lo que una observacion expirada no
puede borrar una actualizacion concurrente. Bitcask conserva expiracion en
KeyDir y retira punteros expirados condicionalmente.

`DashMap` bloquea por shard; la lectura no usa un mutex global, pero no debe
describirse como lock-free. El mutex async de capacidad serializa unicamente
la fase de mantenimiento cuando existe sobrecapacidad.

## 3) Pruebas y seguridad

`doc/test/fase3-testing-matrix.md` cubre unitarias, integracion, property
testing, concurrencia, fallos reales de Bitcask, TTL, Loom, Miri, Clippy,
`cargo-deny`, fuzz, mutacion, smoke y carga. Casos centrales:

- 200 claves recuperables despues de eviction.
- Umbral exacto y una sola promotion bajo 32 lectores concurrentes.
- Capacidad final acotada y 512 claves recuperables bajo contencion.
- Fallos de eviction repetidos sin perdida previa ni crecimiento de cache.
- Fallos de placement sin publicar estado parcial.
- TTL fuera de RAM, KeyDir y `items`, sin contabilizarlo como eviction.

No se agrego `unsafe`; los atomicos alineados mantienen ordenamientos
Acquire/Release/Relaxed documentados. SCA valida advisories, licencias,
duplicados y fuentes.

## 4) Evidencia final

- `artifacts/verify/fase3/latest.json`: corrida `20260727T021536Z`, OK,
  19.961 ms, 79 tests contabilizados, 0 fallos, 1 fixture ignorada.
- Suite workspace dentro del gate: 70 passed, 0 failed, 1 ignored.
- `artifacts/verify/fase3-testing/latest.json`: corrida
  `20260727T021601Z`, OK, 519.455 ms, 23 tests contabilizados, 0 fallos.
- Fuzz `hybrid_cache_ops`: 23.001 ejecuciones, 0 crashes.
- Mutacion: 20 mutantes, 19 atrapados, 1 no viable, 0 sobrevivientes.
- Miri: 6 pruebas de cache; Loom: 1 modelo de interleavings.

La fixture ignorada en workspace se ejecuta como subproceso por el test de
`SIGKILL` de Fase 2.

## 5) Baseline de carga reproducible

Artefacto: `artifacts/load/fase3-full/1785119025778/report.json`.

| Escenario | Concurrencia | ops/s promedio | p99 promedio | CV ops |
|---|---:|---:|---:|---:|
| Mixed 70/30 | 1 | 18.913,54 | 131,33 us | 0,54% |
| Mixed 70/30 | 4 | 30.183,71 | 2.180,33 us | 2,64% |
| Eviction | 1 | 6.658,08 | 2.987,67 us | 2,98% |
| Eviction | 4 | 6.685,67 | 13.076,33 us | 8,56% |

Condiciones: payload 256 B, dataset inicial 4.096, Hybrid/WARM, escenarios
Mixed 70/30 y Eviction, concurrencias 1/4, warm-up 1 s, medicion 3 s y tres
repeticiones. Eviction usa capacidad 2.048 y keyspace 65.536; cada corrida
observo 15.545-19.104 expulsiones. Hubo 0 operaciones fallidas.

Hardware: Intel i5-8300H, 8 hilos, 16,60 GB RAM, Ubuntu 24.04.4, kernel
7.0.0-28, `mimalloc`, ext4 `rw,relatime` sobre ADATA LEGEND 700 NVMe.

Es un baseline local corto, con dataset menor que RAM y variacion de throughput
entre 0,54% y 8,56%. No demuestra capacidad sostenida, SLO, superioridad sobre
Redis ni efecto de datasets mayores que RAM. El p99 crece con concurrencia y
eviction; optimizarlo corresponde a Fases 4.1 y 6.

## 6) Limites fuera de Fase 3

- HOT estrictamente RAM-only y WARM async con cola bounded: Fase 4/4.1.
- I/O no bloqueante, batching avanzado, `io_uring` y `O_DIRECT`: Fase 4.1.
- `stats()` calcula claves unicas en O(claves RAM) y es una foto aproximada si
  hay mutaciones concurrentes.
- Auth, TLS, cuotas y protocolo versionado: Fase 5.1.
- OpenTelemetry esta implementado transversalmente, pero E2E/overhead siguen
  en recertificacion pre-5; regresion p99 y comparacion justa RESP: Fase 6.
- Replicacion, consenso y zero trust de cluster: Fase 7.

Estos limites no reabren el alcance hibrido. El TCP nativo actual no es seguro
para Internet y el producto completo aun no es production-ready.

## 7) Gates de mantenimiento

```bash
./scripts/verify_fase3.sh
./scripts/verify_fase3_testing.sh quick
./scripts/verify_fase3_testing.sh full
```

Todo cambio en cache, promotion, eviction, TTL o stats debe mantener ambos
`latest.json` verdes. El perfil full exige cero operaciones fallidas y
evictions reales en todas las corridas del escenario correspondiente.
