# Matriz de testing de Fase 3

**Estado de código auditado 2026-10-17:** camino híbrido implementado; latest
`ok` de 2026-07-27 contiene un test ignorado y no certifica el alcance actual.
Ver `roadmap/auditoria_codigo_estado_fases_2026-10-17.md`.

## Alcance

Esta matriz aplica `testing-observabilidad-backend-guia.md` al motor hibrido
RAM/Bitcask. El gate rapido es `./scripts/verify_fase3_testing.sh quick`; el
cierre integral usa `full`.

| Categoria | Evidencia ejecutable | Garantia |
|---|---|---|
| Unitarias | tests de `DashMapCacheRepository` | TTL, LFU/LRU aproximado e insercion condicional |
| Integracion | `hybrid_engine_phase3.rs` | placement, eviction, promotion y stats entre capas |
| Property-based | `fase0_property_integrity.rs` | cache y replay convergen con el modelo |
| Concurrencia | promotion simultanea y `use_case_concurrency.rs` | publicacion unica y datos recuperables |
| Fallos | eviction/promotion con rechazo real de Bitcask | sin perdida silenciosa ni GET fallido por optimizacion |
| TTL/integridad | `ttl_sweep_removes_expired_*` | expirados fuera de RAM, KeyDir e items logicos |
| Mutation testing | `test_fase3_mutation.sh` | asserts sensibles a promotion y seleccion de victima |
| Fuzzing | target `hybrid_cache_ops` | secuencias arbitrarias sin panic ni invariantes rotos |
| Loom/Miri | atomicos compartidos y cache bajo Miri | interleavings y ausencia de UB en rutas ejercitadas |
| Seguridad/SCA | Clippy estricto y `cargo deny` | lints, advisories, licencias y fuentes |
| Smoke | `test_fase3_smoke.sh` | items, promotion y fallo de eviction esenciales |
| Load | `test_fase3_load.sh full` | ops/s y p99 con condiciones reproducibles |

No aplican contract tests entre servicios ni caos de red: esta fase prueba el
motor local. El perfil full usa Hybrid, payload 256 B, dataset 4.096,
concurrencias 1/4, warm-up 1 s, medicion 3 s y tres repeticiones. Es una
baseline local, no una afirmacion de superioridad frente a Redis.

El escenario Eviction configura capacidad `dataset/2` (2.048 para el perfil
full) y keyspace `dataset*16`. El script exige cero operaciones fallidas y un
contador de evictions mayor que cero en cada una de sus seis corridas.

La comparacion de candidatos se prueba como funcion pura: menor reemplaza,
mayor no reemplaza y el empate conserva la victima actual. Esto evita depender
del orden interno no determinista de `DashMap` durante mutation testing.

## Criterio de aprobacion

No se acepta perdida tras fallo de eviction, promotion duplicada, conteo doble,
expirados vivos, mutantes sobrevivientes, crash de fuzzer, advisory denegado
ni operacion fallida bajo el perfil medido. Los gates generan JSON, log y
`latest.json` en `artifacts/verify/fase3*`.
