# FASE 0 - CIERRE TECNICO

Estado de codigo al 2026-10-17: IMPLEMENTADA EN SU ALCANCE ARQUITECTONICO; CIERRE GLOBAL NO RECERTIFICADO
Ultima certificacion historica: 2026-07-26  
Cobertura estructural recertificada: 2026-07-29 (`pre5-coverage`, `full`, `ok`)  
Gate: `scripts/verify_fase0.sh`  
Resultado historico: `OK`; recertificacion global pendiente

> El cierre anterior queda suspendido por
> `roadmap/fase_pre5_recertificacion_cierre.md`. El reporte full verde es del
> 2026-07-29 y no certifica el arbol actual; observabilidad E2E, mutation/soak
> aplicables y el gate global siguen bloqueando la recertificacion. Ver la
> auditoria de codigo `roadmap/auditoria_codigo_estado_fases_2026-10-17.md`.

## Actualizacion 2026-08-08

El alcance arquitectonico historico de Fase 0 sigue funcionalmente
implementado. Native TCP v2-only, SDK Rust v2, benchmark schema 13 y los cinco
motores no reabren el diseno base, pero si amplian el alcance que debe entrar
en la recertificacion pre-Fase 5.

Estado actual:

- 100% implementado en alcance historico: capas, ADRs base, puertos,
  composition root y reglas de dependencia.
- Incompleto para cierre vigente: cobertura canonica del alcance actual,
  trazabilidad actualizada, observabilidad E2E, mutation/soak aplicables y
  gate global pre-Fase 5.

## 1) Definicion exacta del alcance

Fase 0 cierra el diseno ejecutable y los contratos base del single-node:

- Modelo KV binario `Key -> ValueRecord`.
- Clases HOT, WARM, COLD y PERSISTENT con IDs binarios estables.
- Capas DDD/Clean y direccion de dependencias.
- Puertos `CacheRepository`, `DiskRepository` y `StoragePolicy`.
- Composicion centralizada y configuracion validada.
- Decisiones formales para cache, transporte, persistencia y allocator.
- Estrategia de testing ejecutable desde unitarios hasta fuzz, mutacion,
  recuperacion, E2E y carga smoke.

No forman parte del cierre de diseno: semantica durable final, `io_uring`,
lock-free/RCU definitivo, RESP, seguridad zero-trust, HTAP, SIMD o cluster.
Esos requisitos de `reglas.md` conservan gates obligatorios en sus fases
propietarias y no se declaran implementados aqui.

## 2) Arquitectura cerrada

```text
domain <- application <- interfaces
   ^            ^             ^
   |            |             |
infrastructure  +---------- bootstrap

sdk -> transport DTO/codec
```

- `domain/` no depende de application ni adaptadores.
- `application/` depende solo de contratos de dominio/shared.
- `infrastructure/` implementa puertos y no depende de entrada/composicion.
- `interfaces/` traduce transporte a casos de uso.
- `bootstrap/` es el unico composition root del servidor.
- `sdk/` no contiene reglas de almacenamiento.

Estas restricciones son ejecutables en el gate y bloquean regresiones.

## 3) ADRs aceptados

1. `roadmap/adr/0001-layer-boundaries.md`.
2. `roadmap/adr/0002-concurrent-cache.md`.
3. `roadmap/adr/0003-native-transport-mvp.md`.
4. `roadmap/adr/0004-bitcask-storage.md`.
5. `roadmap/adr/0005-runtime-and-allocation.md`.

Las optimizaciones futuras pueden sustituir adaptadores sin romper puertos,
entidades ni casos de uso.

## 4) Robustez, optimizacion y escalabilidad

- Safe Rust en el alcance propio de Fase 0. El `unsafe` introducido despues
  por direct I/O pertenece a Fase 4.1 y exige `// SAFETY:` y Miri.
- `mimalloc` es allocator global en runtime y benchmark.
- `Bytes` y decode con borrowing reducen copias del MVP.
- Contadores mutables calientes estan alineados a 64 bytes.
- Atomics evitan `SeqCst` y documentan `// ORDEN:`.
- El contador atomico compartido se explora con Loom.
- DashMap elimina el mutex global de cache; no se presenta como lock-free.
- Frames binarios entrantes y salientes tienen limite estricto de 8 MiB.
- Spans `tracing` registran operacion y tamanos, nunca claves ni valores.
- Configuracion requerida existe en `.env.example` y se valida en
  `ServerConfig`.
- Errores tipados cruzan capas sin `unwrap/expect` en runtime.
- El desacoplamiento por puertos permite escalar protocolos y almacenamiento
  sin reescribir dominio/aplicacion.

Escalabilidad aqui significa capacidad arquitectonica de evolucion. No
significa que cluster, sharding o los objetivos finales de p99 ya esten
implementados.

## 5) Cumplimiento aplicable de `reglas.md`

| Regla | Estado Fase 0 | Evidencia/propietario posterior |
|---|---|---|
| Alineacion 64B y atomics justificados | CUMPLE | Gate de memoria/atomics |
| Allocator dedicado | CUMPLE | `mimalloc` en ambos binarios |
| Unsafe con prueba formal | CUMPLE EN ALCANCE | Fase 0 no introduce `unsafe`; direct I/O de 4.1 tiene gate y Miri propios |
| Capas y ownership | CUMPLE | ADR-0001 + gate de boundaries |
| Configuracion por entorno | CUMPLE | `.env.example` + `ServerConfig` |
| Contrato binario MVP | CUMPLE EN ALCANCE | ADR-0003; Native v2 en Fase 5.1 |
| Cero placeholders/print debugging runtime | CUMPLE | Gate de higiene |
| Tests sin sleep como sincronizacion | CUMPLE | Gate sobre `tests/` |
| Fallos locales e integridad | CUMPLE | CRC, tail corrupta, restore y modelo aleatorio |
| Fuzz, Miri y mutacion | CUMPLE | Gate profundo + CI |
| SAST y dependencias | CUMPLE CON EXCEPCION | Clippy + cargo-deny; Bincode RUSTSEC-2025-0141 documentado |
| O_DIRECT/io_uring | DIFERIDO | Fase 4.1 |
| Hot path lock-free/RCU | DIFERIDO OBLIGATORIO | Fase 6 |
| OpenTelemetry end-to-end | PARCIAL | Exporter/stack implementados; E2E y overhead bloquean recertificacion pre-5 |
| Auth, mTLS y multi-tenant | DIFERIDO | Fases 5.1 y 7 |
| Chaos distribuido | NO APLICA AL SINGLE-NODE | Fallos locales cubiertos; distribuido en Fase 7 |
| HTAP/SOA/SIMD | FUERA DEL MVP KV | Fase analitica futura |

## 6) Contratos automatizados

La matriz completa vive en `doc/test/fase0-testing-matrix.md`:

- Unitarios, bootstrap, integracion TCP y E2E del flujo KV.
- Property testing de cache y replay Bitcask contra modelos de referencia.
- Idempotencia, golden snapshots y contrato de todas las variantes.
- Loom sobre el contador real; Miri sobre codec y cache.
- Fuzzing del input binario y mutacion del dominio.
- Corrupcion historica, tail incompleta, desconexion y restore por checksum.
- Load/stress/soak parametrizados y smoke post-deploy.

Los casos de pagos, usuarios, S3, colas, PostgreSQL, Qdrant, UI y mTLS de la
guia general no existen en UltraKV y quedan marcados como no aplicables, no
como tests aprobados.

## 7) Gate reproducible

El gate ejecuta y registra:

1. Estructura, ADRs y activos obligatorios de testing.
2. Boundaries de domain/application/infrastructure.
3. Rust 2024, allocator y matriz de configuracion.
4. Ausencia de `unsafe` en modulos propiedad de Fase 0; `unsafe` posterior
   requiere allowlist por simbolo, `// SAFETY:` y Miri. Tambien se rechazan
   `SeqCst` injustificado, placeholders, sleeps y print debugging.
5. Alineacion y razonamiento de atomics.
6. `cargo fmt --check`.
7. `cargo check --workspace --all-targets`.
8. `cargo test --workspace`.
9. Exploracion de interleavings con Loom.
10. Auditoria de advisories, licencias, bans y fuentes con `cargo-deny`.
11. `cargo clippy --workspace --all-targets --all-features -- -D warnings`.

`scripts/verify_fase0_testing.sh full` agrega Miri, fuzz compilado y dinamico,
mutation testing, smoke E2E y carga smoke. CI ejecuta el gate determinista en
cada cambio y mutacion semanal.

## 8) Evidencia cuantitativa final

- Reporte latest: `artifacts/verify/fase0/latest.json`.
- Reporte inmutable:
  `artifacts/verify/fase0/20260726T230842Z.json`.
- Log completo: `artifacts/verify/fase0/20260726T230842Z.log`.
- Estado: `ok`.
- Duracion total: `8780 ms`.
- Tests contabilizados: `38 passed`, `0 failed`, `0 ignored`, `0 measured`,
  `8 filtered out` por el filtro exacto de Loom.
- Suite workspace: `37 passed`; Loom: `1 passed`.
- Cargo test: `4864 ms`; Loom: `146 ms`; dependencias: `1279 ms`;
  Clippy estricto: `221 ms`.

Evidencia profunda:

- Latest: `artifacts/verify/fase0-testing/latest.json`.
- Inmutable: `artifacts/verify/fase0-testing/20260726T230415Z.json`.
- Estado `ok`; duracion `241484 ms`; `44 passed`, `0 failed`, `0 ignored`.
- Miri: 5 tests; fuzz: 1,162,513 ejecuciones sin crash.
- Mutacion: 12 mutantes, 10 detectados, 2 no compilables, 0 sobrevivientes.
- Load smoke: 42,717 operaciones, 0 fallos; p99 RAM `64 us`, disco
  `420 us`, hibrido `459 us`.

El property testing descubrio una sobrescritura posterior a compactacion: el
descriptor nuevo quedaba en offset cero. Se corrigio posicionandolo al final,
validando su tamano y agregando una regresion determinista.

## 9) Criterio definitivo de cierre

El alcance historico de Fase 0 conserva gates funcionales y profundos verdes.
El baseline transversal anterior cubria 991/991 funciones, 8.237/8.237 lineas,
14.304/14.304 regiones, 1.032/1.032 ramas y 42/42 archivos canonicos. Las
integraciones shared-nothing y BitcaskEngine posteriores requieren regenerar
la cobertura global. La fase
solo recupera el estado `IMPLEMENTADA Y CERRADA` cuando el gate pre-Fase 5
complete los controles restantes.

Antes de esa repeticion, `verify_fase0.sh` debe cambiar su rechazo global de
`unsafe` por una validacion de ownership/allowlist: el gate historico actual
tambien inspecciona direct I/O de Fase 4.1 y fallaria por codigo autorizado.

Solo se reabre si cambia de forma incompatible el modelo KV, la direccion de
dependencias, los puertos base o la estrategia de composicion. Los requisitos
diferidos no reabren Fase 0: bloquean el cierre de su fase propietaria y el
estado futuro `PRODUCTION-READY`.
