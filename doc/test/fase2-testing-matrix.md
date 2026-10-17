# Matriz de testing de Fase 2

**Estado de código auditado 2026-10-17:** Bitcask y motores de disco están
integrados; latest `ok` de 2026-07-27 contiene tests ignorados y no es evidencia
vigente de cierre. Ver
`roadmap/auditoria_codigo_estado_fases_2026-10-17.md`.

## Alcance

Esta matriz convierte `testing-observabilidad-backend-guia.md` en gates
ejecutables para la persistencia Bitcask. El gate rapido es
`./scripts/verify_fase2_testing.sh quick`; el cierre profundo usa `full`.

| Categoria | Evidencia ejecutable | Garantia |
|---|---|---|
| Unitarias e integracion | tests internos, `fase2_storage_hardening.rs` | append, replay, limites, TTL y lifecycle |
| Property-based | `fase0_property_integrity.rs` | el modelo y el replay convergen tras secuencias aleatorias |
| Idempotencia/replay | `fase0_replay_recovery.rs` | duplicados, cola parcial y reapertura no alteran el estado |
| Concurrencia | `concurrent_durable_writes_replay_without_loss` | escrituras serializadas se recuperan sin perdida |
| Mutation testing | `test_fase2_mutation.sh` | los tests detectan cambios en limites y politica de sync |
| Fuzzing | target `bitcask_replay` | bytes arbitrarios no provocan panic ni reserva sin limite |
| Bitcask nativo | `cargo test --lib infrastructure::disk::bitcask_disk_repository::tests` | ejecuta todo el modulo contra el filesystem del sistema, incluido `File::sync_all` de directorios |
| Miri | los mismos tests internos Bitcask mediante `cargo +nightly miri test --lib infrastructure::disk::bitcask_disk_repository::tests` | comprueba UB en las rutas ejercitadas; modela fsync de directorio y `/dev/full`, y usa I/O posicional sobre archivos regulares porque Miri no ejecuta io_uring/O_DIRECT |
| Seguridad/SCA | Clippy estricto y `cargo deny` | lints, advisories, licencias y fuentes |
| Chaos/crash | `durable_ack_survives_sigkill_and_replay` | un ACK durable sobrevive a `SIGKILL` |
| Fault paths | fallos reales de `rename` y rotacion | no se pierde el ultimo estado confirmado |
| Integridad/DR | property tests y restore drill | backup y replay reconstruyen el dataset |
| Smoke | `test_fase2_smoke.sh` | sync durable, shutdown y recovery esenciales |
| Load | `test_load_profiles.sh smoke` | throughput y percentiles quedan en artefactos |

Snapshot HTTP, contract testing entre servicios y caos de red no aplican a
esta fase: Bitcask es un adaptador local. El formato binario mantiene lectores
V1/V2 y CRC. Soak prolongado se ofrece mediante
`SOAK_SECONDS=3600 ./scripts/test_load_profiles.sh soak`, pero no forma parte
del gate rapido por costo operativo.

## Criterio de aprobacion

No se acepta ningun test fallido, mutante sobreviviente, crash de fuzzer,
advisory denegado ni perdida tras reapertura. Cada gate genera JSON, log y
`latest.json` bajo `artifacts/verify/fase2*`.

La prueba nativa de todo el modulo Bitcask es obligatoria y precede a Miri:
usa las APIs nativas del filesystem y, cuando está disponible, el backend
Direct I/O real. Miri conserva la selección completa de tests del módulo;
únicamente las fronteras que no puede ejecutar se modelan explícitamente:
`MiriDirectorySync` valida que el destino sea un directorio, y
el writer usa lecturas y escrituras posicionales sobre archivos regulares en
lugar de invocar `O_DIRECT` o `io_uring`; `/dev/full` se modela como un destino
de sincronización fallido. Los errores inyectados y las demás aserciones siguen
activos. Miri no cuenta como evidencia de I/O de producción: Direct I/O, la
sincronización real y la durabilidad requieren evidencia nativa y gates de
crash/recovery.
