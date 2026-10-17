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
| Miri | gate profundo sobre tests Bitcask | ausencia de UB en las rutas ejercitadas |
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
