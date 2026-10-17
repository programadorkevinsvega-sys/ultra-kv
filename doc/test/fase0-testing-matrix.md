# Matriz de Testing de Fase 0

**Estado de código auditado 2026-10-17:** arquitectura implementada; el latest
`ok` es de 2026-07-26 y no certifica el árbol actual. Matriz de alcance, no
declaración de cierre. Ver `roadmap/auditoria_codigo_estado_fases_2026-10-17.md`.

Esta matriz adapta `testing-observabilidad-backend-guia.md` al motor single-node
UltraKV. Una categoria solo se declara cubierta cuando existe un comando y una
evidencia ejecutable.

| Categoria | Estado | Evidencia |
|---|---|---|
| Unitarias | Cubierta | Tests junto a dominio, cache, codec y Bitcask |
| Integracion | Cubierta | `tests/tcp_integration.rs`, `tests/fase0_bootstrap.rs` |
| Property-based | Cubierta | `tests/fase0_property_integrity.rs` |
| Idempotencia/replay | Cubierta | `tests/fase0_replay_recovery.rs` |
| Snapshot | Cubierta | Golden bytes en `tests/fase0_contract_snapshot.rs` |
| Concurrencia Loom | Cubierta | Feature `loom-tests`, contador compartido real |
| Mutation testing | Automatizada | `scripts/test_mutation.sh`, job semanal |
| Fuzzing | Automatizada | `fuzz/fuzz_targets/protocol_v2_decode.rs` |
| Miri | Cubierta en alcance | Fase 0 no introduce `unsafe`; direct I/O posterior se cubre en la matriz 4.1.D y el gate Miri pre-5 |
| Contract testing | Cubierta | Roundtrip de todas las variantes y golden bytes |
| Load/stress/soak | Automatizada | `scripts/test_load_profiles.sh` |
| Chaos/fallos | Cubierta | Corrupcion, cola parcial, desconexion y compactacion |
| Integridad | Cubierta | Modelo aleatorio + restore con checksum |
| SAST/dependencias | Cubierta | Clippy estricto + `cargo-deny` |
| Restore drill | Cubierta | Copia de segmentos y restauracion completa |
| Smoke post-deploy | Cubierta | `scripts/test_smoke.sh` |
| E2E | Cubierta en alcance | Cliente TCP -> servidor -> cache/Bitcask |

Los flujos de PayPal, usuarios, S3, NATS, PostgreSQL, Qdrant, UI y mTLS de la
guia general no aplican a este repositorio porque esos componentes no existen.
No se cuentan como pruebas omitidas de UltraKV.

## Ejecucion

- Gate rapido ampliado: `scripts/verify_fase0_testing.sh quick`.
- Gate profundo con evidencia: `scripts/verify_fase0_testing.sh full`.
- Fuzz sostenido: `FUZZ_SECONDS=3600 scripts/test_fuzz.sh run`.
- Soak: `SOAK_SECONDS=21600 scripts/test_load_profiles.sh soak`.

Los tests no usan pausas reales para sincronizar. Cada suite usa puertos
efimeros, directorios temporales y espera resultados observables.
