# Matriz de testing de Fase 4.A

**Estado de código auditado 2026-10-17:** política implementada; gate focal
latest `ok` de 2026-07-27, no es cierre de Fase 4 ni evidencia actual. Ver
`roadmap/auditoria_codigo_estado_fases_2026-10-17.md`.

## Alcance

Esta matriz aplica `testing-observabilidad-backend-guia.md` al contrato
declarativo HOT/WARM/COLD/PERSISTENT. El gate principal es
`./scripts/verify_fase4a.sh`; el hardening usa
`./scripts/verify_fase4a_testing.sh full`.

| Categoria | Evidencia | Garantia |
|---|---|---|
| Unitarias | `fase4a_policy_contract.rs` | decision completa y estable por clase |
| Fallos | policy con ACK incompatible | startup rechaza garantias contradictorias |
| Integracion | suite workspace y `KvUseCase` | escritura y promotion consumen el plan |
| Mutation | `test_fase4a_mutation.sh` | las combinaciones y ramas estan afirmadas |
| Miri | test focalizado | ausencia de UB en contratos ejercitados |
| SAST/SCA | Clippy y `cargo deny` | lints, advisories, licencias y fuentes |

No aplican fuzzing de parser, caos de red ni benchmark: 4.A no introduce
entrada binaria, I/O o una ruta nueva de rendimiento. La cola WARM y las
transiciones por clave se prueban y cierran en 4.1.B y 4.C.

## Criterio de aprobacion

Las cuatro decisiones deben validar, cualquier combinacion incompatible debe
fallar al construir la aplicacion y `KvUseCase` no puede volver a decidir por
un `match` de `StoragePlacement`. Los gates generan JSON, log y `latest.json`
en `artifacts/verify/fase4a*`.

