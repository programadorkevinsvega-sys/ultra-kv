# Fase 8 — Matriz de readiness y release

Auditoría estática: 2026-10-17. Estado: **CI de calidad parcial; proceso de
release no implementado**. Se conservan todos los resultados esperados de Fase
8 en `roadmap/roadmap_01.md`. No se ejecutó CI ni se generó release durante
esta auditoría. Ver el
[informe maestro](../../roadmap/auditoria_codigo_estado_fases_2026-10-17.md).

| Control | Código/configuración presente | Estado observado | Falta para cierre |
|---|---|---|---|
| CI de calidad | `.github/workflows/quality.yml` | Workflow con fmt/check/test/Clippy/cargo-deny; smoke Fases 1–3; Miri; build de fuzzers; mutation semanal acotada | Evidencia verde del árbol actual y ampliar gates a Fases 4/4.1, SDKs y servicios nuevos |
| Seguridad de dependencias | cargo-deny en quality workflow | Último artefacto `pre5-security` falló por `RUSTSEC-2025-0141`, bincode 1.3.3 sin mantenimiento | Migrar o justificar excepción con aprobación técnica y volver a correr el gate |
| Release reproducible | `Cargo.toml`, scripts y docs | Crate principal tiene `publish = false`; no se encontró flujo de release | Decidir distribución/versionado y automatizar build reproducible |
| SBOM/firma | No se encontró workflow/artefacto | No implementado | Generar SBOM, firmar/verificar artefactos y adjuntar procedencia |
| Plataforma soportada | Rust/Linux y bindings con targets declarados | Matriz de soporte no certificada | CI por SO/arquitectura, filesystem y hardware aplicables |
| Despliegue/rollback | Runbooks operativos parciales | Sin proceso integrado de post-deploy | Smoke externo, health, rollback y evidencia versionada |
| SLO/operación | SLO/alertas/runbooks locales | Gates históricos focales | Validar con datos reales y ruta de escalamiento operacional |
| Cierre de prerequisitos | Gates 0–4.1/Pre-5 | Hay gates focales verdes y fallidos; no hay gate global vigente verde | Completar recertificación global antes de release |

Los checks de calidad no constituyen una publicación. Fase 8 no puede marcarse
cerrada hasta contar con una cadena verificable desde commit y dependencias
hasta artefactos firmados, soporte declarado, despliegue y recuperación.
