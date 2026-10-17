# Fase 4.1.E Testing Matrix

**Estado de código auditado 2026-10-17:** tooling de benchmark/soak presente;
gate funcional latest `ok` de 2026-07-28 registró solo 3 tests. No demuestra
soak prolongado ni cierre de Fase 4.1. Ver
`roadmap/auditoria_codigo_estado_fases_2026-10-17.md`.

Estado vigente: el benchmark inicial esta verde, pero no satisface el gate
actual de cinco repeticiones, schema v2 y soak mayor que RAM sobre NVMe.

| Riesgo | Nivel | Evidencia ejecutable |
|---|---|---|
| Allocations del pool | Allocation | `allocation_hot_path` |
| Regresion de tipos/optimizacion | Build/lint | `verify_fase4_1e.sh` |
| Comparacion desigual | Benchmark contract | misma carga, payload, batch y durabilidad |
| Tail latency oculta | Criterion samples | p50/p90/p99/p99.9/p99.99 en `report.json` |
| Hardware no reproducible | Environment capture | kernel, CPU, Rust, mount y filesystem |
| Benchmark fuera de NVMe | Gate | `ULTRA_KV_BENCH_TMPDIR` + `findmnt` en reporte |
| Escalamiento no medido | Matrix | payloads 256/4096/65536 y concurrencia 1/2/6/12 |
| Resultado inestable | Repetition gate | cinco ejecuciones independientes y CV por caso |
| Recursos opacos | Process/device telemetry | CPU, RSS, IOPS, bytes y profundidad maxima |
| Working set pequeno | Sustained soak | dataset unico mayor que RAM y replay completo |

La comparacion distingue persistencia eventual de escritura seguida por
`data fsync`. Cada muestra Criterion representa un batch de 16 operaciones
por cliente; no se presenta como latencia individual de comando. El
presupuesto WAL p99 menor que 100 us se aplica solo a `io_uring` eventual,
payload 256 B y concurrencia 1. Concurrencia 12 sobre la afinidad de seis CPU
mide sobresuscripcion, no doce operaciones fisicamente paralelas.

```bash
./scripts/run_fase4_1e_benchmark.sh
./scripts/run_fase4_1e_soak.sh
```

El soak no sustituye Criterion: valida memoria acotada, ausencia de perdida,
CQE drenadas y recovery con un dataset logico mayor que la RAM fisica.
