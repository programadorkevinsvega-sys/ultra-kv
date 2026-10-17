---
title: UltraKV vs Valkey
description: Campaña comparativa UltraKV (HOT, protocolo nativo v2) frente a Valkey 9.1.1, con sub-reportes por operación GET y PUT.
---

> **Disponibilidad de evidencia (auditoría 2026-10-17):** los directorios `reports/isolated_*` citados abajo no están presentes en este checkout. Las cifras quedan como resultados publicados, pero no fue posible contrastarlas aquí con sus reportes JSON/CSV originales.

Campaña comparativa entre **UltraKV (HOT DashMap, protocolo nativo v2)** y
**Valkey 9.1.1 (RESP)**, ejecutada en el mismo host, con una sesión aislada por
motor y verificación de correctitud fuera de la ventana medida.

## Configuración de la campaña

| Parámetro | Valor |
|-----------|-------|
| Fecha | 2026-08-01 |
| Dataset | 8 000 000 claves |
| Valor | 256 B |
| Concurrencia | 1, 2, 4, 8 |
| Pipeline | 8 (idéntico para ambos motores) |
| Repeticiones | 3 |
| Verificación | byte a byte, fuera de la ventana medida |
| Motor | UltraKV 0.1.0 (HOT, Native v2/Wincode) vs Valkey 9.1.1 (RESP) |
| Hardware | Intel i5-8300H (4 físicos / 8 lógicos), 15.46 GiB RAM, Ubuntu 24.04.4, kernel 6.17.0-40 |

## Resultados principales

| Operación | Ventaja UltraKV (ops/s) | p99 UltraKV (µs) | p99 Valkey (µs) |
|-----------|------------------------|------------------|-----------------|
| [GET](get/) | 2.0×–3.1× | 62–236 | 163–595 |
| [PUT](put/) | 1.9×–3.0× | 82–249 | 167–646 |

## Reproducción

UltraKV:

```sh
cargo run --release -- benchmark \
  --engines ultrakv \
  --scenarios get \
  --dataset 8000000 \
  --value-size 256 \
  --concurrency 1,2,4,8 \
  --pipeline-depth 8 \
  --repeats 3 \
  --reuse-prepared-dataset true \
  --output reports/isolated_ultrakv_ram_dataset_8000000_get_pipeline_8
```

Valkey:

```sh
cargo run --release -- benchmark \
  --engines valkey \
  --scenarios get \
  --dataset 8000000 \
  --value-size 256 \
  --concurrency 1,2,4,8 \
  --pipeline-depth 8 \
  --repeats 3 \
  --reuse-prepared-dataset true \
  --output reports/isolated_valkey_dataset_8000000_get_pipeline_8
```

El escenario `put` reproduce los sub-reportes de escritura con
`--scenarios put`.
