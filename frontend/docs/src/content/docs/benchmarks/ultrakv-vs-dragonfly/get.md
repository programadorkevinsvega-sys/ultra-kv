---
title: UltraKV vs Dragonfly — GET
description: Sub-reporte de la operación GET de la campaña UltraKV vs Dragonfly (8M claves, 256 B, pipeline 8).
---

> **Disponibilidad de evidencia (auditoría 2026-10-17):** los directorios `reports/isolated_*` citados abajo no están presentes en este checkout. Las cifras quedan como resultados publicados, pero no fue posible contrastarlas aquí con sus reportes JSON/CSV originales.

<details class="collapsible" open>
<summary>Sinopsis</summary>

Sub-reporte de **GET** — dataset 8 000 000 claves, valor 256 B, pipeline 8,
3 repeticiones, verificación byte a byte fuera de la ventana medida.

</details>

<details class="collapsible" open>
<summary>Comparativa</summary>

| Concurrencia | UltraKV ops/s | Dragonfly ops/s | × UltraKV | p99 UltraKV (µs) | p99 Dragonfly (µs) | RAM UltraKV (MiB) | RAM Dragonfly (MiB) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 184 178 | 38 583 | 4.77× | 62 | 316 | 4 063.23 | 2 565.95 |
| 2 | 291 306 | 51 075 | 5.70× | 136 | 456 | 4 062.64 | 2 564.45 |
| 4 | 292 627 | 70 701 | 4.14× | 194 | 695 | 4 062.38 | 2 565.81 |
| 8 | 515 088 | 91 141 | 5.65× | 236 | 1230 | 4 064.20 | 2 565.40 |

</details>

<details class="collapsible">
<summary>Tablas canónicas</summary>

### UltraKV (HOT DashMap, targeted v2) — UltraKV 0.1.0 (Native v2/Wincode)

| Scenario | Dataset | Value B | C | Runs | Ops/s | Ops/s/engine core | Ops/s/total core | p99 µs | CPU % | RAM MiB | CV % |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| get | 8000000 | 256 | 1 | 3 | 184178 | 296466 | 159565 | 62 | 7.77 | 4063.23 | 1.04 |
| get | 8000000 | 256 | 2 | 3 | 291306 | 293293 | 150000 | 136 | 12.42 | 4062.64 | 6.62 |
| get | 8000000 | 256 | 4 | 3 | 292627 | 163195 | 84852 | 194 | 22.41 | 4062.38 | 0.59 |
| get | 8000000 | 256 | 8 | 3 | 515088 | 144159 | 74339 | 236 | 44.66 | 4064.20 | 0.52 |

### Dragonfly df-v1.38.0 (RESP)

| Scenario | Dataset | Value B | C | Runs | Ops/s | Ops/s/engine core | Ops/s/total core | p99 µs | CPU % | RAM MiB | CV % |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| get | 8000000 | 256 | 1 | 3 | 38583 | 40538 | 28068 | 316 | 11.90 | 2565.95 | 1.91 |
| get | 8000000 | 256 | 2 | 3 | 51075 | 33735 | 23742 | 456 | 18.93 | 2564.45 | 0.41 |
| get | 8000000 | 256 | 4 | 3 | 70701 | 29048 | 20350 | 695 | 30.42 | 2565.81 | 0.58 |
| get | 8000000 | 256 | 8 | 3 | 91141 | 30701 | 21371 | 1230 | 37.11 | 2565.40 | 0.54 |

</details>

<details class="collapsible">
<summary>Notas de interpretación</summary>

- La latencia es el round-trip del lote atribuido a cada operación
  (pipeline 8 idéntico en ambos motores), no un RTT aislado.
- RAM: en GET el RSS de UltraKV incluye el dataset cargado
  (8M × 256 B más claves, índices y allocator); el RSS de Dragonfly corresponde
  a memoria retenida post-reset del motor externo. No se infiere eficiencia por
  registro solo del RSS.
- Ambos motores compartieron el presupuesto de CPU del host; cpusets no
  restringidos. CV = coeficiente de variación poblacional de ops/s entre
  repeticiones.

</details>

<details class="collapsible">
<summary>Artefacto canónico</summary>

- `reports/isolated_ultrakv_ram_dataset_8000000_get_pipeline_8/` (`report.json`, `report.csv`, `report.md`)
- `reports/isolated_dragonfly_dataset_8000000_get_pipeline_8/` (`report.json`, `report.csv`, `report.md`)

</details>
