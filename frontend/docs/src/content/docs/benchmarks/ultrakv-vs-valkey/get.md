---
title: UltraKV vs Valkey — GET
description: Sub-reporte de la operación GET de la campaña UltraKV vs Valkey (8M claves, 256 B, pipeline 8).
---

> **Disponibilidad de evidencia (auditoría 2026-10-17):** los directorios `reports/isolated_*` citados abajo no están presentes en este checkout. Las cifras quedan como resultados publicados, pero no fue posible contrastarlas aquí con sus reportes JSON/CSV originales.

<details class="collapsible" open>
<summary>Sinopsis</summary>

Sub-reporte de **GET** — dataset 8 000 000 claves, valor 256 B, pipeline 8,
3 repeticiones, verificación byte a byte fuera de la ventana medida.

</details>

<details class="collapsible" open>
<summary>Comparativa</summary>

| Concurrencia | UltraKV ops/s | Valkey ops/s | × UltraKV | p99 UltraKV (µs) | p99 Valkey (µs) | RAM UltraKV (MiB) | RAM Valkey (MiB) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 184 178 | 80 322 | 2.29× | 62 | 163 | 4 063.23 | 2 936.47 |
| 2 | 291 306 | 133 222 | 2.19× | 136 | 202 | 4 062.64 | 2 936.46 |
| 4 | 292 627 | 148 563 | 1.97× | 194 | 347 | 4 062.38 | 2 936.47 |
| 8 | 515 088 | 165 283 | 3.12× | 236 | 595 | 4 064.20 | 2 936.50 |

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

### Valkey 9.1.1 (RESP)

| Scenario | Dataset | Value B | C | Runs | Ops/s | Ops/s/engine core | Ops/s/total core | p99 µs | CPU % | RAM MiB | CV % |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| get | 8000000 | 256 | 1 | 3 | 80322 | 181531 | 98734 | 163 | 5.53 | 2936.47 | 1.31 |
| get | 8000000 | 256 | 2 | 3 | 133222 | 174148 | 89423 | 202 | 9.56 | 2936.46 | 0.82 |
| get | 8000000 | 256 | 4 | 3 | 148563 | 147039 | 86557 | 347 | 12.63 | 2936.47 | 0.89 |
| get | 8000000 | 256 | 8 | 3 | 165283 | 155188 | 65595 | 595 | 13.31 | 2936.50 | 0.33 |

</details>

<details class="collapsible">
<summary>Notas de interpretación</summary>

- La latencia es el round-trip del lote atribuido a cada operación
  (pipeline 8 idéntico en ambos motores), no un RTT aislado.
- RAM: en GET el RSS de UltraKV incluye el dataset cargado
  (8M × 256 B más claves, índices y allocator); el RSS de Valkey corresponde a
  memoria retenida post-reset del motor externo. No se infiere eficiencia por
  registro solo del RSS.
- Ambos motores compartieron el presupuesto de CPU del host; cpusets no
  restringidos. CV = coeficiente de variación poblacional de ops/s entre
  repeticiones.

</details>

<details class="collapsible">
<summary>Artefacto canónico</summary>

- `reports/isolated_ultrakv_ram_dataset_8000000_get_pipeline_8/` (`report.json`, `report.csv`, `report.md`)
- `reports/isolated_valkey_dataset_8000000_get_pipeline_8/` (`report.json`, `report.csv`, `report.md`)

</details>
