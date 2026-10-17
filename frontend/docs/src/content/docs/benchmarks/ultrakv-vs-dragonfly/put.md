---
title: UltraKV vs Dragonfly — PUT
description: Sub-reporte de la operación PUT de la campaña UltraKV vs Dragonfly (8M claves, 256 B, pipeline 8).
---

> **Disponibilidad de evidencia (auditoría 2026-10-17):** los directorios `reports/isolated_*` citados abajo no están presentes en este checkout. Las cifras quedan como resultados publicados, pero no fue posible contrastarlas aquí con sus reportes JSON/CSV originales.

<details class="collapsible" open>
<summary>Sinopsis</summary>

Sub-reporte de **PUT** — escenario write-only (parte vacío), 8 000 000 claves
escritas, valor 256 B, pipeline 8, 3 repeticiones, verificación de cada
escritura reconocida fuera de la ventana medida.

</details>

<details class="collapsible" open>
<summary>Comparativa</summary>

| Concurrencia | UltraKV ops/s | Dragonfly ops/s | × UltraKV | p99 UltraKV (µs) | p99 Dragonfly (µs) | RAM UltraKV (MiB) | RAM Dragonfly (MiB) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 169 529 | 50 102 | 3.38× | 82 | 469 | 1 346.02 | 180.52 |
| 2 | 278 004 | 77 395 | 3.59× | 150 | 312 | 1 454.95 | 252.23 |
| 4 | 277 775 | 102 768 | 2.70× | 205 | 485 | 1 326.28 | 349.12 |
| 8 | 474 979 | 142 378 | 3.34× | 249 | 752 | 2 332.43 | 451.14 |

</details>

<details class="collapsible">
<summary>Tablas canónicas</summary>

### UltraKV (HOT DashMap, targeted v2) — UltraKV 0.1.0 (Native v2/Wincode)

| Scenario | Dataset | Value B | C | Runs | Ops/s | Ops/s/engine core | Ops/s/total core | p99 µs | CPU % | RAM MiB | CV % |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| put | 8000000 | 256 | 1 | 3 | 169529 | 271492 | 145948 | 82 | 7.81 | 1346.02 | 6.53 |
| put | 8000000 | 256 | 2 | 3 | 278004 | 279461 | 146332 | 150 | 12.43 | 1454.95 | 4.09 |
| put | 8000000 | 256 | 4 | 3 | 277775 | 152777 | 82073 | 205 | 22.73 | 1326.28 | 1.33 |
| put | 8000000 | 256 | 8 | 3 | 474979 | 131946 | 70271 | 249 | 45.00 | 2332.43 | 1.92 |

### Dragonfly df-v1.38.0 (RESP)

| Scenario | Dataset | Value B | C | Runs | Ops/s | Ops/s/engine core | Ops/s/total core | p99 µs | CPU % | RAM MiB | CV % |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| put | 8000000 | 256 | 1 | 3 | 50102 | 55687 | 42546 | 469 | 11.23 | 180.52 | 8.48 |
| put | 8000000 | 256 | 2 | 3 | 77395 | 54249 | 40011 | 312 | 17.84 | 252.23 | 0.34 |
| put | 8000000 | 256 | 4 | 3 | 102768 | 52066 | 35139 | 485 | 24.67 | 349.12 | 1.25 |
| put | 8000000 | 256 | 8 | 3 | 142378 | 57244 | 37290 | 752 | 31.09 | 451.14 | 0.26 |

</details>

<details class="collapsible">
<summary>Notas de interpretación</summary>

- La latencia es el round-trip del lote atribuido a cada operación
  (pipeline 8 idéntico en ambos motores), no un RTT aislado.
- RAM: en PUT ambos motores parten vacíos; el RSS post-verificación refleja la
  huella de 8M × 256 B escritas (valores + claves + índices + allocator).
- Ambos motores compartieron el presupuesto de CPU del host; cpusets no
  restringidos. CV = coeficiente de variación poblacional de ops/s entre
  repeticiones.

</details>

<details class="collapsible">
<summary>Artefacto canónico</summary>

- `reports/isolated_ultrakv_ram_dataset_8000000_put_pipeline_8/` (`report.json`, `report.csv`, `report.md`)
- `reports/isolated_dragonfly_dataset_8000000_put_pipeline_8/` (`report.json`, `report.csv`, `report.md`)

</details>
