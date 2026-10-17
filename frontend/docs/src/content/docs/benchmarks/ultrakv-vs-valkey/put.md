---
title: UltraKV vs Valkey — PUT
description: Sub-reporte de la operación PUT de la campaña UltraKV vs Valkey (8M claves, 256 B, pipeline 8).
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

| Concurrencia | UltraKV ops/s | Valkey ops/s | × UltraKV | p99 UltraKV (µs) | p99 Valkey (µs) | RAM UltraKV (MiB) | RAM Valkey (MiB) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 169 529 | 77 879 | 2.18× | 82 | 167 | 1 346.02 | 291.77 |
| 2 | 278 004 | 123 259 | 2.26× | 150 | 232 | 1 454.95 | 458.28 |
| 4 | 277 775 | 144 097 | 1.93× | 205 | 376 | 1 326.28 | 530.39 |
| 8 | 474 979 | 160 598 | 2.96× | 249 | 646 | 2 332.43 | 589.85 |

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

### Valkey 9.1.1 (RESP)

| Scenario | Dataset | Value B | C | Runs | Ops/s | Ops/s/engine core | Ops/s/total core | p99 µs | CPU % | RAM MiB | CV % |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| put | 8000000 | 256 | 1 | 3 | 77879 | 192081 | 102052 | 167 | 5.07 | 291.77 | 0.30 |
| put | 8000000 | 256 | 2 | 3 | 123259 | 174642 | 89175 | 232 | 8.82 | 458.28 | 1.59 |
| put | 8000000 | 256 | 4 | 3 | 144097 | 148271 | 73346 | 376 | 12.15 | 530.39 | 0.41 |
| put | 8000000 | 256 | 8 | 3 | 160598 | 150402 | 64020 | 646 | 13.35 | 589.85 | 0.91 |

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
- `reports/isolated_valkey_dataset_8000000_put_pipeline_8/` (`report.json`, `report.csv`, `report.md`)

</details>
