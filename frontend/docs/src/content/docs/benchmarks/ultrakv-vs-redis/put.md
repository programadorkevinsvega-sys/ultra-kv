---
title: UltraKV vs Redis — PUT
description: Sub-reporte de la operación PUT de la campaña UltraKV vs Redis (12M claves, 256 B, pipeline 200, Redis io-threads=4).
---

<details class="collapsible" open>
<summary>Sinopsis</summary>

Sub-reporte de **PUT** — escenario write-only (parte vacío), 12 000 000 claves
escritas, valor 256 B, pipeline 200, 3 repeticiones, verificación de cada
escritura reconocida fuera de la ventana medida. El cliente, UltraKV y Redis
ejecutaron en VMs separadas de AWS `c5a.xlarge` con `placement group` en la
misma región; Redis se midió con `io-threads=4`.

</details>

<details class="collapsible" open>
<summary>Comparativa</summary>

| Concurrencia | UltraKV ops/s | Redis ops/s | × UltraKV | p99 UltraKV (µs) | p99 Redis (µs) | CPU UltraKV % | CPU Redis % | RAM UltraKV (MiB) | RAM Redis (MiB) |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 488 662 | 293 937 | 1.66× | 562 | 1 256 | 10.95 | 23.90 | 1 862.68 | 1 095.44 |
| 2 | 726 064 | 458 088 | 1.59× | 779 | 1 875 | 17.09 | 44.56 | 1 933.35 | 1 541.34 |
| 4 | 1 192 024 | 546 803 | 2.18× | 968 | 3 275 | 34.69 | 71.18 | 2 775.06 | 2 033.71 |
| 8 | 2 001 174 | 538 756 | 3.71× | 1 141 | 6 460 | 66.51 | 89.24 | 3 696.67 | 1 999.55 |
| 16 | 2 372 576 | 542 063 | 4.38× | 2 290 | 12 532 | 87.26 | 97.98 | 3 703.58 | 2 022.90 |
| 32 | 2 430 143 | 571 501 | 4.25× | 4 256 | 24 122 | 90.07 | 98.56 | 3 693.96 | 1 749.79 |

</details>

<details class="collapsible">
<summary>Tablas canónicas</summary>

### UltraKV (HOT DashMap, native v2, remote) — UltraKV Native v2/Direct Binary

| Scenario | Dataset | Value B | C | Runs | Ops/s | Ops/s/engine core | Ops/s/total core | p99 µs | Engine CPU % | RAM MiB | CV % |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| put | 12000000 | 256 | 1 | 3 | 488662 | 1116846 | 594366 | 562 | 10.95 | 1862.68 | 4.30 |
| put | 12000000 | 256 | 2 | 3 | 726064 | 1061886 | 582268 | 779 | 17.09 | 1933.35 | 3.98 |
| put | 12000000 | 256 | 4 | 3 | 1192024 | 859739 | 462056 | 968 | 34.69 | 2775.06 | 3.10 |
| put | 12000000 | 256 | 8 | 3 | 2001174 | 754120 | 401302 | 1141 | 66.51 | 3696.67 | 2.10 |
| put | 12000000 | 256 | 16 | 3 | 2372576 | 679952 | 367055 | 2290 | 87.26 | 3703.58 | 0.45 |
| put | 12000000 | 256 | 32 | 3 | 2430143 | 674518 | 361994 | 4256 | 90.07 | 3693.96 | 0.38 |

### Redis (Memory) 8.10.0 (RESP)

| Scenario | Dataset | Value B | C | Runs | Ops/s | Ops/s/engine core | Ops/s/total core | p99 µs | Engine CPU % | RAM MiB | CV % |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| put | 12000000 | 256 | 1 | 3 | 293937 | 307513 | 234572 | 1256 | 23.90 | 1095.44 | 0.73 |
| put | 12000000 | 256 | 2 | 3 | 458088 | 257017 | 202972 | 1875 | 44.56 | 1541.34 | 2.67 |
| put | 12000000 | 256 | 4 | 3 | 546803 | 192061 | 154691 | 3275 | 71.18 | 2033.71 | 0.19 |
| put | 12000000 | 256 | 8 | 3 | 538756 | 150937 | 124945 | 6460 | 89.24 | 1999.55 | 0.51 |
| put | 12000000 | 256 | 16 | 3 | 542063 | 138305 | 115675 | 12532 | 97.98 | 2022.90 | 1.00 |
| put | 12000000 | 256 | 32 | 3 | 571501 | 144965 | 118848 | 24122 | 98.56 | 1749.79 | 0.36 |

</details>

<details class="collapsible">
<summary>Notas de interpretación</summary>

- La latencia es el round-trip del lote atribuido a cada operación
  (pipeline 200 idéntico en ambos motores), no un RTT aislado.
- RAM: en PUT ambos motores parten vacíos; el RSS durante la corrida refleja el
  crecimiento de la huella de claves escritas (valores + claves + índices +
  allocator). Redis parte en ~1.1 GiB y crece a ~2.0 GiB; UltraKV crece de
  ~1.9 GiB a ~3.7 GiB al poblar las 12M claves.
- En niveles altos Redis satura sus CPUs (`io-threads=4`, ~98%) y se mantiene
  en ~540–570K ops/s; UltraKV escala hasta ~2.4M ops/s.
- CV = coeficiente de variación poblacional de ops/s entre repeticiones.
- Niveles 8/16/32 del cliente exceden sus 4 CPUs lógicas (oversubscription del
  generador de carga); los motores remotos no comparten ese presupuesto.

</details>

<details class="collapsible">
<summary>Artefacto canónico</summary>

- `reports/aws_placement_c5a_ultrakv_v2_logical_put_p200/1785922917782/report.md`
- `reports/aws_placement_c5a_redis_1_put_io_threads_4_p200/1785932217867/report.md`

</details>
