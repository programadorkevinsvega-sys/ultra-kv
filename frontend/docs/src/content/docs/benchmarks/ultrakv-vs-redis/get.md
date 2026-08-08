---
title: UltraKV vs Redis — GET
description: Sub-reporte de la operación GET de la campaña UltraKV vs Redis (12M claves, 256 B, pipeline 200, Redis io-threads=4).
---

<details class="collapsible" open>
<summary>Sinopsis</summary>

Sub-reporte de **GET** — dataset 12 000 000 claves, valor 256 B, pipeline 200,
3 repeticiones, verificación byte a byte fuera de la ventana medida.
El cliente, UltraKV y Redis ejecutaron en VMs separadas de AWS `c5a.xlarge`
con `placement group` en la misma región. Redis se midió con `io-threads=4`
y agente de métricas remoto; UltraKV con su endpoint de métricas embebido.

</details>

<details class="collapsible" open>
<summary>Comparativa</summary>

| Concurrencia | UltraKV ops/s | Redis ops/s | × UltraKV | p99 UltraKV (µs) | p99 Redis (µs) | CPU UltraKV % | CPU Redis % | RAM UltraKV (MiB) | RAM Redis (MiB) |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 519 115 | 342 787 | 1.51× | 545 | 683 | 9.27 | 11.42 | 3 685.25 | 4 354.74 |
| 2 | 926 234 | 626 560 | 1.48× | 613 | 771 | 16.96 | 21.51 | 3 688.93 | 4 355.38 |
| 4 | 1 446 488 | 906 686 | 1.59× | 813 | 1 377 | 30.89 | 31.23 | 3 690.93 | 4 356.03 |
| 8 | 2 499 898 | 956 562 | 2.61× | 946 | 2 116 | 54.94 | 31.09 | 3 690.93 | 4 356.23 |
| 16 | 4 300 047 | 978 947 | 4.39× | 1 043 | 3 986 | 94.50 | 30.70 | 3 690.57 | 4 356.69 |
| 32 | 4 437 077 | 976 653 | 4.54× | 2 187 | 7 727 | 96.85 | 31.04 | 3 690.04 | 4 357.49 |

</details>

<details class="collapsible">
<summary>Tablas canónicas</summary>

### UltraKV (HOT DashMap, native v2, remote) — UltraKV Native v2/Direct Binary

| Scenario | Dataset | Value B | C | Runs | Ops/s | Ops/s/engine core | Ops/s/total core | p99 µs | Engine CPU % | RAM MiB | CV % |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| get | 12000000 | 256 | 1 | 3 | 519115 | 1400613 | 755120 | 545 | 9.27 | 3685.25 | 3.63 |
| get | 12000000 | 256 | 2 | 3 | 926234 | 1365279 | 717108 | 613 | 16.96 | 3688.93 | 1.27 |
| get | 12000000 | 256 | 4 | 3 | 1446488 | 1171129 | 598268 | 813 | 30.89 | 3690.93 | 2.33 |
| get | 12000000 | 256 | 8 | 3 | 2499898 | 1137531 | 559968 | 946 | 54.94 | 3690.93 | 0.73 |
| get | 12000000 | 256 | 16 | 3 | 4300047 | 1137563 | 560105 | 1043 | 94.50 | 3690.57 | 0.78 |
| get | 12000000 | 256 | 32 | 3 | 4437077 | 1145322 | 569246 | 2187 | 96.85 | 3690.04 | 0.22 |

### Redis (Memory) 8.10.0 (RESP)

| Scenario | Dataset | Value B | C | Runs | Ops/s | Ops/s/engine core | Ops/s/total core | p99 µs | Engine CPU % | RAM MiB | CV % |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| get | 12000000 | 256 | 1 | 3 | 342787 | 751009 | 423310 | 683 | 11.42 | 4354.74 | 3.07 |
| get | 12000000 | 256 | 2 | 3 | 626560 | 728105 | 417248 | 771 | 21.51 | 4355.38 | 4.14 |
| get | 12000000 | 256 | 4 | 3 | 906686 | 725708 | 396524 | 1377 | 31.23 | 4356.03 | 0.36 |
| get | 12000000 | 256 | 8 | 3 | 956562 | 769110 | 376110 | 2116 | 31.09 | 4356.23 | 1.81 |
| get | 12000000 | 256 | 16 | 3 | 978947 | 797282 | 363572 | 3986 | 30.70 | 4356.69 | 1.29 |
| get | 12000000 | 256 | 32 | 3 | 976653 | 786564 | 353646 | 7727 | 31.04 | 4357.49 | 0.55 |

</details>

<details class="collapsible">
<summary>Memoria y eficiencia</summary>

### Huella de memoria

| Engine | Scenario | Dataset | Value B | Empty MiB | Loaded MiB | Incremental MiB | Loaded keys | Incremental B/key |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| UltraKV (HOT DashMap, native v2, remote) | get | 12000000 | 256 | 23.08 | 3683.16 | 3660.08 | 12000000 | 319.82 |
| Redis (Memory) | get | 12000000 | 256 | 14.00 | 4353.91 | 4339.91 | 12000000 | 379.23 |

### Métricas de eficiencia de CPU

| Engine | Scenario | C | Ops/s/engine core | Ctx/M ops | User/kernel % |
|---|---|---:|---|---|---:|
| UltraKV (HOT DashMap, native v2, remote) | get | 1 | 1400613 | 5041.57 | 83.29/16.71 |
| UltraKV (HOT DashMap, native v2, remote) | get | 2 | 1365279 | 3294.53 | 87.29/12.71 |
| UltraKV (HOT DashMap, native v2, remote) | get | 4 | 1171129 | 4281.48 | 78.33/21.67 |
| UltraKV (HOT DashMap, native v2, remote) | get | 8 | 1137531 | 3098.48 | 78.74/21.26 |
| UltraKV (HOT DashMap, native v2, remote) | get | 16 | 1137563 | 737.04 | 76.45/23.55 |
| UltraKV (HOT DashMap, native v2, remote) | get | 32 | 1145322 | 391.59 | 76.13/23.87 |
| Redis (Memory) | get | 1 | 751009 | 15084.16 | 75.44/24.56 |
| Redis (Memory) | get | 2 | 728105 | 13293.37 | 81.75/18.25 |
| Redis (Memory) | get | 4 | 725708 | 9875.62 | 83.19/16.81 |
| Redis (Memory) | get | 8 | 769110 | 6076.22 | 86.75/13.25 |
| Redis (Memory) | get | 16 | 797282 | 4566.51 | 88.70/11.30 |
| Redis (Memory) | get | 32 | 786564 | 4093.43 | 85.72/14.28 |

</details>

<details class="collapsible">
<summary>Notas de interpretación</summary>

- La latencia es el round-trip del lote atribuido a cada operación
  (pipeline 200 idéntico en ambos motores), no un RTT aislado.
- Las métricas de CPU y RAM se toman desde cada motor remoto; UltraKV y Redis
  ejecutan en VMs separadas de AWS `c5a.xlarge` en el mismo placement group.
- Redis se midió con `io-threads=4`; UltraKV se midió con el endpoint remoto
  integrado de métricas.
- CV = coeficiente de variación poblacional de ops/s entre repeticiones.
- El RSS de ambos motores incluye el dataset cargado; no se infiere eficiencia
  únicamente por RSS (ver huella incremental por clave).
- Niveles 8/16/32 del cliente exceden sus 4 CPUs lógicas (oversubscription del
  generador de carga); los motores remotos no comparten ese presupuesto.

</details>

<details class="collapsible">
<summary>Artefacto canónico</summary>

- `reports/aws_placement_c5a_ultrakv_v2_logical_get_p200/1785922436578/report.md`
- `reports/aws_placement_c5a_redis_1_get_io_threads_4_p200/1785941860691/report.md`

</details>
