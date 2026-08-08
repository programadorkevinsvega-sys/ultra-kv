---
title: UltraKV vs Redis — DELETE
description: Sub-reporte de la operación DELETE de la campaña UltraKV vs Redis (12M claves, 256 B, pipeline 200, Redis io-threads=4).
---

<details class="collapsible" open>
<summary>Sinopsis</summary>

Sub-reporte de **DELETE** — escenario write-only de borrado (100% DEL sobre
claves previamente pobladas), 12 000 000 claves, valor 256 B, pipeline 200,
3 repeticiones, verificación de cada borrado fuera de la ventana medida.
Cliente, UltraKV y Redis en VMs separadas de AWS `c5a.xlarge` con
`placement group`; Redis con `io-threads=4`.

</details>

<details class="collapsible" open>
<summary>Comparativa</summary>

| Concurrencia | UltraKV ops/s | Redis ops/s | × UltraKV | p99 UltraKV (µs) | p99 Redis (µs) | CPU UltraKV % | CPU Redis % | RAM UltraKV (MiB) | RAM Redis (MiB) |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 926 604 | 455 871 | 2.03× | 236 | 475 | 7.57 | 11.61 | 3 703.24 | 4 354.31 |
| 2 | 1 663 234 | 861 155 | 1.93× | 315 | 510 | 13.79 | 22.06 | 3 716.87 | 4 354.58 |
| 4 | 2 578 247 | 1 218 579 | 2.12× | 470 | 1 150 | 25.57 | 31.00 | 3 750.61 | 4 354.92 |
| 8 | 4 115 224 | 1 329 107 | 3.10× | 623 | 1 488 | 44.47 | 30.92 | 3 778.73 | 4 354.97 |
| 16 | 6 314 284 | 1 333 611 | 4.74× | 787 | 3 775 | 70.87 | 30.30 | 3 827.41 | 4 355.13 |
| 32 | 6 590 153 | 1 370 472 | 4.81× | 1 487 | 5 395 | 73.67 | 30.43 | 3 822.84 | 4 355.64 |

</details>

<details class="collapsible">
<summary>Tablas canónicas</summary>

### UltraKV (HOT DashMap, native v2, remote) — UltraKV Native v2/Direct Binary

| Scenario | Dataset | Value B | C | Runs | Ops/s | Ops/s/engine core | Ops/s/total core | p99 µs | Engine CPU % | RAM MiB | CV % |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| delete | 12000000 | 256 | 1 | 3 | 926604 | 3060171 | 1313384 | 236 | 7.57 | 3703.24 | 1.73 |
| delete | 12000000 | 256 | 2 | 3 | 1663234 | 3016116 | 1299013 | 315 | 13.79 | 3716.87 | 0.10 |
| delete | 12000000 | 256 | 4 | 3 | 2578247 | 2522079 | 1007839 | 470 | 25.57 | 3750.61 | 0.59 |
| delete | 12000000 | 256 | 8 | 3 | 4115224 | 2313259 | 913475 | 623 | 44.47 | 3778.73 | 1.98 |
| delete | 12000000 | 256 | 16 | 3 | 6314284 | 2228821 | 937827 | 787 | 70.87 | 3827.41 | 0.74 |
| delete | 12000000 | 256 | 32 | 3 | 6590153 | 2236653 | 959568 | 1487 | 73.67 | 3822.84 | 0.11 |

### Redis (Memory) 8.10.0 (RESP)

| Scenario | Dataset | Value B | C | Runs | Ops/s | Ops/s/engine core | Ops/s/total core | p99 µs | Engine CPU % | RAM MiB | CV % |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| delete | 12000000 | 256 | 1 | 3 | 455871 | 982092 | 577261 | 475 | 11.61 | 4354.31 | 0.77 |
| delete | 12000000 | 256 | 2 | 3 | 861155 | 976080 | 577263 | 510 | 22.06 | 4354.58 | 0.28 |
| delete | 12000000 | 256 | 4 | 3 | 1218579 | 982655 | 534873 | 1150 | 31.00 | 4354.92 | 0.81 |
| delete | 12000000 | 256 | 8 | 3 | 1329107 | 1074568 | 518032 | 1488 | 30.92 | 4354.97 | 2.11 |
| delete | 12000000 | 256 | 16 | 3 | 1333611 | 1100512 | 508703 | 3775 | 30.30 | 4355.13 | 0.34 |
| delete | 12000000 | 256 | 32 | 3 | 1370472 | 1125966 | 519789 | 5395 | 30.43 | 4355.64 | 1.08 |

</details>

<details class="collapsible">
<summary>Memoria y eficiencia</summary>

### Huella de memoria (post-verificación)

| Engine | Scenario | Dataset | Value B | Empty MiB | Loaded MiB | Incremental MiB | Loaded keys | Incremental B/key |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| UltraKV (HOT DashMap, native v2, remote) | delete | 12000000 | 256 | 22.87 | 3680.84 | 3657.97 | 12000000 | 319.64 |
| Redis (Memory) | delete | 12000000 | 256 | 14.02 | 4353.87 | 4339.85 | 12000000 | 379.22 |

### Métricas de eficiencia de CPU

| Engine | Scenario | C | Ops/s/engine core | Ctx/M ops | User/kernel % |
|---|---|---:|---|---|---:|
| UltraKV (HOT DashMap, native v2, remote) | delete | 1 | 3060171 | 5024.42 | 71.23/28.77 |
| UltraKV (HOT DashMap, native v2, remote) | delete | 2 | 3016116 | 3848.29 | 79.08/20.92 |
| UltraKV (HOT DashMap, native v2, remote) | delete | 4 | 2522079 | 4100.57 | 73.10/26.90 |
| UltraKV (HOT DashMap, native v2, remote) | delete | 8 | 2313259 | 3398.15 | 73.12/26.88 |
| UltraKV (HOT DashMap, native v2, remote) | delete | 16 | 2228821 | 2446.62 | 71.16/28.84 |
| UltraKV (HOT DashMap, native v2, remote) | delete | 32 | 2236653 | 2308.23 | 71.71/28.29 |
| Redis (Memory) | delete | 1 | 982092 | 15066.67 | 91.28/8.72 |
| Redis (Memory) | delete | 2 | 976080 | 12959.72 | 90.64/9.36 |
| Redis (Memory) | delete | 4 | 982655 | 9373.12 | 86.96/13.04 |
| Redis (Memory) | delete | 8 | 1074568 | 5638.51 | 91.31/8.69 |
| Redis (Memory) | delete | 16 | 1100512 | 4339.02 | 93.17/6.83 |
| Redis (Memory) | delete | 32 | 1125966 | 3795.87 | 94.27/5.73 |

</details>

<details class="collapsible">
<summary>Notas de interpretación</summary>

- DELETE es la operación con mayor diferencia relativa: UltraKV escala de
  ~0.93M a ~6.6M ops/s (2×→4.8× sobre Redis), y Redis se estabiliza en
  ~1.33–1.37M ops/s a partir de C=8.
- p99: UltraKV se mantiene por debajo de 1.6 ms incluso en C=32; Redis llega a
  5.4 ms.
- RAM durante la corrida: UltraKV parte con el dataset poblado (~3.7 GiB) y
  decrece conforme se borran claves; Redis mantiene su RSS retenido (~4.35 GiB)
  incluso tras borrar (memoria del allocator no devuelta al OS).
- La latencia es el round-trip del lote atribuido a cada operación
  (pipeline 200 idéntico), no un RTT aislado.
- Niveles 8/16/32 del cliente exceden sus 4 CPUs lógicas (oversubscription del
  generador de carga); los motores remotos no comparten ese presupuesto.

</details>

<details class="collapsible">
<summary>Artefacto canónico</summary>

- `reports/aws_placement_c5a_ultrakv_v2_logical_delete_p200/1785928037657/report.md`
- `reports/aws_placement_c5a_redis_1_delete_io_threads_4_p200/1785935774199/report.md`

</details>
