---
title: UltraKV vs Redis
description: Campaña comparativa UltraKV (HOT, protocolo nativo v2) frente a Redis 8.10.0 en AWS, con sub-reportes por operación GET, PUT, TTL y DELETE.
---

<details class="collapsible" open>
<summary>Sinopsis</summary>

Campaña comparativa entre **UltraKV (HOT DashMap, protocolo nativo v2)** y
**Redis 8.10.0 (RESP, io-threads=4)**, ejecutada en AWS sobre VMs separadas
`c5a.xlarge` dentro de un mismo placement group, con métricas remotas para cada
motor y verificación de correctitud fuera de la ventana medida.

</details>

<details class="collapsible" open>
<summary>Configuración de la campaña</summary>

| Parámetro | Valor |
|-----------|-------|
| Fecha | 2026-08-05 |
| Dataset | 12 000 000 claves |
| Valor | 256 B |
| Concurrencia | 1, 2, 4, 8, 16, 32 |
| Pipeline | 200 (idéntico para ambos motores) |
| Repeticiones | 3 |
| Verificación | byte a byte, fuera de la ventana medida |
| Redis | 8.10.0, `io-threads=4`, modo memoria, agente de métricas remoto |
| UltraKV | HOT DashMap, Native v2/Direct Binary, endpoint de métricas embebido remoto |
| Cliente | AWS `c5a.xlarge` (AMD EPYC 7R32, 2 físicos / 4 lógicos, 7.63 GiB, Ubuntu 26.04) |
| Motores | VMs separadas en el mismo placement group; niveles 8/16/32 sobrescriben el cliente (4 lógicos) |

</details>

<details class="collapsible" open>
<summary>Comparativa resumen</summary>

### GET

| Concurrencia | UltraKV ops/s | Redis ops/s | × UltraKV | p99 UltraKV (µs) | p99 Redis (µs) |
|---:|---:|---:|---:|---:|---:|
| 1 | 519 115 | 342 787 | 1.51× | 545 | 683 |
| 2 | 926 234 | 626 560 | 1.48× | 613 | 771 |
| 4 | 1 446 488 | 906 686 | 1.59× | 813 | 1 377 |
| 8 | 2 499 898 | 956 562 | 2.61× | 946 | 2 116 |
| 16 | 4 300 047 | 978 947 | 4.39× | 1 043 | 3 986 |
| 32 | 4 437 077 | 976 653 | 4.54× | 2 187 | 7 727 |

Detalles: [sub-reporte GET](get/).

### PUT

| Concurrencia | UltraKV ops/s | Redis ops/s | × UltraKV | p99 UltraKV (µs) | p99 Redis (µs) |
|---:|---:|---:|---:|---:|---:|
| 1 | 488 662 | 293 937 | 1.66× | 562 | 1 256 |
| 2 | 726 064 | 458 088 | 1.59× | 779 | 1 875 |
| 4 | 1 192 024 | 546 803 | 2.18× | 968 | 3 275 |
| 8 | 2 001 174 | 538 756 | 3.71× | 1 141 | 6 460 |
| 16 | 2 372 576 | 542 063 | 4.38× | 2 290 | 12 532 |
| 32 | 2 430 143 | 571 501 | 4.25× | 4 256 | 24 122 |

Detalles: [sub-reporte PUT](put/).

### TTL (30% GET / 70% SET con TTL 1 000 ms)

| Concurrencia | UltraKV ops/s | Redis ops/s | × UltraKV | p99 UltraKV (µs) | p99 Redis (µs) |
|---:|---:|---:|---:|---:|---:|
| 1 | 470 659 | 211 095 | 2.23× | 576 | 1 869 |
| 2 | 774 842 | 261 194 | 2.97× | 762 | 2 556 |
| 4 | 731 018 | 287 041 | 2.55× | 995 | 5 363 |
| 8 | 1 153 934 | 263 678 | 4.38× | 1 270 | 23 828 |
| 16 | 878 851 | 279 010 | 3.15× | 933 488 | 35 434 |
| 32 | 428 831 | 305 024 | 1.41× | 1 629 311 | 42 602 |

Detalles: [sub-reporte TTL](ttl/).

### DELETE

| Concurrencia | UltraKV ops/s | Redis ops/s | × UltraKV | p99 UltraKV (µs) | p99 Redis (µs) |
|---:|---:|---:|---:|---:|---:|
| 1 | 926 604 | 455 871 | 2.03× | 236 | 475 |
| 2 | 1 663 234 | 861 155 | 1.93× | 315 | 510 |
| 4 | 2 578 247 | 1 218 579 | 2.12× | 470 | 1 150 |
| 8 | 4 115 224 | 1 329 107 | 3.10× | 623 | 1 488 |
| 16 | 6 314 284 | 1 333 611 | 4.74× | 787 | 3 775 |
| 32 | 6 590 153 | 1 370 472 | 4.81× | 1 487 | 5 395 |

Detalles: [sub-reporte DELETE](delete/).

</details>

<details class="collapsible">
<summary>Reproducción</summary>

UltraKV (en el cliente, contra el backend `10.32.0.33`):

```sh
cargo run --release -- benchmark \
  --engines ultrakv \
  --scenarios get \
  --dataset 12000000 \
  --value-size 256B \
  --concurrency 1,2,4,8,16,32 \
  --pipeline-depth 200 \
  --warmup-secs 5 \
  --duration-secs 10 \
  --repeats 3 \
  --output reports/aws_placement_c5a_ultrakv_v2_logical_get_p200
```

Redis (en modo memoria, `io-threads=4`):

```sh
cargo run --release -- benchmark \
  --engines redis_memory \
  --scenarios get \
  --dataset 12000000 \
  --value-size 256B \
  --concurrency 1,2,4,8,16,32 \
  --pipeline-depth 200 \
  --warmup-secs 5 \
  --duration-secs 10 \
  --repeats 3 \
  --redis-endpoint 10.32.0.33:6379 \
  --redis-metrics-agent-endpoint 10.32.0.33:6411 \
  --output reports/aws_placement_c5a_redis_1_get_io_threads_4_p200
```

Los escenarios `put`, `ttl` y `delete` reproducen los sub-reportes respectivos
con `--scenarios put|ttl|delete`; `ttl` no es compatible con dataset preparado
reutilizable (las claves expiran durante la corrida).

</details>

<details class="collapsible">
<summary>Artefactos canónicos</summary>

- UltraKV GET: `reports/aws_placement_c5a_ultrakv_v2_logical_get_p200/1785922436578/report.{json,csv,md}`
- Redis GET: `reports/aws_placement_c5a_redis_1_get_io_threads_4_p200/1785941860691/report.{json,csv,md}`
- UltraKV PUT: `reports/aws_placement_c5a_ultrakv_v2_logical_put_p200/1785922917782/report.{json,csv,md}`
- Redis PUT: `reports/aws_placement_c5a_redis_1_put_io_threads_4_p200/1785932217867/report.{json,csv,md}`
- UltraKV TTL: `reports/aws_placement_c5a_ultrakv_v2_logical_ttl_p200/1785971237437/report.{json,csv,md}`
- Redis TTL: `reports/aws_placement_c5a_redis_1_ttl_io_threads_4_p200/1785942450957/report.{json,csv,md}`
- UltraKV DELETE: `reports/aws_placement_c5a_ultrakv_v2_logical_delete_p200/1785928037657/report.{json,csv,md}`
- Redis DELETE: `reports/aws_placement_c5a_redis_1_delete_io_threads_4_p200/1785935774199/report.{json,csv,md}`

</details>
