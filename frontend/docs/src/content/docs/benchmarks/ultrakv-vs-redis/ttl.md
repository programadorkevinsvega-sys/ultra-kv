---
title: UltraKV vs Redis — TTL
description: Sub-reporte del escenario TTL (30% GET / 70% SET con expiración de 1 000 ms) de la campaña UltraKV vs Redis (12M claves, 256 B, pipeline 200).
---

<details class="collapsible" open>
<summary>Sinopsis</summary>

Sub-reporte del escenario **TTL** — carga mixta 30% GET / 70% SET con
`ttl_ms = 1 000` sobre un keyspace de 24M claves lógicas (multiplicador ×2),
valor 256 B, pipeline 200, 3 repeticiones. Ejercita el ciclo completo de
expiración: escritura con TTL, lectura y barrido de claves vencidas durante la
corrida. Cliente, UltraKV y Redis en VMs separadas de AWS `c5a.xlarge` con
`placement group`; Redis con `io-threads=4`.

</details>

<details class="collapsible" open>
<summary>Comparativa</summary>

| Concurrencia | UltraKV ops/s | Redis ops/s | × UltraKV | p99 UltraKV (µs) | p99 Redis (µs) | CPU UltraKV % | CPU Redis % | RAM UltraKV (MiB) | RAM Redis (MiB) |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 470 659 | 211 095 | 2.23× | 576 | 1 869 | 11.65 | 31.35 | 4 891.67 | 4 491.29 |
| 2 | 774 842 | 261 194 | 2.97× | 762 | 2 556 | 18.64 | 53.58 | 5 211.98 | 4 536.11 |
| 4 | 731 018 | 287 041 | 2.55× | 995 | 5 363 | 43.40 | 75.07 | 5 698.69 | 4 553.36 |
| 8 | 1 153 934 | 263 678 | 4.38× | 1 270 | 23 828 | 80.65 | 90.58 | 5 734.16 | 4 570.49 |
| 16 | 878 851 | 279 010 | 3.15× | 933 488 | 35 434 | 70.86 | 96.92 | 5 640.06 | 4 567.88 |
| 32 | 428 831 | 305 024 | 1.41× | 1 629 311 | 42 602 | 48.23 | 98.41 | 5 404.91 | 4 573.50 |

</details>

<details class="collapsible">
<summary>Tablas canónicas</summary>

### UltraKV (HOT DashMap, native v2, remote) — UltraKV Native v2/Direct Binary

| Scenario | Dataset | Value B | C | Runs | Ops/s | Ops/s/engine core | Ops/s/total core | p99 µs | Engine CPU % | RAM MiB | CV % |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| ttl | 12000000 | 256 | 1 | 3 | 470659 | 1012077 | 569843 | 576 | 11.65 | 4891.67 | 3.58 |
| ttl | 12000000 | 256 | 2 | 3 | 774842 | 1039802 | 564094 | 762 | 18.64 | 5211.98 | 0.31 |
| ttl | 12000000 | 256 | 4 | 3 | 731018 | 424151 | 295041 | 995 | 43.40 | 5698.69 | 2.09 |
| ttl | 12000000 | 256 | 8 | 3 | 1153934 | 359008 | 252168 | 1270 | 80.65 | 5734.16 | 3.49 |
| ttl | 12000000 | 256 | 16 | 3 | 878851 | 234632 | 164994 | 933488 | 70.86 | 5640.06 | 70.70 |
| ttl | 12000000 | 256 | 32 | 3 | 428831 | 113945 | 79988 | 1629311 | 48.23 | 5404.91 | 141.16 |

### Redis (Memory) 8.10.0 (RESP)

| Scenario | Dataset | Value B | C | Runs | Ops/s | Ops/s/engine core | Ops/s/total core | p99 µs | Engine CPU % | RAM MiB | CV % |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| ttl | 12000000 | 256 | 1 | 3 | 211095 | 168356 | 141456 | 1869 | 31.35 | 4491.29 | 0.79 |
| ttl | 12000000 | 256 | 2 | 3 | 261194 | 121869 | 107090 | 2556 | 53.58 | 4536.11 | 1.01 |
| ttl | 12000000 | 256 | 4 | 3 | 287041 | 95595 | 83621 | 5363 | 75.07 | 4553.36 | 1.63 |
| ttl | 12000000 | 256 | 8 | 3 | 263678 | 72810 | 65124 | 23828 | 90.58 | 4570.49 | 1.46 |
| ttl | 12000000 | 256 | 16 | 3 | 279010 | 71982 | 64013 | 35434 | 96.92 | 4567.88 | 0.37 |
| ttl | 12000000 | 256 | 32 | 3 | 305024 | 77489 | 68134 | 42602 | 98.41 | 4573.50 | 0.27 |

</details>

<details class="collapsible">
<summary>Memoria y eficiencia</summary>

### Huella de memoria (post-verificación)

| Engine | Scenario | Dataset | Value B | Empty MiB | Loaded MiB | Incremental MiB | Loaded keys | Incremental B/key |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| UltraKV (HOT DashMap, native v2, remote) | ttl | 12000000 | 256 | 23.17 | 3679.97 | 3656.80 | 12000000 | 319.54 |
| Redis (Memory) | ttl | 12000000 | 256 | 14.12 | 4353.92 | 4339.80 | 12000000 | 379.22 |

### Métricas de eficiencia de CPU

| Engine | Scenario | C | Ops/s/engine core | Ctx/M ops | User/kernel % |
|---|---|---:|---|---|---:|
| UltraKV (HOT DashMap, native v2, remote) | ttl | 1 | 1012077 | 5139.77 | 74.93/25.07 |
| UltraKV (HOT DashMap, native v2, remote) | ttl | 2 | 1039802 | 3331.86 | 70.39/29.61 |
| UltraKV (HOT DashMap, native v2, remote) | ttl | 4 | 424151 | 5167.52 | 79.81/20.19 |
| UltraKV (HOT DashMap, native v2, remote) | ttl | 8 | 359008 | 5138.03 | 76.15/23.85 |
| UltraKV (HOT DashMap, native v2, remote) | ttl | 16 | 234632 | 17381.18 | 83.48/16.52 |
| UltraKV (HOT DashMap, native v2, remote) | ttl | 32 | 113945 | 29563.37 | 91.85/8.15 |
| Redis (Memory) | ttl | 1 | 168356 | 23298.52 | 69.01/30.99 |
| Redis (Memory) | ttl | 2 | 121869 | 14238.71 | 61.93/38.07 |
| Redis (Memory) | ttl | 4 | 95595 | 8151.35 | 55.86/44.14 |
| Redis (Memory) | ttl | 8 | 72810 | 2589.44 | 51.82/48.18 |
| Redis (Memory) | ttl | 16 | 71982 | 1207.50 | 49.00/51.00 |
| Redis (Memory) | ttl | 32 | 77489 | 655.88 | 46.70/53.30 |

</details>

<details class="collapsible">
<summary>Notas de interpretación</summary>

- Escenario mixto: 30% GET / 70% SET con `ttl_ms=1000`; las claves expiran
  durante la corrida y el barrido de vencidas corre en segundo plano. No es
  compatible con dataset preparado reutilizable.
- UltraKV es 2.2×–4.4× más rápido que Redis hasta concurrencia 8, con p99
  sensiblemente menor (1.27 ms vs 23.8 ms en C=8).
- **Inestabilidad detectada en C=16 y C=32**: el CV salta a 70.7% y 141.2% y
  p99 a 933 ms / 1.6 s, con caída de ops/s y de CPU del motor. El análisis del
  reporte recomienda investigar la varianza del barrido/expiración bajo
  oversubscription del cliente antes de usar el escenario TTL a alta
  concurrencia como evidencia de rendimiento.
- La latencia es el round-trip del lote atribuido a cada operación
  (pipeline 200 idéntico), no un RTT aislado.
- RAM durante la corrida: UltraKV crece a ~5.7 GiB (claves con TTL retenidas
  entre expiración y barrido, además del dataset); Redis se mantiene en
  ~4.5–4.6 GiB.
- Niveles 8/16/32 del cliente exceden sus 4 CPUs lógicas (oversubscription del
  generador de carga); los motores remotos no comparten ese presupuesto.

</details>

<details class="collapsible">
<summary>Artefacto canónico</summary>

- `reports/aws_placement_c5a_ultrakv_v2_logical_ttl_p200/1785971237437/report.md`
- `reports/aws_placement_c5a_redis_1_ttl_io_threads_4_p200/1785942450957/report.md`

</details>
