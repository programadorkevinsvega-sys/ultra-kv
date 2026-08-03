# AWS Cluster Placement: Redis io1 GET P80, P100, P120 y P200

Fecha de la campana: 2026-08-03.

Este documento compara cuatro profundidades de pipeline para Redis Memory
8.10.0 con `io-threads 1` sobre dos VM dentro de un AWS cluster placement
group. No contiene direcciones IP, tokens ni otras credenciales. Los resultados
son end-to-end entre un generador remoto y Redis mediante RESP; no son un
microbenchmark aislado del diccionario interno de Redis.

## Plataforma

| Rol | Instancia | CPU visible | Memoria | Runtime |
|---|---|---|---|---|
| Backend Redis | `c5a.xlarge` | AMD EPYC 7R32; 2 cores fisicos, 4 CPU logicos, SMT | 8 GiB nominales | Redis 8.10.0, `io-threads 1`, CPU permitidas `0-3` |
| Generador | `c5a.xlarge` | AMD EPYC 7R32; 2 cores fisicos, 4 CPU logicos, SMT | 8 GiB nominales; 7.63 GiB observados | workers `logical`, afinidad `logical`, cpuset unrestricted |

- Red privada directa dentro del placement group.
- RTT ICMP observado: 0.086 ms minimo, 0.104 ms promedio y 0.157 ms maximo.
- No se uso VPC peering, NAT ni Internet en el camino medido.
- Redis se midio mediante el endpoint autenticado del agente externo.
- El agente no tuvo un vCPU reservado; compartio el cpuset `0-3`.
- Generador: Ubuntu 26.04 LTS, kernel `7.0.0-1006-aws`, `mimalloc`.

## Configuracion comun

| Campo | Valor |
|---|---|
| Motor | Redis Memory 8.10.0, RESP |
| I/O threads | `1` |
| Persistencia | Desactivada: sin RDB y sin AOF |
| Politica de memoria | `noeviction`; limite configurado de 6 GiB |
| Escenario | GET |
| Dataset | 1,000,000 claves |
| Valor | 256 bytes |
| Conexiones | Una conexion TCP persistente por tarea cliente |
| Concurrencias | C1, C2, C4, C8, C16 y C32 |
| Preparacion/verificacion | 32 conexiones persistentes fuera de la ventana medida |
| Warm-up | 5 segundos por punto |
| Medicion | 10 segundos por repeticion |
| Repeticiones | 3 |
| Dataset preparado | Reutilizado dentro de cada campana y verificado byte por byte |
| Perf | Desactivado |
| Observabilidad general | Metricas, logging, OTEL y profiling desactivados |
| Afinidad generador | `workers=logical`, `affinity=logical`, cpuset unrestricted |

El p99 publicado por el framework es el round-trip completo del batch
atribuido a cada operacion de ese batch. No representa la latencia de un GET
aislado sin pipeline.

Redis proceso los comandos principalmente sobre aproximadamente un core. En
una VM de cuatro vCPU, un `Engine CPU %` cercano a 25% equivale a un core
completo. Los threads de proceso observados incluyen threads auxiliares y no
implican ejecucion paralela de comandos GET.

## Perfil P80

Nombre del perfil:
`aws_placement_c5a_redis_io1_get_p80`.

Pipeline depth: 80. Operaciones maximas en vuelo: `concurrency * 80`.

| C | En vuelo | Ops/s | p99 us | Ops/s/engine core | Ops/s/total core | Engine CPU % | Ctx/M ops | CV % |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 80 | 298,976 | 354 | 906,368 | 437,334 | 8.25 | 12,503.36 | 1.95 |
| 2 | 160 | 557,838 | 365 | 870,901 | 424,812 | 16.03 | 8,530.40 | 2.14 |
| 4 | 320 | 794,622 | 648 | 883,328 | 368,704 | 22.51 | 2,820.11 | 1.14 |
| 8 | 640 | 927,084 | 1,017 | 915,565 | 355,063 | 25.31 | 234.09 | 1.33 |
| 16 | 1,280 | 961,789 | 1,616 | 945,851 | 354,117 | 25.42 | 20.63 | 0.70 |
| 32 | 2,560 | **977,881** | 3,128 | **958,841** | 359,022 | 25.50 | 29.60 | 0.26 |

Pico P80: C32, 977,881 GET/s, p99 3.128 ms y aproximadamente
1.02 cores de backend. C16 conserva 98.4% del pico con p99 48.3% menor.

Memoria observada: 13.72 MiB despues del reset, 373.71 MiB cargados,
360.00 MiB incrementales y 377.48 bytes por clave.

## Perfil P100

Nombre del perfil:
`aws_placement_c5a_redis_io1_get_p100`.

Pipeline depth: 100. Operaciones maximas en vuelo: `concurrency * 100`.

| C | En vuelo | Ops/s | p99 us | Ops/s/engine core | Ops/s/total core | Engine CPU % | Ctx/M ops | CV % |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 100 | 337,402 | 370 | 974,487 | 473,025 | 8.66 | 10,002.77 | 0.17 |
| 2 | 200 | 594,843 | 531 | 915,315 | 451,457 | 16.24 | 6,563.48 | 3.27 |
| 4 | 400 | 862,312 | 726 | 907,446 | 400,269 | 23.76 | 1,642.38 | 2.27 |
| 8 | 800 | 972,255 | 1,183 | 958,687 | 370,161 | 25.35 | 56.63 | 1.57 |
| 16 | 1,600 | 993,761 | 1,930 | 979,697 | 372,102 | 25.36 | **14.36** | 0.52 |
| 32 | 3,200 | **1,012,224** | 3,760 | **993,621** | 373,444 | 25.47 | 28.24 | 0.48 |

Pico P100: C32, 1.012 M GET/s, p99 3.760 ms y aproximadamente
1.02 cores de backend. El punto operativo recomendado es C16: pierde solo
1.8% de throughput frente a C32 y reduce el p99 48.7%.

Memoria observada: 13.78 MiB despues del reset, 373.77 MiB cargados,
359.99 MiB incrementales y 377.48 bytes por clave.

## Perfil P120

Nombre del perfil:
`aws_placement_c5a_redis_io1_get_p120`.

Pipeline depth: 120. Operaciones maximas en vuelo: `concurrency * 120`.

| C | En vuelo | Ops/s | p99 us | Ops/s/engine core | Ops/s/total core | Engine CPU % | Ctx/M ops | CV % |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 120 | 357,880 | 400 | 1,004,106 | 486,454 | 8.91 | 8,336.89 | 1.70 |
| 2 | 240 | 631,100 | 492 | 959,521 | 469,279 | 16.45 | 5,471.40 | 5.39 |
| 4 | 480 | 900,444 | 833 | 959,930 | 422,994 | 23.45 | 1,562.87 | 0.71 |
| 8 | 960 | 995,806 | 1,376 | 985,091 | 389,583 | 25.27 | 46.78 | 0.62 |
| 16 | 1,920 | 1,019,260 | 2,233 | 1,008,062 | 386,356 | 25.28 | 17.54 | 0.30 |
| 32 | 3,840 | **1,030,105** | 4,410 | **1,011,540** | 384,659 | 25.46 | 23.22 | 0.22 |

Pico P120: C32, 1.030 M GET/s, p99 4.410 ms y aproximadamente
1.02 cores de backend. C16 conserva 98.9% del pico y reduce el p99 49.4%.
El punto C2 tuvo CV de 5.39% y es menos estable que el resto de esta campana.

Memoria observada: 13.71 MiB despues del reset, 373.70 MiB cargados,
360.00 MiB incrementales y 377.48 bytes por clave.

## Perfil P200

Nombre logico del perfil:
`aws_placement_c5a_redis_io1_get_p200`.

El artefacto fue guardado inicialmente bajo un directorio terminado en `p20`.
La configuracion interna del reporte es la fuente autoritativa y registra
`pipeline depth: 200`.

Pipeline depth: 200. Operaciones maximas en vuelo: `concurrency * 200`.

| C | En vuelo | Ops/s | p99 us | Ops/s/engine core | Ops/s/total core | Engine CPU % | Ctx/M ops | CV % |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 200 | 397,901 | 596 | 1,074,183 | 521,390 | 9.26 | 5,005.19 | 0.89 |
| 2 | 400 | 761,410 | 630 | 1,017,956 | 501,366 | 18.71 | 3,320.05 | 0.70 |
| 4 | 800 | 1,014,368 | 1,208 | 1,040,468 | 465,904 | 24.37 | 563.46 | 2.14 |
| 8 | 1,600 | 1,068,083 | 1,968 | **1,062,916** | 431,040 | 25.12 | 25.56 | 0.83 |
| 16 | 3,200 | **1,069,107** | 3,511 | 1,059,776 | 421,550 | 25.22 | **19.25** | 0.75 |
| 32 | 6,400 | 1,050,065 | 7,079 | 1,042,631 | 412,066 | 25.18 | 25.23 | 0.65 |

Pico P200: C16, 1.069 M GET/s, p99 3.511 ms y aproximadamente
1.01 cores de backend. C32 pierde 1.8% de throughput y aumenta el p99 101.6%;
no es un punto operativo recomendable.

El reporte observo 17.12 MiB despues del reset, 373.91 MiB cargados,
356.79 MiB incrementales y 374.12 bytes por clave. El menor valor incremental
no demuestra una mejora de memoria: Redis era un proceso externo de larga vida
y el RSS post-reset retenido cambio. El RSS cargado se mantuvo alrededor de
374 MiB en los cuatro perfiles.

## Control de procesos

| Perfil | PID Redis observado |
|---|---:|
| P80 | 28847 |
| P100 | 29330 |
| P120 | 29469 |
| P200 | 29469 |

P120 y P200 usaron el mismo proceso Redis y permiten aislar mejor el cambio de
pipeline. P80 y P100 usaron procesos distintos. La serie completa es valida
como evidencia exploratoria end-to-end, pero una comparacion formal que atribuya
toda diferencia exclusivamente al pipeline debe repetir P80, P100, P120 y P200
sobre el mismo proceso, o reiniciar Redis de manera controlada antes de cada
perfil y documentar esa politica.

## Comparacion de los puntos relevantes

### Concurrencia C16

| Perfil | Ops/s | p99 us | Ops/s/engine core | Ops/s/total core | Ctx/M ops | CV % |
|---|---:|---:|---:|---:|---:|---:|
| P80 | 961,789 | **1,616** | 945,851 | 354,117 | 20.63 | 0.70 |
| P100 | 993,761 | 1,930 | 979,697 | 372,102 | **14.36** | 0.52 |
| P120 | 1,019,260 | 2,233 | 1,008,062 | 386,356 | 17.54 | **0.30** |
| P200 | **1,069,107** | 3,511 | **1,059,776** | **421,550** | 19.25 | 0.75 |

### Concurrencia C32

| Perfil | Ops/s | p99 us | Ops/s/engine core | Ops/s/total core | Ctx/M ops | CV % |
|---|---:|---:|---:|---:|---:|---:|
| P80 | 977,881 | **3,128** | 958,841 | 359,022 | 29.60 | 0.26 |
| P100 | 1,012,224 | 3,760 | 993,621 | 373,444 | 28.24 | 0.48 |
| P120 | 1,030,105 | 4,410 | 1,011,540 | 384,659 | **23.22** | **0.22** |
| P200 | **1,050,065** | 7,079 | **1,042,631** | **412,066** | 25.23 | 0.65 |

Comparaciones directas:

- P200/C16 frente a P120/C16: 4.9% mas throughput y 57.2% mas p99.
- P200/C16 frente a P100/C16: 7.6% mas throughput y 81.9% mas p99.
- P200/C16 frente a P80/C16: 11.2% mas throughput y 117.3% mas p99.
- P120/C16 frente a P100/C16: 2.6% mas throughput y 15.7% mas p99.
- P100/C16 frente a P80/C16: 3.3% mas throughput y 19.4% mas p99.
- P200/C32 frente a P200/C16: 1.8% menos throughput y 101.6% mas p99.

## Mejor perfil por objetivo

### Maximo throughput

Usar **P200/C16**.

- 1.069 M GET/s.
- 1,059,776 ops/s por engine core.
- p99 de batch de 3.511 ms.
- 3,200 operaciones en vuelo.
- CV de 0.75%.

Aplica a lecturas batch, exportaciones, backfills y procesamiento masivo donde
la capacidad tenga prioridad sobre la latencia. P200/C32 debe evitarse porque
reduce throughput y duplica el p99.

### Menor latencia

Usar **P80**. En C16 entrega 961,789 GET/s con p99 de 1.616 ms. Es apropiado
para caches y servicios interactivos donde la latencia importe mas que obtener
el ultimo 10% de capacidad de Redis.

### Produccion general

Usar **P100/C16**.

- 993,761 GET/s.
- p99 de 1.930 ms.
- 979,697 ops/s por engine core.
- 1,600 operaciones en vuelo.
- 14.36 cambios de contexto por millon de operaciones.

Es el mejor equilibrio de esta campana. Frente a P80/C16 gana 3.3% de
throughput; frente a P120/C16 pierde solo 2.5% y reduce p99 13.6%; frente a
P200/C16 pierde 7.0% y reduce p99 45.0%.

### Throughput intermedio

Usar **P120/C16** cuando se prefiera superar un millon de GET/s sin asumir la
latencia de P200.

- 1.019 M GET/s.
- p99 de 2.233 ms.
- 1,008,062 ops/s por engine core.

El beneficio frente a P100/C16 es pequeno, por lo que P120 no reemplaza a P100
como perfil general.

### Decision actual

La seleccion por caso de uso queda asi:

| Objetivo | Perfil | Throughput | p99 de batch |
|---|---|---:|---:|
| Maximo throughput | **P200/C16** | **1.069 M GET/s** | 3.511 ms |
| Produccion general | **P100/C16** | 993,761 GET/s | 1.930 ms |
| Throughput intermedio | **P120/C16** | 1.019 M GET/s | 2.233 ms |
| Latencia minima | **P80/C16** | 961,789 GET/s | **1.616 ms** |

La eleccion es especifica para Redis 8.10.0 con `io-threads 1`, GET, un millon
de claves, valores de 256 bytes, cuatro vCPU por host y la red medida. No debe
extrapolarse a PUT, Mixed, persistencia, otros tamanos de valor, `io-threads`
mayor que uno ni maquinas con otra cantidad de CPU sin repetir la campana.
