# UltraKV HOT frente a Redis

Resultados vigentes de las campañas RAM `GET` y `PUT` ejecutadas el 2 de
agosto de 2026 con 10.000.000 de claves, valores de 256 bytes y pipeline depth
16. Ambas campañas compararon UltraKV HOT con Redis Memory, alternaron los
motores con orden balanceado y realizaron tres repeticiones por punto.

> **Alcance:** los resultados corresponden a una ejecución local concreta.
> UltraKV y Redis compartieron host con el generador de carga. No constituyen
> una garantía universal ni aíslan únicamente la estructura de datos: comparan
> UltraKV Native v2/Wincode end-to-end con Redis RESP.
>
> **Motores realmente medidos:** aunque los directorios conservan
> `shared_nothing` y `v2` en sus nombres históricos, los `report.json` registran
> exclusivamente `UltraKvRam` y `RedisMemory`. Shared-Nothing, Valkey y
> Dragonfly no participaron. La variable retirada
> `ULTRA_KV_BENCH_TARGETED_HOT` tampoco altera estas campañas.

## Resumen ejecutivo

- UltraKV obtuvo el mayor throughput medio en GET y PUT para C1, C2, C4 y C8.
- En C8 alcanzó `779.770 ops/s` GET y `775.098 ops/s` PUT: `2,85x` y `3,14x`
  el throughput de Redis.
- UltraKV mantuvo menor p50, p90 y p99.9 en los ocho puntos medidos. La única
  excepción intermedia fue GET C1, donde Redis obtuvo menor p95 y p99.
- La eficiencia por core del servidor fue superior para UltraKV en C1, C2 y
  C4. En C8 Redis ganó por 17,31% en GET y 7,00% en PUT; al incluir el
  generador, UltraKV mantuvo 3,24% y 8,73% más ops/core total.
- GET confirmó `322,14 B/clave` incrementales para UltraKV frente a
  `378,51 B/clave` para Redis. UltraKV utilizó 14,89% menos memoria por clave y
  mantuvo el objetivo `<=330 B/clave` con 7,86 bytes de margen.
- GET no registró operaciones mayores a 100 ms. PUT registró 304 operaciones
  mayores a 100 ms en UltraKV, correspondientes a 19 lotes de pipeline 16;
  Redis no registró ninguna.
- Los context switches de UltraKV siguen siendo elevados en C4 y C8.
- Las campañas completaron `164.689.244` operaciones medidas sin fallos:
  `81.335.094` GET y `83.354.150` PUT.
- Los contadores PMU estuvieron desactivados. Ciclos, instrucciones, IPC,
  branches y misses L1D/L2/LLC son `n/a`, no cero.

## Configuración

| Parámetro | GET | PUT |
|---|---:|---:|
| Fecha local | 2026-08-02 | 2026-08-02 |
| ID de campaña | `1785653935164` | `1785656133791` |
| Esquema del reporte | 11 | 11 |
| Motores | UltraKV HOT, Redis | UltraKV HOT, Redis |
| Dataset | 10.000.000 | 10.000.000 |
| Valor | 256 bytes | 256 bytes |
| Payload bruto máximo | 2.560.000.000 bytes | 2.560.000.000 bytes |
| Concurrencias | 1, 2, 4 y 8 | 1, 2, 4 y 8 |
| Pipeline depth | 16 | 16 |
| Máximo en vuelo | `C x 16` | `C x 16` |
| Repeticiones | 3 por punto | 3 por punto |
| Casos medidos | 24 | 24 |
| Warm-up | 5 segundos | 5 segundos |
| Medición | 10 segundos | 10 segundos |
| Duración total | 1.222 s | 3.929 s |
| Prefill | 32 conexiones, fuera de medición | omitido; PUT inicia vacío |
| Verificación | byte por byte, fuera de medición | ACK verificado y luego eliminado |
| Orden | balanced | balanced |
| Dataset preparado | reutilizado y verificado | restaurado entre casos |
| Observabilidad | desactivada | desactivada |
| Contadores PMU | `off` | `off` |
| Asignador UltraKV | mimalloc v2 | mimalloc v2 |
| Runtime workers | `auto` | `auto` |
| Afinidad workers | `physical` | `physical` |
| Afinidad generador | `none` | `none` |
| TCP busy poll | 0 us | 0 us |

Las ventanas cronometradas sumaron 240 segundos por campaña. El tiempo restante
corresponde a preparación, verificación completa, eliminación, confirmación de
ausencia, muestreo de memoria y generación de artefactos.

### Máquina

| Componente | Valor |
|---|---|
| Host | `servidor-nitro` |
| CPU | Intel Core i5-8300H a 2,30 GHz |
| Núcleos físicos | 4 |
| CPUs lógicos | 8, con SMT |
| RAM visible | 15,46 GiB |
| Sistema operativo | Ubuntu 24.04.4 LTS |
| Kernel | 6.17.0-40-generic |
| UltraKV | 0.1.0 |
| Redis | 8.8.0 |
| Protocolo UltraKV | Native v2/Wincode |
| Protocolo Redis | RESP |

El generador y los servidores compartieron los ocho CPUs lógicos y la red
loopback. Por tanto, throughput, CPU y scheduler incluyen competencia local.

## Cómo leer las tablas

- `R1`, `R2` y `R3` son repeticiones independientes de 10 segundos.
- `Media` es la media aritmética y `CV` su coeficiente de variación poblacional.
- Los percentiles son medias de las tres repeticiones, en microsegundos.
- `Máx.` es el máximo absoluto observado, no una media.
- Una latencia con pipeline 16 es el RTT completo del lote atribuido a cada una
  de sus 16 operaciones; no es la latencia aislada de una petición.
- `CPU host` es el porcentaje del host completo y `cores` su equivalente en
  CPUs lógicos.
- `Ops/core motor` usa CPU del servidor. `Ops/core total` suma servidor y
  generador.
- `Ctx/M` son cambios de contexto del servidor por millón de operaciones.
- Preparación, warm-up, muestreo de RSS y verificación están fuera de la ventana
  medida.

## Throughput y corrección

### GET

| Motor | C | R1 ops/s | R2 ops/s | R3 ops/s | Media ops/s | CV % | Ops exitosas | Fallos |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| UltraKV HOT | 1 | 269280 | 197954 | 256711 | 241315 | 12,88 | 7239712 | 0 |
| UltraKV HOT | 2 | 391345 | 419429 | 346536 | 385770 | 7,78 | 11574512 | 0 |
| UltraKV HOT | 4 | 445036 | 442899 | 436259 | 441398 | 0,85 | 13244342 | 0 |
| UltraKV HOT | 8 | 778025 | 780563 | 780721 | 779770 | 0,16 | 23401440 | 0 |
| Redis | 1 | 138980 | 133915 | 138457 | 137117 | 1,66 | 4113760 | 0 |
| Redis | 2 | 217543 | 183960 | 219823 | 207109 | 7,92 | 6214096 | 0 |
| Redis | 4 | 222806 | 257875 | 253280 | 244654 | 6,36 | 7341104 | 0 |
| Redis | 8 | 272453 | 275139 | 272562 | 273385 | 0,45 | 8206128 | 0 |

GET completó `55.460.006` operaciones UltraKV y `25.875.088` operaciones
Redis, todas correctas. UltraKV fue especialmente estable en C4 y C8; C1 y C2
requieren una campaña más larga por sus CV de 12,88% y 7,78%.

### PUT

| Motor | C | R1 ops/s | R2 ops/s | R3 ops/s | Media ops/s | CV % | Ops exitosas | Fallos |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| UltraKV HOT | 1 | 283795 | 275661 | 287995 | 282484 | 1,81 | 8497082 | 0 |
| UltraKV HOT | 2 | 463084 | 472494 | 475116 | 470231 | 1,10 | 14108081 | 0 |
| UltraKV HOT | 4 | 458501 | 451596 | 458865 | 456320 | 0,73 | 13692096 | 0 |
| UltraKV HOT | 8 | 771140 | 780775 | 773379 | 775098 | 0,53 | 23405952 | 0 |
| Redis | 1 | 127832 | 128949 | 123197 | 126660 | 1,97 | 3800144 | 0 |
| Redis | 2 | 199493 | 197621 | 203137 | 200084 | 1,14 | 6003211 | 0 |
| Redis | 4 | 184117 | 231633 | 228917 | 214889 | 10,14 | 6448048 | 0 |
| Redis | 8 | 249027 | 242378 | 248153 | 246519 | 1,20 | 7399536 | 0 |

PUT completó `59.703.211` operaciones UltraKV y `23.650.939` operaciones
Redis, todas reconocidas, verificadas y restauradas correctamente. UltraKV
mantuvo CV menor a 2% en todos los puntos; Redis C4 presentó 10,14%.

### Ventaja de throughput de UltraKV

| Escenario | C | UltraKV/Redis | Diferencia |
|---|---:|---:|---:|
| GET | 1 | 1,76x | +75,99% |
| GET | 2 | 1,86x | +86,26% |
| GET | 4 | 1,80x | +80,42% |
| GET | 8 | 2,85x | +185,23% |
| PUT | 1 | 2,23x | +123,03% |
| PUT | 2 | 2,35x | +135,02% |
| PUT | 4 | 2,12x | +112,35% |
| PUT | 8 | 3,14x | +214,42% |

## Latencia completa

### GET

| Motor | C | p50 us | p90 us | p95 us | p99 us | p99.9 us | p99.99 us | Máx. us | >100 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| UltraKV HOT | 1 | 55,0 | 77,7 | 165,7 | 212,0 | 237,0 | 308,3 | 3077 | 0 |
| UltraKV HOT | 2 | 71,0 | 112,0 | 141,7 | 191,3 | 250,3 | 350,7 | 1637 | 0 |
| UltraKV HOT | 4 | 127,3 | 204,7 | 224,0 | 256,0 | 300,3 | 841,3 | 3497 | 0 |
| UltraKV HOT | 8 | 149,0 | 205,0 | 240,7 | 318,3 | 475,7 | 1013,3 | 3419 | 0 |
| Redis | 1 | 109,3 | 140,0 | 152,3 | 186,7 | 258,7 | 331,0 | 583 | 0 |
| Redis | 2 | 138,0 | 194,3 | 318,3 | 386,7 | 505,0 | 648,7 | 3177 | 0 |
| Redis | 4 | 241,7 | 345,3 | 476,7 | 623,7 | 767,7 | 963,3 | 2579 | 0 |
| Redis | 8 | 462,0 | 590,7 | 630,7 | 710,3 | 821,3 | 1025,3 | 1848 | 0 |

UltraKV ganó p50-p99.9 en C2, C4 y C8. En C1 Redis tuvo menor p95/p99, pero
UltraKV recuperó la ventaja en p99.9 y p99.99. No hubo muestras superiores a
100 ms y el máximo global UltraKV fue 3,497 ms.

### PUT

| Motor | C | p50 us | p90 us | p95 us | p99 us | p99.9 us | p99.99 us | Máx. us | >100 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| UltraKV HOT | 1 | 49,7 | 67,0 | 87,0 | 100,3 | 164,0 | 629,3 | 83839 | 0 |
| UltraKV HOT | 2 | 60,7 | 80,0 | 93,7 | 118,0 | 213,7 | 1621,7 | 143743 | 64 |
| UltraKV HOT | 4 | 121,3 | 199,7 | 218,3 | 251,3 | 326,0 | 913,3 | 106943 | 16 |
| UltraKV HOT | 8 | 147,0 | 208,3 | 248,3 | 334,3 | 508,7 | 1622,3 | 144511 | 224 |
| Redis | 1 | 117,0 | 156,0 | 177,3 | 221,3 | 357,7 | 1349,7 | 1477 | 0 |
| Redis | 2 | 149,3 | 208,0 | 228,3 | 277,0 | 473,7 | 1420,3 | 3205 | 0 |
| Redis | 4 | 265,0 | 462,3 | 574,0 | 791,0 | 1580,0 | 2039,3 | 3751 | 0 |
| Redis | 8 | 508,3 | 650,0 | 697,3 | 840,3 | 1802,7 | 2055,3 | 2425 | 0 |

UltraKV ganó p50-p99.9 en los cuatro puntos. También ganó p99.99 en C1, C4 y
C8; en C2 perdió frente a Redis por 14,18%. La ruta normal es rápida, pero los
máximos revelan pausas aisladas que no aparecen en p99.9.

### Cola extrema PUT

| C | Operaciones >100 ms | Lotes pipeline afectados | Máximo |
|---:|---:|---:|---:|
| 1 | 0 | 0 | 83,839 ms |
| 2 | 64 | 4 | 143,743 ms |
| 4 | 16 | 1 | 106,943 ms |
| 8 | 224 | 14 | 144,511 ms |

Las 304 operaciones lentas representan 19 lotes: cada pausa de un lote se
atribuyó a sus 16 operaciones. Equivalen a 5,09 operaciones lentas por millón
de PUT de UltraKV, no a 304 pausas independientes. Todos los PUT terminaron con
éxito. El patrón debe correlacionarse con crecimiento/rehash, allocator, page
faults y scheduler antes de considerarlo cerrado.

## CPU y eficiencia

### GET

| Motor | C | CPU host % | Cores | User/kernel % | Ops/core motor | Ops/core total | Ctx/M | RSS MiB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| UltraKV HOT | 1 | 7,60 | 0,61 | 58,29/41,71 | 396020 | 216648 | 62560 | 3080,78 |
| UltraKV HOT | 2 | 12,50 | 1,00 | 63,75/36,25 | 385729 | 202309 | 1059 | 3080,40 |
| UltraKV HOT | 4 | 21,61 | 1,73 | 62,59/37,41 | 255274 | 134513 | 46763 | 3083,11 |
| UltraKV HOT | 8 | 45,43 | 3,63 | 62,00/38,00 | 214544 | 111990 | 16568 | 3082,69 |
| Redis | 1 | 5,51 | 0,44 | 47,85/52,15 | 310958 | 165102 | 62510 | 3643,03 |
| Redis | 2 | 9,84 | 0,79 | 50,47/49,53 | 262887 | 135258 | 36458 | 3643,04 |
| Redis | 4 | 12,65 | 1,01 | 56,14/43,86 | 241768 | 134287 | 1884 | 3643,07 |
| Redis | 8 | 13,17 | 1,05 | 56,71/43,29 | 259471 | 108481 | 142 | 3643,12 |

UltraKV ganó ops/core del servidor por 27,35%, 46,73% y 5,59% en C1-C4. En
C8 quedó 17,31% por debajo de Redis, pero ganó ops/core total por 3,24% y
entregó 2,85 veces su throughput.

### PUT

| Motor | C | CPU host % | Cores | User/kernel % | Ops/core motor | Ops/core total | Ctx/M | RSS MiB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| UltraKV HOT | 1 | 7,56 | 0,60 | 53,51/46,49 | 467120 | 249543 | 62548 | 1423,75 |
| UltraKV HOT | 2 | 12,42 | 0,99 | 60,65/39,35 | 473287 | 245507 | 1674 | 1619,76 |
| UltraKV HOT | 4 | 21,13 | 1,69 | 59,61/40,39 | 269920 | 140647 | 45086 | 1435,04 |
| UltraKV HOT | 8 | 44,60 | 3,57 | 59,23/40,77 | 217214 | 113625 | 17184 | 2021,76 |
| Redis | 1 | 5,51 | 0,44 | 56,52/43,48 | 287889 | 160334 | 62530 | 504,31 |
| Redis | 2 | 9,17 | 0,73 | 58,75/41,25 | 272660 | 141096 | 41210 | 748,98 |
| Redis | 4 | 12,57 | 1,01 | 66,41/33,59 | 213685 | 118135 | 3689 | 818,60 |
| Redis | 8 | 13,19 | 1,06 | 68,09/31,91 | 233557 | 104503 | 215 | 942,29 |

UltraKV ganó ops/core del servidor por 62,26%, 73,59% y 26,32% en C1-C4. En
C8 quedó 7,00% por debajo de Redis, pero ganó ops/core total por 8,73% y
entregó 3,14 veces su throughput.

## Scheduler y generador

| Escenario | Motor | C | Ctx/M motor | Migr. motor | CPU gen % | Cores gen | Ctx/M gen | Migr. gen |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| GET | UltraKV HOT | 1 | 62560 | 0,0 | 6,30 | 0,50 | 62602 | 141,7 |
| GET | UltraKV HOT | 2 | 1059 | 0,7 | 11,34 | 0,91 | 49440 | 147,0 |
| GET | UltraKV HOT | 4 | 46763 | 1,0 | 19,40 | 1,55 | 47759 | 2250,0 |
| GET | UltraKV HOT | 8 | 16568 | 7,0 | 41,60 | 3,33 | 26463 | 1596,7 |
| GET | Redis | 1 | 62510 | 111,3 | 4,87 | 0,39 | 62773 | 169,0 |
| GET | Redis | 2 | 36458 | 211,7 | 9,29 | 0,74 | 45922 | 450,7 |
| GET | Redis | 4 | 1884 | 521,7 | 10,15 | 0,81 | 33913 | 4536,3 |
| GET | Redis | 8 | 142 | 74,3 | 18,33 | 1,47 | 56109 | 37263,0 |
| PUT | UltraKV HOT | 1 | 62548 | 0,7 | 6,59 | 0,53 | 62587 | 157,0 |
| PUT | UltraKV HOT | 2 | 1674 | 0,0 | 11,52 | 0,92 | 16588 | 102,0 |
| PUT | UltraKV HOT | 4 | 45086 | 2,7 | 19,42 | 1,55 | 45521 | 2424,3 |
| PUT | UltraKV HOT | 8 | 17184 | 4,3 | 40,67 | 3,25 | 24781 | 1837,3 |
| PUT | Redis | 1 | 62530 | 141,7 | 4,37 | 0,35 | 62807 | 171,0 |
| PUT | Redis | 2 | 41210 | 285,0 | 8,55 | 0,68 | 43226 | 451,7 |
| PUT | Redis | 4 | 3689 | 843,7 | 10,19 | 0,82 | 38951 | 8494,3 |
| PUT | Redis | 8 | 215 | 133,3 | 16,29 | 1,30 | 58945 | 44485,0 |

UltraKV casi eliminó migraciones del proceso servidor, pero sus context
switches siguen siendo altos y no monotónicos en C4/C8. Los hilos permanecieron
estables (`5->5` UltraKV, `13->13` Redis y `5->5` generador) y todos observaron
el cpuset `0-7`.

## Memoria

### GET completamente cargado

El RSS se muestreó fuera de la ventana medida después del reset y del prefill
verificado.

| Motor | Vacío MiB | Cargado MiB | Incremental MiB | Claves | B/clave | Overhead B/clave | Payload útil % |
|---|---:|---:|---:|---:|---:|---:|---:|
| UltraKV HOT | 8,85 | 3081,03 | 3072,18 | 10000000 | 322,14 | 66,14 | 79,47 |
| Redis | 33,18 | 3642,92 | 3609,73 | 10000000 | 378,51 | 122,51 | 67,63 |

UltraKV ahorró `56,37 B/clave` (`14,89%`) y 537,55 MiB de RSS incremental.
Su RSS cargado fue 561,89 MiB menor. La meta `<=330 B/clave` queda confirmada
con 10 millones de claves.

### PUT iniciado vacío

| Motor | C | RSS vacío MiB | RSS medio MiB | RSS máx. MiB | PUT medios por repetición |
|---|---:|---:|---:|---:|---:|
| UltraKV HOT | 1 | 20,52 | 1021,54 | 1423,75 | 2832361 |
| UltraKV HOT | 2 | 20,52 | 1013,25 | 1619,76 | 4702694 |
| UltraKV HOT | 4 | 20,52 | 894,43 | 1435,04 | 4564032 |
| UltraKV HOT | 8 | 20,52 | 1268,51 | 2021,76 | 7801984 |
| Redis | 1 | 47,84 | 329,37 | 504,31 | 1266715 |
| Redis | 2 | 47,84 | 506,76 | 748,98 | 2001070 |
| Redis | 4 | 47,84 | 490,57 | 818,60 | 2149349 |
| Redis | 8 | 47,84 | 582,07 | 942,29 | 2466512 |

PUT comienza vacío y cada motor escribe cantidades distintas antes de que el
allocator pueda retener páginas. Por ello esta tabla describe presión
transitoria, no bytes por clave comparables. La medición canónica de memoria es
GET completamente cargado.

## I/O, almacenamiento y PMU

Las campañas compararon motores RAM sin persistencia:

- IOPS del proceso: `0`;
- bytes de proceso leídos/escritos: `0/0`;
- lecturas/escrituras de disco del motor: `0/0`;
- cola, WAL, sync durable, compacción y segmentos: `0`;
- write amplification: `0`;
- fallos de transporte, almacenamiento y operaciones: `0`.

Los contadores internos de hits de UltraKV estaban desactivados y aparecen en
cero. No significan una tasa de hit de 0%: GET validó cada valor byte por byte.

Las 48 ejecuciones generaron 96 registros PMU, uno para motor y otro para
generador, todos con estado `disabled` porque
`ULTRA_KV_BENCH_PERF_MODE=off`.

| Métrica PMU | Motor | Generador |
|---|---|---|
| Ciclos | n/a | n/a |
| Instrucciones | n/a | n/a |
| Ciclos/instrucciones por operación | n/a | n/a |
| IPC | n/a | n/a |
| Branches y branch misses | n/a | n/a |
| Referencias y misses L1D/L2/LLC | n/a | n/a |
| Porcentaje mínimo de ejecución PMU | n/a | n/a |

Una campaña de cierre para completar estas columnas debe usar
`ULTRA_KV_BENCH_PERF_MODE=required`, permisos PMU válidos y eventos compatibles
con el CPU. El modo `required` falla en lugar de producir evidencia parcial.

## Balance técnico

### Fortalezas observadas

- liderazgo de throughput en GET y PUT para todas las concurrencias;
- p50, p90 y p99.9 inferiores a Redis en los ocho puntos, con la excepción de
  p95/p99 en GET C1 ya documentada;
- CV menor a 1% en GET C4/C8 y PUT C4/C8;
- cero operaciones fallidas y verificación completa fuera de medición;
- memoria GET de `322,14 B/clave`, 14,89% menor que Redis;
- throughput C8 cercano a 780.000 ops/s tanto en GET como en PUT;
- mejor eficiencia por core de servidor en C1-C4;
- mejor eficiencia total, incluyendo el generador, incluso en C8.

### Puntos pendientes

1. **Cola extrema PUT:** 19 lotes presentaron pausas entre 106,893 y 144,486
   ms; C1 además tuvo un máximo de 83,839 ms. Deben correlacionarse con
   allocator, rehash, page faults y scheduler.
2. **Context switches:** UltraKV continúa muy por encima de Redis en C4/C8.
   Debe repetirse con CPU aislada y afinidad controlada antes de atribuirlo sólo
   al runtime.
3. **Eficiencia C8 del servidor:** Redis conserva 17,31% de ventaja en GET y
   7,00% en PUT. UltraKV compensa en eficiencia total y throughput absoluto.
4. **Variación GET C1/C2:** CV de 12,88% y 7,78%; requiere más duración o
   repeticiones para una estimación de baja concurrencia más estable.
5. **PMU ausente:** sin ciclos, IPC y misses no puede atribuirse todavía la
   diferencia de eficiencia a ejecución, caché o ramas.
6. **Shared-Nothing pendiente:** estos reportes no contienen ese motor.

## Limitaciones

- Cliente y servidores compartieron host. Una topología de tres VMs añadirá
  RTT, red virtual y posibles límites de ENA, CPU credits o placement.
- Los datasets caben en RAM; no se probaron swap, eviction ni operación
  out-of-core.
- Los motores fueron volátiles. No compare estas cifras con PERSISTENT o Redis
  AOF como si ofrecieran el mismo límite de ACK.
- Native v2/Wincode y RESP tienen costes de protocolo distintos. Los resultados
  son end-to-end, no una comparación aislada de DashMap contra la tabla Redis.
- Tres repeticiones detectan variación básica, pero no sustituyen un soak largo.
- El RSS post-reset de Redis puede incluir páginas retenidas. Los bytes por
  clave usan la diferencia entre RSS cargado y vacío.
- Las cifras sólo aplican al hardware, versiones, dataset, payload, pipeline,
  duración y configuración registrados.

## Trazabilidad

Los JSON crudos permanecen en `reports/`, directorio ignorado por Git porque
contiene rutas y metadatos locales. Este documento conserva los identificadores
y hashes de los dos reportes vigentes.

| Motores | Escenario | Dataset/pipeline | ID | SHA-256 de `report.json` |
|---|---|---|---:|---|
| UltraKV HOT + Redis | GET | 10M / 16 | 1785653935164 | `2b8430b79d899acaade4c218a2ce2468d661dc38cd7ffa3d41db925a26877bfe` |
| UltraKV HOT + Redis | PUT | 10M / 16 | 1785656133791 | `5aeab563c98858716233529b731d91e138d35320cb419d09017c5067e3bfe193` |

## Reproducción

GET:

```bash
cargo run --release -- benchmark \
  --engines ultrakv_ram,redis_memory \
  --scenarios get \
  --dataset 10000000 \
  --value-size 256 \
  --concurrency 1,2,4,8 \
  --pipeline-depth 16 \
  --warmup-secs 5 \
  --duration-secs 10 \
  --repeats 3 \
  --redis-pid "$(docker inspect -f '{{.State.Pid}}' \
    "$(docker compose -f docker-compose.benchmark.yml ps -q redis)")" \
  --output reports/ultrakv_hot_shared_nothing_vs_redis_dataset_10000000_get_v2
```

PUT:

```bash
cargo run --release -- benchmark \
  --engines ultrakv_ram,redis_memory \
  --scenarios put \
  --dataset 10000000 \
  --value-size 256 \
  --concurrency 1,2,4,8 \
  --pipeline-depth 16 \
  --warmup-secs 5 \
  --duration-secs 10 \
  --repeats 3 \
  --redis-pid "$(docker inspect -f '{{.State.Pid}}' \
    "$(docker compose -f docker-compose.benchmark.yml ps -q redis)")" \
  --output reports/ultrakv_hot_shared_nothing_vs_redis_dataset_10000000_put_v2
```

Los nombres de salida son históricos. La lista `--engines` y los JSON prueban
que Shared-Nothing no se ejecutó. `ULTRA_KV_BENCH_TARGETED_HOT=true` ya no es
necesario y se omite porque Native v2 es la única ruta HOT oficial.

Los parámetros canónicos están en [`.env.example`](.env.example) y la
metodología general en [`README.md`](README.md#benchmarks).
