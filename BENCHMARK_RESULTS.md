# UltraKV HOT frente a Redis

Resultados vigentes de las campañas RAM `GET` y `PUT` con 1.000.000 de claves,
valores de 256 bytes y pipeline depth 8. Ambas campañas compararon la ruta
targeted HOT de UltraKV con Redis Memory bajo el mismo perfil de carga.

> **Alcance:** estos resultados describen una ejecución local concreta del 1 de
> agosto de 2026. Comparan UltraKV Native v2/Wincode con servidores RESP y no
> constituyen una garantía universal de rendimiento. GET y PUT alternaron
> UltraKV y Redis con orden balanceado en el mismo host.
>
> **Estado:** GET y PUT miden el owner compacto, `mimalloc` v2 y el ajuste de
> shards. Valkey y Dragonfly no participaron en estas campañas actuales; sus
> resultados de ocho millones permanecen como evidencia histórica y no se
> mezclan con las tablas vigentes.

## Resumen ejecutivo

- UltraKV HOT obtuvo el mayor throughput medio en las cuatro concurrencias de
  ambos escenarios.
- En concurrencia 8 alcanzó `494.603 ops/s` en GET y `477.799 ops/s` en PUT:
  `2,93x` y `2,91x` el throughput de Redis, respectivamente.
- UltraKV mantuvo menor latencia media desde p50 hasta p99.99 en GET y desde
  p50 hasta p99.9 en PUT. En PUT p99.99 quedó por detrás de Redis en C1/C2 y
  ganó en C4/C8.
- PUT no registró operaciones mayores a 100 ms. El máximo aislado bajó de
  `114,047 ms` en el baseline histórico a `43,807 ms` en la campaña actual.
- UltraKV usó `322,73 B/clave` incrementales en GET: 11,08% menos que su A/B
  anterior de un millón de claves y 13,74% menos que Redis (`374,14 B/clave`).
  El objetivo `<=330 B/clave` quedó aprobado con 7,27 bytes de margen.
- La eficiencia por core del servidor no fue uniformemente superior. En GET C8
  UltraKV quedó 10,49% por debajo de Redis, equivalente a que Redis produjo
  11,72% más respecto a UltraKV. En PUT C8 Redis produjo 12,63% más. UltraKV
  conservó 12,19% más ops/core total en PUT C8.
- Las campañas actuales completaron `104.311.883` operaciones medidas sin
  fallos: `52.848.146` en GET y `51.463.737` en PUT.
- Los contadores PMU estuvieron desactivados. Ciclos, instrucciones, IPC,
  branches y fallos L1D/L2/LLC no fueron recogidos y se reportan como `n/a`, no
  como cero.

## Configuración de las campañas

| Parámetro | GET actual | PUT actual |
|---|---|---|
| Fecha local | 2026-08-01 | 2026-08-01 |
| Esquema del reporte | 11 | 11 |
| Motores | UltraKV HOT, Redis | UltraKV HOT, Redis |
| Dataset | 1.000.000 de claves | 1.000.000 de claves |
| Valor | 256 bytes | 256 bytes |
| Payload bruto máximo | 256.000.000 bytes | 256.000.000 bytes |
| Concurrencias | 1, 2, 4 y 8 | 1, 2, 4 y 8 |
| Pipeline depth | 8 | 8 |
| Repeticiones | 3 por punto | 3 por punto |
| Warm-up | 5 segundos | 5 segundos |
| Medición | 10 segundos | 10 segundos |
| Duración total de campaña | 355 segundos | 1.520 segundos |
| Prefill/verificación | 32 conexiones, fuera de medición | PUT inicia vacío; verificación fuera de medición |
| Orden de casos | balanced | balanced |
| Dataset preparado | reutilizado y verificado | escrituras verificadas, eliminadas y verificadas ausentes |
| Observabilidad | desactivada | desactivada |
| Contadores de hardware | `off` | `off` |
| Asignador UltraKV | mimalloc v2 | mimalloc v2 |
| Memoria máxima externa | configuración local vigente | configuración local vigente |

### Máquina

| Componente | Valor |
|---|---|
| CPU | Intel Core i5-8300H a 2,30 GHz |
| Núcleos físicos | 4 |
| CPUs lógicos | 8, con SMT |
| RAM visible | 15,46 GiB |
| Sistema operativo | Ubuntu 24.04.4 LTS |
| Kernel | 6.17.0-40-generic |

El generador y el servidor compartieron el mismo host y sus ocho CPUs lógicos.
Por tanto, los resultados incluyen competencia local por CPU, scheduler y red
loopback.

### Versiones y protocolos

| Proveedor | Versión | Protocolo medido |
|---|---|---|
| UltraKV HOT | 0.1.0 | UltraKV Native v2/Wincode, ruta targeted HOT |
| Redis Memory | 8.8.0 | RESP |

## Cómo leer las tablas

- `R1`, `R2` y `R3` son resultados individuales de 10 segundos.
- `Media` es la media aritmética de las tres repeticiones.
- `CV` es la desviación estándar poblacional dividida por la media de ops/s.
- Los percentiles son la media de las tres repeticiones y están expresados en
  microsegundos.
- `Máx.` es el máximo absoluto visto entre las tres repeticiones, no una media.
- Con pipeline 8, cada latencia representa el RTT completo del lote atribuido a
  cada una de sus ocho operaciones. No es el RTT aislado de una solicitud.
- `CPU host` es el porcentaje del host completo. `Cores` es su equivalente en
  CPUs lógicos consumidos.
- `Ops/core motor` usa sólo CPU del proceso servidor. `Ops/core total` incluye
  servidor y generador.
- `Ctx/M` son cambios de contexto del servidor por millón de operaciones.
- Las métricas de preparación, warm-up, verificación y restauración no forman
  parte del throughput ni de la latencia reportados.

## Throughput y corrección

### GET

| Motor | C | R1 ops/s | R2 ops/s | R3 ops/s | Media ops/s | CV % | Ops exitosas | Fallos |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| UltraKV HOT | 1 | 159218 | 170640 | 167629 | 165829 | 2,91 | 4975192 | 0 |
| UltraKV HOT | 2 | 303021 | 291444 | 304976 | 299814 | 1,99 | 8994984 | 0 |
| UltraKV HOT | 4 | 284024 | 280429 | 276483 | 280312 | 1,10 | 8410074 | 0 |
| UltraKV HOT | 8 | 491669 | 497230 | 494909 | 494603 | 0,46 | 14840904 | 0 |
| Redis | 1 | 61291 | 84104 | 67879 | 71091 | 13,48 | 2132840 | 0 |
| Redis | 2 | 134663 | 132078 | 134273 | 133671 | 0,85 | 4010712 | 0 |
| Redis | 4 | 135897 | 153509 | 153037 | 147481 | 5,56 | 4425160 | 0 |
| Redis | 8 | 169164 | 167777 | 168678 | 168540 | 0,34 | 5058280 | 0 |

GET actual completó `52.848.146` operaciones correctas. Valkey y Dragonfly no
se incluyen porque sus resultados disponibles usan 8.000.000 de claves.

### PUT

| Motor | C | R1 ops/s | R2 ops/s | R3 ops/s | Media ops/s | CV % | Ops exitosas | Fallos |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| UltraKV HOT | 1 | 176065 | 183956 | 174493 | 178171 | 2,32 | 5345400 | 0 |
| UltraKV HOT | 2 | 297776 | 293692 | 238736 | 276734 | 9,73 | 8302624 | 0 |
| UltraKV HOT | 4 | 275352 | 273838 | 277229 | 275473 | 0,50 | 8270120 | 0 |
| UltraKV HOT | 8 | 476255 | 482208 | 474935 | 477799 | 0,66 | 14354113 | 0 |
| Redis | 1 | 77079 | 80220 | 75952 | 77750 | 2,32 | 2332656 | 0 |
| Redis | 2 | 124797 | 105453 | 126810 | 119020 | 8,09 | 3571040 | 0 |
| Redis | 4 | 145328 | 148483 | 142902 | 145571 | 1,57 | 4367920 | 0 |
| Redis | 8 | 165807 | 161183 | 164755 | 163915 | 1,21 | 4919864 | 0 |

PUT actual completó `51.463.737` operaciones correctas. La variación de C2
fue elevada en ambos motores; C4 y C8 de UltraKV fueron estables, con CV de
0,50% y 0,66%.

### Ventaja de throughput de UltraKV

| Escenario | C | Frente a Redis |
|---|---:|---:|
| GET | 1 | 2,33x (+133,26%) |
| GET | 2 | 2,24x (+124,29%) |
| GET | 4 | 1,90x (+90,07%) |
| GET | 8 | 2,93x (+193,46%) |
| PUT | 1 | 2,29x (+129,16%) |
| PUT | 2 | 2,33x (+132,51%) |
| PUT | 4 | 1,89x (+89,24%) |
| PUT | 8 | 2,91x (+191,49%) |

### Regresión GET frente al A/B anterior

La referencia inmediata es la campaña `1785622741415`, con el mismo dataset,
payload, pipeline, concurrencias y duración, antes de `mimalloc` v2 y del ajuste
de shards.

| C | Throughput | p99 us anterior/actual | p99.9 anterior/actual | p99.99 anterior/actual | Máx. us anterior/actual | Ctx/M anterior/actual |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | +2,31% | 83,0/83,0 | 111,3/109,7 | 170,0/159,0 | 1401/2061 | 125036/125035 |
| 2 | -1,27% | 89,3/90,0 | 151,3/155,7 | 208,7/210,7 | 1191/701 | 2432/1998 |
| 4 | +2,30% | 212,3/207,7 | 248,7/245,7 | 417,0/495,3 | 2655/1932 | 87923/87883 |
| 8 | -0,30% | 261,0/259,0 | 380,0/368,0 | 641,7/738,3 | 3967/2255 | 37301/37084 |

El throughput se mantuvo dentro de +/-2,31% y p99 se mantuvo o mejoró salvo
0,7 us en C2. p99.99 aumentó en C4/C8, pero p99.9 y el máximo absoluto
mejoraron; por ello la cola extrema sigue siendo una métrica de vigilancia.

## Latencia completa

### GET

| Motor | C | p50 us | p90 us | p95 us | p99 us | p99.9 us | p99.99 us | Máx. us | >100 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| UltraKV HOT | 1 | 43,3 | 62,0 | 73,0 | 83,0 | 109,7 | 159,0 | 2061 | 0 |
| UltraKV HOT | 2 | 48,7 | 70,0 | 75,3 | 90,0 | 155,7 | 210,7 | 701 | 0 |
| UltraKV HOT | 4 | 100,3 | 166,0 | 181,0 | 207,7 | 245,7 | 495,3 | 1932 | 0 |
| UltraKV HOT | 8 | 117,3 | 172,0 | 203,3 | 259,0 | 368,0 | 738,3 | 2255 | 0 |
| Redis | 1 | 91,7 | 125,7 | 280,0 | 511,3 | 596,0 | 764,7 | 1197 | 0 |
| Redis | 2 | 112,7 | 151,3 | 165,3 | 201,7 | 269,0 | 358,0 | 1604 | 0 |
| Redis | 4 | 199,3 | 285,0 | 399,3 | 509,3 | 639,3 | 806,0 | 1842 | 0 |
| Redis | 8 | 374,3 | 481,0 | 514,3 | 585,7 | 709,3 | 982,3 | 2041 | 0 |

UltraKV redujo p99 frente a Redis en 83,77%, 55,37%, 59,23% y 55,78% para
C1, C2, C4 y C8, respectivamente. No se registraron slow operations; el máximo
global de UltraKV fue 2,255 ms.

### PUT

| Motor | C | p50 us | p90 us | p95 us | p99 us | p99.9 us | p99.99 us | Máx. us | >100 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| UltraKV HOT | 1 | 40,7 | 52,3 | 63,3 | 76,7 | 141,3 | 1304,7 | 43167 | 0 |
| UltraKV HOT | 2 | 49,0 | 91,0 | 104,0 | 144,3 | 239,7 | 1684,7 | 43807 | 0 |
| UltraKV HOT | 4 | 103,0 | 167,0 | 182,0 | 209,3 | 253,3 | 540,0 | 21519 | 0 |
| UltraKV HOT | 8 | 121,3 | 181,3 | 210,7 | 267,7 | 389,0 | 818,3 | 21951 | 0 |
| Redis | 1 | 96,7 | 123,3 | 135,7 | 179,0 | 263,0 | 1278,3 | 1431 | 0 |
| Redis | 2 | 121,7 | 171,3 | 273,3 | 352,7 | 501,0 | 1341,3 | 1494 | 0 |
| Redis | 4 | 208,3 | 284,7 | 309,3 | 361,7 | 533,7 | 1524,3 | 1674 | 0 |
| Redis | 8 | 384,3 | 487,3 | 520,7 | 607,0 | 1573,3 | 1817,7 | 2625 | 0 |

UltraKV redujo p99 frente a Redis en 57,17%, 59,08%, 42,13% y 55,90% para
C1, C2, C4 y C8. Ganó desde p50 hasta p99.9 en todos los puntos. En p99.99
quedó 2,06% y 25,60% por detrás de Redis en C1/C2, y ganó por 64,57% y 54,98%
en C4/C8. No hubo slow operations mayores a 100 ms; el máximo global de
UltraKV fue 43,807 ms. Persisten pausas aisladas que no aparecen en p99.

## CPU y eficiencia del servidor

### GET

| Motor | C | CPU host % | Cores | User/kernel % | Ops/core motor | Ops/core total | Ctx/M | RSS MiB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| UltraKV HOT | 1 | 7,62 | 0,61 | 47,95/52,05 | 272189 | 143768 | 125035 | 328,15 |
| UltraKV HOT | 2 | 12,37 | 0,99 | 54,58/45,42 | 303009 | 153576 | 1998 | 327,21 |
| UltraKV HOT | 4 | 21,42 | 1,71 | 51,85/48,15 | 163616 | 84467 | 87883 | 327,12 |
| UltraKV HOT | 8 | 43,72 | 3,50 | 51,94/48,06 | 141417 | 72439 | 37084 | 326,96 |
| Redis | 1 | 5,21 | 0,42 | 39,52/60,48 | 170355 | 89675 | 125021 | 382,01 |
| Redis | 2 | 9,41 | 0,75 | 41,20/58,80 | 177510 | 90144 | 71897 | 382,00 |
| Redis | 4 | 12,59 | 1,01 | 43,52/56,48 | 146393 | 81326 | 5065 | 382,02 |
| Redis | 8 | 13,33 | 1,07 | 43,60/56,40 | 157988 | 65142 | 368 | 382,05 |

### PUT

| Motor | C | CPU host % | Cores | User/kernel % | Ops/core motor | Ops/core total | Ctx/M | RSS MiB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| UltraKV HOT | 1 | 7,61 | 0,61 | 44,52/55,48 | 292660 | 154927 | 125080 | 676,29 |
| UltraKV HOT | 2 | 12,39 | 0,99 | 52,74/47,26 | 279140 | 143279 | 3636 | 592,48 |
| UltraKV HOT | 4 | 21,79 | 1,74 | 53,13/46,87 | 158023 | 82799 | 90403 | 451,65 |
| UltraKV HOT | 8 | 43,80 | 3,50 | 53,72/46,28 | 136349 | 71273 | 36382 | 350,56 |
| Redis | 1 | 5,18 | 0,41 | 48,41/51,59 | 187786 | 102745 | 125074 | 309,59 |
| Redis | 2 | 8,45 | 0,68 | 51,10/48,90 | 175956 | 87844 | 77234 | 284,93 |
| Redis | 4 | 12,02 | 0,96 | 56,73/43,27 | 151331 | 72547 | 19756 | 279,10 |
| Redis | 8 | 13,34 | 1,07 | 56,96/43,04 | 153575 | 63528 | 1003 | 378,84 |

`RSS MiB` en GET corresponde al promedio durante la medición del motor cargado
con un millón de claves. En PUT es el RSS máximo medio durante una ventana que
comenzó vacía y sólo contiene las claves alcanzadas durante esos 10 segundos;
por ello no es una comparación de bytes por clave equivalente a GET.

## Scheduler y generador de carga

Los valores `V/I` son promedios de cambios de contexto voluntarios e
involuntarios por repetición de 10 segundos. Las migraciones también son medias
por repetición.

### GET

| Motor | C | Ctx/M motor | V/I motor | Migr. motor | CPU gen % | Cores gen | Ctx/M gen | Migr. gen |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| UltraKV HOT | 1 | 125035 | 207242/116 | 0,3 | 6,80 | 0,54 | 125135 | 130,7 |
| UltraKV HOT | 2 | 1998 | 5890/113 | 0,0 | 12,04 | 0,96 | 26764 | 113,0 |
| UltraKV HOT | 4 | 87883 | 245900/463 | 1,3 | 20,07 | 1,61 | 88693 | 2640,7 |
| UltraKV HOT | 8 | 37084 | 182169/1283 | 3,0 | 41,63 | 3,33 | 44277 | 1725,7 |
| Redis | 1 | 125021 | 88859/23 | 133,3 | 4,68 | 0,37 | 125446 | 179,3 |
| Redis | 2 | 71897 | 96061/54 | 258,0 | 9,12 | 0,73 | 84248 | 549,0 |
| Redis | 4 | 5065 | 7226/205 | 932,0 | 10,11 | 0,81 | 66245 | 6760,0 |
| Redis | 8 | 368 | 289/331 | 127,0 | 19,01 | 1,52 | 108489 | 55041,3 |

### PUT

| Motor | C | Ctx/M motor | V/I motor | Migr. motor | CPU gen % | Cores gen | Ctx/M gen | Migr. gen |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| UltraKV HOT | 1 | 125080 | 222589/279 | 0,3 | 6,76 | 0,54 | 125130 | 167,7 |
| UltraKV HOT | 2 | 3636 | 9505/433 | 1,0 | 11,75 | 0,94 | 33765 | 112,3 |
| UltraKV HOT | 4 | 90403 | 247935/1285 | 0,7 | 19,80 | 1,58 | 91586 | 2759,7 |
| UltraKV HOT | 8 | 36382 | 172159/1915 | 5,7 | 39,99 | 3,20 | 49383 | 1915,3 |
| Redis | 1 | 125074 | 97203/48 | 162,7 | 4,28 | 0,34 | 125478 | 191,3 |
| Redis | 2 | 77234 | 91776/90 | 309,7 | 8,47 | 0,68 | 71971 | 490,7 |
| Redis | 4 | 19756 | 28613/163 | 2801,7 | 13,06 | 1,04 | 86562 | 21500,3 |
| Redis | 8 | 1003 | 1142/505 | 454,0 | 18,91 | 1,51 | 115078 | 74540,7 |

Los hilos permanecieron estables durante todas las mediciones: UltraKV `5->5`,
Redis `13->13` y generador `5->5`. Todos los procesos observaron el cpuset
`0-7`.

## Memoria

### Dataset GET actual completamente cargado

El RSS se muestreó fuera de la ventana medida como mediana de cinco muestras,
después del reset y después del prefill verificado.

| Motor | Vacío MiB | Cargado MiB | Incremental MiB | Claves | B/clave | Overhead B/clave | Payload útil % |
|---|---:|---:|---:|---:|---:|---:|---:|
| UltraKV HOT | 20,81 | 328,59 | 307,78 | 1000000 | 322,73 | 66,73 | 79,32 |
| Redis | 25,22 | 382,02 | 356,80 | 1000000 | 374,14 | 118,14 | 68,42 |

El valor tiene 256 bytes. `Overhead B/clave` es la diferencia entre los bytes
incrementales observados y ese payload; incluye clave, índices, tablas,
allocator y demás memoria residente atribuible al dataset.

UltraKV redujo `40,21 B/clave` (`11,08%`) frente a su campaña inmediatamente
anterior de un millón de claves (`362,95 B/clave`). Frente a Redis ahorró
`51,40 B/clave` (`13,74%`) y 53,43 MiB de RSS cargado. Esta aprobación no se
extrapola todavía al dataset histórico de ocho millones.

### PUT iniciado vacío

| Motor | C | RSS inicial MiB | RSS medio MiB | RSS máx. medio MiB | Writes medios por repetición |
|---|---:|---:|---:|---:|---:|
| UltraKV HOT | 1 | 21,09 | 532,22 | 676,29 | 1781800 |
| UltraKV HOT | 2 | 21,09 | 496,94 | 592,48 | 2767541 |
| UltraKV HOT | 4 | 21,09 | 386,42 | 451,65 | 2756707 |
| UltraKV HOT | 8 | 21,09 | 322,25 | 350,56 | 4784704 |
| Redis | 1 | 25,27 | 205,81 | 309,59 | 777552 |
| Redis | 2 | 25,27 | 207,90 | 284,93 | 1190347 |
| Redis | 4 | 25,27 | 218,73 | 279,10 | 1455973 |
| Redis | 8 | 25,27 | 324,63 | 378,84 | 1639955 |

Cada repetición PUT se verificó, eliminó y comprobó como ausente antes del caso
siguiente. El espacio de claves fue de un millón y recibió actualizaciones
repetidas. Por tanto, estos valores representan actividad transitoria y páginas
retenidas por el allocator, no una medición comparable de bytes por clave. La
medición canónica de memoria continúa siendo el dataset GET completamente
cargado: `322,73 B/clave` para UltraKV y `374,14 B/clave` para Redis.

## I/O y contadores internos

Las dos campañas compararon motores de memoria sin persistencia. En los dos
reportes vigentes de las tablas actuales:

- IOPS de proceso: `0`;
- bytes leídos y escritos por el proceso monitorizado: `0/0`;
- lecturas y escrituras de disco del motor: `0/0`;
- bytes de almacenamiento del motor: `0/0`;
- profundidad máxima de cola de disco: `0`;
- flushes WAL, sync durable, compactaciones y segmentos: `0`;
- write amplification: `0`;
- fallos de WAL, compactación, eviction y promoción: `0`.

Los contadores internos de hit/miss no estaban habilitados y aparecen en cero.
No deben interpretarse como una tasa de hit de 0%. La corrección funcional de
GET sí fue validada leyendo y comparando byte por byte cada clave preparada y
cada operación medida. Cada PUT reconocido también se verificó fuera de la
ventana medida y cualquier fallo habría abortado el caso.

## Contadores de hardware

Se generaron registros de estado para motor y generador en las 48 repeticiones
vigentes, pero todos quedaron con estado `disabled` porque ambas campañas
usaron `ULTRA_KV_BENCH_PERF_MODE=off`.

| Métrica PMU | Motor | Generador |
|---|---|---|
| Ciclos | n/a | n/a |
| Instrucciones | n/a | n/a |
| Instrucciones por operación | n/a | n/a |
| Ciclos por operación | n/a | n/a |
| IPC | n/a | n/a |
| Branches y branch misses | n/a | n/a |
| Referencias y misses L1D | n/a | n/a |
| Referencias y misses L2 | n/a | n/a |
| Referencias y misses LLC/L3 | n/a | n/a |
| Porcentaje mínimo de ejecución PMU | n/a | n/a |

Una campaña de cierre que quiera completar estas columnas debe ejecutarse con
`ULTRA_KV_BENCH_PERF_MODE=required`, permisos PMU válidos y eventos compatibles
con el CPU. `required` falla en vez de producir evidencia parcial.

## Balance técnico

### Fortalezas observadas de UltraKV HOT

- liderazgo de throughput en GET y PUT para C1, C2, C4 y C8;
- p50 a p99.99 inferiores a Redis en GET y p50 a p99.9 inferiores en PUT;
- estabilidad especialmente alta en GET C4/C8 y PUT C4/C8;
- cero operaciones fallidas y verificación byte por byte completa;
- objetivo de memoria GET aprobado con `322,73 B/clave`, 13,74% menos que Redis;
- escalado de throughput de `165.829` a `494.603 ops/s` en GET actual y de
  `178.171` a `477.799 ops/s` en PUT actual entre C1 y C8;
- eliminación de las operaciones PUT mayores a 100 ms observadas en el
  baseline histórico.

### Puntos pendientes

1. **Escala de memoria:** el objetivo se aprobó con un millón de claves, pero
   falta confirmarlo con el perfil de ocho millones.
2. **Eficiencia C8:** UltraKV queda 10,49% por debajo de Redis en ops/core de
   servidor GET, es decir, Redis obtiene 11,72% más respecto a UltraKV. En PUT
   Redis obtiene 12,63% más, aunque UltraKV conserva 12,19% más ops/core total
   y 2,91x el throughput.
3. **Scheduler:** HOT muestra cambios de contexto elevados y no monotónicos en
   C4/C8. Debe aislarse CPU y repetirse con afinidad controlada.
4. **Cola extrema PUT:** p99.99 pierde frente a Redis en C1/C2 y el máximo
   aislado llega a 43,807 ms. Debe correlacionarse con allocator, rehash, locks,
   scheduler y page faults, aunque ya no haya muestras sobre 100 ms.
5. **PMU ausente:** sin ciclos, IPC y misses no se puede atribuir todavía la
   diferencia de eficiencia a ejecución, caché o ramas.

## Limitaciones y uso correcto

- UltraKV usó Native v2/Wincode; los comparadores usaron RESP. El resultado es
  end-to-end y no aísla únicamente la estructura de datos.
- Cliente y servidores compartieron host. Una topología de tres VMs añadirá RTT,
  red virtual y posibles límites de ENA, CPU credits o placement.
- Los datasets caben en RAM; estas campañas no prueban swap, eviction ni operación
  out-of-core.
- Los motores ofrecen RAM volátil en estas comparaciones. No compare estos
  números con PERSISTENT o Redis AOF como si tuvieran el mismo límite de ACK.
- Valkey y Dragonfly no participaron en las campañas actuales de un millón de
  claves; sus resultados históricos de ocho millones no son comparables
  directamente con estas tablas.
- Tres repeticiones permiten detectar variación básica, pero no sustituyen un
  soak largo ni una caracterización estadística de cola extrema.
- El RSS de un proceso externo después de reset puede incluir páginas retenidas
  por su allocator. Los bytes por clave se calculan con RSS incremental.
- Los números sólo aplican al hardware, versiones, dataset, payload, pipeline,
  duración y configuración indicados.

## Trazabilidad de los reportes fuente

Los JSON crudos permanecen en `reports/`, directorio ignorado por Git porque
contiene rutas y metadatos locales. Este documento conserva los IDs de campaña
y SHA-256 de las fuentes para poder verificar una copia local.

| Motor | Escenario | Alcance | ID | SHA-256 del `report.json` |
|---|---|---|---:|---|
| UltraKV HOT + Redis | GET | Actual, 1M | 1785626761354 | `51f83e399b51b9da000e9a9a0075af0d2702154e6c464a41652261528dce9465` |
| UltraKV HOT + Redis | PUT | Actual, 1M | 1785628566305 | `5d5433b2186b4525a93fff6043effedf11964d4499b46c2979e96e62d88770a7` |
| UltraKV HOT + Redis | GET | A/B anterior, 1M | 1785622741415 | `fd03a89147d32cf38a14b9e3a6b003fffe6ec8741fc50bd2960d341f6d58665c` |

Los baselines de ocho millones permanecen archivados en los IDs GET
`1785588326978`, `1785589752758`, `1785591984956`, `1785594223457` y PUT
`1785588657813`, `1785590404804`, `1785592639156`, `1785594815293`. No se usan
en las tablas actuales.

## Reproducción

El GET actual se ejecutó con:

```bash
ULTRA_KV_BENCH_TARGETED_HOT=true \
  cargo run --release -- benchmark \
    --engines ultrakv_ram,redis_memory \
    --scenarios get \
    --dataset 1000000 \
    --value-size 256 \
    --concurrency 1,2,4,8 \
    --pipeline-depth 8 \
    --warmup-secs 5 \
    --duration-secs 10 \
    --repeats 3 \
    --redis-pid "$(docker inspect -f '{{.State.Pid}}' \
      "$(docker compose -f docker-compose.benchmark.yml ps -q redis)")" \
    --output reports/ultrakv_hot_vs_redis_dataset_1000000_get_v2
```

El PUT actual se ejecutó con:

```bash
ULTRA_KV_BENCH_TARGETED_HOT=true \
  cargo run --release -- benchmark \
    --engines ultrakv_ram,redis_memory \
    --scenarios put \
    --dataset 1000000 \
    --value-size 256 \
    --concurrency 1,2,4,8 \
    --pipeline-depth 8 \
    --warmup-secs 5 \
    --duration-secs 10 \
    --repeats 3 \
    --redis-pid "$(docker inspect -f '{{.State.Pid}}' \
      "$(docker compose -f docker-compose.benchmark.yml ps -q redis)")" \
    --output reports/ultrakv_hot_vs_redis_dataset_1000000_put_v2
```

Los parámetros canónicos se encuentran en [`.env.example`](.env.example) y la
metodología general está documentada en [`README.md`](README.md#benchmarks).
