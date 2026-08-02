# UltraKV HOT frente a Redis

Resultados vigentes de las campañas RAM `GET` y `PUT` con valores de 256 bytes
y pipeline depth 8. GET usa 10.000.000 de claves; PUT conserva la campaña
vigente de 1.000.000. Ambas compararon la ruta targeted HOT de UltraKV con
Redis Memory bajo el mismo perfil de carga por escenario.

> **Alcance:** estos resultados describen una ejecución local concreta del 1 de
> agosto de 2026. Los reportes fuente llamaron `Native v2/Wincode` a la ruta
> que el 2 de agosto se consolidó como el único protocolo `Native v1/Wincode`.
> Los resultados preceden ese cambio de nombre y no constituyen una garantía
> universal de rendimiento. GET y PUT alternaron UltraKV y Redis con orden
> balanceado en el mismo host.
>
> **Estado:** GET y PUT miden el owner compacto, `mimalloc` v2 y el ajuste de
> shards. Aunque el directorio del GET de 10 millones contiene
> `shared_nothing` en su nombre, el `report.json` registra exclusivamente
> `UltraKvRam` y `RedisMemory`: Shared-Nothing, Valkey y Dragonfly no
> participaron y no se les atribuyen resultados en este documento.

## Resumen ejecutivo

- UltraKV HOT obtuvo el mayor throughput medio en las cuatro concurrencias de
  ambos escenarios.
- En concurrencia 8 alcanzó `501.939 ops/s` en GET y `477.799 ops/s` en PUT:
  `2,90x` y `2,91x` el throughput de Redis, respectivamente.
- UltraKV mantuvo menor latencia media desde p50 hasta p99.9 en GET y PUT. En
  GET p99.99 ganó en C1/C2/C8 y perdió en C4; en PUT quedó por detrás de Redis
  en C1/C2 y ganó en C4/C8.
- PUT no registró operaciones mayores a 100 ms. El máximo aislado bajó de
  `114,047 ms` en el baseline histórico a `43,807 ms` en la campaña actual.
- UltraKV usó `322,27 B/clave` incrementales con 10 millones de claves: 15,48%
  menos que Redis (`381,28 B/clave`). El objetivo `<=330 B/clave` quedó
  confirmado a escala con 7,73 bytes de margen.
- La eficiencia por core del servidor no fue uniformemente superior. En GET C8
  UltraKV quedó 10,36% por debajo de Redis, equivalente a que Redis produjo
  11,56% más respecto a UltraKV. Al incluir el generador, UltraKV conservó
  11,27% más ops/core total. En PUT C8 Redis produjo 12,63% más por core de
  servidor y UltraKV conservó 12,19% más ops/core total.
- Las campañas actuales completaron `122.393.629` operaciones medidas sin
  fallos: `70.929.892` en GET y `51.463.737` en PUT.
- Los contadores PMU estuvieron desactivados. Ciclos, instrucciones, IPC,
  branches y fallos L1D/L2/LLC no fueron recogidos y se reportan como `n/a`, no
  como cero.

## Configuración de las campañas

| Parámetro | GET actual | PUT actual |
|---|---|---|
| Fecha local | 2026-08-01 | 2026-08-01 |
| Esquema del reporte | 11 | 11 |
| Motores | UltraKV HOT, Redis | UltraKV HOT, Redis |
| Dataset | 10.000.000 de claves | 1.000.000 de claves |
| Valor | 256 bytes | 256 bytes |
| Payload bruto máximo | 2.560.000.000 bytes | 256.000.000 bytes |
| Concurrencias | 1, 2, 4 y 8 | 1, 2, 4 y 8 |
| Pipeline depth | 8 | 8 |
| Repeticiones | 4 por punto | 3 por punto |
| Casos medidos | 32 | 24 |
| Warm-up | 5 segundos | 5 segundos |
| Medición | 10 segundos | 10 segundos |
| Duración total de campaña | 1.072 segundos | 1.520 segundos |
| Prefill/verificación | 32 conexiones, fuera de medición | PUT inicia vacío; verificación fuera de medición |
| Orden de casos | balanced | balanced |
| Dataset preparado | reutilizado y verificado | escrituras verificadas, eliminadas y verificadas ausentes |
| Observabilidad | desactivada | desactivada |
| Contadores de hardware | `off` | `off` |
| Asignador UltraKV | mimalloc v2 | mimalloc v2 |
| Runtime workers | `auto` | `auto` |
| Afinidad workers del motor | `physical` | `physical` |
| Afinidad del generador | `none` | `none` |
| Global queue/event interval | `auto`/`auto` | no registrado |
| TCP busy poll | 0 us | no registrado |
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
| UltraKV HOT | 0.1.0 | UltraKV Native v1/Wincode (etiquetado v2 en los reportes fuente) |
| Redis Memory | 8.8.0 | RESP |

## Cómo leer las tablas

- GET contiene `R1` a `R4`; PUT contiene `R1` a `R3`. Cada resultado individual
  cubre 10 segundos medidos.
- `Media` es la media aritmética de las repeticiones del escenario.
- `CV` es la desviación estándar poblacional dividida por la media de ops/s.
- Los percentiles son la media de las repeticiones y están expresados en
  microsegundos.
- `Máx.` es el máximo absoluto visto entre las repeticiones, no una media.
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

| Motor | C | R1 ops/s | R2 ops/s | R3 ops/s | R4 ops/s | Media ops/s | CV % | Ops exitosas | Fallos |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| UltraKV HOT | 1 | 159751 | 164574 | 159690 | 160819 | 161208 | 1,24 | 6448624 | 0 |
| UltraKV HOT | 2 | 304421 | 269118 | 292512 | 294620 | 290167 | 4,47 | 11607697 | 0 |
| UltraKV HOT | 4 | 282469 | 281902 | 278106 | 284671 | 281787 | 0,84 | 11272568 | 0 |
| UltraKV HOT | 8 | 501921 | 500608 | 503840 | 501386 | 501939 | 0,24 | 20081499 | 0 |
| Redis | 1 | 81386 | 84082 | 82601 | 81670 | 82434 | 1,28 | 3297568 | 0 |
| Redis | 2 | 136164 | 107428 | 134412 | 132439 | 127611 | 9,19 | 5104936 | 0 |
| Redis | 4 | 155071 | 155081 | 152372 | 156748 | 154818 | 1,01 | 6194096 | 0 |
| Redis | 8 | 173290 | 172378 | 172285 | 174087 | 173010 | 0,43 | 6922904 | 0 |

GET actual completó `70.929.892` operaciones correctas. Shared-Nothing no se
incluye porque no aparece en la configuración ni en las ejecuciones del reporte.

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
| GET | 1 | 1,96x (+95,56%) |
| GET | 2 | 2,27x (+127,38%) |
| GET | 4 | 1,82x (+82,01%) |
| GET | 8 | 2,90x (+190,12%) |
| PUT | 1 | 2,29x (+129,16%) |
| PUT | 2 | 2,33x (+132,51%) |
| PUT | 4 | 1,89x (+89,24%) |
| PUT | 8 | 2,91x (+191,49%) |

### Escala GET de 1M a 10M

La referencia inmediata es la campaña compacta `1785626761354`. Mantiene
payload, pipeline, concurrencias y duración, pero usa un millón de claves y tres
repeticiones; la campaña actual usa diez millones y cuatro repeticiones.

| C | Throughput 1M/10M | Variación | p99 us 1M/10M | p99.9 1M/10M | p99.99 1M/10M | Máx. us 1M/10M | Ctx/M 1M/10M |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 165829/161208 | -2,79% | 83,0/80,3 | 109,7/109,3 | 159,0/168,8 | 2061/1831 | 125035/125038 |
| 2 | 299814/290167 | -3,22% | 90,0/130,8 | 155,7/197,3 | 210,7/295,5 | 701/2185 | 1998/2687 |
| 4 | 280312/281787 | +0,53% | 207,7/207,8 | 245,7/249,8 | 495,3/713,3 | 1932/6123 | 87883/87452 |
| 8 | 494603/501939 | +1,48% | 259,0/256,0 | 368,0/355,5 | 738,3/635,3 | 2255/3091 | 37084/38500 |

El throughput se mantuvo dentro de -3,22%/+1,48% al multiplicar el dataset por
diez. C2 empeoró su cola y C4 registró un máximo mayor; C8 mejoró throughput,
p99, p99.9 y p99.99. La memoria por clave se mantuvo estable y se detalla abajo.

## Latencia completa

### GET

| Motor | C | p50 us | p90 us | p95 us | p99 us | p99.9 us | p99.99 us | Máx. us | >100 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| UltraKV HOT | 1 | 42,8 | 69,5 | 73,0 | 80,3 | 109,3 | 168,8 | 1831 | 0 |
| UltraKV HOT | 2 | 48,8 | 70,8 | 88,8 | 130,8 | 197,3 | 295,5 | 2185 | 0 |
| UltraKV HOT | 4 | 100,0 | 165,0 | 179,8 | 207,8 | 249,8 | 713,3 | 6123 | 0 |
| UltraKV HOT | 8 | 115,0 | 172,0 | 203,3 | 256,0 | 355,5 | 635,3 | 3091 | 0 |
| Redis | 1 | 91,0 | 119,3 | 128,5 | 157,0 | 269,0 | 395,3 | 1799 | 0 |
| Redis | 2 | 111,5 | 161,3 | 249,3 | 304,3 | 416,8 | 518,3 | 2925 | 0 |
| Redis | 4 | 198,0 | 265,0 | 288,5 | 333,5 | 411,5 | 537,0 | 2873 | 0 |
| Redis | 8 | 365,3 | 467,0 | 499,0 | 568,8 | 683,3 | 913,3 | 1775 | 0 |

UltraKV redujo p99 frente a Redis en 48,89%, 57,02%, 37,71% y 54,99% para
C1, C2, C4 y C8. Ganó p50-p99.9 en todos los puntos y p99.99 salvo C4. No se
registraron slow operations; el máximo global de UltraKV fue 6,123 ms.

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
| UltraKV HOT | 1 | 7,54 | 0,60 | 47,94/52,06 | 267374 | 139780 | 125038 | 3096,00 |
| UltraKV HOT | 2 | 12,35 | 0,99 | 54,73/45,27 | 293645 | 148282 | 2687 | 3092,98 |
| UltraKV HOT | 4 | 21,28 | 1,70 | 51,94/48,06 | 165554 | 84801 | 87452 | 3091,91 |
| UltraKV HOT | 8 | 43,16 | 3,45 | 52,27/47,73 | 145369 | 74170 | 38500 | 3091,32 |
| Redis | 1 | 5,35 | 0,43 | 38,78/61,22 | 192652 | 101917 | 125018 | 3648,19 |
| Redis | 2 | 9,52 | 0,76 | 40,93/59,07 | 167399 | 85609 | 70966 | 3648,18 |
| Redis | 4 | 12,60 | 1,01 | 44,01/55,99 | 153624 | 86014 | 5057 | 3648,20 |
| Redis | 8 | 13,34 | 1,07 | 43,17/56,83 | 162168 | 66660 | 381 | 3648,22 |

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
con diez millones de claves. En PUT es el RSS máximo medio durante una ventana
que comenzó vacía y sólo contiene las claves alcanzadas durante esos 10
segundos; por ello no es una comparación de bytes por clave equivalente a GET.

## Scheduler y generador de carga

Los valores `V/I` son promedios de cambios de contexto voluntarios e
involuntarios por repetición de 10 segundos. Las migraciones también son medias
por repetición.

### GET

| Motor | C | Ctx/M motor | V/I motor | Migr. motor | CPU gen % | Cores gen | Ctx/M gen | Migr. gen |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| UltraKV HOT | 1 | 125038 | 201371/210 | 0,5 | 6,88 | 0,55 | 125148 | 158,5 |
| UltraKV HOT | 2 | 2687 | 7660/114 | 1,5 | 12,11 | 0,97 | 20764 | 102,0 |
| UltraKV HOT | 4 | 87452 | 245922/543 | 1,8 | 20,26 | 1,62 | 88348 | 3113,0 |
| UltraKV HOT | 8 | 38500 | 192162/1123 | 4,8 | 41,43 | 3,31 | 44200 | 1649,0 |
| Redis | 1 | 125018 | 103034/30 | 141,3 | 4,76 | 0,38 | 125420 | 185,8 |
| Redis | 2 | 70966 | 90513/73 | 242,5 | 9,10 | 0,73 | 87223 | 564,8 |
| Redis | 4 | 5057 | 7613/219 | 933,3 | 9,90 | 0,79 | 66084 | 6951,0 |
| Redis | 8 | 381 | 303/357 | 133,5 | 19,11 | 1,53 | 108633 | 56867,0 |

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
| UltraKV HOT | 20,83 | 3094,22 | 3073,39 | 10000000 | 322,27 | 66,27 | 79,43 |
| Redis | 12,04 | 3648,21 | 3636,18 | 10000000 | 381,28 | 125,28 | 67,14 |

El valor tiene 256 bytes. `Overhead B/clave` es la diferencia entre los bytes
incrementales observados y ese payload; incluye clave, índices, tablas,
allocator y demás memoria residente atribuible al dataset.

UltraKV se mantuvo prácticamente igual frente a su campaña compacta de un
millón (`322,73 B/clave`): redujo otros `0,46 B/clave` al multiplicar el dataset
por diez. Frente a Redis ahorró `59,01 B/clave` (`15,48%`) y 562,79 MiB de RSS
incremental. La meta de `<=330 B/clave` queda confirmada a esta escala.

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
cargado: `322,27 B/clave` para UltraKV y `381,28 B/clave` para Redis.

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

Se generaron registros de estado para motor y generador en los 56 casos medidos
vigentes (32 GET y 24 PUT), pero todos quedaron con estado `disabled` porque
ambas campañas usaron `ULTRA_KV_BENCH_PERF_MODE=off`.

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
- p50 a p99.9 inferiores a Redis en GET y PUT;
- estabilidad especialmente alta en GET C4/C8 y PUT C4/C8;
- cero operaciones fallidas y verificación byte por byte completa;
- objetivo de memoria GET confirmado con 10 millones de claves:
  `322,27 B/clave`, 15,48% menos que Redis;
- escalado de throughput de `161.208` a `501.939 ops/s` en GET actual y de
  `178.171` a `477.799 ops/s` en PUT actual entre C1 y C8;
- eliminación de las operaciones PUT mayores a 100 ms observadas en el
  baseline histórico.

### Puntos pendientes

1. **Eficiencia C8:** UltraKV queda 10,36% por debajo de Redis en ops/core de
   servidor GET, es decir, Redis obtiene 11,56% más respecto a UltraKV. HOT
   conserva 11,27% más ops/core total y 2,90x el throughput. En PUT Redis
   obtiene 12,63% más por core del servidor, aunque UltraKV conserva 12,19%
   más ops/core total y 2,91x el throughput.
2. **Scheduler:** HOT muestra cambios de contexto elevados y no monotónicos en
   C4/C8. Debe aislarse CPU y repetirse con afinidad controlada.
3. **Cola extrema GET:** p99.99 pierde frente a Redis en C4 y el máximo global
   de HOT llega a 6,123 ms, aunque no hubo operaciones mayores a 100 ms.
4. **Cola extrema PUT:** p99.99 pierde frente a Redis en C1/C2 y el máximo
   aislado llega a 43,807 ms. Debe correlacionarse con allocator, rehash, locks,
   scheduler y page faults, aunque ya no haya muestras sobre 100 ms.
5. **PMU ausente:** sin ciclos, IPC y misses no se puede atribuir todavía la
   diferencia de eficiencia a ejecución, caché o ramas.
6. **Shared-Nothing pendiente:** esta campaña no contiene ese motor. Se requiere
   un reporte separado y válido antes de compararlo con HOT o Redis.

## Limitaciones y uso correcto

- UltraKV usó la implementación hoy denominada Native v1/Wincode; los reportes
  fuente aún la etiquetan v2 y los comparadores usaron RESP. El resultado es
  end-to-end y no aísla únicamente la estructura de datos.
- Cliente y servidores compartieron host. Una topología de tres VMs añadirá RTT,
  red virtual y posibles límites de ENA, CPU credits o placement.
- Los datasets caben en RAM; estas campañas no prueban swap, eviction ni operación
  out-of-core.
- Los motores ofrecen RAM volátil en estas comparaciones. No compare estos
  números con PERSISTENT o Redis AOF como si tuvieran el mismo límite de ACK.
- Shared-Nothing, Valkey y Dragonfly no participaron en las campañas vigentes;
  el nombre del directorio GET no sustituye la lista de motores del JSON.
- GET y PUT usan datasets distintos y no deben compararse entre sí como si
  midieran la misma ocupación de memoria.
- Cuatro repeticiones GET y tres PUT permiten detectar variación básica, pero
  no sustituyen un soak largo ni una caracterización de cola extrema.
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
| UltraKV HOT + Redis | GET | Actual, 10M | 1785635075644 | `1156104cef052113f487f75f60f71638636bfe19e346d6d25d83710a9d2093d7` |
| UltraKV HOT + Redis | PUT | Actual, 1M | 1785628566305 | `5d5433b2186b4525a93fff6043effedf11964d4499b46c2979e96e62d88770a7` |
| UltraKV HOT + Redis | GET | Compacto anterior, 1M | 1785626761354 | `51f83e399b51b9da000e9a9a0075af0d2702154e6c464a41652261528dce9465` |
| UltraKV HOT + Redis | GET | A/B precompacto, 1M | 1785622741415 | `fd03a89147d32cf38a14b9e3a6b003fffe6ec8741fc50bd2960d341f6d58665c` |

Los baselines de ocho millones permanecen archivados en los IDs GET
`1785588326978`, `1785589752758`, `1785591984956`, `1785594223457` y PUT
`1785588657813`, `1785590404804`, `1785592639156`, `1785594815293`. No se usan
en las tablas actuales.

## Reproducción

El GET actual se ejecutó con:

```bash
cargo run --release -- benchmark \
    --engines ultrakv_ram,redis_memory \
    --scenarios get \
    --dataset 10000000 \
    --value-size 256 \
    --concurrency 1,2,4,8 \
    --pipeline-depth 8 \
    --warmup-secs 5 \
    --duration-secs 10 \
    --repeats 4 \
    --redis-pid "$(docker inspect -f '{{.State.Pid}}' \
      "$(docker compose -f docker-compose.benchmark.yml ps -q redis)")" \
    --output reports/ultrakv_hot_shared_nothing_vs_redis_dataset_10000000_get_v2
```

El nombre de salida anterior es histórico y resulta engañoso: el argumento
`--engines` y el JSON prueban que Shared-Nothing no se ejecutó.

El PUT actual se ejecutó con:

```bash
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
