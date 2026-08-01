# UltraKV HOT frente a Redis, Valkey y Dragonfly

Resultados completos de la campaña RAM con 8.000.000 de claves, operaciones
`GET` y `PUT`, valores de 256 bytes y pipeline depth 8.

> **Alcance:** estos resultados describen una ejecución local concreta del 1 de
> agosto de 2026. Comparan UltraKV Native v2/Wincode con servidores RESP y no
> constituyen una garantía universal de rendimiento. Los cuatro proveedores se
> ejecutaron de forma secuencial y aislada, nunca simultáneamente.
>
> **Baseline histórico:** la implementación posterior del owner compacto de
> HOT todavía no ha sido medida con esta campaña. Hasta repetir exactamente el
> mismo perfil, `530,65 B/clave` continúa siendo el último resultado válido y
> no debe sustituirse por la estimación teórica del nuevo layout.

## Resumen ejecutivo

- UltraKV HOT obtuvo el mayor throughput medio en los ocho puntos comparados:
  cuatro concurrencias para GET y cuatro para PUT.
- En concurrencia 8 alcanzó `515.088 ops/s` en GET y `474.979 ops/s` en PUT.
- Frente al segundo proveedor en concurrencia 8, UltraKV entregó `2,99x` el
  throughput de Redis en GET y `2,96x` el de Valkey en PUT.
- UltraKV mantuvo menor latencia media desde p50 hasta p99.9 en todos los puntos.
- La cola extrema de PUT requiere atención: p99.99 llegó a `6.664 us` en C8 y
  el máximo observado fue `114.047 us`. Hubo 64 operaciones mayores a 100 ms,
  todas exitosas y todas en C8.
- UltraKV usó `530,65 B/clave` incrementales en el dataset GET: 40,66% más que
  Redis, 38,42% más que Valkey y 59,30% más que Dragonfly.
- La eficiencia por core del servidor no fue uniformemente superior. En GET C8
  Redis procesó 11,79% más operaciones por core de motor que UltraKV; en PUT C8
  Redis procesó 10,55% más.
- Se completaron `155.103.818` operaciones medidas sin fallos funcionales.
- Los contadores PMU estuvieron desactivados. Ciclos, instrucciones, IPC,
  branches y fallos L1D/L2/LLC no fueron recogidos y se reportan como `n/a`, no
  como cero.

## Configuración de la campaña

| Parámetro | Valor |
|---|---|
| Fecha local | 2026-08-01, 07:45 a 09:50 aproximadamente, UTC-05:00 |
| Esquema del reporte | 11 |
| Motores | UltraKV HOT, Redis, Valkey, Dragonfly |
| Escenarios | GET y PUT, ejecutados por separado |
| Dataset | 8.000.000 de claves |
| Valor | 256 bytes |
| Payload bruto del dataset | 2.048.000.000 bytes, antes de claves e índices |
| Concurrencias | 1, 2, 4 y 8 conexiones/tareas persistentes |
| Pipeline depth | 8 operaciones en vuelo por conexión |
| Máximo en vuelo | concurrencia x 8 |
| Repeticiones | 3 por punto |
| Warm-up | 5 segundos, una vez por motor y concurrencia |
| Medición | 10 segundos por repetición |
| Prefill/verificación | 32 conexiones, fuera de la ventana medida |
| Orden de casos | balanced |
| Afinidad | servidor y generador sin cpuset; CPUs observados `0-7` |
| Dataset preparado | reutilizado de forma segura y verificado |
| Observabilidad | métricas, logging, OTEL y profiling desactivados |
| Contadores de hardware | `ULTRA_KV_BENCH_PERF_MODE=off` |
| Asignador UltraKV | mimalloc |
| Comparadores externos | persistencia desactivada, política `noeviction` |
| Memoria máxima externa | 8 GiB |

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
| Valkey | 9.1.1 | RESP |
| Dragonfly | df-v1.38.0 | RESP |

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
| UltraKV HOT | 1 | 182749 | 182895 | 186890 | 184178 | 1,04 | 5525640 | 0 |
| UltraKV HOT | 2 | 299396 | 264699 | 309822 | 291306 | 6,62 | 8739616 | 0 |
| UltraKV HOT | 4 | 295077 | 291373 | 291431 | 292627 | 0,59 | 8779650 | 0 |
| UltraKV HOT | 8 | 511986 | 518534 | 514743 | 515088 | 0,52 | 15455944 | 0 |
| Redis | 1 | 80399 | 82739 | 81893 | 81677 | 1,18 | 2450432 | 0 |
| Redis | 2 | 135535 | 133398 | 133391 | 134108 | 0,75 | 4023696 | 0 |
| Redis | 4 | 154877 | 129031 | 125126 | 136345 | 9,68 | 4091040 | 0 |
| Redis | 8 | 171081 | 174130 | 171012 | 172075 | 0,85 | 5164544 | 0 |
| Valkey | 1 | 81008 | 81121 | 78837 | 80322 | 1,31 | 2409800 | 0 |
| Valkey | 2 | 134030 | 131685 | 133951 | 133222 | 0,82 | 3996992 | 0 |
| Valkey | 4 | 150297 | 147100 | 148291 | 148563 | 0,89 | 4457512 | 0 |
| Valkey | 8 | 165812 | 165510 | 164527 | 165283 | 0,33 | 4960512 | 0 |
| Dragonfly | 1 | 39240 | 38958 | 37552 | 38583 | 1,91 | 1157584 | 0 |
| Dragonfly | 2 | 51372 | 50945 | 50907 | 51075 | 0,41 | 1532472 | 0 |
| Dragonfly | 4 | 70390 | 70430 | 71283 | 70701 | 0,58 | 2121560 | 0 |
| Dragonfly | 8 | 90671 | 90937 | 91814 | 91141 | 0,54 | 2736088 | 0 |

### PUT

| Motor | C | R1 ops/s | R2 ops/s | R3 ops/s | Media ops/s | CV % | Ops exitosas | Fallos |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| UltraKV HOT | 1 | 183330 | 156236 | 169021 | 169529 | 6,53 | 5087240 | 0 |
| UltraKV HOT | 2 | 294068 | 270179 | 269764 | 278004 | 4,09 | 8340680 | 0 |
| UltraKV HOT | 4 | 282859 | 276211 | 274253 | 277775 | 1,33 | 8334040 | 0 |
| UltraKV HOT | 8 | 462610 | 484235 | 478092 | 474979 | 1,92 | 14252256 | 0 |
| Redis | 1 | 80975 | 80184 | 81817 | 80992 | 0,82 | 2429920 | 0 |
| Redis | 2 | 126220 | 110245 | 126713 | 121059 | 6,32 | 3632240 | 0 |
| Redis | 4 | 145051 | 147221 | 146508 | 146260 | 0,62 | 4388736 | 0 |
| Redis | 8 | 162144 | 163166 | 141894 | 155735 | 6,29 | 4674120 | 0 |
| Valkey | 1 | 78177 | 77597 | 77863 | 77879 | 0,30 | 2336544 | 0 |
| Valkey | 2 | 125900 | 121213 | 122663 | 123259 | 1,59 | 3698144 | 0 |
| Valkey | 4 | 143582 | 143780 | 144928 | 144097 | 0,41 | 4323824 | 0 |
| Valkey | 8 | 158948 | 160333 | 162514 | 160598 | 0,91 | 4820384 | 0 |
| Dragonfly | 1 | 44171 | 53884 | 52252 | 50102 | 8,48 | 1503176 | 0 |
| Dragonfly | 2 | 77740 | 77339 | 77105 | 77395 | 0,34 | 2322104 | 0 |
| Dragonfly | 4 | 100952 | 103782 | 103571 | 102768 | 1,25 | 3083832 | 0 |
| Dragonfly | 8 | 142298 | 142864 | 141971 | 142378 | 0,26 | 4273496 | 0 |

### Ventaja de throughput de UltraKV

| Escenario | C | Frente a Redis | Frente a Valkey | Frente a Dragonfly |
|---|---:|---:|---:|---:|
| GET | 1 | 2,25x (+125,50%) | 2,29x (+129,30%) | 4,77x (+377,35%) |
| GET | 2 | 2,17x (+117,22%) | 2,19x (+118,66%) | 5,70x (+470,35%) |
| GET | 4 | 2,15x (+114,62%) | 1,97x (+96,97%) | 4,14x (+313,89%) |
| GET | 8 | 2,99x (+199,34%) | 3,12x (+211,64%) | 5,65x (+465,16%) |
| PUT | 1 | 2,09x (+109,32%) | 2,18x (+117,68%) | 3,38x (+238,37%) |
| PUT | 2 | 2,30x (+129,64%) | 2,26x (+125,54%) | 3,59x (+259,20%) |
| PUT | 4 | 1,90x (+89,92%) | 1,93x (+92,77%) | 2,70x (+170,29%) |
| PUT | 8 | 3,05x (+204,99%) | 2,96x (+195,76%) | 3,34x (+233,60%) |

## Latencia completa

### GET

| Motor | C | p50 us | p90 us | p95 us | p99 us | p99.9 us | p99.99 us | Máx. us | >100 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| UltraKV HOT | 1 | 40 | 52 | 55 | 62 | 99 | 141 | 1662 | 0 |
| UltraKV HOT | 2 | 47 | 76 | 103 | 136 | 193 | 268 | 576 | 0 |
| UltraKV HOT | 4 | 95 | 159 | 171 | 194 | 224 | 277 | 2947 | 0 |
| UltraKV HOT | 8 | 114 | 161 | 189 | 236 | 295 | 406 | 1774 | 0 |
| Redis | 1 | 91 | 122 | 129 | 154 | 217 | 276 | 626 | 0 |
| Redis | 2 | 111 | 156 | 169 | 202 | 269 | 352 | 1220 | 0 |
| Redis | 4 | 201 | 369 | 536 | 703 | 879 | 1117 | 2981 | 0 |
| Redis | 8 | 367 | 470 | 502 | 572 | 686 | 914 | 1710 | 0 |
| Valkey | 1 | 94 | 125 | 135 | 163 | 228 | 299 | 926 | 0 |
| Valkey | 2 | 112 | 157 | 171 | 202 | 270 | 371 | 1693 | 0 |
| Valkey | 4 | 208 | 275 | 299 | 347 | 422 | 540 | 1771 | 0 |
| Valkey | 8 | 382 | 491 | 525 | 595 | 703 | 1070 | 1751 | 0 |
| Dragonfly | 1 | 199 | 249 | 269 | 316 | 418 | 1840 | 3905 | 0 |
| Dragonfly | 2 | 305 | 381 | 405 | 456 | 684 | 2388 | 3941 | 0 |
| Dragonfly | 4 | 440 | 552 | 594 | 695 | 1013 | 2776 | 6691 | 0 |
| Dragonfly | 8 | 674 | 920 | 1012 | 1230 | 1715 | 3134 | 4339 | 0 |

### PUT

| Motor | C | p50 us | p90 us | p95 us | p99 us | p99.9 us | p99.99 us | Máx. us | >100 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| UltraKV HOT | 1 | 41 | 59 | 73 | 82 | 130 | 199 | 74815 | 0 |
| UltraKV HOT | 2 | 48 | 77 | 106 | 150 | 225 | 2190 | 98175 | 0 |
| UltraKV HOT | 4 | 102 | 164 | 178 | 205 | 239 | 299 | 79103 | 0 |
| UltraKV HOT | 8 | 122 | 173 | 198 | 249 | 336 | 6664 | 114047 | 64 |
| Redis | 1 | 92 | 121 | 131 | 175 | 367 | 1280 | 1521 | 0 |
| Redis | 2 | 120 | 167 | 264 | 345 | 509 | 1506 | 2275 | 0 |
| Redis | 4 | 206 | 283 | 307 | 360 | 1387 | 1539 | 1690 | 0 |
| Redis | 8 | 387 | 536 | 703 | 868 | 1692 | 1903 | 2921 | 0 |
| Valkey | 1 | 96 | 129 | 138 | 167 | 238 | 425 | 1401 | 0 |
| Valkey | 2 | 123 | 168 | 184 | 232 | 390 | 1294 | 1577 | 0 |
| Valkey | 4 | 211 | 290 | 315 | 376 | 491 | 1522 | 1809 | 0 |
| Valkey | 8 | 391 | 504 | 544 | 646 | 849 | 1805 | 2605 | 0 |
| Dragonfly | 1 | 143 | 183 | 253 | 469 | 589 | 1700 | 3939 | 0 |
| Dragonfly | 2 | 197 | 248 | 267 | 312 | 480 | 2040 | 4187 | 0 |
| Dragonfly | 4 | 302 | 368 | 395 | 485 | 814 | 2914 | 4057 | 0 |
| Dragonfly | 8 | 434 | 559 | 613 | 752 | 1119 | 2782 | 3811 | 0 |

Los máximos de UltraKV PUT en C1, C2 y C4 fueron inferiores al umbral de slow
op de 100 ms, pero siguen mostrando pausas aisladas de 74,82 ms, 98,18 ms y
79,10 ms. En C8 las pausas cruzaron el umbral y fueron registradas en detalle.

### Slow operations de UltraKV PUT C8

| Repetición | Cantidad | Mínimo us | Media us | Máximo us | Resultado |
|---:|---:|---:|---:|---:|---|
| 1 | 8 | 104734 | 104734 | 104734 | Todas exitosas |
| 2 | 16 | 108808 | 110317 | 111825 | Todas exitosas |
| 3 | 40 | 100213 | 106577 | 113992 | Todas exitosas |
| **Total** | **64** | **100213** | - | **113992** | **0 fallos** |

El máximo `114047 us` de la tabla de percentiles y el máximo `113992 us` de
slow samples difieren porque el histograma registra todas las operaciones,
mientras la lista de muestras lentas es un canal de diagnóstico separado y
acotado.

## CPU y eficiencia del servidor

### GET

| Motor | C | CPU host % | Cores | User/kernel % | Ops/core motor | Ops/core total | Ctx/M | RSS MiB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| UltraKV HOT | 1 | 7,77 | 0,62 | 49,43/50,57 | 296466 | 159565 | 125085 | 4063,23 |
| UltraKV HOT | 2 | 12,42 | 0,99 | 55,20/44,80 | 293293 | 150000 | 1791 | 4062,64 |
| UltraKV HOT | 4 | 22,41 | 1,79 | 52,51/47,49 | 163195 | 84852 | 91000 | 4062,38 |
| UltraKV HOT | 8 | 44,66 | 3,57 | 53,84/46,16 | 144159 | 74339 | 36133 | 4064,20 |
| Redis | 1 | 5,51 | 0,44 | 38,34/61,66 | 185191 | 101087 | 124998 | 2899,71 |
| Redis | 2 | 9,51 | 0,76 | 40,23/59,77 | 176185 | 89994 | 71896 | 2899,69 |
| Redis | 4 | 12,58 | 1,01 | 44,52/55,48 | 135484 | 74555 | 5278 | 2899,71 |
| Redis | 8 | 13,35 | 1,07 | 44,22/55,78 | 161148 | 66959 | 302 | 2899,74 |
| Valkey | 1 | 5,53 | 0,44 | 40,43/59,57 | 181531 | 98734 | 125006 | 2936,47 |
| Valkey | 2 | 9,56 | 0,77 | 41,98/58,02 | 174148 | 89423 | 70410 | 2936,46 |
| Valkey | 4 | 12,63 | 1,01 | 47,04/52,96 | 147039 | 86557 | 3460 | 2936,47 |
| Valkey | 8 | 13,31 | 1,07 | 47,16/52,84 | 155188 | 65595 | 300 | 2936,50 |
| Dragonfly | 1 | 11,90 | 0,95 | 44,62/55,38 | 40538 | 28068 | 574332 | 2565,95 |
| Dragonfly | 2 | 18,93 | 1,51 | 44,21/55,79 | 33735 | 23742 | 430242 | 2564,45 |
| Dragonfly | 4 | 30,42 | 2,43 | 42,78/57,22 | 29048 | 20350 | 287861 | 2565,81 |
| Dragonfly | 8 | 37,11 | 2,97 | 40,95/59,05 | 30701 | 21371 | 155112 | 2565,40 |

### PUT

| Motor | C | CPU host % | Cores | User/kernel % | Ops/core motor | Ops/core total | Ctx/M | RSS MiB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| UltraKV HOT | 1 | 7,81 | 0,62 | 45,56/54,44 | 271492 | 145948 | 125050 | 1346,02 |
| UltraKV HOT | 2 | 12,43 | 0,99 | 49,53/50,47 | 279461 | 146332 | 2298 | 1454,95 |
| UltraKV HOT | 4 | 22,73 | 1,82 | 49,89/50,11 | 152777 | 82073 | 91171 | 1326,28 |
| UltraKV HOT | 8 | 45,00 | 3,60 | 50,74/49,26 | 131946 | 70271 | 32599 | 2332,43 |
| Redis | 1 | 5,05 | 0,40 | 47,97/52,03 | 200350 | 106475 | 125057 | 318,48 |
| Redis | 2 | 8,57 | 0,69 | 50,57/49,43 | 176623 | 88668 | 76575 | 485,03 |
| Redis | 4 | 12,10 | 0,97 | 57,58/42,42 | 151056 | 73311 | 18710 | 559,28 |
| Redis | 8 | 13,35 | 1,07 | 57,37/42,63 | 145868 | 61198 | 891 | 591,15 |
| Valkey | 1 | 5,07 | 0,41 | 47,82/52,18 | 192081 | 102052 | 125072 | 291,77 |
| Valkey | 2 | 8,82 | 0,71 | 50,85/49,15 | 174642 | 89175 | 76439 | 458,28 |
| Valkey | 4 | 12,15 | 0,97 | 58,36/41,64 | 148271 | 73346 | 17789 | 530,39 |
| Valkey | 8 | 13,35 | 1,07 | 59,35/40,65 | 150402 | 64020 | 772 | 589,85 |
| Dragonfly | 1 | 11,23 | 0,90 | 62,91/37,09 | 55687 | 42546 | 571614 | 180,52 |
| Dragonfly | 2 | 17,84 | 1,43 | 64,23/35,77 | 54249 | 40011 | 415990 | 252,23 |
| Dragonfly | 4 | 24,67 | 1,97 | 65,23/34,77 | 52066 | 35139 | 247939 | 349,12 |
| Dragonfly | 8 | 31,09 | 2,49 | 67,44/32,56 | 57244 | 37290 | 135129 | 451,14 |

`RSS MiB` en GET corresponde al motor cargado con 8 millones de claves. En PUT
es el RSS máximo medio durante una ventana que comenzó vacía y sólo contiene
las claves alcanzadas durante esos 10 segundos; por ello no es una comparación
de bytes por clave equivalente a GET.

## Scheduler y generador de carga

Los valores `V/I` son promedios de cambios de contexto voluntarios e
involuntarios por repetición de 10 segundos. Las migraciones también son medias
por repetición.

### GET

| Motor | C | Ctx/M motor | V/I motor | Migr. motor | CPU gen % | Cores gen | Ctx/M gen | Migr. gen |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| UltraKV HOT | 1 | 125085 | 230230/162 | 0 | 6,66 | 0,53 | 125112 | 48 |
| UltraKV HOT | 2 | 1791 | 5086/126 | 2 | 11,86 | 0,95 | 39877 | 57 |
| UltraKV HOT | 4 | 91000 | 266078/244 | 3 | 20,70 | 1,66 | 93648 | 887 |
| UltraKV HOT | 8 | 36133 | 185573/581 | 4 | 41,95 | 3,36 | 46567 | 671 |
| Redis | 1 | 124998 | 102083/16 | 113 | 4,59 | 0,37 | 125428 | 175 |
| Redis | 2 | 71896 | 96368/55 | 255 | 9,11 | 0,73 | 86883 | 500 |
| Redis | 4 | 5278 | 6945/199 | 885 | 10,34 | 0,83 | 66513 | 6465 |
| Redis | 8 | 302 | 269/252 | 122 | 18,78 | 1,50 | 108785 | 54834 |
| Valkey | 1 | 125006 | 100397/16 | 133 | 4,64 | 0,37 | 125452 | 206 |
| Valkey | 2 | 70410 | 93754/63 | 246 | 9,06 | 0,72 | 89903 | 526 |
| Valkey | 4 | 3460 | 4909/232 | 689 | 8,83 | 0,71 | 65242 | 5098 |
| Valkey | 8 | 300 | 235/262 | 96 | 18,18 | 1,45 | 109130 | 49334 |
| Dragonfly | 1 | 574332 | 221362/255 | 3 | 5,29 | 0,42 | 334163 | 182 |
| Dragonfly | 2 | 430242 | 219573/205 | 4 | 7,97 | 0,64 | 220759 | 9134 |
| Dragonfly | 4 | 287861 | 200723/2847 | 5 | 13,00 | 1,04 | 188305 | 47132 |
| Dragonfly | 8 | 155112 | 125371/16096 | 5 | 16,20 | 1,30 | 139015 | 45031 |

### PUT

| Motor | C | Ctx/M motor | V/I motor | Migr. motor | CPU gen % | Cores gen | Ctx/M gen | Migr. gen |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| UltraKV HOT | 1 | 125050 | 211984/70 | 1 | 6,71 | 0,54 | 125115 | 48 |
| UltraKV HOT | 2 | 2298 | 6242/134 | 1 | 11,31 | 0,91 | 52205 | 50 |
| UltraKV HOT | 4 | 91171 | 252979/327 | 2 | 19,58 | 1,57 | 93619 | 1166 |
| UltraKV HOT | 8 | 32599 | 154231/614 | 6 | 39,50 | 3,16 | 52789 | 781 |
| Redis | 1 | 125057 | 101278/15 | 164 | 4,46 | 0,36 | 125433 | 179 |
| Redis | 2 | 76575 | 92680/48 | 308 | 8,50 | 0,68 | 74934 | 483 |
| Redis | 4 | 18710 | 27251/123 | 2724 | 12,83 | 1,03 | 85699 | 21068 |
| Redis | 8 | 891 | 1048/332 | 426 | 18,48 | 1,48 | 115754 | 69607 |
| Valkey | 1 | 125072 | 97399/13 | 157 | 4,47 | 0,36 | 125432 | 171 |
| Valkey | 2 | 76439 | 94167/53 | 332 | 8,46 | 0,68 | 77120 | 533 |
| Valkey | 4 | 17789 | 25528/113 | 2589 | 12,41 | 0,99 | 85352 | 20083 |
| Valkey | 8 | 772 | 926/315 | 358 | 18,01 | 1,44 | 116376 | 70421 |
| Dragonfly | 1 | 571614 | 286226/77 | 2 | 3,47 | 0,28 | 125761 | 182 |
| Dragonfly | 2 | 415990 | 321794/192 | 3 | 6,35 | 0,51 | 101177 | 5483 |
| Dragonfly | 4 | 247939 | 254399/457 | 6 | 11,88 | 0,95 | 119471 | 45600 |
| Dragonfly | 8 | 135129 | 183213/9278 | 6 | 16,64 | 1,33 | 75914 | 52627 |

Los hilos permanecieron estables durante todas las mediciones: UltraKV `5->5`,
Redis `13->13`, Valkey `7->7`, Dragonfly `14->14` y generador `5->5`. Todos los
procesos observaron el cpuset `0-7`.

## Memoria

### Dataset GET completamente cargado

El RSS se muestreó fuera de la ventana medida como mediana de cinco muestras,
después del reset y después del prefill verificado.

| Motor | Vacío MiB | Cargado MiB | Incremental MiB | Claves | B/clave | Overhead B/clave | Payload útil % |
|---|---:|---:|---:|---:|---:|---:|---:|
| UltraKV HOT | 14,75 | 4063,27 | 4048,52 | 8000000 | 530,65 | 274,65 | 48,24 |
| Redis | 21,53 | 2899,73 | 2878,20 | 8000000 | 377,25 | 121,25 | 67,86 |
| Valkey | 11,63 | 2936,47 | 2924,84 | 8000000 | 383,36 | 127,36 | 66,78 |
| Dragonfly | 24,02 | 2565,48 | 2541,46 | 8000000 | 333,11 | 77,11 | 76,85 |

El valor tiene 256 bytes. `Overhead B/clave` es la diferencia entre los bytes
incrementales observados y ese payload; incluye clave, índices, tablas,
allocator y demás memoria residente atribuible al dataset.

### PUT iniciado vacío

| Motor | C | RSS inicial MiB | RSS máx. medio MiB | Writes medios por repetición |
|---|---:|---:|---:|---:|
| UltraKV HOT | 1 | 14,94 | 1346,02 | 1695747 |
| UltraKV HOT | 2 | 14,94 | 1454,95 | 2780227 |
| UltraKV HOT | 4 | 14,94 | 1326,28 | 2778013 |
| UltraKV HOT | 8 | 14,94 | 2332,43 | 4750752 |
| Redis | 1 | 21,70 | 318,48 | 809973 |
| Redis | 2 | 21,70 | 485,03 | 1210747 |
| Redis | 4 | 21,70 | 559,28 | 1462912 |
| Redis | 8 | 21,70 | 591,15 | 1558040 |
| Valkey | 1 | 11,84 | 291,77 | 778848 |
| Valkey | 2 | 11,84 | 458,28 | 1232715 |
| Valkey | 4 | 11,84 | 530,39 | 1441275 |
| Valkey | 8 | 11,84 | 589,85 | 1606795 |
| Dragonfly | 1 | 24,25 | 180,52 | 501059 |
| Dragonfly | 2 | 24,25 | 252,23 | 774035 |
| Dragonfly | 4 | 24,25 | 349,12 | 1027944 |
| Dragonfly | 8 | 24,25 | 451,14 | 1424499 |

Cada repetición PUT se verificó, eliminó y comprobó como ausente antes del caso
siguiente. Los valores de esta tabla representan poblaciones distintas porque
cada motor escribió tantas claves como permitió su throughput.

## I/O y contadores internos

Esta campaña comparó motores de memoria sin persistencia. En los ocho reportes:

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
cada operación medida.

## Contadores de hardware

Se generaron registros de estado para motor y generador en cada una de las 96
repeticiones, pero todos quedaron con estado `disabled` porque la campaña usó
`ULTRA_KV_BENCH_PERF_MODE=off`.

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
- p50, p90, p95, p99 y p99.9 inferiores a todos los comparadores;
- estabilidad especialmente alta en GET C4/C8 y PUT C4/C8;
- cero operaciones fallidas y verificación byte por byte completa;
- escalado de throughput de `184.178` a `515.088 ops/s` en GET y de `169.529`
  a `474.979 ops/s` en PUT entre C1 y C8.

### Puntos pendientes

1. **Memoria:** 530,65 B/clave es el mayor consumo incremental de la campaña.
2. **Eficiencia C8:** Redis y Valkey obtienen más ops por core de servidor en
   algunos puntos altos, aunque su throughput total sea menor.
3. **Scheduler:** HOT muestra cambios de contexto elevados y no monotónicos en
   C4/C8. Debe aislarse CPU y repetirse con afinidad controlada.
4. **Cola extrema PUT:** p99.99 y máximos revelan pausas que no aparecen en p99.
   Deben correlacionarse con allocator, rehash, locks, scheduler y page faults.
5. **PMU ausente:** sin ciclos, IPC y misses no se puede atribuir todavía la
   diferencia de eficiencia a ejecución, caché o ramas.

## Limitaciones y uso correcto

- UltraKV usó Native v2/Wincode; los comparadores usaron RESP. El resultado es
  end-to-end y no aísla únicamente la estructura de datos.
- Cliente y servidores compartieron host. Una topología de tres VMs añadirá RTT,
  red virtual y posibles límites de ENA, CPU credits o placement.
- El dataset cabe en RAM; esta campaña no prueba swap, eviction ni operación
  out-of-core.
- Los cuatro motores ofrecen RAM volátil en esta comparación. No compare estos
  números con PERSISTENT o Redis AOF como si tuvieran el mismo límite de ACK.
- Tres repeticiones permiten detectar variación básica, pero no sustituyen un
  soak largo ni una caracterización estadística de cola extrema.
- El RSS de un proceso externo después de reset puede incluir páginas retenidas
  por su allocator. Los bytes por clave se calculan con RSS incremental.
- Los números sólo aplican al hardware, versiones, dataset, payload, pipeline,
  duración y configuración indicados.

## Trazabilidad de los reportes fuente

Los JSON crudos permanecen en `reports/`, directorio ignorado por Git porque
contiene rutas y metadatos locales. Este documento conserva los IDs de campaña
y SHA-256 de las ocho fuentes usadas para poder verificar una copia local.

| Motor | Escenario | ID | SHA-256 del `report.json` |
|---|---|---:|---|
| UltraKV HOT | GET | 1785588326978 | `adb5ff1cb057d39386e60424ec1a3b4eeccfd278910604f02817a4e1c032bb7d` |
| UltraKV HOT | PUT | 1785588657813 | `0d41874f89a591e6d2c07d14db2b270bfd8541099f2a94dcf416ad10f586893e` |
| Redis | GET | 1785589752758 | `d68c5b49e98954aa677a73e1c70fb374472a0a44b090184fa0eec5e210a4b215` |
| Redis | PUT | 1785590404804 | `88ed9624417a62ecae176e38deeba96ae01ceb45c90637b5516da36071a90c37` |
| Valkey | GET | 1785591984956 | `0e1a5aa400596e8b8167818c42c4df5e8de28b3a9476769f63f35200dd754707` |
| Valkey | PUT | 1785592639156 | `6b4ea7de54a0bdd9ee17e0ccacb968ccb853401f06ef934f3cb3506e1cdb74ac` |
| Dragonfly | GET | 1785594223457 | `4f4ef00ad1abb55e84501fc66f509b684ba954f43d999c77a25b8d902bac8ce1` |
| Dragonfly | PUT | 1785594815293 | `dd04b4ea1afa443014a02cf095566ccc6d05586f34fc7740fbc0bf5524cb4e8f` |

## Reproducción

La campaña se ejecuta con:

```bash
./scripts/run_1_9gb_memory_engine_comparison.sh
```

El script activa la ruta targeted HOT, ejecuta GET y PUT, prepara cada proveedor
de forma aislada, valida capacidad, recoge el PID del servidor externo, verifica
las escrituras y genera reportes independientes. Los parámetros canónicos se
encuentran en [`.env.example`](.env.example) y la metodología general está
documentada en [`README.md`](README.md#benchmarks).
