# AWS Cluster Placement: perfiles GET P80, P100, P120 y P200

Fecha de la campaña: 2026-08-03.

Este documento compara cuatro profundidades de pipeline para UltraKV HOT sobre
dos VM dentro de un AWS cluster placement group. No contiene direcciones IP,
tokens ni otras credenciales. Los resultados son end-to-end entre un generador
remoto y el backend; no son un microbenchmark aislado del motor.

## Plataforma

| Rol | Instancia | CPU visible | Memoria | Runtime |
|---|---|---|---|---|
| Backend UltraKV | `c5a.xlarge` | AMD EPYC 7R32; 2 cores fisicos, 4 CPU logicos, SMT | 8 GiB nominales | 4 workers Tokio, `logical`, afinidad `logical`, CPU `0-3` |
| Generador | `c5a.xlarge` | AMD EPYC 7R32; 2 cores fisicos, 4 CPU logicos, SMT | 8 GiB nominales; 7.63 GiB observados | workers `logical`, afinidad `logical`, cpuset unrestricted |

- Red privada directa dentro del placement group.
- RTT ICMP observado: 0.086 ms minimo, 0.104 ms promedio y 0.157 ms maximo.
- No se uso VPC peering, NAT ni Internet en el camino medido.
- UltraKV expuso el endpoint de metricas dentro del mismo proceso.
- No se inicio un agente UltraKV independiente ni se reservo un vCPU para el.
- Generador: Ubuntu 26.04 LTS, kernel `7.0.0-1006-aws`, `mimalloc`.

## Configuracion comun

| Campo | Valor |
|---|---|
| Motor | UltraKV HOT DashMap, Native v1/Wincode |
| Escenario | GET |
| Dataset | 1,000,000 claves |
| Valor | 256 bytes |
| Conexiones | Una conexion TCP persistente por tarea cliente |
| Concurrencias comparables | C1, C2, C4, C8, C16 y C32 |
| Warm-up | 5 segundos por punto |
| Medicion | 10 segundos por repeticion |
| Repeticiones | 3 |
| Dataset preparado | Reutilizado dentro de cada campaña y verificado byte por byte |
| Perf | Desactivado |
| Observabilidad general | Metricas, logging, OTEL y profiling desactivados |
| Afinidad backend | `workers=logical`, `affinity=logical`, CPU `0-3` |
| Afinidad generador | `workers=logical`, `affinity=logical`, cpuset unrestricted |

El p99 publicado por el framework es el round-trip completo del batch
atribuido a cada operacion de ese batch. No representa la latencia de un GET
aislado sin pipeline.

## Perfil P80

Nombre del perfil:
`aws_placement_c5a_ultrakv_logical_get_p80`.

Pipeline depth: 80. Operaciones maximas en vuelo: `concurrency * 80`.

| C | En vuelo | Ops/s | p99 us | Ops/s/engine core | Engine CPU % | CV % |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 80 | 318,214 | 325 | 887,385 | 8.97 | 1.01 |
| 2 | 160 | 573,542 | 420 | 838,864 | 17.09 | 1.77 |
| 4 | 320 | 876,226 | 588 | 709,096 | 30.89 | 2.10 |
| 8 | 640 | 1,368,176 | 753 | 635,383 | 53.84 | 0.31 |
| 16 | 1,280 | 2,416,987 | 827 | 637,998 | 94.71 | 0.61 |
| 32 | 2,560 | **2,644,037** | 1,487 | 675,147 | 97.91 | 0.07 |

Pico P80: C32, 2.644 M GET/s, p99 1.487 ms y aproximadamente
3.92 cores de backend.

La fila de memoria de esta campaña no es evidencia valida de bytes por clave:
el proceso venia de una campaña anterior y `mimalloc` retuvo paginas despues
del reset. Por eso el reporte observo RSS empty mayor que loaded y ajusto el
incremento a cero. Esto no invalida throughput, p99 ni CPU.

## Perfil P100

Nombre logico del perfil:
`aws_placement_c5a_ultrakv_logical_get_p100`.

El artefacto fue guardado accidentalmente bajo un directorio terminado en
`p200`. La configuracion interna del reporte es la fuente autoritativa y
registra `pipeline depth: 100`.

Pipeline depth: 100. Operaciones maximas en vuelo: `concurrency * 100`.

| C | En vuelo | Ops/s | p99 us | Ops/s/engine core | Engine CPU % | CV % |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 100 | 336,301 | 407 | 920,227 | 9.14 | 4.00 |
| 2 | 200 | 622,330 | 443 | 886,941 | 17.55 | 3.39 |
| 4 | 400 | 940,497 | 680 | 736,756 | 31.91 | 1.77 |
| 8 | 800 | 1,537,495 | 826 | 673,766 | 57.05 | 0.82 |
| 16 | 1,600 | 2,596,052 | 934 | 672,120 | 96.56 | 0.67 |
| 32 | 3,200 | **2,749,472** | 1,791 | 701,599 | 97.97 | 0.05 |

Pico P100: C32, 2.749 M GET/s, p99 1.791 ms y aproximadamente
3.92 cores de backend. El punto operativo recomendado para este perfil es
C16: conserva 2.596 M GET/s con p99 de 934 us. Pasar a C32 aporta solo 5.9%
mas throughput y aumenta el p99 91.8%.

La medicion incremental de memoria de P100 tampoco es valida: el proceso era
el mismo de la campaña P200 y el allocator ya retenia las paginas del dataset.
El reporte observo 0.63 bytes incrementales por clave; ese valor no describe
el costo real de almacenamiento.

## Perfil P120

Nombre del perfil:
`aws_placement_c5a_ultrakv_logical_get_p120`.

Pipeline depth: 120. Operaciones maximas en vuelo: `concurrency * 120`.

| C | En vuelo | Ops/s | p99 us | Ops/s/engine core | Engine CPU % | CV % |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 120 | 344,630 | 404 | 929,793 | 9.26 | 7.47 |
| 2 | 240 | 631,819 | 559 | 905,090 | 17.46 | 4.84 |
| 4 | 480 | 1,010,499 | 753 | 756,686 | 33.39 | 1.31 |
| 8 | 960 | 1,630,834 | 924 | 708,741 | 57.52 | 1.70 |
| 16 | 1,920 | 2,738,930 | 1,040 | 706,127 | 96.97 | 0.90 |
| 32 | 3,840 | **2,850,487** | 2,079 | 722,540 | 98.63 | 0.26 |
| 64 | 7,680 | 2,815,399 | 4,582 | 716,833 | 98.19 | 0.18 |
| 120 | 14,400 | 2,780,560 | 9,282 | 709,568 | 97.97 | 0.03 |

Pico P120: C32, 2.850 M GET/s, p99 2.079 ms y aproximadamente
3.96 cores de backend. C64 y C120 no aumentaron capacidad: solo elevaron el
p99 por acumulacion de cola.

Memoria fresca observada: 309.97 MiB incrementales y 325.03 bytes por clave.

## Perfil P200

Nombre del perfil:
`aws_placement_c5a_ultrakv_logical_get_p200`.

Pipeline depth: 200. Operaciones maximas en vuelo: `concurrency * 200`.

| C | En vuelo | Ops/s | p99 us | Ops/s/engine core | Engine CPU % | CV % |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 200 | 411,075 | 610 | 982,040 | 10.46 | 2.53 |
| 2 | 400 | 736,967 | 758 | 946,142 | 19.47 | 1.07 |
| 4 | 800 | 1,153,358 | 1,053 | 805,628 | 35.79 | 2.57 |
| 8 | 1,600 | 1,908,149 | 1,260 | 685,036 | 69.64 | 1.00 |
| 16 | 3,200 | **2,998,512** | 1,469 | **766,557** | 97.79 | 0.28 |
| 32 | 6,400 | 2,982,775 | 3,332 | 754,944 | 98.77 | 0.05 |

Pico P200: C16, 2.999 M GET/s, p99 1.469 ms y aproximadamente
3.91 cores de backend. C32 ya no agrega throughput y aumenta el p99 127%.

Memoria fresca observada: 308.93 MiB incrementales y 323.94 bytes por clave.

## Comparacion de los puntos relevantes

| Perfil | Punto | Ops/s | p99 us | Ops/s/engine core | Ctx/M ops |
|---|---:|---:|---:|---:|---:|
| P80 | C16 | 2,416,987 | **827** | 637,998 | 1,749.48 |
| P100 | C16 | 2,596,052 | 934 | 672,120 | 1,137.94 |
| P120 | C16 | 2,738,930 | 1,040 | 706,127 | 825.64 |
| P200 | C16 | **2,998,512** | 1,469 | **766,557** | **121.61** |
| P80 | C32 | 2,644,037 | **1,487** | 675,147 | 223.12 |
| P100 | C32 | 2,749,472 | 1,791 | 701,599 | 171.27 |
| P120 | C32 | 2,850,487 | 2,079 | 722,540 | 135.97 |
| P200 | C32 | **2,982,775** | 3,332 | **754,944** | **92.53** |

P200/C16 procesa batches mayores con la mitad de conexiones que P120/C32.
Mantiene 3,200 operaciones en vuelo frente a 3,840 y reduce rondas TCP,
trabajo de kernel y cambios de contexto por operacion.

Comparaciones directas:

- P200/C16 frente a P120/C32: 5.2% mas throughput y 29.3% menos p99.
- P200/C16 frente a P80/C32: 13.4% mas throughput y 1.2% menos p99.
- P200/C16 frente a P120/C16: 9.5% mas throughput, 41.3% mas p99 y
  85.3% menos cambios de contexto por millon de operaciones.
- P100/C16 frente a P80/C16: 7.4% mas throughput a cambio de 12.9% mas p99.
- P100/C16 frente a P120/C16: 5.2% menos throughput y 10.2% menos p99.

## Mejor perfil por objetivo

### Maximo throughput y eficiencia

Usar **P200/C16**.

- 2.999 M GET/s.
- 766,557 ops/s por engine core.
- p99 de batch de 1.469 ms.
- CV de 0.28%.
- 3,200 operaciones en vuelo.
- 121.61 cambios de contexto por millon de operaciones.

Es el ganador general de esta campaña. P200/C32 no mejora el throughput y no
debe usarse como punto operativo. Este perfil aplica a lecturas masivas,
prefetch, backfills y consumidores batch que pueden tolerar aproximadamente
1.5 ms de p99 de batch.

### Menor latencia

Usar **P80** cuando el p99 tenga prioridad sobre la capacidad. En el punto
C16 obtiene 2.417 M GET/s con p99 de 827 us, pero pierde 19.4% de throughput
frente a P200/C16. Es el perfil para sesiones, autenticacion, respuestas
interactivas y otros GET donde la cola de latencia sea la restriccion
principal.

### Alto rendimiento sub-1 ms

Usar **P100/C16** cuando se requiera mantener el p99 de batch por debajo de
1 ms sin bajar hasta la capacidad de P80.

- 2.596 M GET/s.
- p99 de 934 us.
- 672,120 ops/s por engine core.
- 1,600 operaciones en vuelo.

Es apropiado para APIs y caches de lectura sensibles a latencia. Frente a
P80/C16 gana 7.4% de throughput por 107 us adicionales de p99.

### Produccion general

Usar **P120/C16** cuando se quiera mantener p99 cercano a 1 ms sin bajar hasta
la capacidad de P100 o P80.

- 2.739 M GET/s.
- p99 de 1.040 ms.
- 706,127 ops/s por engine core.

Conserva 91.3% del throughput de P200/C16 y reduce su p99 29.2%. Es el perfil
predeterminado recomendado para caches KV y servicios generales cuando no
existe un SLA submilisegundo estricto.

### Concurrencia a evitar

No usar C32 como punto operativo predeterminado en estas VM:

- P80 obtiene 9.4% mas throughput que en C16, pero aumenta el p99 79.8%.
- P100 obtiene 5.9% mas throughput, pero aumenta el p99 91.8%.
- P120 obtiene 4.1% mas throughput, pero duplica el p99.
- P200 pierde throughput y aumenta el p99 126.8%.

C32 sirve como evidencia de saturacion, no como configuracion recomendada.

### Decision actual

El perfil ganador para capacidad maxima en estas VM es:

```text
pipeline-depth = 200
concurrency = 16
```

La seleccion por caso de uso queda asi:

| Objetivo | Perfil | Throughput | p99 de batch |
|---|---|---:|---:|
| Maximo throughput y eficiencia | **P200/C16** | **2.999 M GET/s** | 1.469 ms |
| Produccion general | **P120/C16** | 2.739 M GET/s | 1.040 ms |
| Alto rendimiento sub-1 ms | **P100/C16** | 2.596 M GET/s | 934 us |
| Latencia minima | **P80/C16** | 2.417 M GET/s | **827 us** |

La eleccion es especifica para GET, un millon de claves, valores de 256 bytes,
cuatro vCPU por host y la red medida. No debe extrapolarse a PUT, Mixed, otros
tamanos de valor ni maquinas con otra cantidad de CPU sin repetir la campaña.
