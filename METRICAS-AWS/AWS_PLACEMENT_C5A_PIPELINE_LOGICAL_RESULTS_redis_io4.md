# AWS Cluster Placement: Redis io4 GET P200

Fecha de la medicion: 2026-08-03.

Este documento registra la evidencia disponible para Redis Memory 8.10.0 con
`io-threads 4` sobre dos VM dentro de un AWS cluster placement group. La
campana io4 todavia es parcial: solo se ha medido pipeline depth 200. P80,
P100 y P120 quedan pendientes.

No se incluyen direcciones IP, tokens ni otras credenciales. Los resultados
son end-to-end entre un generador remoto y Redis mediante RESP; no son un
microbenchmark aislado del diccionario interno de Redis.

## Plataforma

| Rol | Instancia | CPU visible | Memoria | Runtime |
|---|---|---|---|---|
| Backend Redis | `c5a.xlarge` | AMD EPYC 7R32; 2 cores fisicos, 4 CPU logicos, SMT | 8 GiB nominales | Redis 8.10.0, `io-threads 4`, CPU permitidas `0-3` |
| Generador | `c5a.xlarge` | AMD EPYC 7R32; 2 cores fisicos, 4 CPU logicos, SMT | 8 GiB nominales; 7.63 GiB observados | workers `logical`, afinidad `logical`, cpuset unrestricted |

- Red privada directa dentro del placement group.
- RTT ICMP observado: 0.086 ms minimo, 0.104 ms promedio y 0.157 ms maximo.
- No se uso VPC peering, NAT ni Internet en el camino medido.
- Redis se midio mediante el endpoint autenticado del agente externo.
- El agente no tuvo un vCPU reservado; compartio el cpuset `0-3`.
- Generador: Ubuntu 26.04 LTS, kernel `7.0.0-1006-aws`, `mimalloc`.

## Configuracion

| Campo | Valor |
|---|---|
| Motor | Redis Memory 8.10.0, RESP |
| I/O threads | `4` |
| Persistencia | Desactivada: sin RDB y sin AOF |
| Politica de memoria | `noeviction`; limite configurado de 6 GiB |
| Escenario | GET |
| Dataset | 1,000,000 claves |
| Valor | 256 bytes |
| Pipeline depth | 200 |
| Concurrencias | C1, C2, C4, C8, C16 y C32 |
| Conexiones | Una conexion TCP persistente por tarea cliente |
| Preparacion/verificacion | 32 conexiones persistentes fuera de la ventana medida |
| Warm-up | 5 segundos por punto |
| Medicion | 10 segundos por repeticion |
| Repeticiones | 3 |
| Dataset preparado | Reutilizado dentro de la campana y verificado byte por byte |
| Perf | Desactivado |
| Observabilidad general | Metricas, logging, OTEL y profiling desactivados |
| Afinidad generador | `workers=logical`, `affinity=logical`, cpuset unrestricted |

El p99 publicado por el framework es el round-trip completo del batch
atribuido a cada operacion de ese batch. No representa la latencia de un GET
aislado sin pipeline.

## Perfil P200

Nombre logico del perfil:
`aws_placement_c5a_redis_io4_get_p200`.

El artefacto se genero originalmente dentro del perfil
`aws_placement_c5a_redis_io1_get_p200`, aunque Redis estaba configurado con
`io-threads 4`. Debe conservarse bajo el nombre logico io4 para evitar mezclarlo
con la campana io1. La configuracion, el numero de threads y el PID observados
en el reporte confirman que corresponde a un proceso Redis diferente.

Pipeline depth: 200. Operaciones maximas en vuelo: `concurrency * 200`.

| C | En vuelo | Ops/s | p99 us | Ops/s/engine core | Ops/s/total core | Engine CPU % | Ctx/M ops | User/kernel % | Threads | CV % |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 200 | 351,476 | 653 | 775,544 | 436,632 | 11.33 | 15,086.20 | 76.07/23.93 | 11 | 0.87 |
| 2 | 400 | 679,884 | 750 | 757,329 | 431,475 | 22.45 | 13,542.08 | 79.43/20.57 | 11 | 1.27 |
| 4 | 800 | 950,181 | 1,272 | 755,877 | 417,418 | 31.42 | 9,712.82 | 79.68/20.32 | 11 | 1.72 |
| 8 | 1,600 | 1,012,440 | 2,111 | 803,034 | 399,440 | 31.52 | 6,102.95 | 81.52/18.48 | 11 | 1.79 |
| 16 | 3,200 | **1,063,427** | 3,586 | **852,907** | **384,942** | 31.17 | 4,564.36 | 84.34/15.66 | 11 | 1.01 |
| 32 | 6,400 | 1,062,669 | 8,712 | 834,076 | 374,646 | 31.85 | **3,953.12** | 81.71/18.29 | 11 | **0.45** |

Pico io4/P200: C16, 1.063 M GET/s, p99 3.586 ms y aproximadamente
1.25 cores de backend. C32 aporta throughput estadisticamente equivalente
pero aumenta el p99 142.9%; no es un punto operativo recomendable.

## Memoria

| Empty MiB | Loaded MiB | Incremental MiB | Claves | Incremental B/key |
|---:|---:|---:|---:|---:|
| 13.99 | 374.64 | 360.65 | 1,000,000 | 378.17 |

El RSS maximo observado en las repeticiones llego a 378.14 MiB. Frente al
perfil io1/P200, el cambio de memoria cargada es pequeno y no explica la
diferencia de rendimiento.

## Comparacion directa con io1/P200

La referencia io1 es la campana P200 documentada en
`AWS_PLACEMENT_C5A_PIPELINE_LOGICAL_RESULTS_redis_io1.md`.

| C | io1 Ops/s | io4 Ops/s | Cambio io4 | p99 io1 us | p99 io4 us | CPU io1 % | CPU io4 % |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 397,901 | 351,476 | -11.67% | 596 | 653 | 9.26 | 11.33 |
| 2 | 761,410 | 679,884 | -10.71% | 630 | 750 | 18.71 | 22.45 |
| 4 | 1,014,368 | 950,181 | -6.33% | 1,208 | 1,272 | 24.37 | 31.42 |
| 8 | 1,068,083 | 1,012,440 | -5.21% | 1,968 | 2,111 | 25.12 | 31.52 |
| 16 | 1,069,107 | 1,063,427 | -0.53% | 3,511 | 3,586 | 25.22 | 31.17 |
| 32 | 1,050,065 | 1,062,669 | +1.20% | 7,079 | 8,712 | 25.18 | 31.85 |

### Eficiencia por core

| C | io1 Ops/s/engine core | io4 Ops/s/engine core | Cambio io4 |
|---:|---:|---:|---:|
| 1 | 1,074,183 | 775,544 | -27.80% |
| 2 | 1,017,956 | 757,329 | -25.60% |
| 4 | 1,040,468 | 755,877 | -27.35% |
| 8 | 1,062,916 | 803,034 | -24.45% |
| 16 | 1,059,776 | 852,907 | -19.52% |
| 32 | 1,042,631 | 834,076 | -20.00% |

En C16, io4 consume 23.6% mas CPU de backend y entrega 0.5% menos
throughput. En C32 consume 26.5% mas CPU, mejora throughput solo 1.2% y aumenta
el p99 23.1%. La eficiencia por engine core cae aproximadamente 20% en la zona
de saturacion.

## Diagnostico

El proceso io4 mostro 11 threads frente a 6 en la referencia io1. A pesar de
tener mas threads y consumir aproximadamente 1.25 cores, no distribuyo el
trabajo GET de forma suficiente para elevar la capacidad. El techo siguio
alrededor de 1.06 M GET/s.

Los resultados indican trabajo adicional de I/O y planificacion:

- mayor CPU del backend en todos los niveles;
- mas context switches por millon de operaciones;
- menor eficiencia por engine core;
- peor p99 en todos los niveles;
- throughput inferior entre C1 y C16;
- solo 1.2% de mejora en C32, dentro de un punto operativo con p99 de 8.712 ms.

Esta conclusion aplica al escenario medido. No demuestra que io4 sea peor para
valores mayores, conexiones diferentes, PUT, Mixed u otra red.

## Decision actual

Para GET de valores de 256 bytes en estas VM, **io1/P200/C16 permanece como la
mejor configuracion Redis P200**:

| Configuracion | Throughput | p99 de batch | Engine CPU | Ops/s/engine core |
|---|---:|---:|---:|---:|
| io1/P200/C16 | **1.069 M GET/s** | **3.511 ms** | **25.22%** | **1,059,776** |
| io4/P200/C16 | 1.063 M GET/s | 3.586 ms | 31.17% | 852,907 |

No se recomienda adoptar `io-threads 4` con base en esta medicion. Antes de
cerrar la evaluacion io4 deben ejecutarse P80, P100 y P120 con nombres de
salida separados:

```text
aws_placement_c5a_redis_io4_get_p80
aws_placement_c5a_redis_io4_get_p100
aws_placement_c5a_redis_io4_get_p120
```

La conclusion es especifica para Redis 8.10.0, GET, un millon de claves,
valores de 256 bytes, pipeline 200, cuatro vCPU por host y la red medida. No
debe extrapolarse sin repetir la campana.
