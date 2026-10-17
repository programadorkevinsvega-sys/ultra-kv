# UltraKV

UltraKV es un sistema key-value multi-motor escrito en Rust 2024. Expone cinco
motores independientes detrás de un SDK común y de un gateway TCP opcional:
HOT, Shared-Nothing, WARM, COLD y PERSISTENT. Cada destino tiene su propio
namespace, topología, política de capacidad y límite de confirmación de
escritura.

> **Estado del proyecto (auditoría de código 2026-10-17):** versión `0.1.0` en
> desarrollo activo. El gateway Native v2 implementa autenticación,
> health/readiness, rate limiting, ACL/cuotas por identidad y TLS nativo con
> `rustls`, pero no está certificado como superficie pública. Cluster, Document
> DB y realtime tienen componentes de biblioteca sin integración al runtime.
> Consulte [la auditoría de código por fase](roadmap/auditoria_codigo_estado_fases_2026-10-17.md)
> y
> [Estado y limitaciones](#estado-y-limitaciones) antes de evaluar un
> despliegue.

**Resultados publicados:** [campaña completa de 8 millones de claves, GET y
PUT, frente a Redis, Valkey y Dragonfly](BENCHMARK_RESULTS.md).

## Contenido

- [Objetivos](#objetivos)
- [Arquitectura](#arquitectura)
- [Motores y garantías](#motores-y-garantías)
- [Inicio rápido](#inicio-rápido)
- [Uso del SDK](#uso-del-sdk)
- [Configuración](#configuración)
- [Almacenamiento](#almacenamiento)
- [Observabilidad](#observabilidad)
- [Pruebas y calidad](#pruebas-y-calidad)
- [Benchmarks](#benchmarks)
- [Estructura del repositorio](#estructura-del-repositorio)
- [Seguridad](#seguridad)
- [Estado y limitaciones](#estado-y-limitaciones)
- [Documentación](#documentación)
- [Contribución](#contribución)
- [Licencia](#licencia)

## Objetivos

UltraKV separa explícitamente casos de uso que suelen mezclarse dentro de un
único motor:

- servir datos volátiles desde RAM compartida con HOT;
- eliminar estado compartido entre shards con Shared-Nothing;
- combinar lectura en RAM y persistencia eventual acotada con WARM;
- usar disco como fuente única sin prometer sincronización durable con COLD;
- confirmar escrituras sólo después de un límite durable local con PERSISTENT;
- acceder a los cinco destinos mediante pools independientes desde un SDK;
- enrutar todos los destinos por un único endpoint sin fusionar sus datos;
- medir rendimiento, latencia, recursos y corrección bajo una metodología
  reproducible.

El motor forma parte de la identidad de una operación. No hay búsquedas
cruzadas, promoción automática entre servicios ni fallback a otro destino. La
misma clave puede contener valores distintos en los cinco motores.

## Arquitectura

```mermaid
flowchart LR
    A[Aplicación] --> S[UltraKvClient]
    S -->|direct| H[HOT :6380]
    S -->|direct| N[Shared-Nothing :6400-6403]
    S -->|direct| W[WARM :6381]
    S -->|direct| C[COLD :6382]
    S -->|direct| P[PERSISTENT :6383]
    S -->|unified| G[Gateway :6390]
    G --> H
    G --> N
    G --> W
    G --> C
    G --> P
    W --> BW[(Bitcask WARM)]
    C --> BC[(Bitcask COLD)]
    P --> BP[(Bitcask PERSISTENT)]
```

La aplicación selecciona el destino de forma explícita en el protocolo nativo
v1. En modo `direct`, cada pool del SDK abre conexiones al motor
correspondiente. En modo `unified`, los cinco pools se conectan al gateway y
éste reenvía cada solicitud a su pool de backend. El gateway es stateless: no
almacena claves, no ejecuta políticas y no cambia la garantía del motor.

### Protocolo

La interfaz oficial usa TCP con frames delimitados y un envelope v1 que incluye
el destino y un identificador de solicitud. Las operaciones públicas actuales
incluyen `PING`, `SET`, `GET`, `DEL`, `EXISTS`, estadísticas y estadísticas
detalladas. El cliente de bajo nivel también permite pipelines acotados.

UltraKV no es un servidor compatible con RESP ni un reemplazo binario de
Redis. Los adaptadores RESP del benchmark existen únicamente para comparar
UltraKV con Redis, Valkey, Dragonfly y KeyDB bajo cargas equivalentes. Native
v1 es el único protocolo; no existe una ruta de compatibilidad anterior ni un
selector de versión en producción o en benchmarks.

## Motores y garantías

| Motor | Implementación | Residencia | Momento del ACK | Consecuencia principal |
|---|---|---|---|---|
| `hot` | Tokio + `HotEngine` basado en DashMap | Sólo RAM | Al publicar en RAM | Baja latencia; pierde los datos al reiniciar |
| `shared_nothing` | Shards owner-thread con `HashMap` privado | Sólo RAM | Al publicar en el shard propietario | Sin locks entre shards por petición; pierde los datos al reiniciar |
| `warm` | RAM privada + cola bounded + Bitcask | RAM y disco eventual | Al admitir la operación en la cola de persistencia | Existe una ventana de pérdida antes de persistir |
| `cold` | Bitcask como fuente única | Disco | Después del append eventual | El ACK no implica `sync` durable |
| `persistent` | Bitcask como fuente única | Disco durable local | Después del `sync` o CQE durable | Mayor coste de escritura a cambio de confirmación durable local |

### HOT

HOT mantiene estado compartido en DashMap, TTL y admisión gobernada por memoria.
No usa disco ni el pipeline WARM. Cuando se alcanza la capacidad configurada,
la operación se rechaza en lugar de crecer sin límite.

### Shared-Nothing

Cada shard posee su listener, runtime y mapa. El enrutamiento de claves usa una
función estable y el cliente conserva conexiones con todos los shards. Una
clave enviada al shard incorrecto se rechaza. Cambiar la cantidad o el orden de
endpoints exige tratar el cambio como una modificación de topología y validar
la distribución de claves.

### WARM

WARM publica en su RAM privada y usa una cola acotada para transportar cambios
hacia Bitcask. Conserva el orden por clave, aplica batching adaptativo, reintenta
fallos temporales dentro de un presupuesto y ejerce backpressure cuando se
satura. Una operación que no puede entrar en la cola revierte su publicación
en RAM.

El ACK de WARM confirma admisión a la cola, no persistencia ni durabilidad. El
apagado normal drena operaciones y sincroniza el almacenamiento, pero una caída
abrupta puede perder operaciones todavía no persistidas.

### COLD y PERSISTENT

Ambos usan Bitcask sin caché de valores. COLD confirma después del append sin
prometer sincronización durable. PERSISTENT confirma sólo después del límite de
durabilidad configurado. Esta garantía es local al nodo y no equivale a
replicación, consenso, backup o durabilidad entre zonas de disponibilidad.

La especificación completa está en [Estrategias, políticas y
motores](doc/architecture/estrategias-politicas-motores.md).

## Inicio rápido

### Requisitos

- Linux para las rutas de almacenamiento `io_uring` y `O_DIRECT`;
- una toolchain estable de Rust compatible con la edición 2024;
- Cargo y un compilador C disponible para dependencias nativas;
- Docker Engine con Docker Compose para comparadores y observabilidad;
- `perf` y acceso a PMU sólo cuando se soliciten contadores de hardware;
- un filesystem y dispositivo compatibles con direct I/O para pruebas reales
  de WARM, COLD o PERSISTENT.

Docker, `perf` y NVMe no son necesarios para ejecutar únicamente HOT en local.

### 1. Preparar la configuración

Desde la raíz del repositorio:

```bash
cp .env.example .env
```

`.env` es obligatorio para la operación manual y está excluido de Git. Revise
como mínimo los endpoints, límites de RAM, directorios de datos y backend de
almacenamiento. Las variables exportadas en el proceso prevalecen sobre `.env`;
`ULTRA_KV_ENV_FILE` permite seleccionar otro archivo de forma explícita.

### 2. Iniciar HOT

HOT es el perfil local más simple porque no necesita almacenamiento. También es
el runtime predeterminado cuando `ULTRA_KV_ENGINE` no está definido:

```bash
cargo run --release
```

Con la configuración de ejemplo escucha en `127.0.0.1:6380`. Detenga el proceso
con `Ctrl+C`; el servidor aplica el periodo de gracia configurado para cerrar
conexiones y tareas.

### 3. Iniciar todos los motores

Después de configurar correctamente los directorios y el backend de disco:

```bash
ULTRA_KV_ENGINE=all cargo run --release
```

`all` inicia los cinco motores y el gateway en el mismo despliegue, pero cada
motor conserva datos y ciclo de vida independientes. No crea una caché por
niveles ni replica datos entre motores.

### Modos de ejecución

| `ULTRA_KV_ENGINE` | Proceso iniciado | Endpoint predeterminado |
|---|---|---|
| `hot` | Motor HOT | `127.0.0.1:6380` |
| `shared_nothing` | Shards RAM owner-thread | `127.0.0.1:6400` a `127.0.0.1:6403` |
| `warm` | Motor WARM | `127.0.0.1:6381` |
| `cold` | Motor COLD | `127.0.0.1:6382` |
| `persistent` | Motor PERSISTENT | `127.0.0.1:6383` |
| `gateway` | Gateway unificado sin almacenamiento | `127.0.0.1:6390` |
| `all` | Cinco motores y gateway | Todos los anteriores |

## Uso del SDK

`UltraKvClient` expone cinco pools bounded: `hot`, `shared_nothing`, `warm`,
`cold` y `persistent`. La configuración decide si esos pools apuntan
directamente a los motores o al gateway.

```rust
use bytes::Bytes;
use std::time::Duration;
use ultra_kv::{KvResult, UltraKvClient, UltraKvClientConfig};

#[tokio::main]
async fn main() -> KvResult<()> {
    let config = UltraKvClientConfig::unified(
        "127.0.0.1:6390",
        8,
        Duration::from_millis(50),
    )?;
    let client = UltraKvClient::connect(config).await?;

    client
        .hot
        .set(
            Bytes::from_static(b"session:42"),
            Bytes::from_static(b"active"),
            Some(60_000),
        )
        .await?;

    let value = client
        .hot
        .get(Bytes::from_static(b"session:42"))
        .await?;

    assert_eq!(value.as_deref(), Some(b"active".as_slice()));
    Ok(())
}
```

Para usar endpoints independientes:

```dotenv
ULTRA_KV_SDK_ROUTING_MODE=direct
```

Para pasar por el gateway:

```dotenv
ULTRA_KV_SDK_ROUTING_MODE=unified
ULTRA_KV_UNIFIED_ENDPOINT=127.0.0.1:6390
ULTRA_KV_GATEWAY_AUTH_TOKEN=
```

Una reconexión puede volver a intentar el mismo endpoint, pero nunca cambia el
destino. Los pools tienen tamaño y timeout de adquisición explícitos para que
la saturación sea observable y acotada.

El gateway nativo v2 soporta operaciones de control `AUTH`, `HEALTH` y
`READY`. `HEALTH` valida que el proceso gateway responda; `READY` comprueba el
backend del `EngineTarget` solicitado mediante el mismo pool bounded usado por
tráfico real. En modo público (`ULTRA_KV_GATEWAY_PUBLIC_MODE=true`) la
configuración falla si no hay autenticación, rate limit y terminación TLS
externa declarada. ADR-0013 define que TLS nativo con `rustls` será el default
del gateway público; la implementación todavía está pendiente y el modo externo
queda soportado para Envoy/NGINX/ALB.

La guía de release del SDK Rust está en
[`sdks/rust/README.md`](sdks/rust/README.md).

## Configuración

[`.env.example`](.env.example) es el catálogo canónico de configuración manual.
No duplique sus valores como defaults ocultos en scripts o servicios.

### Variables principales

| Área | Variables |
|---|---|
| Runtime | `ULTRA_KV_ENGINE`, `ULTRA_KV_RUNTIME_WORKER_THREADS`, `ULTRA_KV_RUNTIME_WORKER_AFFINITY`, `ULTRA_KV_RUNTIME_GLOBAL_QUEUE_INTERVAL`, `ULTRA_KV_RUNTIME_EVENT_INTERVAL` |
| Endpoints | `ULTRA_KV_HOT_ENDPOINT`, `ULTRA_KV_SHARED_NOTHING_ENDPOINTS`, `ULTRA_KV_WARM_ENDPOINT`, `ULTRA_KV_COLD_ENDPOINT`, `ULTRA_KV_PERSISTENT_ENDPOINT`, `ULTRA_KV_UNIFIED_ENDPOINT` |
| SDK y gateway | `ULTRA_KV_SDK_ROUTING_MODE`, `ULTRA_KV_SDK_POOL_SIZE_PER_TARGET`, `ULTRA_KV_GATEWAY_POOL_SIZE_PER_TARGET`, auth/rate-limit del gateway y sus timeouts |
| Límites TCP | `ULTRA_KV_TCP_MAX_CONNECTIONS`, `ULTRA_KV_TCP_MAX_FRAME_BYTES`, timeouts, límites de pipeline v1 y `ULTRA_KV_TCP_BUSY_POLL_MICROS` |
| Memoria | `ULTRA_KV_MEMORY_LIMIT`, `ULTRA_KV_MEMORY_RESERVE`, `ULTRA_KV_CACHE_MAX_ENTRIES` |
| WARM | capacidad de cola, workers, timeout de admisión, retries y límites de batching WAL |
| Bitcask | tamaño de segmento, compactación, pools de lectura y política de sincronización |
| Direct I/O | backend, fallback, alineación, buffers y profundidad de `io_uring` |
| Telemetría | flags opt-in de logs, métricas, OTEL y profiling |

### Unidades y capacidad

Los tamaños aceptan unidades decimales `KB`, `MB`, `GB` y binarias `KiB`,
`MiB`, `GiB`. `ULTRA_KV_MEMORY_LIMIT` también acepta un porcentaje o `auto`.
En modo `auto`, UltraKV usa el menor límite visible entre host y cgroup y
reserva `ULTRA_KV_MEMORY_RESERVE` para runtime, índices y buffers.

`ULTRA_KV_CACHE_MAX_ENTRIES=auto` significa admisión gobernada por memoria, no
RAM ilimitada. Shared-Nothing reparte su presupuesto entre shards. COLD y
PERSISTENT mantienen en RAM índices y pools acotados de I/O, aunque sus valores
permanezcan en disco.

### Runtime y afinidad

El perfil oficial y recomendado para producción general debe declararse
explícitamente:

```dotenv
ULTRA_KV_RUNTIME_WORKER_THREADS=auto
ULTRA_KV_RUNTIME_WORKER_AFFINITY=physical
```

`auto` selecciona núcleos físicos detectados, acotados por el presupuesto
lógico del proceso o cgroup, y `physical` fija un worker Tokio por núcleo
físico disponible. Este perfil obtuvo el mayor throughput y menor p99 desde C1
hasta C64 en la campaña AWS de afinidad con un millón de claves, valores de 256
bytes, pipeline 16 y tres repeticiones.

No existe fallback para estas variables. Si falta cualquiera de ellas, UltraKV
rechaza el arranque en lugar de elegir silenciosamente otro perfil.

Al arrancar, UltraKV publica la topologia efectiva del runtime: seleccion
solicitada, workers Tokio creados, afinidad solicitada, CPU asignadas a workers,
CPU permitidas por proceso/cgroup y nucleos fisicos/logicos detectados. En una
campana remota, el agente autentificado vuelve a resolver esa configuracion y
cuenta los threads `ukv-worker-*`; aborta si la cantidad observada no coincide.
El modo `physical_core_smt` confirma topologia fisica visible;
`logical_vcpu` declara que el hipervisor solo expone vCPU y deja el conteo
fisico como `n/a`.
Los reportes schema 13 separan la topologia completa del host, la capacidad
efectiva del generador bajo afinidad/cgroup y la topologia del motor en `Engine
Runtime Configuration`. El campo `Engine total process threads` del diagnostico
del scheduler incluye main, auxiliares y cualquier blocking thread, por lo que
no debe interpretarse como cantidad de workers Tokio.

En un host dedicado con concurrencia extrema sostenida puede evaluarse este
perfil explícito:

```dotenv
ULTRA_KV_RUNTIME_WORKER_THREADS=logical
ULTRA_KV_RUNTIME_WORKER_AFFINITY=logical
```

En C124 alcanzó 2,165 millones GET/s, pero consumió más CPU y produjo
aproximadamente nueve veces más cambios de contexto por millón de operaciones
que `auto + none`. Por tanto, `logical + logical` no sustituye el perfil
oficial: requiere evidencia A/B representativa del hardware y la carga
de producción. Un entero continúa permitiendo fijar una cantidad explícita de
workers.

La afinidad acepta `none`, `physical`, `logical` o un cpuset como `0,2-3`. La
afinidad y los intervalos de scheduler del generador de benchmark son
independientes mediante las variables `ULTRA_KV_BENCH_GENERATOR_*`. Cualquier
cambio de workers, afinidad o scheduler debe evaluarse como un cambio de
rendimiento y acompañarse de pruebas de corrección y comparación de recursos.

`ULTRA_KV_RUNTIME_EVENT_INTERVAL=auto` conserva la cadencia del reactor Tokio.
Un entero positivo cambia cuántos ticks del scheduler pueden pasar antes de
consultar I/O y timers. `ULTRA_KV_TCP_BUSY_POLL_MICROS=0` mantiene desactivado
`SO_BUSY_POLL`; en Linux puede probarse un presupuesto pequeño como 25 o 50 us.
El valor no nulo debe coincidir con `net.core.busy_poll`, porque Tokio espera
I/O mediante `epoll`. Busy polling consume CPU cuando no hay trabajo y nunca
debe activarse sin una comparación que incluya throughput, p99, ops/core y
cambios de contexto.
El procedimiento y los criterios de aceptación están en [Ajuste del scheduler
y TCP de HOT](doc/operations/hot-scheduler-tuning.md).

## Almacenamiento

Bitcask implementa log append-only, índice en RAM, replay, rotación,
compactación, checksums y tombstones. Los motores de disco poseen directorios y
ciclos de vida separados:

```dotenv
ULTRA_KV_WARM_DATA_DIR=./data/warm
ULTRA_KV_COLD_DATA_DIR=./data/cold
ULTRA_KV_PERSISTENT_DATA_DIR=./data/persistent
```

Para NVMe de producción, el contrato del repositorio exige:

```dotenv
ULTRA_KV_WARM_STORAGE_BACKEND=io_uring
ULTRA_KV_DIRECT_IO_FALLBACK=deny
ULTRA_KV_ALLOW_BUFFERED_STORAGE=false
```

También deben validarse alineación, soporte real de `O_DIRECT`, tamaño de
buffers, profundidad de cola, límites del filesystem y comportamiento ante
`EAGAIN`, short writes, CQE fallidos y falta de espacio. El backend POSIX con
page cache es un opt-in explícito para desarrollo o comparación, no el perfil
de producción.

Los directorios `data/`, `reports/`, `artifacts/` y `target/` son salida de
runtime y no se versionan.

## Observabilidad

La observabilidad es estrictamente opt-in. Con todos los flags en `false`, el
proceso no debe iniciar exporters, writers, tareas de telemetría, spans ni
estado opcional de métricas.

```dotenv
ULTRA_KV_LOGGING_ENABLED=true
ULTRA_KV_METRICS_ENABLED=true
ULTRA_KV_OTEL_ENABLED=true
ULTRA_KV_PROFILING_ENABLED=false
```

El stack local incluye OpenTelemetry Collector, Prometheus, Tempo, Loki,
Grafana Alloy, Pyroscope, Alertmanager, Blackbox Exporter y Grafana. Para
iniciarlo se requiere una contraseña explícita:

```bash
GRAFANA_ADMIN_PASSWORD='use-un-secreto-local' \
  docker compose -f docker-compose.observability.yml up -d
```

| Servicio | URL local |
|---|---|
| Grafana | `http://127.0.0.1:3000` |
| Prometheus | `http://127.0.0.1:9090` |
| Alertmanager | `http://127.0.0.1:9093` |
| Tempo | `http://127.0.0.1:3200` |
| Loki | `http://127.0.0.1:3100` |
| Pyroscope | `http://127.0.0.1:4040` |
| OTLP gRPC | `http://127.0.0.1:4317` |

Validación de configuración y recorrido end-to-end:

```bash
./scripts/verify_pre5_observability.sh config
./scripts/verify_pre5_observability.sh e2e
```

La existencia del stack y sus archivos no constituye certificación E2E. La
exportación, resiliencia, cardinalidad, correlación, alertas y overhead deben
probarse para el commit y entorno evaluados. Consulte el [runbook de
observabilidad](doc/operations/pre5-observability-runbook.md).

## Pruebas y calidad

### Ciclo habitual

```bash
cargo fmt --check
cargo check --workspace
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
```

### Gates especializados

```bash
# Semántica y arquitectura del motor owner-thread
./scripts/verify_shared_nothing_engine.sh

# Gate de una fase concreta
./scripts/verify_faseN.sh

# Cobertura LLVM rápida o completa
./scripts/test_coverage.sh quick
./scripts/test_coverage.sh full

# Recertificación global previa a Fase 5
./scripts/verify_pre5_recertification.sh quick
./scripts/verify_pre5_recertification.sh e2e
./scripts/verify_pre5_recertification.sh full
```

Los gates `full`, mutation, fuzz, Miri, recovery, soak y caos pueden requerir
toolchains, hardware y varias horas. No eleve silenciosamente los presupuestos
predeterminados de verificación: cuatro CPUs lógicos, cuatro jobs de build y
cuatro jobs de mutation.

La política exige trazabilidad entre requisito, código, pruebas, telemetría y
evidencia. Sin embargo, la última evidencia estructural canónica es anterior a
los cambios de cinco motores, pools SDK y gateway. Por ello no debe afirmarse
que el commit actual tiene cobertura total hasta producir un nuevo reporte
`full` verde. La política normativa está en [gaps de testing y
observabilidad](roadmap/testing_observabilidad_backend_gaps.md).

## Benchmarks

El framework integrado genera JSON, CSV, Markdown, HTML y gráficas SVG. Consulte
todas las opciones con:

```bash
cargo run --release -- benchmark --help
```

### Comparación RAM aislada

La campaña reproducible de HOT, Redis, Valkey y Dragonfly ejecuta `GET` y `PUT`
de forma secuencial. Sólo un motor permanece activo y cargado en cada momento:

```bash
./scripts/run_1_9gb_memory_engine_comparison.sh
```

Sus valores predeterminados son:

- 8.000.000 de claves;
- valores de 256 bytes;
- concurrencias `1,2,4,8`;
- pipeline depth `8`;
- 5 segundos de warm-up;
- 10 segundos de medición;
- 3 repeticiones;
- 60 segundos de enfriamiento entre ejecuciones aisladas.

Puede ajustar la campaña desde `.env`, por ejemplo:

```dotenv
ULTRA_KV_BENCH_MEMORY_DATASET=8000000
ULTRA_KV_BENCH_MEMORY_TARGET=330B
ULTRA_KV_BENCH_MEMORY_VALUE_SIZE=256B
ULTRA_KV_BENCH_MEMORY_PIPELINE_DEPTH=8
ULTRA_KV_BENCH_MEMORY_WARMUP_SECS=5
ULTRA_KV_BENCH_MEMORY_DURATION_SECS=10
ULTRA_KV_BENCH_MEMORY_REPEATS=3
BENCH_ENGINE_MAXMEMORY=8gb
BENCH_MEMORY_LIMIT=10g
```

El script valida capacidad, recrea cada servicio externo, obtiene su PID,
vacía su dataset, detiene el contenedor y conserva un reporte independiente por
motor y escenario. Use `--help` para ver el contrato actualizado:

```bash
./scripts/run_1_9gb_memory_engine_comparison.sh --help
```

### Contadores de hardware

Los ciclos, instrucciones, IPC, fallos de caché y ramas requieren `perf`, PMU
compatible y permisos suficientes. Para evidencia de cierre use modo
`required`, que falla si no puede recoger los eventos solicitados:

```bash
ULTRA_KV_BENCH_PERF_MODE=required \
  ./scripts/run_1_9gb_memory_engine_comparison.sh
```

`auto` permite resultados parciales y `off` evita procesos y overhead de PMU.
Los alias L2 dependen del CPU y deben comprobarse con `perf list` antes de usar
`required`.

### Reglas de interpretación

- preparación, prefill, verificación, warm-up y restauración ocurren fuera de
  la ventana medida;
- el prefill usa `ULTRA_KV_BENCH_PREFILL_CONCURRENCY`, no la concurrencia
  reportada del cliente;
- toda escritura no expirable reconocida debe verificarse byte por byte fuera
  de la medición;
- un error de operación o una escritura ausente invalida el caso;
- compare motores con el mismo dataset, payload, pipeline, afinidad, CPU,
  duración y política de persistencia;
- con pipeline depth 8, la latencia reportada es el RTT del lote atribuido a
  cada una de sus ocho operaciones, no el RTT aislado de una petición;
- loaded RSS no basta para inferir bytes por registro: use el RSS incremental
  después de reset y prefill verificado;
- throughput total no equivale a eficiencia del servidor: revise también
  operaciones por core de motor, CPU user/kernel, context switches, RSS e I/O;
- `diagnose-cache-path` separa costes internos sin TCP, pero nunca representa
  una comparación contra Redis.

### Benchmarks entre VMs

Para una evaluación en AWS, use una VM de cliente común y VMs de servidor con
tipo, CPU, memoria, kernel y almacenamiento equivalentes, dentro de la misma
VPC y preferiblemente la misma zona de disponibilidad. Ejecute cada servidor
por separado para evitar competencia por recursos y registre RTT, ancho de
banda, placement y throttling de la instancia.

Un runner en otra VM no puede leer RSS, `/proc` ni PMU del backend. UltraKV
resuelve esto con un endpoint de metricas autenticado dentro del mismo proceso
HOT. No se inicia `benchmark_metrics_agent`, no se reserva una vCPU y el PID
medido siempre es el propio backend. El endpoint delimita la ventana de CPU,
RSS, I/O, scheduler y `perf` solicitada por el cliente.

El endpoint es estrictamente opt-in. Deshabilitado no abre listener, no crea
tareas, muestreadores ni estado opcional. En la VM UltraKV configure:

```dotenv
ULTRA_KV_BENCH_EMBEDDED_METRICS_ENABLED=true
ULTRA_KV_BENCH_EMBEDDED_METRICS_BIND_ADDR=10.0.0.212:6410
ULTRA_KV_BENCH_EMBEDDED_METRICS_TOKEN=<secreto-aleatorio-compartido>
ULTRA_KV_BENCH_EMBEDDED_METRICS_DISK_DEVICE=
ULTRA_KV_BENCH_EMBEDDED_METRICS_MAX_CONNECTIONS=16
ULTRA_KV_BENCH_EMBEDDED_METRICS_SESSION_TIMEOUT_SECS=120
ULTRA_KV_BENCH_METRICS_AGENT_ENABLED=false
```

Compile e inicie solamente UltraKV. El endpoint se crea y se destruye junto al
backend:

```bash
cargo build --release --locked --bin ultra-kv
./target/release/ultra-kv
```

En la VM cliente use el endpoint de datos y el endpoint embebido. El cliente
lee el mismo `ULTRA_KV_BENCH_EMBEDDED_METRICS_TOKEN` desde su `.env`:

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
  --ultrakv-ram-endpoint 10.0.0.212:6380 \
  --ultrakv-ram-metrics-endpoint 10.0.0.212:6410 \
  --redis-endpoint 10.0.0.213:6379 \
  --redis-metrics-agent-endpoint 10.0.0.213:6410 \
  --output reports/aws_three_vm_get
```

Redis, Valkey y Dragonfly siguen necesitando el sidecar porque sus procesos no
implementan este endpoint. El protocolo de control esta autenticado pero no
cifra el trafico: exponga ambos puertos UltraKV solo por IP privada, limite el
security group al origen de la VM cliente y no los publique a Internet. El
runbook completo esta en `doc/operations/benchmark-metrics-agent.md`.

## Estructura del repositorio

```text
src/domain/                 Entidades, políticas y puertos de repositorio
src/application/            Contratos, motores WARM/COLD/PERSISTENT y pipelines
src/infrastructure/         HOT, Shared-Nothing, Bitcask, POSIX y direct I/O
src/interfaces/             Servidores TCP, DTO y gateway unificado
src/sdk/                    Clientes, sharding y cinco pools independientes
src/bootstrap/              Configuración, telemetría y composition root
src/benchmark_framework/    Runner, generadores, métricas y reportes
src/bin/                    Binarios auxiliares y soak de I/O
benches/                    Microbenchmarks Criterion
tests/                      Integración, concurrencia, recovery y contratos
scripts/                    Gates, campañas y utilidades operativas
doc/                        Arquitectura, seguridad, pruebas y runbooks
observability/              Configuración versionada del stack de telemetría
roadmap/                    Estado, brechas y criterios de cierre
```

La dirección de dependencias apunta hacia `domain`. Infraestructura implementa
puertos y no debe filtrarse en los modelos de dominio. La selección de motor
pertenece a `main` y bootstrap, no a las rutas por petición.

## Seguridad

- No exponga los endpoints TCP a Internet. No hay autenticación, autorización,
  TLS ni rate limiting de producción en el alcance actual.
- Mantenga los binds en loopback o en una red privada confiable con reglas de
  firewall o Security Groups restrictivas.
- Los servicios de `docker-compose.benchmark.yml` son efímeros,
  intencionalmente no autenticados y publicados sólo en loopback. No reutilice
  esa configuración en producción.
- Nunca versione `.env`, credenciales, tokens, claves privadas, direcciones
  privadas, segmentos de datos ni reportes que puedan contener metadatos del
  host.
- Revise `.env.example` cuando agregue una variable soportada y valide el valor
  en el tipo de configuración propietario.
- Ejecute el escaneo local antes de publicar:

```bash
./scripts/check_secrets.sh
```

Las guías de seguridad se encuentran en [`doc/security/`](doc/security/).

## Estado y limitaciones

El repositorio contiene una implementación amplia y tooling profundo, pero no
debe describirse todavía como listo para producción. Los límites relevantes
son:

- los endpoints directos no incorporan por sí solos auth/TLS/ACL; el gateway
  tiene controles, pero su cierre de seguridad y despliegue E2E están pendientes;
- hay prototipos de shard map/RPC/replicación, pero no un cluster integrado al
  runtime ni garantías verificadas de quorum/failover entre nodos;
- Document DB y realtime son servicios de biblioteca en memoria, sin wiring de
  producto, persistencia documental ni transporte realtime;
- no hay implementación de servidor RESP ni compatibilidad de protocolo Redis;
- sin migración o fallback automático entre motores;
- WARM y COLD no ofrecen ACK durable;
- PERSISTENT ofrece durabilidad local, no backup ni durabilidad multi-AZ;
- instrumentación de pools SDK/gateway, health por destino y caos E2E todavía
  requieren cierre completo;
- observabilidad implementada pero pendiente de certificación E2E y presupuesto
  de overhead para el alcance actual;
- el baseline canónico full de cobertura es del 2026-07-29 y no incluye fuentes
  posteriores de Document DB y realtime;
- mutation, soak prolongado y recertificaciones profundas deben repetirse sobre
  el commit que se pretenda liberar;
- resultados de benchmark son específicos del hardware, configuración y
  metodología registrados, no garantías universales.

Consulte la sección de estado de [Estrategias, políticas y
motores](doc/architecture/estrategias-politicas-motores.md) y no cierre una
fase sin evidencia JSON verde para el alcance vigente.

## Documentación

### Arquitectura

- [Auditoría de implementación por código y estado de fases (2026-10-17)](roadmap/auditoria_codigo_estado_fases_2026-10-17.md)
- [Estrategias, políticas y motores](doc/architecture/estrategias-politicas-motores.md)
- [Baseline de motores independientes](doc/architecture/independent-engines-baseline.md)

### Rendimiento

- [Resultados completos: UltraKV HOT frente a Redis, Valkey y Dragonfly](BENCHMARK_RESULTS.md)

### Operación

- [Runbook de observabilidad](doc/operations/pre5-observability-runbook.md)
- [Runbook de restore y disaster recovery](doc/operations/pre5-dr-restore-runbook.md)
- [Runbook de observabilidad de Fase 4](doc/operations/fase4-observability-runbook.md)

### Testing

- [Guía de testing y observabilidad backend](doc/test/testing-observabilidad-backend-guia.md)
- [Matriz de brechas y gates actuales](roadmap/testing_observabilidad_backend_gaps.md)
- [Matriz de release — Fase 8](doc/test/fase8-release-testing-matrix.md)
- [Matriz de cluster — Fase 7](doc/test/fase7-cluster-testing-matrix.md)
- [Matriz de Document DB — Fase 9](doc/test/fase9-document-db-testing-matrix.md)
- [Matriz de realtime — Fase 10](doc/test/fase10-realtime-testing-matrix.md)
- [Matriz de readiness — Fases 11 y 12](doc/test/fase11-12-readiness-matrix.md)
- [Matriz de motores, SDK y gateway](doc/test/independent-engines-sdk-gateway-matrix.md)
- [Matriz Shared-Nothing](doc/test/shared-nothing-engine-testing-matrix.md)
- [Brechas normativas actuales](roadmap/testing_observabilidad_backend_gaps.md)

### Seguridad

- [Guía de seguridad backend](doc/security/GUIA-SEGURIDAD-BACKEND.md)
- [Guía de seguridad de bases de datos](doc/security/GUIA-SEGURIDAD-BASES-DATOS.md)

## Contribución

Antes de modificar comportamiento:

1. Identifique el motor, garantía de ACK y superficie pública afectados.
2. Preserve la dirección de dependencias y los límites entre motores.
3. Añada pruebas de éxito, error, límites e invariantes observables.
4. Ejecute formato, check, tests y Clippy; amplíe a gates profundos según el
   riesgo de concurrencia, persistencia, `unsafe` o protocolo.
5. Actualice configuración, telemetría, matrices y runbooks aplicables.
6. Adjunte evidencia reproducible sin versionar datasets, logs o reportes
   generados.

Use Conventional Commits, por ejemplo:

```text
fix: enforce durable acknowledgements
feat: expose bounded gateway pool metrics
test: cover shared-nothing saturation recovery
```

Un pull request debe describir el comportamiento cambiado, motores afectados,
nueva configuración, pruebas ejecutadas y evidencia de benchmark cuando exista
impacto de rendimiento. No presente una fase como cerrada a partir de una
estimación o de evidencia generada para un scope anterior.

## Licencia

Este repositorio todavía no contiene un archivo `LICENSE`. Hasta definir y
publicar una licencia explícita, el código no debe asumirse como open source ni
como autorizado para uso, copia, modificación o redistribución por terceros.
La licencia debe resolverse antes de una publicación pública o distribución.
