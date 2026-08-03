# Pruebas comparativas de UltraKV

## Preparar los servicios

Inicia Redis, Valkey y DragonflyDB en segundo plano y espera a que estén saludables:

```bash
docker compose -f docker-compose.benchmark.yml up -d --wait
docker compose -f docker-compose.benchmark.yml ps
```

Los puertos locales predeterminados son Redis `6379`, Valkey `6381` y
DragonflyDB `6382`. Los servicios persistentes se levantan por separado para
que no alteren las comparaciones en memoria:

```bash
docker compose -f docker-compose.benchmark.yml --profile persistence \
  up -d --wait redis-aof redis-rdb
docker compose -f docker-compose.benchmark.yml --profile persistence \
  ps redis-aof redis-rdb
```

Redis AOF escucha en `6383` y Redis RDB en `6384`; ambos escriben en las rutas
NVMe declaradas en `.env`. Ejecuta las comparaciones desde la raíz del
repositorio y sin otras cargas intensivas en la máquina. El runner usa
`ULTRA_KV_BENCH_TMPDIR` desde `.env` para los datos temporales de UltraKV,
elimina cada caso exitoso y conserva los informes bajo `--output`.
Los puertos de Compose y los endpoints externos se toman también de `.env`.
Los PID no se guardan allí: se resuelven en cada comando porque cambian al
reiniciar un contenedor.

`--concurrency N` significa N tareas Tokio, N conexiones TCP persistentes y
como máximo N operaciones simultáneas. No hay pipelining: cada conexión espera
la respuesta antes de enviar la operación siguiente. Estas comparaciones son
end-to-end: UltraKV Native/Wincode contra RESP; no aíslan por sí solas el
rendimiento interno de los motores.

## Observabilidad opcional

El perfil `observability` incorpora Tempo, OpenTelemetry Collector,
Prometheus, Alertmanager, Blackbox Exporter, Loki, Grafana Alloy, Pyroscope y
Grafana.
Levántalo solo para validar telemetría; mantenerlo activo durante una
comparación altera CPU, memoria y latencias del host.

Define `GRAFANA_ADMIN_PASSWORD` en `.env` y luego ejecuta:

```bash
docker compose -f docker-compose.observability.yml up -d
docker compose -f docker-compose.observability.yml ps
```

Endpoints locales: Grafana `http://127.0.0.1:3000`, Prometheus
`http://127.0.0.1:9090`, Tempo `http://127.0.0.1:3200`, Loki
`http://127.0.0.1:3100`, Alloy `http://127.0.0.1:12345` y Pyroscope
`http://127.0.0.1:4040`.

`./scripts/verify_pre5_observability.sh e2e` consume esta pila ya levantada. No
ejecuta acciones de ciclo de vida de Docker ni interrumpe servicios.

## UltraKV contra Redis

Se usa `redis_memory` porque el servicio del Compose tiene RDB y AOF
desactivados.

```bash
cargo run --release -- benchmark \
  --engines ultrakv,redis_memory \
  --scenarios get,put,mixed \
  --dataset 16384 \
  --value-size 256 \
  --concurrency 1,2,4,8 \
  --pipeline-depth 1 \
  --warmup-secs 2 \
  --duration-secs 8 \
  --repeats 3 \
  --redis-pid "$(docker inspect -f '{{.State.Pid}}' \
    "$(docker compose -f docker-compose.benchmark.yml ps -q redis)")" \
  --output reports/ultrakv_vs_redis
```

## UltraKV contra Redis por motor y escenario

Estas ejecuciones separan RAM, Disk e Hybrid, y generan un informe distinto
para GET, PUT y Mixed. No ejecutes dos benchmarks simultáneamente. Cada
invocación contiene 24 casos y tarda aproximadamente entre 4 y 6 minutos.
El orden predeterminado `balanced` rota los motores en cada repetición y nivel
de concurrencia; `case_sequence` conserva el orden real. Los reportes separan
CPU, RAM, hilos, migraciones y cambios de contexto del motor y del generador de
carga. `CPU %` es porcentaje de toda la capacidad lógica del host y
`cpu_core_equivalents` expresa cuántas CPU lógicas consumió en promedio.

### RAM: GET

`ultrakv_ram` conserva su identificador histórico dentro del runner. La variable
`ULTRA_KV_BENCH_TARGETED_HOT=true` obliga a iniciar el `HotEngine` oficial con
protocolo v2; sin ella se mide el baseline histórico KvUseCase/DashMap.

```bash
ULTRA_KV_BENCH_TARGETED_HOT=true cargo run --release -- benchmark \
  --engines ultrakv_ram,redis_memory \
  --scenarios get \
  --dataset 16384 \
  --value-size 256 \
  --concurrency 1,2,4,8 \
  --pipeline-depth 1 \
  --warmup-secs 2 \
  --duration-secs 8 \
  --repeats 3 \
  --redis-pid "$(docker inspect -f '{{.State.Pid}}' \
    "$(docker compose -f docker-compose.benchmark.yml ps -q redis)")" \
  --output reports/ram_vs_redis_get
```

### A/B RAM: DashMap contra servidor shared-nothing

Ambos son motores oficiales. `ultrakv_ram` ejecuta `KvUseCase` + DashMap con
HOT/WARM/COLD/PERSISTENT cuando no se activa el modo targeted; con
`ULTRA_KV_BENCH_TARGETED_HOT=true` ejecuta el `HotEngine` oficial.
`ultrakv_ram_shared_nothing` ejecuta RAM/HOT con un
hilo, runtime, listener y `HashMap` por shard. `ShardedKvClient` enruta por hash
estable, conserva una conexión por shard y el servidor rechaza claves enviadas
al propietario incorrecto. No hay MPSC ni oneshot por operación. Ajusta
`ULTRA_KV_SHARED_NOTHING_SHARDS` en `.env` antes de medir.

```bash
ULTRA_KV_BENCH_TARGETED_HOT=true cargo run --release -- benchmark \
  --engines ultrakv_ram,ultrakv_ram_shared_nothing \
  --scenarios get,put,mixed \
  --dataset 16384 \
  --value-size 256 \
  --concurrency 1,2,4,8 \
  --pipeline-depth 1 \
  --warmup-secs 5 \
  --duration-secs 20 \
  --repeats 7 \
  --output reports/ram_shared_nothing_ab
```

No generalices una cifra a todos los workloads. Compara GET, PUT y Mixed para
cada concurrencia relevante, sin ignorar p99/p99.9, errores, CPU, RAM, context
switches ni escalabilidad.
Los reportes schema 12 leen de vuelta toda la precarga y comparan byte a byte
cada GET medido. Un valor ausente, alterado o un fallo de transporte aborta la
campana; no se genera evidencia competitiva a partir de lecturas incorrectas.
También registran RSS vacío post-reset, RSS cargado post-prefill, incremento,
bytes por clave, ops/s por núcleo del motor y ops/s por núcleo total del
benchmark. Las dos medidas de CPU evitan confundir eficiencia del servidor con
el coste extremo a extremo del servidor más el generador.
Schema 11 también registra porcentaje CPU usuario/kernel y cambios de contexto
por millón de operaciones. Con `ULTRA_KV_BENCH_PERF_MODE=auto|required` añade,
por separado para motor y generador, ciclos/op, instrucciones/op, IPC, fallos de
predicción y referencias/fallos L1D, L2 y LLC. `required` aborta si falta un
contador; `auto` conserva el estado `partial` o `unavailable` y su motivo.
Antes de activarlo, valida la herramienta correspondiente al kernel actual:

```bash
sudo apt update
sudo apt install "linux-tools-$(uname -r)" linux-tools-generic
perf --version
perf list | rg 'L1-dcache|LLC|l2_rqsts'
perf stat -e cycles,instructions -- sleep 1
```

No ejecutes Cargo con `sudo`. Si el PID de un proveedor Docker pertenece a
root, define una politica de host basada en `CAP_PERFMON`; mientras no exista,
`auto` lo marcara como `unavailable` y `required` abortara sin publicar cifras
falsas. LLC corresponde a la cache de ultimo nivel, normalmente L3 en este
equipo.

`--pipeline-depth 1` conserva una operación en vuelo por conexión y permite
comparar con los baselines existentes. Para medir pipelining usa el mismo
comando con, por ejemplo, `--pipeline-depth 8`; el runner aplica esa profundidad
tanto a HOT v2 como a Redis/Valkey/Dragonfly RESP. No es otro motor, perfil ni
versión de protocolo. En ese modo p99 representa el RTT del lote atribuido a
cada operación, por lo que no debe compararse directamente con el RTT aislado
de profundidad 1. Shared-Nothing conserva profundidad 1 porque su topología
owner-thread se mide por separado.

En este motor `concurrency=N` significa N tareas y como máximo N operaciones
simultáneas, aunque existan `N * shards` conexiones persistentes. Es un motor
HOT: no implementa WARM, COLD, PERSISTENT ni Bitcask.

Para ejecución normal, configura en `.env` uno de estos valores y usa
`cargo run --release`:

```dotenv
ULTRA_KV_ENGINE=hot
# o, RAM owner-thread
ULTRA_KV_ENGINE=shared_nothing
# o
ULTRA_KV_ENGINE=warm
ULTRA_KV_ENGINE=cold
ULTRA_KV_ENGINE=persistent
ULTRA_KV_ENGINE=gateway
# o, cinco motores y gateway simultáneos
ULTRA_KV_ENGINE=all

# auto=núcleos físicos; logical=CPU lógicas; también acepta un entero
ULTRA_KV_RUNTIME_WORKER_THREADS=auto
```

El segundo modo requiere que el cliente use todos los endpoints definidos en
`ULTRA_KV_SHARED_NOTHING_ENDPOINTS`; `KvClient` contra un único shard no es un
cliente válido para ese runtime.

### A/B Disk: KvUseCase híbrido contra BitcaskEngine directo

`ultrakv_disk` ejecuta la clase COLD mediante DashMap/KvUseCase.
`ultrakv_bitcask` usa el mismo Bitcask y la misma semántica SET eventual/COLD,
pero omite caché, promoción, eviction, WARM y metadatos de transición. Así se
mide la separación del motor sin comparar garantías diferentes.

```bash
cargo run --release -- benchmark \
  --engines ultrakv_disk,ultrakv_bitcask \
  --scenarios get,put,mixed \
  --dataset 16384 \
  --value-size 256 \
  --concurrency 1,2,4,8 \
  --warmup-secs 5 \
  --duration-secs 20 \
  --repeats 3 \
  --output reports/disk_kvusecase_vs_bitcask_engine
```

Ejecuta primero un smoke con `--duration-secs 5 --repeats 1`. El prototipo no
se promueve a motor oficial solo por throughput: también debe mejorar o
preservar p99/p99.9, CPU, RAM, recovery y tasa de errores.

Cada PUT no expirante usa un valor determinista por clave. Después de detener
la medición de tiempo, CPU e I/O, el runner relee todas las claves que
recibieron ACK. Un valor ausente o corrupto, o cualquier operación fallida,
aborta el caso y evita generar evidencia competitiva inválida.

### A/B durable: KvUseCase PERSISTENT contra BitcaskEngine directo

Ambos perfiles ejecutan `sync_data` antes del ACK. Esta comparación no debe
mezclarse con `ultrakv_disk` o `ultrakv_bitcask`, cuyos SET son eventuales.

```bash
cargo run --release -- benchmark \
  --engines ultrakv_persistent,ultrakv_bitcask_persistent \
  --scenarios get,put,mixed \
  --dataset 16384 \
  --value-size 256 \
  --concurrency 1,2,4,8 \
  --warmup-secs 5 \
  --duration-secs 20 \
  --repeats 3 \
  --output reports/persistent_kvusecase_vs_bitcask_engine
```

El benchmark valida el estado visible después de los ACK. La certificación
durable exige además detener el proceso de forma abrupta, reiniciarlo sobre el
mismo directorio y verificar el dataset recuperado.

### Diagnóstico sin TCP: DashMap contra KvUseCase

Este comando no inicia Redis ni servidores UltraKV. Mide `CacheRepository::lookup`
directo y `KvUseCase::get` directo con los mismos datos HOT. Sirve para separar
el coste de la caché del coste de aplicación; no es una comparación competitiva
ni mide codec, SDK, TCP o dispatch del servidor.

```bash
cargo run --release -- diagnose-cache-path \
  --dataset 16384 \
  --value-size 256 \
  --concurrency 1,2,4,8 \
  --warmup-secs 5 \
  --duration-secs 20 \
  --repeats 3 \
  --output reports/cache_path_diagnostic
```

Los valores predeterminados se controlan mediante
`ULTRA_KV_BENCH_CACHE_DIAG_*` en `.env`. El JSON y Markdown quedan bajo un
subdirectorio temporal de `--output`.

### Afinidad opcional para diagnóstico

Las variables de afinidad están vacías por defecto. Para aislar generador y
motores en este host de 8 CPU lógicas, configura antes de crear los
contenedores, por ejemplo:

```dotenv
BENCH_ENGINE_CPUSET=4-7
ULTRA_KV_BENCH_ENGINE_CPUSET=4-7
ULTRA_KV_BENCH_GENERATOR_CPUSET=0-3
```

Recrea los servicios después de cambiar `BENCH_ENGINE_CPUSET` o
`BENCH_CPU_LIMIT`. En esta máquina `BENCH_CPU_LIMIT=8.0` evita limitar los
contenedores a menos CPU lógicas que los procesos UltraKV locales. El runner
aplica la afinidad a motores locales; para motores externos verifica que Docker
ya haya aplicado exactamente el mismo conjunto. Los CPU sets cambian la
metodología y no deben mezclarse con reportes sin afinidad.

### Overhead de observabilidad antes de PUT y Mixed

Metricas, logging, OTEL y profiling son opt-in y estan desactivados por defecto.
Sin esos flags, UltraKV no crea exportadores, subscriber, escritor de logs,
tarea periodica ni contadores/histogramas opcionales. El A/B usa unicamente
UltraKV RAM: el perfil `off` desactiva toda observabilidad y el perfil `on`
activa metricas+OTEL; logging y Pyroscope permanecen apagados para aislar el
costo medido. Alterna el orden por concurrencia y no gestiona contenedores.

```bash
# Solo valida configuracion y salud del collector.
./scripts/benchmark_observability_overhead.sh check

# Smoke corto, no valido como evidencia final.
./scripts/benchmark_observability_overhead.sh quick

# Matriz 1,2,4,8 con 3 repeticiones y presupuestos definidos en .env.
./scripts/benchmark_observability_overhead.sh full
```

La evidencia queda en
`reports/observability_overhead/<UTC>/comparison.json`; `latest.json` apunta al
ultimo corte. El gate exige como maximo 10% de perdida de throughput y 15% de
incremento de p99 por concurrencia. Solo despues de un `full` verde se ejecutan
los escenarios PUT y Mixed. Cada `report.json` registra metricas, logging,
OTEL, profiling y `RUST_LOG`.

### RAM: PUT

```bash
cargo run --release -- benchmark \
  --engines ultrakv_ram,redis_memory \
  --scenarios put \
  --dataset 16384 \
  --value-size 256 \
  --concurrency 1,2,4,8 \
  --warmup-secs 2 \
  --duration-secs 8 \
  --repeats 3 \
  --redis-pid "$(docker inspect -f '{{.State.Pid}}' \
    "$(docker compose -f docker-compose.benchmark.yml ps -q redis)")" \
  --output reports/ram_vs_redis_put
```

### RAM: Mixed

```bash
cargo run --release -- benchmark \
  --engines ultrakv_ram,redis_memory \
  --scenarios mixed \
  --dataset 16384 \
  --value-size 256 \
  --concurrency 1,2,4,8 \
  --warmup-secs 2 \
  --duration-secs 8 \
  --repeats 3 \
  --redis-pid "$(docker inspect -f '{{.State.Pid}}' \
    "$(docker compose -f docker-compose.benchmark.yml ps -q redis)")" \
  --output reports/ram_vs_redis_mixed
```

### Disk: GET

```bash
cargo run --release -- benchmark \
  --engines ultrakv_disk,redis_memory \
  --scenarios get \
  --dataset 16384 \
  --value-size 256 \
  --concurrency 1,2,4,8 \
  --warmup-secs 2 \
  --duration-secs 8 \
  --repeats 3 \
  --redis-pid "$(docker inspect -f '{{.State.Pid}}' \
    "$(docker compose -f docker-compose.benchmark.yml ps -q redis)")" \
  --output reports/disk_vs_redis_get
```

### Disk: PUT

```bash
cargo run --release -- benchmark \
  --engines ultrakv_disk,redis_memory \
  --scenarios put \
  --dataset 16384 \
  --value-size 256 \
  --concurrency 1,2,4,8 \
  --warmup-secs 2 \
  --duration-secs 8 \
  --repeats 3 \
  --redis-pid "$(docker inspect -f '{{.State.Pid}}' \
    "$(docker compose -f docker-compose.benchmark.yml ps -q redis)")" \
  --output reports/disk_vs_redis_put
```

### Disk: Mixed

```bash
cargo run --release -- benchmark \
  --engines ultrakv_disk,redis_memory \
  --scenarios mixed \
  --dataset 16384 \
  --value-size 256 \
  --concurrency 1,2,4,8 \
  --warmup-secs 2 \
  --duration-secs 8 \
  --repeats 3 \
  --redis-pid "$(docker inspect -f '{{.State.Pid}}' \
    "$(docker compose -f docker-compose.benchmark.yml ps -q redis)")" \
  --output reports/disk_vs_redis_mixed
```

### Hybrid: GET

```bash
cargo run --release -- benchmark \
  --engines ultrakv_hybrid,redis_memory \
  --scenarios get \
  --dataset 16384 \
  --value-size 256 \
  --concurrency 1,2,4,8 \
  --warmup-secs 2 \
  --duration-secs 8 \
  --repeats 3 \
  --redis-pid "$(docker inspect -f '{{.State.Pid}}' \
    "$(docker compose -f docker-compose.benchmark.yml ps -q redis)")" \
  --output reports/hybrid_vs_redis_get
```

### Hybrid: PUT

```bash
cargo run --release -- benchmark \
  --engines ultrakv_hybrid,redis_memory \
  --scenarios put \
  --dataset 16384 \
  --value-size 256 \
  --concurrency 1,2,4,8 \
  --warmup-secs 2 \
  --duration-secs 8 \
  --repeats 3 \
  --redis-pid "$(docker inspect -f '{{.State.Pid}}' \
    "$(docker compose -f docker-compose.benchmark.yml ps -q redis)")" \
  --output reports/hybrid_vs_redis_put
```

### Hybrid: Mixed

```bash
cargo run --release -- benchmark \
  --engines ultrakv_hybrid,redis_memory \
  --scenarios mixed \
  --dataset 16384 \
  --value-size 256 \
  --concurrency 1,2,4,8 \
  --warmup-secs 2 \
  --duration-secs 8 \
  --repeats 3 \
  --redis-pid "$(docker inspect -f '{{.State.Pid}}' \
    "$(docker compose -f docker-compose.benchmark.yml ps -q redis)")" \
  --output reports/hybrid_vs_redis_mixed
```

Disk e Hybrid usan el directorio NVMe definido por
`ULTRA_KV_BENCH_TMPDIR` en `.env`. Sus resultados contra Redis representan
comparaciones entre niveles de almacenamiento diferentes y no prueban por sí
solos superioridad del motor interno.

## Persistencia y recuperación de Redis

`redis-aof` usa `appendonly=yes`, `appendfsync=always` y
`no-appendfsync-on-rewrite=no`. En este modo cada escritura confirmada espera
el `fsync`; el gate añade además `WAITAOF` como barrera antes del `SIGKILL`.
`redis-rdb` usa snapshots con checksum. Un `SET` confirmado por RDB no es
durable por operación: la recuperación certificada comienza después del `OK`
de `SAVE`.

La validación de configuración no interrumpe servicios:

```bash
./scripts/verify_redis_persistence.sh config
```

Los siguientes comandos son destructivos únicamente para los contenedores
dedicados indicados. Cargan 256 registros deterministas, calculan SHA-256,
envían `SIGKILL`, recrean el servicio y exigen cantidad y checksum idénticos:

```bash
./scripts/verify_redis_persistence.sh aof
./scripts/verify_redis_persistence.sh rdb
# Ejecuta ambos:
./scripts/verify_redis_persistence.sh full
```

La evidencia queda en `artifacts/verify/redis-persistence/`.

## UltraKV Persistent contra Redis AOF durable

El runner consulta la configuración del endpoint y rechaza `redis_aof` si no
encuentra exactamente `appendonly=yes` y `appendfsync=always`. También usa
`ULTRA_KV_BENCH_REDIS_AOF_DATA_DIR` para atribuir I/O al NVMe. No se ofrece un
motor `redis_rdb` equivalente porque el ACK de `SET` no representa persistencia
durable sin ejecutar `SAVE`.

### Persistencia: GET

```bash
cargo run --release -- benchmark \
  --engines ultrakv_persistent,redis_aof \
  --scenarios get \
  --dataset 16384 \
  --value-size 256 \
  --concurrency 1,2,4,8 \
  --warmup-secs 2 \
  --duration-secs 8 \
  --repeats 3 \
  --redis-aof-pid "$(docker inspect -f '{{.State.Pid}}' \
    "$(docker compose -f docker-compose.benchmark.yml \
      --profile persistence ps -q redis-aof)")" \
  --output reports/persistent_vs_redis_aof_get
```

### Persistencia: PUT

```bash
cargo run --release -- benchmark \
  --engines ultrakv_persistent,redis_aof \
  --scenarios put \
  --dataset 16384 \
  --value-size 256 \
  --concurrency 1,2,4,8 \
  --warmup-secs 2 \
  --duration-secs 8 \
  --repeats 3 \
  --redis-aof-pid "$(docker inspect -f '{{.State.Pid}}' \
    "$(docker compose -f docker-compose.benchmark.yml \
      --profile persistence ps -q redis-aof)")" \
  --output reports/persistent_vs_redis_aof_put
```

### Persistencia: Mixed

```bash
cargo run --release -- benchmark \
  --engines ultrakv_persistent,redis_aof \
  --scenarios mixed \
  --dataset 16384 \
  --value-size 256 \
  --concurrency 1,2,4,8 \
  --warmup-secs 2 \
  --duration-secs 8 \
  --repeats 3 \
  --redis-aof-pid "$(docker inspect -f '{{.State.Pid}}' \
    "$(docker compose -f docker-compose.benchmark.yml \
      --profile persistence ps -q redis-aof)")" \
  --output reports/persistent_vs_redis_aof_mixed
```

## UltraKV contra Valkey

```bash
cargo run --release -- benchmark \
  --engines ultrakv,valkey \
  --scenarios get,put,mixed \
  --dataset 16384 \
  --value-size 256 \
  --concurrency 1,2,4,8 \
  --warmup-secs 2 \
  --duration-secs 8 \
  --repeats 3 \
  --valkey-pid "$(docker inspect -f '{{.State.Pid}}' \
    "$(docker compose -f docker-compose.benchmark.yml ps -q valkey)")" \
  --output reports/ultrakv_vs_valkey
```

## UltraKV contra DragonflyDB

```bash
cargo run --release -- benchmark \
  --engines ultrakv,dragonfly \
  --scenarios get,put,mixed \
  --dataset 16384 \
  --value-size 256 \
  --concurrency 1,2,4,8 \
  --warmup-secs 2 \
  --duration-secs 8 \
  --repeats 3 \
  --dragonfly-pid "$(docker inspect -f '{{.State.Pid}}' \
    "$(docker compose -f docker-compose.benchmark.yml ps -q dragonfly)")" \
  --output reports/ultrakv_vs_dragonfly
```

## Comparación conjunta

```bash
cargo run --release -- benchmark \
  --engines ultrakv,redis_memory,valkey,dragonfly \
  --scenarios get,put,mixed \
  --dataset 16384 \
  --value-size 256 \
  --concurrency 1,2,4,8 \
  --warmup-secs 2 \
  --duration-secs 8 \
  --repeats 3 \
  --redis-pid "$(docker inspect -f '{{.State.Pid}}' \
    "$(docker compose -f docker-compose.benchmark.yml ps -q redis)")" \
  --valkey-pid "$(docker inspect -f '{{.State.Pid}}' \
    "$(docker compose -f docker-compose.benchmark.yml ps -q valkey)")" \
  --dragonfly-pid "$(docker inspect -f '{{.State.Pid}}' \
    "$(docker compose -f docker-compose.benchmark.yml ps -q dragonfly)")" \
  --output reports/ultrakv_vs_all
```

## Escalabilidad hasta concurrencia 64

Caracteriza si la relación UltraKV/Redis cambia por encima de los 8 CPU
lógicos. Tokio programa estas tareas asíncronas; no representan 64 hilos de
CPU dedicados.

```bash
cargo run --release -- benchmark \
  --engines ultrakv_ram,redis_memory \
  --scenarios get,put,mixed \
  --dataset 16384 \
  --value-size 256 \
  --concurrency 1,2,4,8,16,32,64 \
  --warmup-secs 2 \
  --duration-secs 8 \
  --repeats 3 \
  --redis-pid "$(docker inspect -f '{{.State.Pid}}' \
    "$(docker compose -f docker-compose.benchmark.yml ps -q redis)")" \
  --output reports/scaling_ultrakv_ram_vs_redis
```

## Escalado del dataset

Mantiene valores de 256 B y evita mezclar esta variable con payloads grandes.
Los cuatro tamaños siguen diseñados para caber en el límite de 2 GB del
contenedor Redis; el reporte de RAM permite verificarlo.

```bash
cargo run --release -- benchmark \
  --engines ultrakv_ram,redis_memory \
  --scenarios get,put,mixed \
  --dataset 16384,131072,524288,1048576 \
  --value-size 256 \
  --concurrency 1,8,32 \
  --warmup-secs 2 \
  --duration-secs 8 \
  --repeats 3 \
  --redis-pid "$(docker inspect -f '{{.State.Pid}}' \
    "$(docker compose -f docker-compose.benchmark.yml ps -q redis)")" \
  --output reports/dataset_scaling_ultrakv_ram_vs_redis
```

## Escalado del payload

Usa un dataset menor para que 64 KiB y el keyspace de escritura mixta
permanezcan por debajo del límite de memoria de Redis.

```bash
cargo run --release -- benchmark \
  --engines ultrakv_ram,redis_memory \
  --scenarios get,put,mixed \
  --dataset 4096 \
  --value-size 256,4096,65536 \
  --concurrency 1,8,32 \
  --warmup-secs 2 \
  --duration-secs 8 \
  --repeats 3 \
  --redis-pid "$(docker inspect -f '{{.State.Pid}}' \
    "$(docker compose -f docker-compose.benchmark.yml ps -q redis)")" \
  --output reports/payload_scaling_ultrakv_ram_vs_redis
```

## Bitcask: POSIX frente a io_uring/O_DIRECT

Ejecutar en reposo y en momentos consecutivos. Ambos perfiles usan el mismo
dataset, microbatch y verificación byte a byte fuera de la ventana medida. No
mezclar estos resultados con los smoke anteriores al pipeline optimizado.

El runner usa `ULTRA_KV_BENCH_PREFILL_CONCURRENCY=32` desde `.env` para
precargar y verificar mediante conexiones persistentes paralelas. Este valor no
cambia `--concurrency`: durante la ventana medida siguen existiendo exactamente
N tareas, N conexiones y como máximo N operaciones simultáneas. La salida
publica `case X/Y` y las fases `prefill-write`, `prefill-verify`, `warmup`,
`measure`, `post-write-verify` y `completed`.

`ULTRA_KV_BENCH_REUSE_PREPARED_DATASET=true` activa el ciclo preparado para
GET, PUT, Mixed y los escenarios restaurables equivalentes. El runner mantiene
una sesión por motor, precarga y verifica una vez el baseline de lectura, y
ejecuta el warm-up una vez por motor y concurrencia. PUT inicia vacío. Después
de cada warm-up o medición, cada escritura con ACK se relee byte a byte, se
elimina y se vuelve a leer para comprobar su ausencia. TTL, DELETE, eviction y
promotion conservan aislamiento completo por caso.

Después de cada caso se publica `checkpoint.json` de forma atómica junto con
un ETA. El checkpoint permanece si se interrumpe la ejecución y se elimina al
generar correctamente `report.json`; registra progreso y resultados parciales,
pero no permite reanudar un proceso ya terminado.

La campaña completa de 1,9 GB usa este ciclo sin reducir dataset, duración,
repeticiones ni validación:

```bash
./scripts/run_1_9gb_memory_engine_comparison.sh
```

Con los valores actuales de `.env` (`warm-up=5 s`, medición `10 s` y una
repetición), el piso de medición más warm-up es aproximadamente 15 minutos
para GET, PUT y Mixed. Preparación, restauración, reportes y descansos dependen
del hardware.

Los reportes anteriores al runner paralelo no deben compararse con los nuevos.
POSIX e io_uring deben ejecutarse con la misma revisión del binario y el mismo
valor de `ULTRA_KV_BENCH_PREFILL_CONCURRENCY`.

### POSIX/page cache, segmento de 64 MiB

```bash
ULTRA_KV_WARM_STORAGE_BACKEND=posix \
ULTRA_KV_ALLOW_BUFFERED_STORAGE=true \
ULTRA_KV_SEGMENT_MAX_BYTES=64MiB \
cargo run --release -- benchmark \
  --engines ultrakv_bitcask \
  --scenarios get,put,mixed \
  --dataset 16384 \
  --value-size 256 \
  --concurrency 1,2,4,8 \
  --warmup-secs 5 \
  --duration-secs 10 \
  --repeats 3 \
  --output reports/bitcask_posix_segment_64m
```

### io_uring/O_DIRECT, segmento de 64 MiB

```bash
ULTRA_KV_WARM_STORAGE_BACKEND=io_uring \
ULTRA_KV_ALLOW_BUFFERED_STORAGE=false \
ULTRA_KV_DIRECT_IO_FALLBACK=deny \
ULTRA_KV_SEGMENT_MAX_BYTES=64MiB \
cargo run --release -- benchmark \
  --engines ultrakv_bitcask \
  --scenarios get,put,mixed \
  --dataset 16384 \
  --value-size 256 \
  --concurrency 1,2,4,8 \
  --warmup-secs 5 \
  --duration-secs 10 \
  --repeats 3 \
  --output reports/bitcask_direct_segment_64m
```

### Barrido de tamaño de segmento

Ejecutar cada tamaño por separado; no cambiar el valor predeterminado hasta
comparar throughput, p99/p99.9, bytes físicos, rotaciones y compactación.

```bash
for segment in 8MiB 64MiB 256MiB; do
  ULTRA_KV_WARM_STORAGE_BACKEND=io_uring \
  ULTRA_KV_SEGMENT_MAX_BYTES="$segment" \
  cargo run --release -- benchmark \
    --engines ultrakv_bitcask \
    --scenarios get,put,mixed \
    --dataset 16384 \
    --value-size 256 \
    --concurrency 1,2,4,8 \
    --warmup-secs 5 \
    --duration-secs 10 \
    --repeats 3 \
    --output "reports/bitcask_direct_segment_${segment}"
done
```

## Detener los servicios

```bash
docker compose -f docker-compose.benchmark.yml --profile persistence down
```
