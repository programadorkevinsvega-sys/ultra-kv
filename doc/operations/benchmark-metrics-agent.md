# Metricas remotas de benchmark

## Objetivo

El generador no puede leer `/proc`, RSS, scheduler ni PMU de un backend que
vive en otra VM. Para UltraKV, HOT y el runtime `all` exponen opcionalmente el
canal de metricas dentro del propio proceso. El cliente abre sesiones
autenticadas alrededor de cada ventana medida y recibe:

- CPU total, user y kernel;
- RSS promedio y maximo del arbol del proceso;
- cambios de contexto, migraciones y total de hilos;
- workers Tokio, afinidad y topologia disponible de UltraKV;
- bytes de I/O y, si se configura un dispositivo, IOPS y MB/s;
- ciclos, instrucciones, IPC, ramas y cache cuando `perf` esta disponible.

No se crea un agente para UltraKV. El PID objetivo es siempre
`std::process::id()` del backend y no puede ser elegido por el cliente. El
binario `benchmark_metrics_agent` permanece solamente para Redis, Valkey,
Dragonfly y otros procesos externos que no implementan el canal.

Preparacion, prefill, warmup y verificacion quedan fuera de la ventana medida.
El inicio remoto ocurre antes de que la confirmacion llegue al generador y el
cierre cuando el backend recibe `stop`; mantenga el RTT de control
insignificante frente a la duracion del caso.

## Configuracion UltraKV

En cada nodo UltraKV configure `.env`:

```dotenv
ULTRA_KV_BENCH_EMBEDDED_METRICS_ENABLED=true
ULTRA_KV_BENCH_EMBEDDED_METRICS_BIND_ADDR=10.0.0.212:6410
ULTRA_KV_BENCH_EMBEDDED_METRICS_TOKEN=<secreto-de-al-menos-32-bytes>
ULTRA_KV_BENCH_EMBEDDED_METRICS_DISK_DEVICE=
ULTRA_KV_BENCH_EMBEDDED_METRICS_MAX_CONNECTIONS=16
ULTRA_KV_BENCH_EMBEDDED_METRICS_SESSION_TIMEOUT_SECS=120
ULTRA_KV_BENCH_METRICS_AGENT_ENABLED=false
```

Compile e inicie un solo proceso:

```bash
cargo build --release --locked --bin ultra-kv
./target/release/ultra-kv
```

El arranque falla si el endpoint esta habilitado y su direccion, token,
limites, identidad del proceso o topologia del runtime son invalidos. No hay
alias para las antiguas variables UltraKV `*_METRICS_AGENT_*` ni seleccion
alternativa silenciosa.

Con `ULTRA_KV_BENCH_EMBEDDED_METRICS_ENABLED=false`, UltraKV no abre el puerto,
no crea tarea de control, reaper, muestreador ni estado de sesion. El cambio se
aplica al siguiente arranque del backend.

El endpoint usa los workers Tokio existentes. No reserva una vCPU ni cambia la
afinidad del motor. Cuando esta habilitado, su costo de control y muestreo forma
parte del proceso medido; por eso debe mantenerse el mismo valor en todos los
runs comparados.

## Configuracion cliente

El cliente necesita el endpoint y el mismo secreto, pero no inicia listener:

```dotenv
ULTRA_KV_BENCH_ULTRAKV_RAM_ENDPOINT=10.0.0.212:6380
ULTRA_KV_BENCH_ULTRAKV_RAM_METRICS_ENDPOINT=10.0.0.212:6410
ULTRA_KV_BENCH_EMBEDDED_METRICS_TOKEN=<mismo-secreto>
ULTRA_KV_BENCH_METRICS_AGENT_REQUEST_TIMEOUT_MS=10000
ULTRA_KV_BENCH_EMBEDDED_METRICS_ENABLED=false
ULTRA_KV_BENCH_METRICS_AGENT_ENABLED=false
```

Tambien puede pasar los endpoints de forma explicita:

```bash
ULTRA_KV_BENCH_PERF_MODE=off \
./target/release/ultra-kv benchmark \
  --engines ultrakv_ram \
  --scenarios get \
  --dataset 1000000 \
  --value-size 256B \
  --concurrency 1,2,4,8,16,32,64,120 \
  --pipeline-depth 120 \
  --warmup-secs 5 \
  --duration-secs 10 \
  --repeats 3 \
  --reuse-prepared-dataset true \
  --ultrakv-ram-endpoint 10.0.0.212:6380 \
  --ultrakv-ram-metrics-endpoint 10.0.0.212:6410 \
  --output reports/aws_ultrakv_get_p120
```

No use `--engine-cpuset` para intentar modificar una VM remota. Si se define,
el benchmark solo valida el conjunto observado reportado por el backend.

## Motores externos

Redis y otros motores que no implementan el canal siguen usando
`benchmark_metrics_agent`. Ese sidecar conserva el contrato anterior de PID
fijo, ejecutable esperado y CPU reservada:

```dotenv
ULTRA_KV_BENCH_METRICS_AGENT_ENABLED=true
ULTRA_KV_BENCH_METRICS_AGENT_BIND_ADDR=10.0.0.213:6411
ULTRA_KV_BENCH_METRICS_AGENT_TOKEN=<secreto-externo>
ULTRA_KV_BENCH_METRICS_AGENT_TARGET_PID=<pid-host-de-redis>
ULTRA_KV_BENCH_METRICS_AGENT_EXPECTED_EXECUTABLE=redis-server
ULTRA_KV_BENCH_METRICS_AGENT_DISK_DEVICE=
ULTRA_KV_BENCH_METRICS_AGENT_CPUSET=auto
ULTRA_KV_BENCH_METRICS_AGENT_MAX_CONNECTIONS=16
ULTRA_KV_BENCH_METRICS_AGENT_SESSION_TIMEOUT_SECS=120
```

Obtenga el PID host de Redis con:

```bash
REDIS_CONTAINER="$(docker compose -f docker-compose.benchmark.yml ps -q redis)"
docker inspect -f '{{.State.Pid}}' "$REDIS_CONTAINER"
```

En el cliente, Redis usa `ULTRA_KV_BENCH_METRICS_AGENT_TOKEN` y
`--redis-metrics-agent-endpoint`. Esta credencial es independiente de
`ULTRA_KV_BENCH_EMBEDDED_METRICS_TOKEN`.

## Seguridad

Ambos canales usan token obligatorio de al menos 32 bytes, comparacion de
tiempo constante, tramas acotadas, conexiones limitadas, una sola sesion
activa y expiracion automatica. Los tokens se omiten de JSON, checkpoints e
informes.

No hay TLS. Use direcciones privadas, permita el puerto de metricas solamente
desde la VM cliente y no publique el endpoint a Internet. Genere secretos
independientes con:

```bash
openssl rand -hex 32
```

## PMU

Para evidencia con contadores:

```dotenv
ULTRA_KV_BENCH_PERF_MODE=required
ULTRA_KV_BENCH_PERF_L2_REFERENCES_EVENT=l2_rqsts.references
ULTRA_KV_BENCH_PERF_L2_MISSES_EVENT=l2_rqsts.miss
```

Cada host medido debe exponer eventos compatibles y permisos de `perf`.
`required` aborta si falta cualquier contador; `auto` registra la razon y
`off` no inicia `perf`. En plataformas AWS que no exponen PMU, use `off` para
throughput/latencia/CPU y no presente ciclos o instrucciones como disponibles.
