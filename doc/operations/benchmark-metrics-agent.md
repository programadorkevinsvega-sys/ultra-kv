# Agente remoto de metricas de benchmark

## Objetivo

`benchmark_metrics_agent` recoge las metricas del proceso servidor en su propia
VM mientras el generador ejecuta la carga desde una tercera VM. El endpoint del
motor sigue transportando GET/PUT; el endpoint del agente transporta solamente
control y resultados de observabilidad.

El agente mide el arbol de un unico PID configurado:

- CPU total, user y kernel;
- RSS promedio y maximo, incluido RSS incremental durante preparacion;
- cambios de contexto voluntarios e involuntarios;
- migraciones y numero total de hilos del proceso;
- para UltraKV, workers solicitados, workers Tokio observados, afinidad y
  topologia de CPU permitida;
- bytes de I/O del proceso y, si se configura un dispositivo, IOPS y MB/s;
- ciclos, instrucciones, IPC, ramas y cache mediante `perf` en modo `auto` o
  `required`.

Preparacion, prefill, warmup y verificacion permanecen fuera de la ventana
medida. El inicio remoto ocurre antes de que la confirmacion del agente llegue
al generador y el cierre cuando el agente recibe `stop`; por eso el RTT de
control debe ser insignificante frente a la duracion del caso.

## Seguridad

El agente no permite elegir PID, dispositivo ni comandos en cada peticion.
Estos quedan fijados al arrancar. El runner solo envia el modo PMU y el par de
alias L2, que vuelven a validarse en el servidor antes de invocar `perf`.
Tambien valida el ejecutable y el tiempo de inicio de `/proc/<pid>/stat`, por lo
que un PID reutilizado invalida el agente hasta reiniciarlo.

Cuando el ejecutable objetivo es exactamente `ultra-kv`, el agente exige
`ULTRA_KV_RUNTIME_WORKER_THREADS` y `ULTRA_KV_RUNTIME_WORKER_AFFINITY`, resuelve
ambas contra el `Cpus_allowed_list` real y cuenta los threads
`ukv-worker-*`. Una diferencia entre configuracion y observacion aborta el
arranque del agente. No existe un valor alternativo ni una inferencia basada en
el numero total de threads del proceso.

La topologia se identifica como `physical_core_smt` cuando `/proc/cpuinfo`
permite agrupar CPU por socket/core. Si el guest solo publica vCPU, se informa
`logical_vcpu` y los nucleos fisicos disponibles quedan como `n/a`.

El control usa un token obligatorio de al menos 32 bytes, comparacion de tiempo
constante, tramas de hasta 64 KiB, conexiones acotadas, una sola sesion activa
y expiracion automatica. El token se omite de JSON, checkpoints e informes.

## Aislamiento de CPU

`ULTRA_KV_BENCH_METRICS_AGENT_CPUSET` acepta `auto`, `none` o una unica CPU.
Use `auto` para evidencia competitiva. El agente:

1. cruza la afinidad permitida con las CPU online publicadas en `/proc/stat`;
2. cuando existe topologia fisica, descarta cada CPU cuyo nucleo o hilos SMT
   puedan ser usados por el motor;
3. cuando el hipervisor no publica topologia, usa cada vCPU online como unidad
   de aislamiento del scheduler invitado;
4. mide durante 100 ms la actividad de los candidatos y elige el menos ocupado;
5. fija su unico hilo a esa CPU;
6. rechaza solicitudes posteriores si el motor vuelve a invadir el grupo.

El agente no cambia la afinidad del motor. Antes de arrancarlo, reserve un
nucleo fisico completo cuando la plataforma publique esa informacion. Compare
CPU activas, afinidad, core e hilos SMT:

```bash
lscpu -e=CPU,CORE,SOCKET,ONLINE
grep Cpus_allowed_list /proc/self/status
grep '^cpu[0-9]' /proc/stat
```

En una VM de ocho CPU donde `CPU 7` no comparte `CORE` con ninguna CPU usada
por el motor, el patron seria:

```bash
taskset -c 0-6 ./target/release/ultra-kv
```

Si `CPU 7` comparte core fisico con, por ejemplo, `CPU 3`, excluya ambos del
motor y use las restantes. Ejecute el agente desde una shell sin ese `taskset`,
para que conserve acceso a la CPU reservada.

En una VM que no expone `CORE`/SMT, reserve una vCPU completa. Esto evita que el
motor y el agente compartan una CPU logica dentro del guest, pero no demuestra
aislamiento respecto al nucleo fisico ni a otros tenants del host. En una VM
sin una vCPU adicional, aumente el numero de vCPU o use `none` solo para
diagnostico, dejando constancia de que agente y motor comparten CPU.

No hay TLS. Use exclusivamente direcciones privadas de la VPC y un security
group que permita el puerto del agente solo desde la VM cliente. Para generar
el secreto:

```bash
openssl rand -hex 32
```

Guarde el resultado solamente en `.env` de las tres VM.

## VM de UltraKV

Configure el token, bind privado y limites en `.env`. Con el lanzador combinado
no necesita calcular el cpuset ni actualizar `TARGET_PID`: esas dos propiedades
se resuelven en cada arranque.

Inspeccione primero la decision sin iniciar procesos:

```bash
./scripts/run_ultrakv_with_metrics_agent.sh --dry-run
```

Luego inicie HOT y el agente con un solo comando:

```bash
./scripts/run_ultrakv_with_metrics_agent.sh
```

El script filtra primero CPU offline, selecciona el core fisico/SMT menos
ocupado cuando la topologia esta visible y, si el hipervisor la oculta, reserva
la vCPU online menos ocupada. Luego restringe UltraKV al resto, inyecta su PID
al agente, muestra ambos PID y mantiene los dos procesos unidos. `Ctrl+C`
detiene ambos. Si cualquiera termina inesperadamente, el otro tambien se
detiene para evitar una campaña sin medicion.

La configuracion relevante es:

```dotenv
ULTRA_KV_BENCH_METRICS_AGENT_ENABLED=true
ULTRA_KV_BENCH_METRICS_AGENT_BIND_ADDR=10.0.0.212:6410
ULTRA_KV_BENCH_METRICS_AGENT_TOKEN=<secreto>
ULTRA_KV_BENCH_METRICS_AGENT_TARGET_PID=<pid-ultrakv>
ULTRA_KV_BENCH_METRICS_AGENT_EXPECTED_EXECUTABLE=ultra-kv
ULTRA_KV_BENCH_METRICS_AGENT_DISK_DEVICE=
ULTRA_KV_BENCH_METRICS_AGENT_CPUSET=auto
ULTRA_KV_BENCH_METRICS_AGENT_MAX_CONNECTIONS=16
ULTRA_KV_BENCH_METRICS_AGENT_SESSION_TIMEOUT_SECS=120
```

El backend y el agente deben cargar el mismo archivo de entorno. El arranque
combinado ya cumple este contrato. Al iniciar correctamente, ambos imprimen la
topologia efectiva. El reporte schema 12 la presenta por separado de `Engine
total process threads`, que incluye main, auxiliares y blocking threads.

El valor estático de `TARGET_PID` se ignora únicamente dentro del lanzador. Para
arranque manual, siga usando el flujo explícito:

```bash
taskset -c <cpus-del-motor> ./target/release/ultra-kv
# Actualice TARGET_PID con el PID anterior desde otra terminal.
./target/release/benchmark_metrics_agent
```

## VM de Redis

Obtenga el PID del host, no el PID interno del contenedor:

```bash
REDIS_CONTAINER="$(docker compose -f docker-compose.benchmark.yml ps -q redis)"
docker inspect -f '{{.State.Pid}}' "$REDIS_CONTAINER"
```

Use ese valor como `TARGET_PID`, cambie el bind a la IP privada de la VM Redis
y configure `EXPECTED_EXECUTABLE=redis-server`. Para AOF, defina ademas el
dispositivo real observado en `/proc/diskstats`, por ejemplo `nvme0n1`.

Reserve tambien el core del agente para Redis. Puede fijar el contenedor antes
de obtener su PID; el ejemplo debe ajustarse a la topologia real de la VM:

```bash
docker update --cpuset-cpus "<cpus-del-motor>" "$REDIS_CONTAINER"
```

Para ejecuciones reproducibles, declare el mismo cpuset en el servicio de
Compose utilizado por la VM en vez de depender de un ajuste manual posterior.

Si el contenedor se recrea, su PID cambia: actualice `.env` y reinicie el
agente. La comprobacion de identidad evita medir accidentalmente otro proceso.

## VM cliente

Mantenga el listener local desactivado y configure el secreto compartido:

```dotenv
ULTRA_KV_BENCH_METRICS_AGENT_ENABLED=false
ULTRA_KV_BENCH_METRICS_AGENT_TOKEN=<secreto>
ULTRA_KV_BENCH_METRICS_AGENT_REQUEST_TIMEOUT_MS=10000
```

Ejecute la campaña con ambos pares de endpoints. En este modo no use
`--redis-pid` ni `--engine-cpuset`: la afinidad se aplica en la VM servidor. Si
define `--engine-cpuset`, el runner solamente valida que el agente reporte el
mismo conjunto; no puede modificarlo remotamente.

Para exigir PMU completa en ambos servidores y en el generador:

```dotenv
ULTRA_KV_BENCH_PERF_MODE=required
ULTRA_KV_BENCH_PERF_L2_REFERENCES_EVENT=l2_rqsts.references
ULTRA_KV_BENCH_PERF_L2_MISSES_EVENT=l2_rqsts.miss
```

Cada VM debe tener `perf`, eventos compatibles y permisos de
`perf_event_paranoid`. `required` aborta la campaña si cualquier contador
solicitado no queda completo; `auto` registra la razon y `off` no inicia
`perf`.

## Desactivacion

Cambie en la VM servidor:

```dotenv
ULTRA_KV_BENCH_METRICS_AGENT_ENABLED=false
```

Al ejecutar el binario, este confirma que esta desactivado y termina sin abrir
puertos ni crear muestreadores. Un agente que ya esta corriendo debe detenerse
con `Ctrl+C`; los cambios de `.env` se aplican al siguiente inicio.
