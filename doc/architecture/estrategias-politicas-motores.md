# Estrategias, Políticas y Motores de UltraKV

> Estado vigente: existen cinco motores independientes, un SDK común y un
> gateway stateless. La integración funcional focal está verde; los gates
> profundos MI.3-MI.7 y la recertificación global siguen pendientes.
>
> Auditoría estática 2026-10-17: cluster, Document DB y realtime tienen
> componentes de biblioteca pero no están integrados al runtime; ver
> `roadmap/auditoria_codigo_estado_fases_2026-10-17.md`. No se reejecutaron
> gates en esta auditoría.

## Mapa conceptual

- **Motor:** posee el estado y ejecuta las operaciones de un destino.
- **Garantía:** define residencia, durabilidad y momento del ACK del motor.
- **Pipeline:** agrupa y ordena escrituras de un motor de disco.
- **Backend:** ejecuta físicamente POSIX o `io_uring/O_DIRECT`.
- **Gateway:** enruta; no almacena datos ni decide colocación.
- **Perfil de benchmark:** mide una capacidad; no añade motores productivos.

```text
Cliente -> SDK -> frame Native v2 -> motor propietario -> RAM o Bitcask privado
```

## Motores de ejecución

`ULTRA_KV_ENGINE` selecciona un runtime oficial o los inicia todos:

| Runtime | Qué hace | Exclusiones explícitas |
|---|---|---|
| `hot` | Tokio y DashMap con registro compacto, TTL y admisión RAM propia. | Disco y pipeline |
| `shared_nothing` | Shards owner-thread; cada shard posee listener, runtime y `HashMap`. | Disco y canales por petición entre shards |
| `warm` | RAM privada, cola bounded y Bitcask eventual. | Estado HOT y ACK durable |
| `cold` | Bitcask como fuente única y ACK eventual. | Caché, promoción y eviction |
| `persistent` | Bitcask disk-only con ACK posterior al sync durable. | Caché y ACK eventual |
| `gateway` | Enruta v2 mediante cinco pools bounded. No es un motor. | Datos, WAL y políticas |
| `all` | Inicia los cinco motores y el gateway simultáneamente. | Estado compartido entre motores |

### Endpoints oficiales

| Destino | Variable | Endpoint predeterminado |
|---|---|---|
| HOT | `ULTRA_KV_HOT_ENDPOINT` | `127.0.0.1:6380` |
| WARM | `ULTRA_KV_WARM_ENDPOINT` | `127.0.0.1:6381` |
| COLD | `ULTRA_KV_COLD_ENDPOINT` | `127.0.0.1:6382` |
| PERSISTENT | `ULTRA_KV_PERSISTENT_ENDPOINT` | `127.0.0.1:6383` |
| Gateway unificado | `ULTRA_KV_UNIFIED_ENDPOINT` | `127.0.0.1:6390` |
| SHARED_NOTHING | `ULTRA_KV_SHARED_NOTHING_ENDPOINTS` | `127.0.0.1:6400` a `127.0.0.1:6403` |

Con `ULTRA_KV_ENGINE=all` se abren simultáneamente los cinco motores y el
gateway. El endpoint `6390` recibe el mismo protocolo Native v2 y dirige cada operación
según su `target`; no almacena datos ni sustituye al endpoint propietario.

El perfil oficial combina `ULTRA_KV_RUNTIME_WORKER_THREADS=auto` con
`ULTRA_KV_RUNTIME_WORKER_AFFINITY=physical` y debe declararse explícitamente:
usa los núcleos físicos detectados, respeta el presupuesto lógico visible para
el proceso o cgroup y fija cada worker Tokio a un core físico permitido. No
existe fallback; la ausencia de cualquiera de las variables impide el arranque.
Este es el perfil de producción general porque conservó la mejor combinación
de throughput, p99 y scheduler desde C1 hasta C64 en la campaña AWS de afinidad.

`logical + logical` usa todas las CPU lógicas disponibles. Es una alternativa
explícita para hosts dedicados con concurrencia extrema sostenida: alcanzó
2,165 millones GET/s en C124, pero consumió más CPU y generó aproximadamente
nueve veces más cambios de contexto que `auto + none`. Un entero y un cpuset
como `0,2-3` permiten ajustes explícitos que siempre requieren evidencia A/B.
El generador usa su propia variable
`ULTRA_KV_BENCH_GENERATOR_WORKER_AFFINITY`, por lo que cliente y motor no se
confunden. Shared-Nothing conserva su topología owner-thread y no utiliza este
pool Tokio multithread.

Los reportes schema 13 separan RSS vacío post-reset, RSS cargado post-prefill,
bytes incrementales por clave, operaciones por núcleo del motor y operaciones
por núcleo total del benchmark, registran la profundidad de pipeline y separan
topologia del host, CPU disponibles para el generador y workers Tokio observados
del total de threads del proceso. Una
optimización de memoria no se acepta si rompe contratos o degrada los
presupuestos aprobados de throughput y p99.

HOT mantiene un contador global de registros con TTL para no recorrer DashMap
cuando todas las claves son permanentes. GET, SET, DELETE y EXISTS son futuros
inmediatos: SET reserva entradas y bytes mediante CAS, conserva el lock de shard
de DashMap y nunca espera un mutex global. El servidor omite el temporizador de
ejecución de esas operaciones CPU-only, pero mantiene los deadlines de lectura
y escritura TCP. Los buffers de framing se reutilizan por conexión y la
capacidad no se transfiere ni descarta en cada respuesta. La
tabla guarda `DashMap<PackedHotKey, ()>`: la clave y los metadatos viven en un
bloque de control intrusivo, mientras el payload usa una asignación de tamaño
exacto. Para valores de 256 bytes esto evita elevar el payload a la clase de
320 bytes del allocator al concatenarle la clave. GET incrementa el contador
de referencias del bloque, devuelve `EngineValue` sin copiar y lo escribe en
la respuesta V2 sin copiar el payload. El binario usa el backend v2 soportado
por `mimalloc` y HOT crea una potencia de dos de shards equivalente al
paralelismo lógico disponible, con mínimo dos. Esto evita el multiplicador
predeterminado de cuatro shards por CPU de DashMap y el redondeo de cada tabla
interna a clases de asignación sobredimensionadas.

El transporte Native v2 decodifica cada header una vez, recorre los frames con
un cursor y avanza el buffer una vez por lote. Acumula respuestas en orden hasta
el primer límite de operaciones, bytes, tiempo o `WouldBlock`. GET retiene el
`EngineValue` y usa escritura vectorizada para no copiar el payload al buffer de
salida. Entonces realiza un solo `flush`; no existe una ruta de compatibilidad paralela.
HOT conserva DashMap compartido y no usa `LocalSet`: convertir sus conexiones
en owner-thread duplicaría la topología que ya ofrece Shared-Nothing.

SharedNothingEngine es un quinto motor, no un backend interno de HotEngine.
Usa FNV-1a estable y `ShardedKvClient` conserva conexiones con todos los
shards. El socket y el `HashMap` permanecen en el mismo owner thread, sin MPSC,
oneshot ni locks entre shards por petición.

WARM, COLD y PERSISTENT poseen repositorio, pipeline, directorio y ciclo de
vida separados. Comparten contratos y puertos físicos versionados, nunca datos
ni búsquedas. La misma clave puede existir con valores diferentes en los cinco
motores.

### Contrato común

`KvEngine` define la semántica interna estática. Native v2 usa opcodes fijos,
correlación ordenada por conexión y payloads binarios directos; no usa Wincode, CRC ni construye
`EngineRequest`/`EngineResponse` en el hot path. GET, DEL y EXISTS entregan al
motor slices prestados del buffer de conexión. SET separa `key` y `value` como
slices prestados después de leer su prefijo fijo. Los endpoints directos
infieren el motor por puerto y omiten `target`; sólo el gateway recibe
`target:u8` y lo enruta. El protocolo no expone `StorageClass` ni
`SET_POLICY`. `UltraKvClient` ofrece `hot`, `shared_nothing`, `warm`, `cold` y
`persistent` mediante pools bounded independientes. Los DTO públicos se
conservan únicamente en los bordes semánticos y de batch del SDK.

No hay `Box<dyn Engine>`, futuros boxed, fallback, lookup cruzado ni selección
de motor dentro de las implementaciones. Todos los endpoints oficiales usan el
único protocolo Native v2.

## Garantías por motor

| Motor | Residencia y ACK | Consecuencia |
|---|---|---|
| HOT | Solo RAM; ACK al publicar. | Máxima velocidad; pierde datos al reiniciar y rechaza al saturarse. |
| SHARED_NOTHING | Solo RAM owner-thread; ACK al publicar en el shard propietario. | Escala por shard; pierde datos al reiniciar. |
| WARM | Publica en RAM y confirma al admitir la escritura eventual en su cola. | Ventana de pérdida antes de persistir; solo evicta versiones persistidas. |
| COLD | Bitcask como fuente única; ACK después del append eventual. | Sin caché; el ACK no implica sync durable. |
| PERSISTENT | Bitcask como fuente única; ACK después de sync/CQE durable. | Mayor latencia y durabilidad local confirmada. |

Mover una clave entre motores exige una operación explícita futura de
exportación, copia y verificación. Un `GET` nunca consulta otro destino.

## Pipeline WARM

| Componente | Qué hace |
|---|---|
| Pipeline bounded | Transporta cambios WARM desde RAM hasta disco mediante colas de capacidad limitada y conserva el orden por clave. |
| Batching adaptativo | Ajusta el deadline por presión de cola y ocupación previa: mínimo en baja carga, inmediato al llenar capacidad y mayor bajo carga sostenida. |
| Retry | Reintenta fallos temporales con presupuesto, backoff y límite explícitos. |
| Backpressure | Rechaza o devuelve timeout cuando la cola está llena; la RAM no crece sin límite. |
| Shutdown y recovery | Cierra admisiones, drena operaciones, sincroniza Bitcask y recupera únicamente las secuencias persistidas. |

El ACK WARM ocurre después de aceptar la operación en la cola, no después del
I/O. Una operación que no puede encolarse revierte la publicación en RAM.

## Almacenamiento físico

| Componente | Qué hace |
|---|---|
| Bitcask | Log append-only con índice en RAM. Implementa replay, rotación, compactación, checksums y tombstones. |
| POSIX | Perfil buffered exclusivamente comparativo; exige `ULTRA_KV_ALLOW_BUFFERED_STORAGE=true`. |
| `io_uring` y `O_DIRECT` | Backend directo: escritura por SQE y lectura posicional alineada sin page cache. |
| Descriptores y pools | Mantiene segmentos abiertos y reutiliza buffers alineados con espera acotada y error tipado. |
| Microbatch | Agrupa SET por operaciones, bytes y tiempo; un lote durable hace un solo sync. |
| Compactor | Comprueba umbrales en background; la publicación todavía serializa con el writer. |
| Cero asignaciones | Garantía medida en rutas concretas después del warm-up; reduce presión del allocator y variación de latencia. |

El backend directo contempla alineación, short writes, `EAGAIN`, CQE y
cancelación. Producción usa `fallback=deny`; cualquier uso de page cache
requiere opt-in explícito. Cambiar el backend físico no cambia las
garantías declaradas por HOT, WARM, COLD o PERSISTENT.

## Gestión de RAM

La tabla siguiente describe el comportamiento histórico de `KvUseCase`, que
se conserva como baseline de pruebas y benchmark. En los motores oficiales,
HOT y Shared-Nothing son RAM-only, WARM gestiona solo su propia eviction y COLD
y PERSISTENT no promocionan datos.

| Estrategia | Qué hace |
|---|---|
| Promoción | Copia a RAM una clave almacenada en disco cuando la política lo permite y alcanza el umbral de lecturas. |
| Eviction | Retira copias de RAM bajo presión de capacidad. HOT se excluye; WARM solo puede salir después de persistirse; COLD y PERSISTENT conservan el disco como fuente primaria. |

### Capacidad transversal y unidades

`ULTRA_KV_MEMORY_LIMIT` gobierna HOT, WARM y Shared-Nothing. Cada proceso
calcula su presupuesto; Shared-Nothing lo reparte exactamente entre shards.
`ULTRA_KV_CACHE_MAX_ENTRIES=auto` elimina el límite artificial por cantidad y
conserva la memoria como restricción principal. Un entero explícito sigue
disponible como segundo guard operacional. COLD y PERSISTENT usan RAM solo para
índices y pools bounded de I/O, no para valores promovidos.

Los valores admitidos son:

| Forma | Significado | Ejemplo |
|---|---|---|
| `KB`, `MB`, `GB`, `TB` | Unidades decimales | `1.9GB` = 1.900.000.000 bytes |
| `KiB`, `MiB`, `GiB`, `TiB` | Unidades binarias | `2GiB` = 2.147.483.648 bytes |
| `%` | Porcentaje de la menor capacidad entre host y cgroup | `80%` |
| `auto` | Capacidad efectiva menos `ULTRA_KV_MEMORY_RESERVE` | `auto` y `1GiB` |

`%` y `auto` solo aplican al presupuesto de RAM. Los demás límites expresados
en bytes aceptan tamaños absolutos legibles: claves, valores, frames TCP,
lotes WAL, alineación y buffers directos, segmentos, compactación, pools de
lectura, datasets de soak y payloads de benchmark. Los conteos de entradas,
workers, conexiones, operaciones, profundidad y tiempos permanecen como
enteros porque no representan bytes.

UltraKV convierte los tamaños a bytes con overflow y fracciones de byte
rechazados. `auto` detecta `/proc/meminfo` y los límites cgroup v1/v2, por lo
que un contenedor no hereda accidentalmente toda la RAM del host. El
presupuesto controla los datos KV estimados de forma conservadora; no es un
hard limit exacto del RSS. La reserva deja espacio para runtime, allocator,
índices Bitcask, colas y pools de I/O.

Los bytes incrementales por clave de un benchmark son RSS, no el tamaño exacto
del registro HOT: incluyen capacidad de DashMap, fragmentación, páginas
retenidas por mimalloc y memoria del runtime. Solo deben compararse con proceso
fresco, dataset, claves, payload y preparación idénticos. Para un payload de
256 bytes, las claves de lectura de la campaña agregan 19 bytes antes de contar
índices o metadatos: el piso sin compresión ni deduplicación es 275 bytes por
clave. Por eso `200 B/clave` no es un objetivo físicamente válido para ese
dataset. El criterio vigente es `<=330 B/clave` sin compresión, deduplicación ni
copia en GET. El layout compacto estima aproximadamente 323 B/clave para ese
caso, pero esa cifra no es evidencia RSS. El baseline medido antes del cambio
fue `530,65 B/clave` para HOT con 8.000.000 de claves; debe repetirse la campaña
idéntica antes de declarar alcanzado el objetivo o ausencia de regresión.
La campaña compacta inicial de 1.000.000 de claves registró `362,95 B/clave`.
Después de seleccionar `mimalloc` v2 y ocho shards sobre ocho CPU, la campaña
schema 11 `1785626761354` midió `322,73 B/clave`: 20,81 MiB vacíos, 328,59 MiB
cargados y 307,78 MiB incrementales. Superó el criterio `<=330 B/clave` por
7,27 bytes y quedó 13,74% por debajo de Redis (`374,14 B/clave`) para
GET/1.000.000/payload 256/pipeline 8. No se configuró
`MIMALLOC_PURGE_DELAY=0`. Esta evidencia no cierra todavía el perfil de
8.000.000 de claves, PUT ni los contadores PMU requeridos.

## Observabilidad

La observabilidad existente registra RED/USE para TCP, motores y almacenamiento,
además de logs y trazas de WARM, Bitcask, WAL, TTL, direct I/O y shutdown. La
instrumentación específica de pools SDK/gateway, health por destino y caos E2E
forma parte del cierre pendiente de MI.6/MI.7. OTEL, Prometheus, Tempo, Loki,
Grafana y Pyroscope son herramientas operacionales; no son motores.

Cuando la telemetría está desactivada por configuración, no se inicializan sus
exportadores ni la instrumentación operacional opcional.
Cuando está activada, `ultrakv_cache_memory_bytes{kind="used|limit"}` expone
el consumo y presupuesto con cardinalidad fija en ambos motores RAM. El TCP v2
también publica lotes, operaciones por lote, bytes por lote y errores con
cardinalidad fija; si métricas y OTEL están desactivados no crea esos estados ni
exportadores.

## Perfiles del benchmark

El runner expone perfiles para ejecutar comparaciones equivalentes:

- UltraKV: `ultrakv_ram`, `ultrakv_ram_shared_nothing`, `ultrakv_disk`,
  `ultrakv_hybrid`, `ultrakv_persistent`, `ultrakv_bitcask` y
  `ultrakv_bitcask_persistent`.
- Externos: `redis_memory`, `redis_aof`, `valkey`, `dragonfly` y `keydb`.

`ultrakv_disk`, `ultrakv_hybrid`, `ultrakv_persistent` y los perfiles
`ultrakv_bitcask*` ejercitan implementaciones históricas para comparación. No
son valores productivos de `ULTRA_KV_ENGINE`. Redis, Valkey, Dragonfly y KeyDB
son comparadores externos, no motores internos de UltraKV.

`ultrakv_bitcask` inicia el prototipo directo en modo eventual/COLD.
`ultrakv_disk` conserva la ruta DashMap/KvUseCase con clase COLD. Compararlos
permite medir el costo o beneficio de separar el motor sin cambiar la garantía
de SET. `ultrakv_bitcask_persistent` hace lo mismo en modo durable/PERSISTENT
y su par equivalente es `ultrakv_persistent`.

Fuera de la ventana medida, el runner relee todas las claves que recibieron un
ACK de PUT no expirante y compara su valor determinista byte por byte. Un fallo
de operación o una escritura ausente/corrupta invalida el caso.

## Estado de implementación y cierre

Los cinco motores, protocolo Native v2, SDK agregado, gateway, pipeline, Bitcask,
POSIX y direct I/O están implementados. `ULTRA_KV_ENGINE=all` y el E2E focal
demuestran uso simultáneo sin estado cruzado. El cierre indica que el alcance
superó todos sus gates y conserva evidencia vigente; implementación no equivale
a recertificación.

- 4.A, 4.B, 4.C, 4.1.A, 4.1.B y 4.1.C tienen evidencia de cierre focal.
- HotEngine y SharedNothingEngine tienen gates focales verdes, registros
  compactos y procesos/endpoints distintos.
- WarmEngine, ColdEngine y PersistentEngine tienen estado, Bitcask, pipeline,
  directorio, endpoint y shutdown propios; falta su certificación profunda.
- El protocolo Native v2 tiene cinco targets. El último artefacto MI.1 mutation reporta
  cero sobrevivientes; faltan cobertura vigente, fuzz y overhead para cerrar.
- `UltraKvClient` mantiene cinco pools bounded y el gateway otros cinco pools
  aislados. Saturación, reconexión, namespace y direct/unified tienen tests
  focales; faltan health, observabilidad y caos completos.
- BitcaskEngine tiene contrato, límites, fallos, recovery durable, TCP/SDK y
  targets eventual y durable de benchmark. También tiene pread persistente,
  pool bounded, microbatch ACK-aware y compactación fuera del append; sigue
  siendo un prototipo no recertificado.
- 4.D, 4.1.D y 4.1.E están implementadas y pendientes de sus gates profundos.
- Las Fases 0 a 4.1 siguen implementadas, pero no recertificadas globalmente
  bajo el gate pre-Fase 5.

## Reglas de interpretación

1. Elegir **target/motor** define namespace, topología y garantía.
2. Elegir **backend de disco** define el mecanismo físico de escritura.
3. Elegir **perfil de benchmark** solo define qué capacidad se mide.
4. No se deben comparar perfiles como si todos ofrecieran las mismas garantías.
