---
title: Python
description: "Casos de uso del SDK de Python para UltraKV: conexión, CRUD con TTL, concurrencia y telemetría."
---

Casos de uso del SDK de Python para UltraKV (`ultrakv`). Es un binding PyO3
del SDK Rust: el protocolo nativo v2 corre en Rust y Python reutiliza los
bounded pools (`EngineClientPool`). Ofrece operaciones KV de estilo Redis para
el engine HOT, pero habla el protocolo nativo binario UltraKV v2: no implementa
RESP ni es intercambiable con Redis/redis-py. `get` devuelve `bytes`.

## Instalación

```bash
cd sdks/python
python3 -m venv .venv
.venv/bin/pip install maturin
.venv/bin/maturin develop        # instala el módulo en el venv
# o para distribuir:
.venv/bin/maturin build --release
.venv/bin/pip install target/wheels/ultrakv_client-*.whl
```

## Conexión

El constructor configura el pool y `connect()` lo abre y verifica con un ping:

```python
from ultrakv import UltraKvClient

client = UltraKvClient(host="127.0.0.1", port=6380, pool_size=4)
client.connect()
client.ping()
```

Parámetros del constructor: `host` (por defecto `127.0.0.1`), `port`
(`7777`), `pool_size` (16 conexiones, debe ser > 0) y
`connect_timeout_ms` (5000 ms, timeout de adquisición del pool).

## CRUD

Las claves son `str` (UTF-8); los valores se aceptan como `str` o bytes-like:

```python
client.set("name", "Kevin")
client.set("user:1", b'{"id": 1, "name": "Kevin"}')

name = client.get("name")        # b'Kevin'
client.exists("name")            # True
client.delete("name")            # True (False si no existía)
client.get("name")               # None
```

`get` devuelve `bytes` o `None`; decodifica como en `redis-py`:

```python
value = client.get("name")
text = value.decode() if value is not None else ""
```

## Caché con TTL

Caso de uso: sesiones y caché con expiración. El TTL se expresa en
milisegundos (u32; máximo ~49.7 días):

```python
# Sesión válida 30 minutos
client.set("session:42", b"payload", ttl_ms=1_800_000)

# TTL corto para métricas efímeras
client.set("flash", "v", ttl_ms=500)
```

La expiración es perezosa (además del barrido interno): una clave vencida
devuelve `None` en la siguiente lectura.

## Concurrencia

Un mismo cliente se comparte entre hilos: el pool de conexiones es acotado
(`pool_size`) y las operaciones se serializan en el runtime Tokio del binding:

```python
from concurrent.futures import ThreadPoolExecutor

def put(i: int):
    client.set(f"key-{i}", f"value-{i}")
    assert client.get(f"key-{i}") == f"value-{i}".encode()
    client.delete(f"key-{i}")

with ThreadPoolExecutor(max_workers=32) as pool:
    list(pool.map(put, range(10_000)))
```

## Telemetría y observabilidad

Caso de uso: calcular el hit rate de la caché y vigilar la persistencia:

```python
stats = client.stats()                 # hits, misses, items
total = stats.hits + stats.misses
hit_rate = stats.hits / total if total else 1.0
print(f"hit_rate={hit_rate:.2f} items={stats.items}")

detailed = client.detailed_stats()     # 32 contadores
print(
    "wal_flushes:", detailed.wal_flush_count,
    "durable_writes:", detailed.durable_write_count,
    "compactions:", detailed.compaction_count,
    "segments:", detailed.segment_count,
)
```

`detailed_stats()` expone los 32 campos del `DetailedEngineStats` de Rust:
TTL (`ttl_sweep_removals`), disco (`disk_reads`, `disk_writes`, `bytes_*`),
WAL (`wal_flush_*`, `wal_pending_writes`, `wal_sync_failure_count`),
compacción (`compaction_*`, `segment_*`), eviction/promoción con latencias y
`cache_items`/`disk_items`.

## Manejo de errores

```python
# Antes de connect() o después de close()
client.get("k")
# RuntimeError: not connected; call connect() first

# Configuración inválida
UltraKvClient(pool_size=0)
# ValueError: pool_size must be greater than zero
```

Las operaciones lanzan `ValueError` para errores de configuración/request y
`RuntimeError` para el resto (errores de E/S, del protocolo o del motor).

## Cierre

```python
client.close()   # cierra todas las conexiones del pool
```

## Notas

- Solo engine hot (RAM); la selección multi-engine es una extensión futura.
- El método se llama `delete` porque `del` es palabra reservada en Python
  (en Rust, Node y Go es `del`/`Del`).
- La superficie es idéntica al [SDK Rust](/drivers/rust/): solo existen los
  métodos que existen en Rust.
