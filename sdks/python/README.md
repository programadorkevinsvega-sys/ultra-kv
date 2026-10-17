# ultrakv-client

Binding de Python para **UltraKV** con API KV de estilo Redis (engine HOT). No
implementa RESP ni es intercambiable con Redis.
El protocolo nativo v2 es binario y se ejecuta en Rust: Python solo abre sockets
TCP, serializa comandos y lee respuestas, reutilizando los bounded pools del SDK
Rust (`EngineClientPool`). La implementación observada conecta al endpoint
directo HOT; no ofrece routing a los cinco motores. Build/distribución y
compatibilidad no se han certificado en esta auditoría. Ver
`roadmap/auditoria_codigo_estado_fases_2026-10-17.md`.

## Instalación

```bash
cd sdks/python
python3 -m venv .venv
.venv/bin/pip install maturin
.venv/bin/maturin develop        # instala el módulo en el venv
# o para distribuir: maturin build --release && pip install target/wheels/ultrakv_client-*.whl
```

## Uso

```python
from ultrakv import UltraKvClient

client = UltraKvClient(host="127.0.0.1", port=6380, pool_size=4)
client.connect()

client.set("name", "Kevin")
client.set("user:1", b'{"id": 1, "name": "Kevin"}', ttl_ms=60_000)

name = client.get("name")       # b'Kevin'
client.exists("name")           # True
client.delete("name")           # True
client.get("name")              # None

stats = client.stats()          # Stats(hits=..., misses=..., items=...)
client.detailed_stats()         # DetailedStats con 32 contadores

client.close()
```

Los valores se aceptan como `str` (se codifican UTF-8) o bytes-like; `get`
devuelve `bytes` (como `redis-py` con `decode_responses=False`).

## API

La superficie cubre operaciones HOT básicas; no expone los cinco pools por
destino del SDK Rust.

| Método | Descripción |
| --- | --- |
| `UltraKvClient(host, port, pool_size, connect_timeout_ms)` | Constructor con kwargs |
| `connect()` | Abre el pool y verifica con ping |
| `set(key, value, ttl_ms=None)` | Escribe un valor con TTL opcional (ms) |
| `get(key)` | Lee un valor; `None` si no existe |
| `delete(key)` | Elimina; `True` si existía |
| `exists(key)` | Comprueba existencia |
| `ping()` | PING/PONG; no devuelve valor |
| `stats()` | Contadores del engine (hits, misses, items) |
| `detailed_stats()` | Contadores completos (32 campos) |
| `close()` | Cierra el pool |

## Publicación PyPI

```bash
cd sdks/python
.venv/bin/maturin build --release
.venv/bin/maturin publish --username __token__ --password <API token>
```

## Notas

- TTL en `u32` (máx. ~49.7 días; en Rust es `u64`).
- El op se llama `delete` porque `del` es palabra reservada en Python
  (en Rust, Node y Go es `del`/`Del`).
- Solo engine hot; la selección multi-engine es una extensión futura.
