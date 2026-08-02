---
title: Python
description: Conexión e inserción masiva desde Python con el cliente de UltraKV.
---

Ejemplos de uso del cliente de UltraKV desde Python.

## Conexión básica

```python
from ultrakv import UltraKvClient

client = UltraKvClient.connect("127.0.0.1", 6380)

client.set(b"saludo", b"hola mundo")
value = client.get(b"saludo")
print(value)  # b"hola mundo"

client.delete(b"saludo")
```

## Inserción masiva

```python
from concurrent.futures import ThreadPoolExecutor
from ultrakv import UltraKvClient

client = UltraKvClient.connect("127.0.0.1", 6380)

def put(i: int):
    client.set(f"key-{i}".encode(), f"value-{i}".encode())

with ThreadPoolExecutor(max_workers=32) as pool:
    list(pool.map(put, range(10_000)))
```

## Pipelining

```python
with client.pipeline() as pipe:
    pipe.set(b"a", b"1")
    pipe.set(b"b", b"2")
    pipe.get(b"a")
    results = pipe.execute()
```

## Durabilidad por clave

```python
# Clase PERSISTENT: el ACK llega tras el sync del disco
client.set_as("persistent", b"critico", b"v1")
```
