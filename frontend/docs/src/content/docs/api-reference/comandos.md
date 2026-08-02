---
title: Comandos
description: "Comandos soportados por UltraKV: SET, GET, DEL y Pipelining."
---

Referencia de comandos del protocolo de UltraKV.

## SET

Guarda un valor asociado a una clave.

| Argumento | Descripción |
|-----------|-------------|
| `key` | Clave (Bytes). |
| `value` | Valor (Bytes). |
| `ttl` (opcional) | Tiempo de vida en segundos. |
| `storage_class` (opcional) | Clase de durabilidad: `hot`, `warm`, `cold`, `persistent`. |

El ACK depende de la clase de almacenamiento elegida (ver
[Clases de almacenamiento](/core-concepts/arquitectura/)).

## GET

Recupera el valor asociado a una clave.

| Respuesta | Descripción |
|-----------|-------------|
| Valor | La clave existe y no ha expirado. |
| Nil | La clave no existe o expiró. |

## DEL

Elimina una clave. El comportamiento de ACK varía según la clase:

- **HOT**: sin I/O.
- **WARM**: tombstone ordenado en la cola.
- **COLD / PERSISTENT**: tombstone durable.

## Pipelining

Agrupa múltiples operaciones en una sola ida y vuelta de red para reducir
latencia por operación.

## Límites

- Tamaño de trama acotado (máximo 8 MiB en el protocolo base).
- El pipelining de v2 está acotado por límites de operaciones, bytes y
  microsegundos configurables.
