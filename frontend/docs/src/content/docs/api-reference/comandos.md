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
| `ttl_ms` (opcional) | Tiempo de vida en milisegundos. |
| `target` | Destino explícito: `hot`, `shared_nothing`, `warm`, `cold` o `persistent`; en gateway forma parte del frame. |
| `storage_class` | No es un argumento de SET en Native v2. Se conserva aquí como concepto del modelo; la selección actual se hace por destino explícito. |

El ACK depende del destino/motor elegido (ver
[Clases de almacenamiento](/core-concepts/arquitectura/)). WARM confirma la
admisión en cola; COLD confirma append eventual; PERSISTENT confirma después
del sync durable.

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
- **COLD**: append eventual del tombstone.
- **PERSISTENT**: tombstone durable antes del ACK.

## Pipelining

Agrupa múltiples operaciones en una sola ida y vuelta de red para reducir
latencia por operación.

## Límites

- Tamaño de trama acotado; el default del servidor es 8 MiB y puede depender de
  la configuración activa.
- El pipelining de v2 está acotado por límites de operaciones, bytes y
  microsegundos configurables.
