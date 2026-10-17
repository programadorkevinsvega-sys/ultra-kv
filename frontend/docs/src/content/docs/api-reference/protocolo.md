---
title: Protocolo
description: Comunicación binaria y por sockets TCP con UltraKV.
---

UltraKV expone un protocolo nativo v2, orientado a comunicación binaria sobre
sockets TCP. Native v2 es la única versión activa; no hay compatibilidad de
protocolo RESP con Redis.

## Transporte

- Conexión TCP con soporte de pipelining (varias operaciones por ida y vuelta).
- Cada petición se enruta únicamente a su motor de destino explícito; no existe
  fallback de motor.
- La reconexión puede reintentar el mismo endpoint, pero nunca enruta a otro
  motor.

## Encuadre de mensajes

- El frame directo usa `opcode:u8 | payload_len:u32-le | payload`.
- El frame del gateway antepone `target:u8` al opcode.
- La respuesta usa `status:u8 | payload_len:u32-le | payload`.
- El tamaño máximo está acotado; el default del servidor es 8 MiB y el valor
  efectivo depende de la configuración activa.
- Native v1 fue retirado; no hay selección ni fallback de versión.

## Flujo de una operación

1. El cliente abre una conexión TCP al puerto del servidor.
2. Envía la operación codificada en binario según el opcode v2 y su payload.
3. El servidor responde con el resultado (valor, nil o error).
4. En pipelining, el cliente envía varias operaciones y recibe las respuestas
   en orden.

## Errores

Los errores se devuelven con códigos acotados; el protocolo nunca expone
claves o valores como labels de métricas.
