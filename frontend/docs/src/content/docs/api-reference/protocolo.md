---
title: Protocolo
description: Comunicación binaria y por sockets TCP con UltraKV.
---

UltraKV expone un protocolo nativo v2, orientado a comunicación binaria sobre
sockets TCP.

## Transporte

- Conexión TCP con soporte de pipelining (varias operaciones por ida y vuelta).
- Cada petición se enruta únicamente a su motor de destino explícito; no existe
  fallback de motor.
- La reconexión puede reintentar el mismo endpoint, pero nunca enruta a otro
  motor.

## Encuadre de mensajes

- Las tramas son de tamaño acotado (8 MiB máximo).
- El protocolo v1 permanece como compatibilidad: no añade funcionalidad nueva.

## Flujo de una operación

1. El cliente abre una conexión TCP al puerto del servidor.
2. Envía la operación codificada en binario (comando + clave + valor + opciones).
3. El servidor responde con el resultado (valor, nil o error).
4. En pipelining, el cliente envía varias operaciones y recibe las respuestas
   en orden.

## Errores

Los errores se devuelven con códigos acotados; el protocolo nunca expone
claves o valores como labels de métricas.
