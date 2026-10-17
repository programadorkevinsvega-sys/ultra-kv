---
title: Arquitectura del motor
description: "Cómo funciona UltraKV internamente: capas, concurrencia y clases de almacenamiento."
---

Descripción general de la arquitectura de UltraKV, pensada para entender qué
hay detrás de cada operación.

El runtime de producto cubre los cinco motores KV y el gateway. Cluster,
Document DB y realtime tienen prototipos de biblioteca, sin integración al
arranque principal; esta distinción está detallada en
`roadmap/auditoria_codigo_estado_fases_2026-10-17.md`.

## Capas del sistema

UltraKV se organiza por capas con dependencias dirigidas hacia el dominio:

- **Domain**: entidades de almacenamiento, contratos de repositorio y políticas.
- **Application**: el caso de uso (`KvUseCase`), clases de almacenamiento y el
  pipeline de escritura WARM.
- **Infrastructure**: implementaciones concretas de RAM y disco.
- **Interfaces / SDK / Bootstrap**: servidor TCP, gateway, pools de clientes y
  composición de arranque.

## Concurrencia

- La caché en RAM usa un `DashMap` con shards: concurrencia por shard sin un
  mutex global.
- Los contadores y guías de evicción (LFU/LRU aproximada) usan atómicos
  alineados para evitar escrituras exclusivas en el camino de lectura.
- El runtime de Tokio se configura mediante variables de entorno (workers y
  afinidad).

## Clases de almacenamiento

Cada clave pertenece a una clase de durabilidad:

| Clase | Medio | ACK |
|-------|-------|-----|
| **HOT** | Solo RAM | Inmediato, sin I/O |
| **WARM** | RAM + encolado asíncrono | Tras el enqueue, sin esperar I/O |
| **COLD** | Solo disco | Tras el append |
| **PERSISTENT** | Disco + sync | Tras `sync_data` |

## Pipeline de escritura WARM

Las escrituras WARM pasan por una cola acotada con backpressure:

`reserve → RAM → enqueue → ACK`

Workers particionados por hash (FNV-1a) escriben en disco con
`io_uring`/`O_DIRECT` y buffer pool reutilizado (cero asignaciones tras el
warmup). POSIX es una configuración explícita de benchmark/test; el perfil de
producción puede exigir `fallback=deny` y rechazar inicio si direct I/O no está
disponible.
