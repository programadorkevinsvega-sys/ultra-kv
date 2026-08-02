---
title: Reportes de benchmarks
description: Reportes públicos de rendimiento de UltraKV frente a otras alternativas.
---

Sección pública de reportes de rendimiento de UltraKV.

## Qué se publica

- Reportes JSON canónicos de cada campaña de benchmark.
- Comparativas frente a otras alternativas del mercado (p. ej. Redis).
- Métricas reportadas por operación y por núcleo, latencias p50–p99.99,
  memoria (RSS) y eficiencia por clave.

## Cómo se interpretan

- La preparación de datos, el muestreo de RSS, el warm-up y la verificación de
  correctitud ocurren **fuera** de la ventana medida.
- El RSS de un motor externo vacío puede reflejar memoria retenida post-reset;
  no se infiere eficiencia por registro solo del RSS cargado.
- En comparativas de pipelining, la latencia reportada es el round-trip del
  lote atribuido a cada operación, no un RTT aislado.

## Reportes canónicos

<!-- Los enlaces a los reportes JSON se añaden aquí cuando la sección se publique. -->

| Reporte | Fecha | Versión | Enlace |
|---------|-------|---------|--------|
| (pendiente de publicación) | – | – | – |

## Reproducción

Cada reporte indica la configuración de entorno utilizada
(`ULTRA_KV_*`) y los comandos exactos para reproducir la campaña con
`cargo run --release -- benchmark`.
