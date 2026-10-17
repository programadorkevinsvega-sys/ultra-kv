---
title: Benchmarks & Performance
description: Reportes públicos de rendimiento de UltraKV frente a Redis, Valkey y Dragonfly, con sub-reportes por operación (GET, PUT, TTL y DELETE).
---

<details class="collapsible" open>
<summary>Sinopsis</summary>

Sección pública de resultados de rendimiento de UltraKV. Las campañas AWS
contra Redis enlazan sus reportes JSON/CSV/Markdown canónicos en `reports/`.
Las páginas de Valkey y Dragonfly conservan sus resultados publicados y los
comandos descritos, pero sus reportes fuente no están presentes en este
checkout y aquí no se pueden auditar de forma independiente.

</details>

<details class="collapsible" open>
<summary>Qué se publica</summary>

- Reportes JSON/CSV/Markdown canónicos de la campaña AWS contra Redis en
  `reports/`; otras campañas requieren recuperar sus artefactos fuente para
  que también sean verificables desde este árbol.
- Comparativas frente a alternativas del mercado, cada una con sub-reportes
  por operación:
  - [UltraKV vs Redis](ultrakv-vs-redis/) — [GET](ultrakv-vs-redis/get/) · [PUT](ultrakv-vs-redis/put/) · [TTL](ultrakv-vs-redis/ttl/) · [DELETE](ultrakv-vs-redis/delete/)
  - [UltraKV vs Valkey](ultrakv-vs-valkey/) — [GET](ultrakv-vs-valkey/get/) · [PUT](ultrakv-vs-valkey/put/)
  - [UltraKV vs Dragonfly](ultrakv-vs-dragonfly/) — [GET](ultrakv-vs-dragonfly/get/) · [PUT](ultrakv-vs-dragonfly/put/)
- Métricas por operación y por núcleo, latencias p50–p99.99, memoria (RSS) y
  eficiencia por clave.

</details>

<details class="collapsible">
<summary>Cómo se interpretan</summary>

- La preparación de datos, el muestreo de RSS, el warm-up y la verificación de
  correctitud ocurren **fuera** de la ventana medida.
- El RSS de un motor externo vacío puede reflejar memoria retenida post-reset;
  no se infiere eficiencia por registro solo del RSS cargado.
- En comparativas de pipelining, la latencia reportada es el round-trip del
  lote atribuido a cada operación, no un RTT aislado.

</details>

<details class="collapsible">
<summary>Reportes canónicos</summary>

| Reporte | Fecha | Versión | Enlace |
|---------|-------|---------|--------|
| UltraKV vs Redis — GET (12M claves, 256 B, pipeline 200) | 2026-08-05 | UltraKV · Redis 8.10.0 | [GET](ultrakv-vs-redis/get/) |
| UltraKV vs Redis — PUT (12M claves, 256 B, pipeline 200) | 2026-08-05 | UltraKV · Redis 8.10.0 | [PUT](ultrakv-vs-redis/put/) |
| UltraKV vs Redis — TTL (12M claves, 256 B, pipeline 200) | 2026-08-05 | UltraKV · Redis 8.10.0 | [TTL](ultrakv-vs-redis/ttl/) |
| UltraKV vs Redis — DELETE (12M claves, 256 B, pipeline 200) | 2026-08-05 | UltraKV · Redis 8.10.0 | [DELETE](ultrakv-vs-redis/delete/) |
| UltraKV vs Valkey — GET (8M claves, 256 B, pipeline 8; artefactos fuente no disponibles aquí) | 2026-08-01 | UltraKV 0.1.0 · Valkey 9.1.1 | [GET](ultrakv-vs-valkey/get/) |
| UltraKV vs Valkey — PUT (8M claves, 256 B, pipeline 8; artefactos fuente no disponibles aquí) | 2026-08-01 | UltraKV 0.1.0 · Valkey 9.1.1 | [PUT](ultrakv-vs-valkey/put/) |
| UltraKV vs Dragonfly — GET (8M claves, 256 B, pipeline 8; artefactos fuente no disponibles aquí) | 2026-08-01 | UltraKV 0.1.0 · Dragonfly df-v1.38.0 | [GET](ultrakv-vs-dragonfly/get/) |
| UltraKV vs Dragonfly — PUT (8M claves, 256 B, pipeline 8; artefactos fuente no disponibles aquí) | 2026-08-01 | UltraKV 0.1.0 · Dragonfly df-v1.38.0 | [PUT](ultrakv-vs-dragonfly/put/) |

Los artefactos canónicos (`report.json`, `report.csv`, `report.md`) viven en
`reports/` — por ejemplo
`reports/aws_placement_c5a_ultrakv_v2_logical_get_p200/1785922436578/`.

</details>

<details class="collapsible">
<summary>Reproducción</summary>

Cada campaña indica la configuración de entorno utilizada (`ULTRA_KV_*`) y los
comandos exactos con `cargo run --release -- benchmark`. La máquina de
referencia fue `servidor-nitro` (Intel Core i5-8300H @ 2.30 GHz, 4 físicos /
8 lógicos, SMT, 15.46 GiB RAM, Ubuntu 24.04.4 LTS, kernel 6.17.0-40-generic,
allocator mimalloc).

</details>
