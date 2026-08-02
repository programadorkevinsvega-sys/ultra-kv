# Requisitos del Frontend — UltraKV

> Este documento define los requisitos de los dos productos frontend del proyecto:
> **Portal de Documentación para Desarrolladores** y **Panel de Monitoreo en Tiempo Real**.
> El backend no forma parte del alcance: estos requisitos solo describen qué debe
> consumir el frontend y cómo debe presentarlo.

## Índice

1. [Portal de Documentación para Desarrolladores](#1-portal-de-documentación-para-desarrolladores)
2. [Panel de Monitoreo en Tiempo Real](#2-panel-de-monitoreo-en-tiempo-real)

---

# 1. Portal de Documentación para Desarrolladores

La documentación y el portal de desarrolladores no deben mezclarse con la interfaz de monitoreo en tiempo real. Tratar de meter "cientos de miles de explicaciones, casos de uso y fragmentos de código" directamente dentro de un dashboard dinámico colapsaría el navegador y arruinaría la experiencia de usuario.

Para organizar toda esa documentación técnica de manera limpia, profesional y escalable, la arquitectura recomendada sigue este modelo:

1. La Arquitectura de Documentación Ideal (Jamstack + SSG)
Toda la documentación técnica (guías, API Reference, casos de uso en Rust, Node.js, Python, etc.) debe vivir en un sitio web estático independiente, separado del motor y del dashboard.

El Stack Tecnológico Estándar:

Generadores de Sitios Estáticos (SSG): Astro, VitePress o Docusaurus.

¿Por qué Astro o VitePress? Son extremadamente rápidos, compilan tus archivos Markdown/MDX en páginas HTML ultra ligeras y permiten incrustar componentes interactivos (como selectores de lenguaje de código para los clientes de UltraKV) sin sobrecarga de JavaScript.

El Flujo de Trabajo (Docs-as-Code):

Tus explicaciones, guías de concurrencia y casos de código se escriben en archivos .md o .mdx dentro del mismo repositorio de GitHub de UltraKV (en una carpeta /docs).

Cada vez que haces un git push, un servicio como Vercel, Netlify o GitHub Pages compila y despliega la documentación automáticamente en segundos.

2. Estructura de Secciones Recomendada para la Documentación de UltraKV
Para que los desarrolladores encuentren rápidamente lo que buscan entre cientos de páginas y casos de uso, la estructura de navegación debe ser estrictamente jerárquica:

Getting Started (Primeros Pasos):

Instalación y compilación desde el código fuente en Rust.

Configuración rápida del servidor y ejecución de benchmarks.

Core Concepts (Arquitectura):

Explicación del motor (por qué usa DashMap, cómo maneja la concurrencia de red C1-C8).

Gestión de memoria RAM y prevención de picos de latencia (p99).

API Reference / Protocolo:

Comandos soportados (SET, GET, DEL, Pipelining).

Ejemplos de comunicación binaria o por sockets TCP.

Drivers & Client Libraries (Casos de Código):

Ejemplos prácticos de conexión e inserción masiva en Rust, Python, Node.js/TypeScript y Go.

Benchmarks & Performance Reports:

Una sección dedicada a mostrar de forma pública los reportes JSON canónicos (como tus comparativas frente a Redis) para demostrar la velocidad de UltraKV.

Para la documentación, Cloudflare Pages es el hogar perfecto e ideal.

Si montas tu documentación con un generador de sitios estáticos (como Astro o VitePress) y la subes a Cloudflare Pages, obtienes beneficios masivos que van de la mano con la filosofía de alto rendimiento de UltraKV:

Velocidad Global Instantánea (CDN de Cloudflare): Los archivos HTML, CSS y Markdown compilados se distribuyen y almacenan en caché en los servidores de Cloudflare en todo el mundo (Edge). Cuando un desarrollador consulte un caso de código o una guía de concurrencia, la página cargará en milisegundos desde el nodo más cercano a su ubicación.

Costo Cero (Gratis): Cloudflare Pages ofrece ancho de banda ilimitado y despliegues ilimitados gratuitos para sitios estáticos, lo cual es perfecto para proyectos de código abierto o en desarrollo.

Integración nativa con Git: Conectas tu repositorio de GitHub de UltraKV y cada vez que agregues o corrijas explicaciones y fragmentos de código con un git push, Cloudflare compilará y actualizará el portal de desarrolladores automáticamente en segundos.

---

# 2. Panel de Monitoreo en Tiempo Real

El panel vive en `frontend/panel/` y es una aplicación **separada del portal de
documentación** y del motor. Muestra el estado operativo de UltraKV consumiendo
la telemetría que el backend ya publica (Prometheus/OTEL, métricas RED/USE,
snapshots del pipeline WARM, WAL y direct I/O).

> **IMPORTANTE — No es un panel de administración:** el panel de monitoreo **no
> tiene acceso a datos de usuarios ni de claves almacenadas**. No muestra, lista,
> edita ni borra claves, valores, TTLs o contenidos de ningún tenant. Es un
> panel **exclusivamente de monitoreo operativo**: solo métricas, estado y
> telemetría del motor. Cualquier vista de datos de usuarios pertenece a otro
> producto (consola de administración) que queda **fuera de este alcance** y
> fuera de `frontend/panel/`.

## 2.1 Objetivo

Dar a un operador una vista en tiempo real de salud, rendimiento y durabilidad
de UltraKV: tráfico, latencias, errores, uso de recursos, estado de la cola
WARM, sincronización WAL y fallos de direct I/O, con correlación a trazas
(Tempo) y logs (Loki) por `trace_id` sin exponer datos de claves/valores.

## 2.2 Requisitos Funcionales (RF)

### RF-01 — Vista general (Dashboard)
- Mostrar en una sola pantalla: RPS por operación (GET/PUT/DEL), ratio de error
  por operación/resultado, p50/p90/p99/p99.9/p99.99 de latencia, CPU, RSS y
  conteo lógico de ítems por clase (HOT/WARM/COLD/PERSISTENT).
- Refrescar en tiempo real con degradación elegante (intervalos configurables:
  1s, 5s, 30s, pausa).

### RF-02 — Métricas RED
- Requests por operación y resultado.
- Errores: ratio por operación (objetivo: alerta si >1% sostenido 10 min).
- Duración: histogramas de latencia con percentiles p50–p99.99.

### RF-03 — Métricas USE
- Utilización: CPU por worker/afinidad, uso de RAM (RSS post-reset) y
  admisión del presupuesto de memoria (`ULTRA_KV_CACHE_MAX_ENTRIES=auto`).
- Saturación: profundidad y lag de la cola WARM, batches, reject, retry,
  persist, in-flight de `io_uring`, fallos/fallback a POSIX.
- Errores: WAL sync p99, errores de direct I/O, estado del pipeline
  (`Degraded` es terminal).

### RF-04 — Estado del pipeline WARM
- Mostrar `depth`, `lag`, modo/delay adaptativo, reject, retry y persist por
  partición y global.
- Alertas visuales: `UltraKvWarmQueueSaturated` y `UltraKvWarmPipelineDegraded`.

### RF-05 — Almacenamiento y durabilidad
- Segmentos Bitcask activos, rotación, compactación, stale ratio, KeyDir size.
- Operaciones durables: ACK tras `sync_data`, group commit por count/intervalo.
- Estado de backend: `io_uring` activo, `O_DIRECT`, fallback POSIX, pool de
  buffers (cero asignaciones tras warmup).

### RF-06 — Correlación de trazas y logs
- Aceptar un `trace_id` y saltar a Tempo (traza) y Loki (logs) sin tratar
  claves/valores: nunca mostrar contenido de datos como label o log.

### RF-07 — Alertas visibles
- Presentar el estado de las alertas del runbook (`UltraKvSyntheticProbeDown`,
  `UltraKvHighRequestErrorRatio`, `UltraKvRequestP99High`, WARM/WAL) con
  severidad, disparo y resolución.

### RF-08 — Histórico
- Rangos de tiempo (1h, 6h, 24h, 7d) con consultas a Prometheus (`rate`,
  `histogram_quantile`), sin almacenar datos en el frontend.

## 2.3 Requisitos No Funcionales (RNF)

| ID      | Requisito |
|---------|-----------|
| RNF-01  | **Seguridad de datos**: jamás mostrar claves, valores, rutas, peers, request IDs, secuencias o trace IDs como labels de métricas ni en el panel. |
| RNF-02  | **Aislamiento**: el panel no comparte dominio ni bundle con el portal de documentación. |
| RNF-03  | **Rendimiento**: sin JS pesado; gráficas eficientes (miles de puntos), sin colapsar el navegador. |
| RNF-04  | **Disponibilidad**: si Prometheus/OTEL/backend caen, el panel muestra estado de degradación y reintenta; no crashea. |
| RNF-05  | **Acceso**: autenticación obligatoria (en línea con la guía de seguridad del backend); el panel no es público. |
| RNF-06  | **Observabilidad propia**: el panel instrumenta su propio stack frontend (seguir `doc/test/testing_observabilidad_frontend_guia.md`). |
| RNF-07  | **Concurrencia de datos**: snapshots inmutables y contratos de datos versionados entre backend y panel. |

## 2.4 Stack sugerido (por decidir en fase de diseño)

- Framework: React/Vite o Next.js (panel interactivo, sin SSR pesado).
- Gráficas: librería ligera orientada a time-series (p. ej. uPlot) para miles
  de puntos.
- Datos: Prometheus HTTP API / OTLP; WebSocket o SSE solo si se requiere push;
  fallback a polling.
- Correlación: enlaces profundos a Grafana (Tempo/Loki) por `trace_id`.

## 2.5 Fuera de alcance (no)

- **No es un panel de administración de usuarios/datos**: no consulta, lista,
  edita ni borra claves, valores, TTLs o contenido de ningún tenant; eso queda
  fuera de `frontend/panel/` y de este documento.
- No es una consola de administración de datos (no crea/edita/borra claves).
- No reemplaza a Grafana: el panel consume la misma telemetría, no la genera.
- No contiene documentación técnica (eso vive en el Portal de Documentación).