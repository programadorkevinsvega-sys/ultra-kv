---
title: Instalación y compilación
description: Compila UltraKV desde el código fuente en Rust y arranca el servidor por primera vez.
---

Guía para instalar, compilar y arrancar UltraKV desde el código fuente.

## Requisitos previos

- Toolchain de Rust (edition 2024).
- Sistema operativo Linux con soporte de E/S directa si se va a usar
  almacenamiento en disco con `io_uring` / `O_DIRECT`.

## Compilación desde el código fuente

```bash
# Clona el repositorio
git clone <repo-de-ultrakv>
cd <repo-de-ultrakv>

# Compila el workspace en modo release
cargo build --release
```

## Arranque del servidor

El servidor se configura mediante un archivo `.env` en la raíz del proyecto:

```bash
cp .env.example .env
cargo run
```

Los cuatro flags de observabilidad (`ULTRA_KV_METRICS_ENABLED`,
`ULTRA_KV_LOGGING_ENABLED`, `ULTRA_KV_OTEL_ENABLED`,
`ULTRA_KV_PROFILING_ENABLED`) están desactivados por defecto. Actívalos solo si
los necesitas.

## Verificación rápida

Comprueba que el servidor responde sobre TCP con tu cliente preferido
(véase la sección [Drivers & Client Libraries](/drivers/rust/)).
