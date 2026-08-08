---
title: Instalación y compilación
description: Compila UltraKV desde el código fuente en Rust, configura el entorno y arranca el servidor por primera vez.
---

Guía completa para instalar, compilar, configurar y arrancar UltraKV desde el
código fuente, además de verificar que el servidor funciona correctamente.

## Requisitos previos

| Requisito | Detalle |
|-----------|---------|
| Sistema operativo | Linux (probado en Ubuntu 24.04+ y kernels 6.x). |
| Toolchain de Rust | **1.85 o superior** (edición 2024). |
| Kernel | 5.19+ recomendado para `io_uring` estable; `O_DIRECT` requiere sistema de archivos con soporte (ext4, xfs, btrfs). |
| RAM | 2 GiB mínimos para `hot`; dimensiona según `ULTRA_KV_MEMORY_LIMIT` y el dataset. |
| Disco | NVMe recomendado para los motores durables (`warm`, `cold`, `persistent`). |
| Herramientas de build | `gcc`, `make`, `pkg-config` y dependencias estándar de Linux. |

La E/S directa (`io_uring` / `O_DIRECT`) solo es necesaria si vas a usar
almacenamiento en disco; el motor `hot` (RAM) funciona sin ella.

## 1. Instalar Rust

Si no tienes Rust, instálalo con `rustup` (perfil mínimo):

```bash
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- --profile minimal
source "$HOME/.cargo/env"
rustc --version   # debe ser 1.85 o superior
```

## 2. Obtener el código fuente

```bash
git clone <repo-de-ultrakv>
cd <repo-de-ultrakv>
```

## 3. Compilar

Compila el workspace completo en modo release (optimizado):

```bash
cargo build --release
```

El binario principal queda en `target/release/ultra-kv`. Puedes comprobar que
todo compila correctamente con el pipeline de calidad del proyecto:

```bash
cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

## 4. Configurar el entorno

El servidor se configura mediante variables de entorno. La fuente canónica es
`.env.example`, que debes copiar y ajustar:

```bash
cp .env.example .env
```

Ajustes esenciales para una primera puesta en marcha:

```dotenv
# Motor de almacenamiento (opcional; por defecto: hot)
ULTRA_KV_ENGINE=hot

# Perfil de runtime REQUERIDO en producción: un worker Tokio por núcleo físico
ULTRA_KV_RUNTIME_WORKER_THREADS=auto
ULTRA_KV_RUNTIME_WORKER_AFFINITY=physical
```

> **Importante:** UltraKV no aplica fallback. Si faltan
> `ULTRA_KV_RUNTIME_WORKER_THREADS` o `ULTRA_KV_RUNTIME_WORKER_AFFINITY`,
> el arranque falla de forma explícita. Consulta
> [Configuración rápida](/getting-started/configuracion/) para el resto de
> variables.

Los cuatro flags de observabilidad (`ULTRA_KV_METRICS_ENABLED`,
`ULTRA_KV_LOGGING_ENABLED`, `ULTRA_KV_OTEL_ENABLED`,
`ULTRA_KV_PROFILING_ENABLED`) están **desactivados por defecto**; actívalos
solo si los necesitas.

## 5. Arrancar el servidor

```bash
cargo run
```

o directamente el binario compilado:

```bash
./target/release/ultra-kv
```

El arranque informa los workers Tokio creados, la afinidad efectiva y las CPU
permitidas. Busca la línea `Tokio workers created` para confirmar la
configuración del runtime. La detención es ordenada: `SIGINT`/`SIGTERM`
disparan el cierre con gracia configurable
(`ULTRA_KV_SHUTDOWN_GRACE_MS`, 10 000 ms por defecto).

### Puertos por defecto

| Motor | Variable | Puerto |
|-------|----------|--------|
| HOT (RAM/DashMap) | `ULTRA_KV_HOT_ENDPOINT` | `127.0.0.1:6380` |
| WARM (RAM + Bitcask eventual) | `ULTRA_KV_WARM_ENDPOINT` | `127.0.0.1:6381` |
| COLD (disco eventual) | `ULTRA_KV_COLD_ENDPOINT` | `127.0.0.1:6382` |
| PERSISTENT (disco durable) | `ULTRA_KV_PERSISTENT_ENDPOINT` | `127.0.0.1:6383` |
| Gateway unificado | `ULTRA_KV_UNIFIED_ENDPOINT` | `127.0.0.1:6390` |
| Shared-nothing (shards) | `ULTRA_KV_SHARED_NOTHING_ENDPOINTS` | `127.0.0.1:6400`–`6403` |

Con `ULTRA_KV_ENGINE=hot` solo escucha `6380`; con `all` se arrancan los cinco
motores más el gateway, cada uno con su propio espacio de claves.

## 6. Verificación rápida

Comprueba que el listener está activo y que el motor registra su estado:

```bash
ss -ltnp | grep 6380
```

Conecta con el cliente oficial de Rust (véase
[Drivers & Client Libraries](/drivers/rust/)):

```rust
use ultra_kv::UltraKvClient;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = UltraKvClient::connect_from_env().await?;
    let hot = &client.hot;

    hot.set(b"saludo".to_vec().into(), b"hola mundo".to_vec().into(), None)
        .await?;
    let value = hot.get(b"saludo".to_vec().into()).await?;
    println!("{}", String::from_utf8_lossy(&value.unwrap()));

    hot.del(b"saludo".to_vec().into()).await?;
    Ok(())
}
```

## 7. Otros modos de operación

El binario principal expone varios subcomandos:

```bash
./target/release/ultra-kv benchmark --help          # ejecutar benchmarks
./target/release/ultra-kv diagnose-cache-path --help # diagnosticar coste de cache vs KvUseCase
./target/release/ultra-kv shared-nothing-server      # servidor de shards compartido
./target/release/ultra-kv benchmark-bitcask-server   # servidor Bitcask para benchmarks
```

## 8. Actualizar y limpiar

```bash
git pull
cargo build --release
```

Para liberar espacio del compilador: `cargo clean` (obliga a recompilar).

## 9. Solución de problemas

| Síntoma | Causa probable | Solución |
|---------|----------------|----------|
| El arranque falla antes de escuchar | Faltan `ULTRA_KV_RUNTIME_WORKER_THREADS` / `ULTRA_KV_RUNTIME_WORKER_AFFINITY` | Declara el perfil de runtime en `.env` (no hay fallback). |
| Error de `io_uring` / `O_DIRECT` | Kernel o filesystem sin soporte, o política `deny` | Usa NVMe + kernel 5.19+; para pruebas usa `hot` o habilita explícitamente el perfil POSIX de benchmark. |
| `Address already in use` | El puerto está ocupado | Cambia `ULTRA_KV_HOT_ENDPOINT` o detén el proceso previo. |
| Variables ignoradas | `.env` fuera de la raíz del proyecto | Usa `ULTRA_KV_ENV_FILE` para apuntar a un archivo alternativo explícito. |
| Cambios en `.env` sin efecto | El proceso sigue corriendo | Reinicia el servidor; la configuración se lee al arrancar. |

## Siguientes pasos

- [Configuración rápida](/getting-started/configuracion/) — el resto de variables y perfiles.
- [Core Concepts](/core-concepts/arquitectura/) — motores, admisión de memoria y persistencia.
- [Drivers & Client Libraries](/drivers/rust/) — clientes oficiales para Rust, Python, Node.js y Go.
- [Benchmarks & Performance](/benchmarks/) — reportes públicos y reproducción de campañas.
