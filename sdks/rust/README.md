# UltraKV Rust SDK

Estado de código: API del SDK implementada dentro del crate `ultra-kv`.
Release, compatibilidad y certificación del árbol actual pendientes; ver
`roadmap/auditoria_codigo_estado_fases_2026-10-17.md`.

El SDK Rust habla Native v2-only y expone clientes para los cinco motores
oficiales de UltraKV.

## API pública

```rust
use bytes::Bytes;
use std::time::Duration;
use ultra_kv::{KvResult, UltraKvClient, UltraKvClientConfig};

#[tokio::main]
async fn main() -> KvResult<()> {
    let config = UltraKvClientConfig::direct(
        "127.0.0.1:6380",
        ["127.0.0.1:6400", "127.0.0.1:6401"],
        "127.0.0.1:6381",
        "127.0.0.1:6382",
        "127.0.0.1:6383",
        8,
        Duration::from_millis(50),
    )?;
    let client = UltraKvClient::connect(config).await?;

    client
        .hot
        .set(
            Bytes::from_static(b"session:42"),
            Bytes::from_static(b"active"),
            Some(60_000),
        )
        .await?;

    let value = client.hot.get(Bytes::from_static(b"session:42")).await?;
    assert_eq!(value.as_deref(), Some(b"active".as_slice()));
    Ok(())
}
```

## Gateway unificado

```rust
use std::time::Duration;
use ultra_kv::{KvResult, UltraKvClient, UltraKvClientConfig};

async fn connect() -> KvResult<UltraKvClient> {
    UltraKvClient::connect(UltraKvClientConfig::unified(
        "127.0.0.1:6390",
        8,
        Duration::from_millis(50),
    )?)
    .await
}
```

## Configuración por `.env`

```rust
use ultra_kv::{KvResult, UltraKvClient};

async fn connect_from_env() -> KvResult<UltraKvClient> {
    UltraKvClient::connect_from_env().await
}
```

Variables requeridas:

```dotenv
ULTRA_KV_SDK_ROUTING_MODE=direct
ULTRA_KV_HOT_ENDPOINT=127.0.0.1:6380
ULTRA_KV_SHARED_NOTHING_ENDPOINTS=127.0.0.1:6400,127.0.0.1:6401,127.0.0.1:6402,127.0.0.1:6403
ULTRA_KV_WARM_ENDPOINT=127.0.0.1:6381
ULTRA_KV_COLD_ENDPOINT=127.0.0.1:6382
ULTRA_KV_PERSISTENT_ENDPOINT=127.0.0.1:6383
ULTRA_KV_UNIFIED_ENDPOINT=127.0.0.1:6390
ULTRA_KV_SDK_POOL_SIZE_PER_TARGET=8
ULTRA_KV_SDK_POOL_ACQUIRE_TIMEOUT_MS=50
```

En modo `unified`, los builders explícitos solo exigen el endpoint del gateway.
`connect_from_env` conserva el catálogo completo de `.env` porque es la fuente
operativa común del repositorio.

## Garantías de release

- Un pool por destino; no hay fallback implícito entre motores.
- Reconexión solo al mismo endpoint/destino.
- Saturación de pool tipada con timeout.
- Routing `direct` y `unified` con la misma API pública.
- Shared-Nothing usa routing estable por hash.
- Native v2-only; no hay soporte v1.

## Gate local

```bash
cargo check --workspace
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo build --release --locked
```
