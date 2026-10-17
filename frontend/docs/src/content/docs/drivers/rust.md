---
title: Rust
description: "Casos de uso del SDK de UltraKV desde Rust: conexión, pools, motores, pipeline v2 y telemetría."
---

Casos de uso del SDK de UltraKV desde Rust. El cliente es asíncrono (Tokio),
usa el protocolo nativo v2 y expone pools acotados por motor.

Estado al 2026-10-17: API implementada en el crate; release y certificación del
árbol actual pendientes. Ver
`roadmap/auditoria_codigo_estado_fases_2026-10-17.md`.

## Conexión desde el entorno

El constructor canónico lee la misma configuración que el servidor
(`ULTRA_KV_SDK_ROUTING_MODE`, `ULTRA_KV_*_ENDPOINT`,
`ULTRA_KV_SDK_POOL_SIZE_PER_TARGET`, `ULTRA_KV_SDK_POOL_ACQUIRE_TIMEOUT_MS`)
desde `.env`:

```rust
use ultra_kv::UltraKvClient;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = UltraKvClient::connect_from_env().await?;
    // client.hot, client.warm, client.cold,
    // client.persistent y client.shared_nothing listos.
    Ok(())
}
```

## Conexión programática

Para configurar la conexión en código (por ejemplo, un pool más grande o un
endpoint dinámico):

```rust
use std::time::Duration;
use ultra_kv::{SdkRoutingMode, UltraKvClient, UltraKvClientConfig};

let config = UltraKvClientConfig {
    routing_mode: SdkRoutingMode::Direct,
    hot_endpoint: "127.0.0.1:6380".to_string(),
    shared_nothing_endpoints: vec![
        "127.0.0.1:6400".to_string(),
        "127.0.0.1:6401".to_string(),
    ],
    warm_endpoint: "127.0.0.1:6381".to_string(),
    cold_endpoint: "127.0.0.1:6382".to_string(),
    persistent_endpoint: "127.0.0.1:6383".to_string(),
    unified_endpoint: "127.0.0.1:6390".to_string(),
    pool_size_per_target: 16,
    pool_acquire_timeout: Duration::from_millis(100),
};

let client = UltraKvClient::connect(config).await?;
```

## CRUD con expiración

Caso de uso: caché con TTL y comprobación de existencia. Cada pool del cliente
expone `ping`, `set`, `get`, `del`, `exists`, `stats` y `detailed_stats`:

```rust
use ultra_kv::UltraKvClient;

let client = UltraKvClient::connect_from_env().await?;
let cache = &client.hot;

// Escribe con TTL de 30 s
cache
    .set(b"session:42".to_vec().into(), b"payload".to_vec().into(), Some(30_000))
    .await?;

// Lectura y borrado
if let Some(value) = cache.get(b"session:42".to_vec().into()).await? {
    println!("{}", String::from_utf8_lossy(&value));
}
if cache.exists(b"session:42".to_vec().into()).await? {
    cache.del(b"session:42".to_vec().into()).await?;
}
```

## Selección de motor por caso de uso

Cada motor es un pool independiente con su propio endpoint y espacio de claves.
Elige según el contrato de almacenamiento:

```rust
use ultra_kv::UltraKvClient;

let client = UltraKvClient::connect_from_env().await?;

// HOT: caché en RAM pura (sesiones, presence, contadores efímeros)
client.hot.set(b"flash".to_vec().into(), b"v".to_vec().into(), None).await?;

// PERSISTENT: ACK solo tras el sync del disco (pedidos, pagos, auditoría)
client
    .persistent
    .set(b"order:9001".to_vec().into(), b"state".to_vec().into(), None)
    .await?;

// WARM: RAM con persistencia eventual en Bitcask (datos recientes)
client.warm.set(b"feed:last".to_vec().into(), b"id".to_vec().into(), None).await?;

// COLD: disco eventual (archivo y datos históricos)
client.cold.set(b"archive:2025".to_vec().into(), b"blob".to_vec().into(), None).await?;

// SHARED_NOTHING: sharding estable por clave en RAM (owner-thread por shard)
client
    .shared_nothing
    .set(b"sharded:key".to_vec().into(), b"v".to_vec().into(), None)
    .await?;
```

## Pool acotado directo

Caso de uso: un gateway de API necesita controlar el número de conexiones y el
tiempo de espera por motor sin levantar el cliente completo:

```rust
use std::time::Duration;
use ultra_kv::{EngineClientPool, EngineTarget};

let pool = EngineClientPool::connect_single(
    "127.0.0.1:6380",
    EngineTarget::Hot,
    32,
    Duration::from_millis(50),
)
.await?;

pool.set(b"k".to_vec().into(), b"v".to_vec().into(), None).await?;
let value = pool.get(b"k".to_vec().into()).await?;
```

## Cliente de conexión única

Caso de uso: scripts secuenciales o procesos batch que no necesitan
concurrencia; evita el coste del pool:

```rust
use ultra_kv::EngineClient;

let mut client = EngineClient::connect_single("127.0.0.1:6380", EngineTarget::Hot).await?;
client.set(b"k".to_vec().into(), b"v".to_vec().into(), None).await?;
let value = client.get(b"k".to_vec().into()).await?;
```

Para el motor sharded con routing estable por hash:

```rust
let mut client = EngineClient::connect_sharded(
    &["127.0.0.1:6400".to_string(), "127.0.0.1:6401".to_string()],
    EngineTarget::SharedNothing,
)
.await?;
```

## Pipeline v2 (importación masiva)

Caso de uso: carga de 10 000 claves en un solo round-trip por lotes, con
verificación de cada respuesta. El pipeline se expone en el cliente de bajo
nivel `KvClient` (el mismo que `EngineClient` envuelve internamente):

```rust
use ultra_kv::{EngineRequest, EngineTarget, KvClient};

let mut client = KvClient::connect("127.0.0.1:6380", EngineTarget::Hot).await?;

let mut requests = Vec::new();
for i in 0..10_000 {
    requests.push(EngineRequest::Set {
        key: format!("key-{i}").into_bytes().into(),
        value: format!("value-{i}").into_bytes().into(),
        ttl_ms: None,
    });
}

let mut responses = Vec::new();
client.execute_pipeline(&requests, &mut responses).await?;
assert_eq!(responses.len(), requests.len());
```

El pipeline está limitado por protocolo (`V2_MAX_PIPELINE_OPS` y
`V2_MAX_PIPELINE_BYTES`); divide la carga en lotes más pequeños si el servidor
rechaza el lote con `KvError::ProtocolPipelineTooLarge`.

## Routing directo vs unificado

Caso de uso: en modo `unified` todas las operaciones entran por un único
endpoint (gateway, `ULTRA_KV_UNIFIED_ENDPOINT`), que enruta al motor indicado
en el target:

```rust
use ultra_kv::UltraKvClient;

// Con ULTRA_KV_SDK_ROUTING_MODE=unified en .env
let client = UltraKvClient::connect_from_env().await?;

// El cliente pide al gateway el target persistent; el gateway enruta
client
    .persistent
    .set(b"k".to_vec().into(), b"v".to_vec().into(), None)
    .await?;
```

También puedes construir `UltraKvClientConfig` programáticamente y asignar
`routing_mode: SdkRoutingMode::Unified` como en la sección anterior.

## Telemetría y observabilidad

Caso de uso: calcular el hit rate de la caché y vigilar la persistencia desde
la aplicación:

```rust
let stats = client.hot.stats().await?;
let total = stats.hits + stats.misses;
let hit_rate = if total > 0 { stats.hits as f64 / total as f64 } else { 1.0 };
println!(
    "hot: items={} hits={} misses={} hit_rate={:.2} evictions={}",
    stats.items, stats.hits, stats.misses, hit_rate, stats.evictions
);

let detailed = client.persistent.detailed_stats().await?;
println!(
    "persistent: wal_flushes={} durable_writes={} compactions={} segments={}",
    detailed.wal_flush_count,
    detailed.durable_write_count,
    detailed.compaction_count,
    detailed.segment_count
);
```

## Manejo de errores

Todas las operaciones devuelven `KvResult<T>` con variantes tipadas
(`KvError`). Casos relevantes:

```rust
use ultra_kv::{KvError, UltraKvClient};

let client = UltraKvClient::connect_from_env().await?;

match client.hot.get(b"k".to_vec().into()).await {
    Ok(Some(value)) => println!("{value:?}"),
    Ok(None) => println!("no existe"),
    Err(KvError::ClientPoolSaturated { .. }) => {
        // Todos los slots ocupados durante pool_acquire_timeout
    }
    Err(KvError::RemoteEngine { code, message }) => {
        println!("el motor rechazó la operación ({code}): {message}");
    }
    Err(error) => println!("otro error: {error}"),
}
```

## Clientes de bajo nivel

`KvClient` (conexión única) y `ShardedKvClient` (sharded por hash) son los
clientes crudos que `EngineClient` y los pools envuelven internamente. Están
publicados para usos avanzados como el pipeline v2; para uso general usa
`UltraKvClient` o `EngineClientPool`.
