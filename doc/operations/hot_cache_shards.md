# Shards de la caché HOT (DashMap)

## Resumen

El número de shards del DashMap del HotEngine **no se configura por `.env`**:
se calcula automáticamente al arrancar a partir del presupuesto de CPU del
proceso. Tampoco usa el valor por defecto de la crate `dashmap`.

## Cómo se calcula

Código: `src/infrastructure/memory/dashmap_hot_store.rs:32-46`

```rust
let shard_amount =
    hot_shard_amount(std::thread::available_parallelism().map_or(1, usize::from));
// hot_shard_amount(p) = (p.max(1) * 4).next_power_of_two()
```

Fórmula:

```
shards = next_power_of_two(max(1, paralelismo_disponible) * 4)
```

`std::thread::available_parallelism()` devuelve el presupuesto de CPU del
proceso/cgroup (respeta cuotas de cgroup; sin restricción equivale a los
núcleos lógicos del host).

Justificación del factor ×4 (comentario en el código):

> Four shards per available CPU reduces read-lock cache-line contention
> while keeping the shard array bounded by the CPU budget.

## Valores resultantes

| Núcleos disponibles | Shards |
| --- | --- |
| 1 | 4 |
| 2 | 8 |
| 4 | 16 |
| 8 | 32 |
| 16 | 64 |
| 32 | 128 |
| 64 | 256 |

Los tests que fijan esta tabla están en
`src/infrastructure/memory/dashmap_hot_store.rs:244-252`
(`shard_amount_tracks_dashmap_read_concurrency_per_available_cpu`).

## Independencia de otras configuraciones

- **`ULTRA_KV_RUNTIME_WORKER_THREADS`** y **`ULTRA_KV_RUNTIME_WORKER_AFFINITY`**:
  afectan únicamente a los workers del runtime Tokio, no al número de shards.
- El cálculo usa `available_parallelism()`, que sí respeta el límite de CPU
  del cgroup del proceso.

## Otros DashMap en el código

| Ubicación | Shards | Nota |
| --- | --- | --- |
| `DashMapHotStore` (`dashmap_hot_store.rs`) | `next_power_of_two(parallelism * 4)` | Caché HOT de producción |
| `dashmap_cache_repository.rs:66` (`DashMap::new()`) | Default de dashmap 6.1.0: `(num_cpus * 4).next_power_of_two()` vía crate `num_cpus` (núcleos lógicos del host) | Baseline legacy de benchmark (KvUseCase) |
| Warm engine, pipeline, Bitcask keydir | Default de dashmap (`DashMap::new()`) | No son la caché HOT |

## Único knob de shards por `.env`

`ULTRA_KV_SHARED_NOTHING_SHARDS` (1..=64) — pero es el número de shards por
servidor del engine **Shared-Nothing** (debe coincidir con la cantidad de
endpoints), no el DashMap del HOT.

## ¿Fijar los shards manualmente?

Hoy no hay knob. Si se necesita un `ULTRA_KV_HOT_SHARDS` explícito, requiere
un cambio en el SDK Rust (HotEngine) y su aprobación previa; hasta entonces
el cálculo automático es el comportamiento oficial.
