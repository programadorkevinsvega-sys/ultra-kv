---
title: Node.js / TypeScript
description: "Casos de uso del SDK de Node.js para UltraKV: conexión, CRUD con TTL, concurrencia y telemetría."
---

Casos de uso del SDK de Node.js / TypeScript para UltraKV (`@ultrakv/client`).
Es un binding napi-rs que usa el protocolo nativo v2. El wrapper ofrece
operaciones KV de estilo Redis, pero no habla RESP ni es intercambiable con
Redis. Aunque el tipo acepta `Buffer`, el código actual serializa valores no
string con `JSON.stringify`, por lo que no conserva bytes crudos en SET. Ver
`sdks/node/README.md` y la
`roadmap/auditoria_codigo_estado_fases_2026-10-17.md`.

## Requisitos e instalación

- Node.js >= 18
- Rust toolchain (para compilar el binding nativo)

```bash
cd sdks/node
npm install        # instala @napi-rs/cli, typescript, vitest
npm run build      # napi build (cdylib → dist/) + tsc (wrapper → index.js)
```

## Conexión

El constructor configura el pool (opciones: `host`, `port`, `routingMode`,
`poolSize`, `connectTimeout`) y `connect()` lo abre y verifica con un ping:

```typescript
import { UltraKV } from "@ultrakv/client";

const client = new UltraKV({
  host: "127.0.0.1",
  port: 6380,
  poolSize: 4,
  connectTimeout: 5000,
});
await client.connect();
await client.ping();
```

También existe la factory `createClient(options)` y el export por defecto con
la misma API. `routingMode` acepta `"direct"` (por defecto) o `"unified"`.

## CRUD

Las claves son `string`; los valores pueden ser `string`, `number`, `object`
(se serializan con `JSON.stringify`) o `Buffer`:

```typescript
await client.set("name", "Kevin");
await client.set("user:1", JSON.stringify({ id: 1, name: "Kevin" }));
await client.set("count", 42);
await client.set("blob", Buffer.from([0x01, 0x02, 0x03]));

const name = await client.get("name");      // "Kevin"
await client.exists("name");                // true
await client.del("name");                   // true (false si no existía)
await client.get("name");                   // null
```

`get` devuelve `string | null` (decodifica UTF-8); las escrituras resuelven
`"OK"`.

## Caché con TTL

Caso de uso: sesiones y caché con expiración. El TTL se expresa en
milisegundos (u32; máximo ~49.7 días):

```typescript
// Sesión válida 30 minutos
await client.set("session:42", JSON.stringify(session), { ttlMs: 1_800_000 });

// TTL corto para métricas efímeras
await client.set("flash", "v", { ttlMs: 500 });
```

La expiración es perezosa (además del barrido interno): una clave vencida
resuelve `null` en la siguiente lectura.

## Concurrencia

Un mismo cliente se comparte entre operaciones concurrentes: el pool de
conexiones es acotado (`poolSize`) y las operaciones se serializan en el
runtime Tokio del binding:

```typescript
await Promise.all(
  Array.from({ length: 10_000 }, (_, i) =>
    client
      .set(`key-${i}`, `value-${i}`)
      .then(() => client.get(`key-${i}`))
      .then((value) => {
        if (value !== `value-${i}`) throw new Error("valor incorrecto");
        return client.del(`key-${i}`);
      }),
  ),
);
```

## Telemetría y observabilidad

Caso de uso: calcular el hit rate de la caché y vigilar la persistencia:

```typescript
const stats = await client.stats(); // { hits, misses, items }
const total = stats.hits + stats.misses;
const hitRate = total > 0 ? stats.hits / total : 1;
console.log(`hit_rate=${hitRate.toFixed(2)} items=${stats.items}`);

const detailed = await client.detailedStats(); // 32 contadores (camelCase)
console.log(
  "wal_flushes:", detailed.walFlushCount,
  "durable_writes:", detailed.durableWriteCount,
  "compactions:", detailed.compactionCount,
  "segments:", detailed.segmentCount,
);
```

`detailedStats()` expone los 32 campos del `DetailedEngineStats` de Rust en
camelCase: TTL (`ttlSweepRemovals`), disco (`diskReads`, `diskWrites`,
`bytesRead`, `bytesWritten`), WAL (`walFlushCount`, `walPendingWrites`,
`walSyncFailureCount`), compacción (`compactionCount`, `segmentCount`,
`segmentTotalBytes`), eviction/promoción con latencias y
`cacheItems`/`diskItems`.

## Manejo de errores

```typescript
// Antes de connect() o después de close()
await client.get("k");
// Error: Not connected. Call connect() first.
```

Las operaciones lanzan `Error` con mensaje descriptivo: errores de
configuración, de E/S, del protocolo o del motor.

## Cierre

```typescript
await client.close(); // cierra todas las conexiones del pool
```

## Notas

- `routingMode: "unified"` enruta las operaciones por el gateway unificado
  (`ULTRA_KV_UNIFIED_ENDPOINT`) en lugar de los endpoints por motor.
- El método se llama `del` (como en el SDK Rust); `delete` no existe.
- `NX`/`XX`/`KEEPTTL` aún no existen en el protocolo v1/v2.
- Contadores en `number` (f64, precisión 2^53); en Rust/Go/Python son `u64`.
- La superficie es idéntica al [SDK Rust](/drivers/rust/): solo existen los
  métodos que existen en Rust.
