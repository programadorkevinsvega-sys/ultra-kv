---
title: Node.js / TypeScript
description: Conexión e inserción masiva desde Node.js y TypeScript con el cliente de UltraKV.
---

Ejemplos de uso del cliente de UltraKV desde Node.js / TypeScript.

## Conexión básica

```typescript
import { UltraKvClient } from "ultrakv";

const client = await UltraKvClient.connect({ host: "127.0.0.1", port: 6380 });

await client.set(Buffer.from("saludo"), Buffer.from("hola mundo"));
const value = await client.get(Buffer.from("saludo"));
console.log(value?.toString()); // "hola mundo"

await client.delete(Buffer.from("saludo"));
await client.close();
```

## Inserción masiva

```typescript
import { UltraKvClient } from "ultrakv";

const client = await UltraKvClient.connect({ host: "127.0.0.1", port: 6380 });

await Promise.all(
  Array.from({ length: 10_000 }, (_, i) =>
    client.set(Buffer.from(`key-${i}`), Buffer.from(`value-${i}`)),
  ),
);
```

## Pipelining

```typescript
const results = await client.pipeline((pipe) => {
  pipe.set(Buffer.from("a"), Buffer.from("1"));
  pipe.set(Buffer.from("b"), Buffer.from("2"));
  pipe.get(Buffer.from("a"));
});
```

## Durabilidad por clave

```typescript
// Clase PERSISTENT: el ACK llega tras el sync del disco
await client.setAs("persistent", Buffer.from("critico"), Buffer.from("v1"));
```
