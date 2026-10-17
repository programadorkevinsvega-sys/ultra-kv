# @ultrakv/client

SDK de Node.js para **UltraKV** con una API KV de estilo Redis. No implementa
RESP y no es intercambiable con un servidor Redis. El protocolo nativo v2 es
binario y se ejecuta en Rust mediante napi-rs. El wrapper ofrece SET/GET/DEL,
EXISTS, PING y STATS. La configuración expone `direct`/`unified`, pero la
paridad funcional, los builds multiplataforma y la publicación no se han
certificado en esta auditoría. Estado: implementación parcial; ver
`roadmap/auditoria_codigo_estado_fases_2026-10-17.md`.

## Requisitos

- Node.js >= 18
- Rust toolchain (para compilar el binding nativo con napi-rs)

## Instalación y build

```bash
cd sdks/node
npm install        # instala @napi-rs/cli, typescript, vitest
npm run build      # napi build (cdylib → dist/) + tsc (wrapper → index.js)
```

El build produce `dist/index.js`, `dist/index.d.ts` y `dist/ultra-kv-sdk.<platform>.node`
(el binario nativo para la plataforma actual), más el wrapper TypeScript compilado en
`lib/index.js` y `lib/index.d.ts` (entry point del paquete).

## Uso

```ts
import { UltraKV } from '@ultrakv/client';

const client = new UltraKV({ host: '127.0.0.1', port: 7777 });
await client.connect();

await client.set('name', 'Kevin');
await client.set('user:1', JSON.stringify(user), { ttlMs: 60_000 });

const name = await client.get('name');      // 'Kevin'

await client.exists('name');  // true
await client.del('name');     // true

const stats = await client.stats();            // { hits, misses, items }
await client.detailedStats();                  // 32 contadores

await client.close();
```

Los valores GET se devuelven como texto UTF-8. Objetos, números y también
valores `Buffer` se serializan actualmente con `JSON.stringify`; el wrapper no
preserva bytes binarios crudos en SET. No usar esta versión para valores
binarios hasta corregirlo.

## API

La superficie es un subconjunto de operaciones del SDK Rust para un endpoint;
no expone los cinco pools como propiedades independientes.

| Método | Descripción |
| --- | --- |
| `connect()` | Abre el pool de conexiones y verifica con ping |
| `set(key, value, { ttlMs? })` | Escribe un valor con TTL opcional (ms) |
| `get(key)` | Lee un valor; `null` si no existe |
| `del(key)` | Elimina; `true` si existía |
| `exists(key)` | Comprueba existencia |
| `ping()` | PING/PONG; no devuelve valor |
| `stats()` | Contadores del engine (hits, misses, items) |
| `detailedStats()` | Contadores completos (32 campos) |
| `close()` | Cierra el pool |

Opciones del constructor: `host`, `port`, `routingMode` (`direct` | `unified`),
`poolSize`, `connectTimeout`.

## Publicación npm

```bash
npm run build
npm publish          # requiere binaries precompilados por plataforma (CI matrix)
```

El `package.json` declara los triples para Linux/macOS/Windows (x64 y arm64);
publicar con `napi build --platform` en cada CI genera el binario correcto
por plataforma.

## Pruebas

```bash
npm test             # vitest (requiere un servidor UltraKV corriendo)
```

## Notas

- Aunque el tipo acepta `Buffer`, el wrapper actual aplica `JSON.stringify` a
  cualquier valor que no sea `string`; por tanto Buffer no se transmite como
  bytes crudos. No usarlo para payload binario hasta corregir el wrapper.
- TTL en `u32` (máx. ~49.7 días); en Rust es `u64`.
- Contadores en `number` (f64, precisión 2^53); en Rust/Go/Python son `u64`.
- `NX`/`XX`/`KEEPTTL` aún no existen en el protocolo v2.
