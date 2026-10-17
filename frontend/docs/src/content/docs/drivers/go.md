---
title: Go
description: "Casos de uso del SDK de Go para UltraKV: conexión, CRUD con TTL, concurrencia y telemetría."
---

Casos de uso del SDK de Go para UltraKV (`ultrakv/client`, engine `hot`).
Es un cliente **TCP puro en Go** que habla el protocolo nativo v2 binario,
para el destino HOT. Incluye pool acotado, `AcquireTimeout` y reconexión
perezosa. La API es de estilo Redis para operaciones básicas, pero no habla
RESP, no es intercambiable con `go-redis` y no ofrece los cinco destinos del
SDK Rust. No se certificó como release en la auditoría de código
2026-10-17; ver `roadmap/auditoria_codigo_estado_fases_2026-10-17.md`.

## Requisitos

- Go 1.21+ (probado con Go 1.26).
- Un servidor UltraKV corriendo con `ULTRA_KV_ENGINE=hot`.

## Conexión

`NewClient` configura el cliente (sin conectar) y `Connect` diala todos los
slots del pool y verifica con un ping:

```go
package main

import (
	"context"
	"log"
	"time"

	"ultrakv/client"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	client := ultrakv.NewClient(ultrakv.Options{
		Host:           "127.0.0.1",
		Port:           6380, // endpoint hot del .env
		PoolSize:       8,
		ConnectTimeout: 3 * time.Second,
		AcquireTimeout: 3 * time.Second,
	})
	if err := client.Connect(ctx); err != nil {
		log.Fatalf("connect: %v", err)
	}
	defer client.Close()

	if err := client.Ping(ctx); err != nil {
		log.Fatalf("ping: %v", err)
	}
}
```

Opciones: `Host` (por defecto `127.0.0.1`), `Port` (7777), `PoolSize` (16
conexiones), `ConnectTimeout` y `AcquireTimeout` (5 s cada uno). Cuando el
pool no libera conexión dentro de `AcquireTimeout`, las operaciones fallan
con `*PoolSaturatedError`.

## CRUD

Claves `string`, valores binarios (`[]byte`). `Get` devuelve `nil` sin error
cuando la clave no existe:

```go
if err := client.Set(ctx, "name", []byte("Kevin"), nil); err != nil {
	log.Fatal(err)
}
value, err := client.Get(ctx, "name")
if err != nil {
	log.Fatal(err)
}
fmt.Printf("name = %q\n", value) // name = "Kevin"

exists, err := client.Exists(ctx, "name") // true
deleted, err := client.Del(ctx, "name")   // true (false si no existía)

missing, err := client.Get(ctx, "name")   // nil, sin error
```

## Caché con TTL

El TTL se expresa en milisegundos (`uint32`; máximo ~49.7 días):

```go
ttl := uint32(60_000) // 1 minuto
if err := client.Set(ctx, "session:42", []byte("payload"), &ttl); err != nil {
	log.Fatal(err)
}
```

La expiración es perezosa (además del barrido interno): una clave vencida
devuelve `nil` en la siguiente lectura.

## Concurrencia

Un mismo cliente se comparte entre goroutines: el pool es acotado y las
conexiones rotas se reemplazan en el siguiente uso:

```go
var wg sync.WaitGroup
for i := 0; i < 10_000; i++ {
	wg.Add(1)
	go func(i int) {
		defer wg.Done()
		key := fmt.Sprintf("key-%d", i)
		val := []byte(fmt.Sprintf("value-%d", i))
		if err := client.Set(ctx, key, val, nil); err != nil {
			log.Printf("set %d: %v", i, err)
			return
		}
		if got, err := client.Get(ctx, key); err != nil || string(got) != string(val) {
			log.Printf("verify %d: got=%q err=%v", i, got, err)
			return
		}
		if _, err := client.Del(ctx, key); err != nil {
			log.Printf("del %d: %v", i, err)
		}
	}(i)
}
wg.Wait()
```

## Telemetría y observabilidad

Caso de uso: calcular el hit rate de la caché y vigilar la persistencia:

```go
stats, err := client.Stats(ctx) // &Stats{Hits, Misses, Items}
if err != nil {
	log.Fatal(err)
}
total := stats.Hits + stats.Misses
hitRate := 1.0
if total > 0 {
	hitRate = float64(stats.Hits) / float64(total)
}
fmt.Printf("hit_rate=%.2f items=%d\n", hitRate, stats.Items)

detailed, err := client.DetailedStats(ctx) // &DetailedStats (32 campos)
if err != nil {
	log.Fatal(err)
}
fmt.Printf(
	"wal_flushes=%d durable_writes=%d compactions=%d segments=%d\n",
	detailed.WALFlushCount,
	detailed.DurableWriteCount,
	detailed.CompactionCount,
	detailed.SegmentCount,
)
```

`DetailedStats` expone los 32 campos del `DetailedEngineStats` de Rust en
PascalCase: TTL (`TTLSweepRemovals`), disco (`DiskReads`, `DiskWrites`,
`BytesRead`, `BytesWritten`), WAL (`WALFlushCount`, `WALPendingWrites`,
`WALSyncFailureCount`), compacción (`CompactionCount`, `SegmentCount`,
`SegmentTotalBytes`), eviction/promoción con latencias y
`CacheItems`/`DiskItems`.

## Manejo de errores

```go
// Antes de Connect() o después de Close()
if err := client.Ping(ctx); err != nil {
	fmt.Println(err) // ultrakv: not connected; call Connect first
}

var poolErr *ultrakv.PoolSaturatedError
if errors.As(err, &poolErr) {
	// El pool no liberó conexión dentro del AcquireTimeout
}

var remoteErr *ultrakv.RemoteError
if errors.As(err, &remoteErr) {
	// Error tipado del motor remoto (código + mensaje)
}

var protoErr *ultrakv.ProtocolError
if errors.As(err, &protoErr) {
	// Frame v2 malformado
}
```

Errores disponibles: `ultrakv.ErrClosed` / `ErrNotConnected`, y los tipados
`*RemoteError`, `*PoolSaturatedError` y `*ProtocolError`.

## Cierre

```go
if err := client.Close(); err != nil {
	log.Fatal(err)
}
```

## Notas

- El módulo se llama `ultrakv/client`; antes de publicar en un registro,
  renombra el path en `go.mod` (`go mod edit -module github.com/<usuario>/<repo>`).
- El método es `Del`, no `Delete` (como en el SDK Rust); no existe `SetAs`
  ni selector multi-engine: el cliente es solo engine `hot`.
- TTL en `uint32` (máx. ~49.7 días); en Rust es `u64`.
- La superficie es idéntica al [SDK Rust](/drivers/rust/): solo existen los
  métodos que existen en Rust.
