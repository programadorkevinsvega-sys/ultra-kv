# UltraKV Go Client

Cliente de Go experimental para UltraKV (engine `hot`), con API de estilo
Redis. No habla RESP y no es intercambiable con `go-redis`. Expone `Ping`, `Set`, `Get`,
`Del`, `Exists`, `Stats`, `DetailedStats`, `Close`.

El alcance implementado es HOT; no ofrece el API de cinco motores del Rust SDK.
Cliente/pool implementados, pero no release certificado. Ver
`roadmap/auditoria_codigo_estado_fases_2026-10-17.md`.

Es un cliente **TCP puro en Go** que habla el protocolo nativo v2 binario
de UltraKV para el destino HOT. Comparte framing y operaciones básicas, no la
superficie de cinco destinos ni todos los gates del SDK Rust:

- Pool de conexiones acotado (`PoolSize`).
- `AcquireTimeout`: espera acotada por conexión; saturación devuelve
  `*PoolSaturatedError`.
- Reconexión perezosa: una conexión rota se descarta y se reemplaza en el
  siguiente uso.
- `Connect` diala todos los slots y verifica con un `Ping`.
- Valores binarios (`[]byte`), claves `string`.
- TTL en milisegundos (`uint32`).

## Requisitos

- Go 1.21+ (probado con Go 1.26).
- Un servidor UltraKV corriendo con `ULTRA_KV_ENGINE=hot` (ver `.env`).

## Uso

```go
package main

import (
    "context"
    "fmt"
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

    if err := client.Set(ctx, "user:1", []byte("Kevin"), nil); err != nil {
        log.Fatalf("set: %v", err)
    }

    value, err := client.Get(ctx, "user:1")
    if err != nil {
        log.Fatalf("get: %v", err)
    }
    fmt.Printf("get user:1 = %q\n", value)

    ttl := uint32(60_000)
    if err := client.Set(ctx, "user:2", []byte("session"), &ttl); err != nil {
        log.Fatalf("set with ttl: %v", err)
    }

    exists, _ := client.Exists(ctx, "user:1")
    deleted, _ := client.Del(ctx, "user:2")
    fmt.Printf("exists=%v deleted=%v\n", exists, deleted)

    stats, _ := client.Stats(ctx)              // &Stats{Hits, Misses, Items}
    detailed, _ := client.DetailedStats(ctx)   // &DetailedStats (32 campos)
    fmt.Printf("stats=%+v detailed_items=%d\n", stats, detailed.Items)

    missing, err := client.Get(ctx, "user:nope")
    fmt.Printf("missing=%v err=%v\n", missing, err) // missing=<nil> err=<nil>
}
```

`Get` devuelve `nil` sin error cuando la clave no existe. `Ping` no devuelve
valor; solo error.

## Errores

- `ultrakv.ErrClosed` / `ErrNotConnected`: uso tras `Close()` o antes de
  `Connect`.
- `*ultrakv.RemoteError`: error tipado del engine remoto (código + mensaje).
- `*ultrakv.PoolSaturatedError`: el pool no liberó conexión dentro del
  `AcquireTimeout`.
- `*ultrakv.ProtocolError`: frame v2 malformado.

## Publicar

El módulo se llama `ultrakv/client`. Antes de publicar en un registro Go
(p.ej. GitHub), renombra el path en `go.mod`:

```sh
go mod edit -module github.com/<usuario>/<repo>
```

## Probar

```sh
# Unit (sin servidor)
go test ./...

# Integración contra un servidor real
ULTRA_KV_ADDR=127.0.0.1:6380 go test -run Integration -v ./...
```
