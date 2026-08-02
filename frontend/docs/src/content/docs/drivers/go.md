---
title: Go
description: Conexión e inserción masiva desde Go con el cliente de UltraKV.
---

Ejemplos de uso del cliente de UltraKV desde Go.

## Conexión básica

```go
package main

import (
	"context"
	"fmt"
	"log"

	"ultrakv/go-client"
)

func main() {
	ctx := context.Background()
	client, err := ultrakv.Connect(ctx, "127.0.0.1:6380")
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	if err := client.Set(ctx, []byte("saludo"), []byte("hola mundo"), nil); err != nil {
		log.Fatal(err)
	}
	value, err := client.Get(ctx, []byte("saludo"))
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(string(value)) // "hola mundo"

	if err := client.Delete(ctx, []byte("saludo")); err != nil {
		log.Fatal(err)
	}
}
```

## Inserción masiva

```go
var wg sync.WaitGroup
for i := 0; i < 10_000; i++ {
	wg.Add(1)
	go func(i int) {
		defer wg.Done()
		key := []byte(fmt.Sprintf("key-%d", i))
		val := []byte(fmt.Sprintf("value-%d", i))
		if err := client.Set(ctx, key, val, nil); err != nil {
			log.Printf("set %d: %v", i, err)
		}
	}(i)
}
wg.Wait()
```

## Durabilidad por clave

```go
// Clase PERSISTENT: el ACK llega tras el sync del disco
if err := client.SetAs(ctx, ultrakv.Persistent, []byte("critico"), []byte("v1"), nil); err != nil {
	log.Fatal(err)
}
```
