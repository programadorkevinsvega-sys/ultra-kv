---
title: Rust
description: Conexión e inserción masiva desde Rust con el cliente de UltraKV.
---

Ejemplos de uso del cliente de UltraKV desde Rust.

## Conexión básica

```rust
use ultrakv::UltraKvClient;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = UltraKvClient::connect("127.0.0.1:6380").await?;

    client.set(b"saludo", b"hola mundo", None).await?;
    let value = client.get(b"saludo").await?;
    println!("{}", String::from_utf8_lossy(&value.unwrap()));

    client.delete(b"saludo").await?;
    Ok(())
}
```

## Selección de motor

El cliente expone pools independientes y acotados para cada motor:

```rust
// Directo a un motor concreto
let hot = UltraKvClient::connect_to("hot", "127.0.0.1:6380").await?;

// Modo unificado (gateway)
let unified = UltraKvClient::connect_unified("127.0.0.1:6381").await?;
```

## Inserción masiva

```rust
use futures::stream::{self, StreamExt};

let items: Vec<(Vec<u8>, Vec<u8>)> = (0..10_000)
    .map(|i| (format!("key-{i}").into_bytes(), format!("value-{i}").into_bytes()))
    .collect();

let mut results = stream::iter(items)
    .map(|(k, v)| {
        let client = &client;
        async move { client.set(k, v, None).await }
    })
    .buffered(256);

while let Some(res) = results.next().await {
    res?;
}
```

## Durabilidad por clave

```rust
// Clase PERSISTENT: el ACK llega tras el sync del disco
client.set_as("persistent", b"critico", b"v1", None).await?;
```
