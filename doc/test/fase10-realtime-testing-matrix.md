# Fase 10 — Matriz de implementación y pruebas de realtime

Auditoría estática: 2026-10-17. Estado: **prototipo de biblioteca en memoria,
no conectado a writes ni transporte; no cerrado**. Se conservan todos los
requisitos de Fase 10 en `roadmap/roadmap_01.md`. No se ejecutaron pruebas en
esta auditoría. Ver el
[informe maestro](../../roadmap/auditoria_codigo_estado_fases_2026-10-17.md).

| Área | Código encontrado | Pruebas presentes | Falta para cierre |
|---|---|---|---|
| Eventos/orden | `domain/entities/realtime.rs`, `RealtimeEventBus` | tests internos y `realtime_subscriptions_e2e.rs` | Orden/idempotencia con restart, secuencias explícitas y concurrencia |
| Publicación | `RealtimeService::publish_write_event` | publicación manual de evento | Conectar transaccionalmente a escritura documental/KV confirmada |
| Subscripciones | `SubscriptionEngine`, canales mpsc | entrega por targets y cierre de cliente lento | Backpressure probada extremo a extremo y límites configurables |
| Replay | `DurableEventLog` ring buffer `RwLock<VecDeque<_>>` | replay de eventos retenidos | Persistencia en disco, checkpoints, retención/RPO y replay tras reinicio |
| Sesiones/presence | `SessionManager` | tests de heartbeat/expiración | Auth, límites, transporte y gestión operacional |
| Codec/transporte | `stream_codec.rs` | roundtrip/errores de codec | Servidor WebSocket/streaming, TLS/auth, cliente y reconnect real |
| Runtime | tipos exportados en `lib.rs` | pruebas de biblioteca | No existe wiring en `main`/bootstrap ni ruta pública del servicio |
| Observabilidad | no se encontró export E2E del servicio | no hay gate de fase | RED/USE, lag, drops/retries, cardinalidad y overhead |

Aunque el tipo se llama `DurableEventLog`, el almacenamiento observado es un
buffer circular volátil. `reconnect_session` solo devuelve eventos que no han
sido expulsados del buffer y que pertenecen al proceso actual. No existe
`artifacts/verify/fase10/latest.json` al corte.
