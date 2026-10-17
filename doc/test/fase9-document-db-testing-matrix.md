# Fase 9 — Matriz de implementación y pruebas de Document DB

Auditoría estática: 2026-10-17. Estado: **prototipo CRUD/query en memoria, no
integrado al runtime; no cerrado**. Se conservan todos los requisitos de Fase 9
en `roadmap/roadmap_01.md`. No se ejecutaron pruebas en esta auditoría. Ver el
[informe maestro](../../roadmap/auditoria_codigo_estado_fases_2026-10-17.md).

| Área | Código encontrado | Pruebas presentes | Falta para cierre |
|---|---|---|---|
| Modelo/validación | `domain/entities/document.rs` | tests internos y `document_db_e2e.rs` | Límites de tamaño/profundidad, esquema y contrato estable |
| CRUD | `application/document_service.rs`, `infrastructure/document/document_engine.rs` | CRUD y actualización en biblioteca | Integrar a composición/runtime/API; probar concurrencia y atomicidad |
| Persistencia/modos | `DocumentStorageMode` existe; engine usa `DashMap` | no se halló recovery documental | Mapear Cache/Database/Hybrid a motores y policy; WAL/restore/recovery |
| Índices | `infrastructure/document/index_engine.rs` (Hash/BTree) | pruebas de índices y consultas | Recovery/rebuild, consistencia bajo fallos y mutation |
| Query/optimizer | `query_optimizer.rs`, filtros/orden/paginación en `DocumentEngine` | `document_db_e2e.rs` | Property/fuzz de filtros, parser JSON externo, planes y paginación; hoy `limit=0` equivale a `take(1)` |
| Atomicidad | actualización de documento e índices en memoria | tests CRUD | `insert` hace check e insert separados; `update` publica documento antes del índice; hacer publicación atómica y probar concurrencia |
| Integración | tipos exportados por `lib.rs` | E2E de biblioteca | No hay wiring en `bootstrap`, ruta en `main`, DTO, protocolo ni API de SDK |
| Telemetría/performance | no se encontró camino productivo instrumentado | no hay gate de fase | RED/USE, benchmarks con/sin índice, carga, soak y gates actuales |

`DocumentService::new()` crea una instancia aislada en memoria. Que el test se
llame E2E significa que cubre el flujo del servicio de biblioteca; no prueba
servidor, protocolo, SDK ni persistencia tras reinicio. No existe
`artifacts/verify/fase9/latest.json` al corte.
