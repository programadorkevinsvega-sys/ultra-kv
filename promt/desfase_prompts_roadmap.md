# Desfase Entre Prompts y Roadmaps

Auditoria original: 2026-07-27  
Revalidacion de estado: 2026-07-29
Fuentes revisadas: `promt/promt_01.md`, `promt/promt_02.md`,
`promt/promt_3.0.md`, `promt/promt_3.1.md`, `promt/promt_04.md`,
`promt/promt_05.md`, cierres de Fase 0-4.1 y `roadmap/roadmap_01.md`.

Estado posterior: los faltantes detectados aqui fueron incorporados en
`roadmap/roadmap_01.md` como expansion de Fase 7 y nuevas Fases 9, 10 y 11.
Este documento queda como evidencia de auditoria, no como lista vigente de
requisitos pendientes de plan.

## Revalidacion contra codigo 2026-10-17

La tabla y las secciones siguientes conservan el análisis histórico de julio.
La inspección actual encontró prototipos para Cluster (Fase 7), Document DB
(Fase 9) y Realtime DB (Fase 10), por lo que las filas “No implementado” ya no
describen el árbol actual. Los tres siguen parciales y sin integración al
runtime; los objetivos originales no se consideran cerrados. Fase 11 continúa
sin módulos de producto y Fase 12 no tiene servidor RESP. Ver
`roadmap/auditoria_codigo_estado_fases_2026-10-17.md`.

## Resumen Ejecutivo

El roadmap implementa el motor KV single-node hasta Fase 4.1:
arquitectura base, RAM/TCP, Bitcask, motor hibrido, policy engine,
pipeline WARM y backend `io_uring` inicial. La cobertura pre-Fase 5 esta
certificada al 100% canonico, pero la recertificacion global sigue bloqueada
por E2E operacional, seguridad profunda, mutation y soak. Tras esta auditoria,
el roadmap tambien
planifica el producto distribuido/documental/realtime/analytics, pero esas
capas todavia no estan implementadas.

El mayor desfase no es tecnico sino de orden: los prompts reutilizan nombres
de fases que en `roadmap/roadmap_01.md` significan otra cosa. Ejemplos:

- `promt_02.md` llama "Fase 2" al cluster; el roadmap actual usa Fase 2 para
  Bitcask durable.
- `promt_04.md` llama "Fase 4" a realtime DB; el roadmap actual usa Fase 4
  para Policy Engine.
- `promt_05.md` llama "Fase 5" a analytics; el roadmap actual usa Fase 5 para
  SDK Rust profesional.

## Estado Por Prompt Antes De Incorporarlo

| Prompt | Tema | Estado frente al roadmap actual | Desfase |
|---|---|---|---|
| `promt_01.md` | Roadmap KV Redis++ | Parcialmente implementado | Fases 0-4 estan cubiertas en alcance KV; SDK, performance justa y cluster siguen abiertos. |
| `promt_02.md` | Cluster distribuido | Programado muy general en Fase 7 | Falta descomponer sharding, routing, metadata, rebalancing y replication como fases ejecutables. |
| `promt_3.0.md` | Unified Memory Cluster over VPC | No implementado | Hallazgo original incorporado despues en Fase 7.A-7.G. |
| `promt_3.1.md` | Document DB / Mongo-like | No implementado | Hallazgo original incorporado despues como Fase 9. |
| `promt_04.md` | Realtime DB Firebase-like | No implementado | Hallazgo original incorporado despues como Fase 10. |
| `promt_05.md` | Analytics / Aggregations | No implementado | Hallazgo original incorporado despues como Fase 11. |

## Requisitos Ya Cubiertos o Correctamente Diferidos

- Arquitectura base, capas, storage classes y decisiones de storage:
  cubierto por Fase 0.
- KV RAM, GET/SET/DEL, TTL, TCP simple y SDK basico:
  cubierto por Fase 1.
- NVMe/Bitcask, append-only log, KeyDir, replay, compaction y ACK durable:
  cubierto por Fase 2.
- RAM + disco, eviction, promotion, LFU/LRU aproximado y conteo logico:
  cubierto por Fase 3.
- HOT/WARM/COLD/PERSISTENT, TTL por clase, DELETE class-aware y transiciones:
  cubierto por Fase 4.A-C.
- WARM async, cola bounded, backpressure, drain/recovery y direct I/O inicial:
  implementado en Fase 4.1, pendiente de recertificacion final.
- SDK con pool/retries/timeouts:
  existe como Fase 5, pero sigue en progreso.
- RESP/Native/auth/TLS:
  existe como Fase 5.1, no iniciada.
- Benchmarks justos contra Redis y OpenTelemetry externo:
  existen como Fase 6, parciales.
- Cluster:
  ahora existe como Fase 7 expandida en subfases 7.A-7.G.

## Desfases Concretos Detectados

### 1. Cluster Distribuido

Prompts: `promt_02.md`, `promt_3.0.md`.

No implementado o no detallado:

- `node_id`, private IP, region, zone, capacity y node identity.
- Cluster state, shard map global y ownership de keys.
- Consistent hashing o hash slots con migracion de shards.
- Router local/remoto: `if owner == local { local } else { forward }`.
- RPC node-to-node para GET/PUT remotos.
- Client-side vs server-side routing y redirecciones.
- Replication primary/replica, failover y selective replication.
- Rebalancing online, background migration y zero downtime expansion.
- Hot-key replication, locality awareness y adaptive caching.
- VPC-only/private networking como restriccion verificable.

Hallazgo original: el roadmap solo decia "Fase 7 - Cluster: sharding,
consenso, replicacion y zero trust". Ese bloque fue expandido despues a
subfases 7.A-7.G.

### 2. Unified Memory Fabric

Prompt: `promt_3.0.md`.

No implementado:

- Abstraccion de memoria logica global.
- `GlobalKeySpace`, shard resolver y acceso transparente local/remoto.
- Cache de routing en memoria.
- Connection pooling entre nodos.
- Co-location de requests por nodo.
- Metricas por nodo para CPU, RAM, NVMe y request rate usadas por rebalancer.

Hallazgo original: el roadmap mencionaba cluster, pero no definia esta capa
como producto ni sus gates de latencia, consistencia y degradacion. Ahora
quedo incorporada como 7.F.

### 3. Document DB / Mongo-like Layer

Prompt: `promt_3.1.md`.

No implementado ni planificado con fase propia:

- Collections (`users`, `orders`, `sessions`).
- `Document { id, data: serde_json::Value }`.
- API documental: `insert`, `get(collection, id)`, `delete`.
- Modos `Cache`, `Database`, `Hybrid` sobre documentos.
- Index registry por `collection.field`.
- Hash index, BTree/range index y composite index.
- Query JSON con operadores `$eq`, `$gt`, `$lt`, `$in`, `$and`, `$or`.
- Query optimizer con seleccion de indice y fallback controlado a scan.
- Fan-out queries, merge, sort, paginate y deduplicate en cluster.
- Atomic writes por documento y retry mechanism a nivel documento.

Hallazgo original: el roadmap era KV, no document DB. Esta capa quedo
agregada como Fase 9, posterior al Command Layer/SDK, sin mezclarla con Fase 3
ya cerrada.

### 4. Realtime DB

Prompt: `promt_04.md`.

No implementado ni planificado:

- Event model `Insert/Update/Delete` para documentos.
- Event Bus interno conectado a cada write.
- Subscription engine por documento, collection y query.
- WebSocket o streaming layer para push a clientes.
- Event log durable y replay on reconnect.
- Live queries con reevaluacion de updates.
- Registry global de subscribers.
- Presence, heartbeat y session tracking.
- Event ordering con timestamp/logical clocks y garantia por key.

Hallazgo original: el roadmap tenia observabilidad interna, pero eso no
equivale a realtime DB. Esta capa quedo agregada como Fase 10 porque introduce
estado de clientes, backpressure de streams y contratos de entrega.

### 5. Analytics / Aggregations

Prompt: `promt_05.md`.

No implementado ni planificado:

- Separacion OLTP/OLAP dentro del engine.
- Event mirror desde writes hacia analytics.
- Pipeline de ingestion analitico.
- Aggregation engine: `count`, `sum`, `avg`, `min`, `max`, `group by`.
- Materialized views con updates incrementales.
- Streaming aggregations con sliding/tumbling windows.
- DSL tipo SQL-lite y optimizer.
- Columnar storage opcional.
- Distributed analytics: scatter/gather y merge por shard.

Hallazgo original: el roadmap solo cubria benchmarks/performance, no analytics
de producto. Esta capa quedo agregada como Fase 11 para evitar el conflicto de
numeracion con Fase 5 SDK.

## Riesgos de Desfase

- Marcar Fases 0-4 como "producto completo" seria incorrecto: solo cierran el
  motor KV single-node y parte del pipeline WARM.
- Implementar document DB antes de cerrar Command Layer/Native/RESP duplicaria
  parsers y contratos.
- Implementar realtime antes de document/query layer dejaria subscriptions sin
  modelo estable.
- Implementar analytics antes de Event Bus durable obligaria a rehacer
  ingestion y materialized views.
- Cluster sin auth/mTLS/identidad de nodo entraria en conflicto con
  `reglas.md` y con el cierre production-ready.

## Recomendacion de Reordenamiento

Mantener `roadmap/roadmap_01.md` como fuente de verdad y agregar fases nuevas sin
renombrar las ya cerradas:

1. Cerrar primero Fase 4 y Fase 4.1 con gates profundos vigentes.
2. Completar Fase 5 SDK y Fase 5.1 Command Layer/RESP/Native/Auth/TLS.
3. Completar Fase 6 benchmarks justos, OpenTelemetry y regression gates.
4. Expandir Fase 7 en subfases: 7.A node identity/VPC-only, 7.B shard map,
   7.C routing/RPC, 7.D replication/failover, 7.E rebalancing, 7.F hot-key
   replication/locality.
5. Crear una nueva Fase 9 para Document DB.
6. Crear una nueva Fase 10 para Realtime DB.
7. Crear una nueva Fase 11 para Analytics/OLAP.

## Conclusiones

El desfase principal es que los prompts describen una vision de producto mucho
mas amplia que el roadmap implementado. El codigo y los cierres actuales estan
bien orientados para un KV single-node robusto, pero todavia no implementan:
cluster real, memoria logica distribuida, document DB, realtime DB ni
analytics.

La accion correcta no es reabrir Fases 0-3. Es formalizar esos objetivos como
fases posteriores con contratos, gates, evidencia JSON y limites honestos. Esa
formalizacion ya fue agregada a `roadmap/roadmap_01.md`.
