# Fase 7 — Matriz de implementación y pruebas de cluster

Auditoría estática: 2026-10-17. Estado: **prototipo parcial, no integrado al
runtime; no cerrado**. Esta matriz complementa y conserva los requisitos 7.A–7.G
de `roadmap/roadmap_01.md`; no reduce su alcance. No se ejecutaron pruebas en
esta auditoría. Ver el [informe maestro](../../roadmap/auditoria_codigo_estado_fases_2026-10-17.md).

| Área | Código encontrado | Pruebas presentes | Falta para cierre |
|---|---|---|---|
| Identidad/configuración | `bootstrap/cluster_config.rs`, entidades `node.rs` | `cluster_shard_map.rs` | Runtime de cluster, identidad autenticada, mTLS/rotación y gate de configuración integral |
| Hash slots/shard map | `domain/entities/shard.rs`, `infrastructure/cluster/slot_hash.rs`, `shard_map_store.rs` | `cluster_shard_map.rs` | Ownership distribuido/versionado integrado con writes reales |
| Routing/RPC | `application/cluster_router.rs`, `rpc_codec.rs`, `rpc_pool.rs`, `rpc_server.rs` | `cluster_rpc_routing.rs` | Arranque en `main`, límites/saturación/chaos de red y autenticación del peer |
| Replicación/quorum | `infrastructure/cluster/replication.rs` | `cluster_chaos.rs`, pruebas unitarias internas | Camino de ACK integrado: `replicate_write` no registra el ACK exitoso de las tareas remotas; demostrar quorum y recuperación |
| Failover | Métodos de promoción en `replication.rs` | tests focales de cluster | Integración de estado durable, fencing, partición y promoción sin split-brain |
| Rebalancing/migración | `infrastructure/cluster/migration.rs` | pruebas en `cluster_shard_map.rs` | Migración conectada a engines, checksum/retry, consistencia durante writes |
| VPC/seguridad | filtro de IP privada en `rpc_server.rs` | pruebas de routing/cluster | mTLS/identidad/autorización; filtro IP no constituye autenticación |
| Observabilidad | instrumentación focal, no runtime de cluster | parte de chaos | RED/USE por nodo, replication lag, routing y recuperación E2E |

## Criterio de integración

`RuntimeEngine` y `src/main.rs` no exponen ni crean `ClusterConfig`,
`ClusterRouter` o `ClusterRpcServer`; por tanto, los tests de biblioteca no
certifican servicio de cluster operativo. Antes de cambiar el estado a
integrado, agregar el runtime/composition root y un test de proceso multi-node.

No existe gate `artifacts/verify/fase7/latest.json` al corte. Crear un gate
reproducible que incluya identity, routing, misrouting, pérdida de owner,
partición, ACK/quorum, failover, migración, shutdown y telemetría; luego añadir
mutation, fuzz, soak y cobertura actual según aplique.
