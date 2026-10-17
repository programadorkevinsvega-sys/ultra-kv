# Shared-Nothing RAM Engine Testing Matrix

Status at code audit 2026-10-17: engine/server/runtime implementation and a
focused `ok` gate are present (latest artifact 2026-07-30); current global
recertification remains pending. See
`roadmap/auditoria_codigo_estado_fases_2026-10-17.md`.

| Requirement | Production code | Automated evidence | Telemetry |
|---|---|---|---|
| One owner thread/runtime/map per shard | `interfaces/tcp/shared_nothing_server.rs`, `infrastructure/memory/shared_nothing_engine.rs` | server startup/shutdown unit test; main binary E2E | process CPU, RSS, threads, FDs |
| No per-request cross-thread messaging | generic local `LocalRamEngine`; `Rc<RefCell<E>>` stays on one `LocalSet` | architecture checks in `verify_shared_nothing_engine.sh` | context switches in benchmark reports |
| Stable routing and exact capacity split | `shared/sharding.rs`, `sdk/sharded_client.rs` | unit/property-style routing tests; four-shard contract | bounded routing errors through RED |
| HOT GET/SET/DEL/TTL/policy/stats | local engine and direct Native v2 opcode dispatch | common `ram_engine_contract` runs on DashMap and shared-nothing | request rate, errors, duration; local stats |
| Stable shard routing | SDK shard selection plus server owner validation | unit and TCP contract failures | error result without key/value labels |
| Bounded frames, connections, entries, and timeouts | `SharedNothingServerConfig` and engine config | zero/boundary, capacity, bind, factory, and shutdown tests | connection accepted/rejected/active; timeout/I/O failures |
| Opt-in observability | optional local counters and OTEL instruments | metrics-disabled engine test and OTEL instrument unit paths | Prometheus-compatible RED/USE names |
| Runtime selection only at composition root | `RuntimeEngine`, `main.rs` | main binary shared-nothing E2E | startup/shutdown logs when enabled |

Focused evidence is written under
`artifacts/verify/shared-nothing-engine/`. Latest green evidence:
`20260730T061211Z.json`, 11,958 ms, 21 passed, 0 failed, 0 ignored. This gate
does not replace canonical coverage, mutation, observability E2E, complete
performance regression, or the global pre-Fase 5 gate.

The post-integration GET regression is green at
`reports/ultrakv_ram_ultrakv_ram_shared_nothing_redis_memory_valkey_dragonfly_dataset_16384_get/1785390253438/report.json`.
It covers 16,384 keys, 256-byte values, concurrency 1/2/4/8, and two repeats.
Shared-nothing remained within `+1.03%/-1.64%` of its previous throughput,
used 35-41% less RAM than DashMap, and reported no command failures. The worker
used by that schema 6 report accepted both `Some(value)` and `None`. Schema 7
now reads back the complete prefill and compares every measured GET
byte-for-byte; missing, corrupt, and transport-failed values abort the run.
A schema 7 GET rerun plus PUT and Mixed remain pending.
