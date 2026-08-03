# ADR 0007: Shared-Nothing RAM Engine

## Status

Accepted on 2026-07-29 as an official opt-in RAM/HOT execution mode.

## Context

The rejected owned-shard actor still moved every request from a Tokio task to
an owner thread and returned it through a oneshot. A valid shared-nothing
comparison must keep socket I/O, command execution, data ownership, and
response writing on one OS thread.

## Decision

`ULTRA_KV_ENGINE=shared_nothing` starts one OS thread, current-thread Tokio
runtime, listener, connection set, and plain `HashMap` per shard. The
`ShardedKvClient` applies a stable FNV-1a hash and keeps one persistent
connection to every shard. Servers reject misrouted keys. Socket I/O, command
execution, map access, and response writing stay on the owner thread; there is
no per-operation MPSC, oneshot, shared map, or cross-shard lock.

The interface depends on the synchronous `LocalRamEngine` domain port and
receives a statically dispatched factory from the composition root. The
concrete `SharedNothingEngine` remains isolated under infrastructure. The
server accepts only HOT records and implements the same Native v2/Direct Binary Ping,
GET, SET, DELETE, SET_POLICY, Stats, and DetailedStats contract. Resource
limits, TTL, capacity, connection admission, frame bounds, startup failure,
shutdown, RED metrics, and process USE metrics are explicit and opt-in.

The benchmark baseline that justified adoption used 4 physical/8 logical CPUs,
16,384 keys, 256-byte values, no pipelining, concurrency 1/2/4/8, two repeats,
and observability disabled. DashMap won at C1-C2; shared-nothing won at C4-C8
for GET, PUT, and Mixed while using materially less RAM. Evidence:

- `reports/dashmap_shared_redis_valkey_dragonfly_get/1785382924482/report.json`
- `reports/ultrakv_ram_ultrakv_ram_shared_nothing_redis_memory_valkey_dragonfly_dataset_16384_put/1785384387797/report.json`
- `reports/ultrakv_ram_ultrakv_ram_shared_nothing_redis_memory_valkey_dragonfly_dataset_16384_mixed/1785385228810/report.json`

## Consequences

This is not wire-compatible with a single-endpoint client topology: one logical
client owns `S` connections and must use `ShardedKvClient`. It does not provide
WARM, COLD, PERSISTENT, Bitcask, cross-shard transactions, or transparent
resharding. DashMap remains the full-capability hybrid engine.

The adoption reports above predate the final runtime integration. The first
post-integration GET regression is:

- `reports/ultrakv_ram_ultrakv_ram_shared_nothing_redis_memory_valkey_dragonfly_dataset_16384_get/1785390253438/report.json`

Against the previous GET baseline, shared-nothing throughput changed by
`+1.03%`, `-0.89%`, `-1.64%`, and `-0.33%` at concurrency 1, 2, 4, and 8.
It remained the UltraKV winner at concurrency 4 (`+4.11%`) and 8 (`+7.46%`)
while using 35-41% less RAM than DashMap. The report recorded zero command
failures, but it was generated with schema 6, whose load worker treated both
`Some(value)` and `None` as a successful GET. Schema 7 now verifies every
prefilled key and compares every measured GET byte-for-byte; missing, corrupt,
or transport-failed reads abort the benchmark. Schema 8 preserves those
checks, records the preparation lifecycle, reuses verified state only for
restorable scenarios, restores every acknowledged write outside measurement,
and emits atomic progress checkpoints. The schema 6 report therefore remains
throughput regression evidence, not semantic hit/value certification. A
schema 8 GET, PUT, and Mixed rerun remains required before refreshing the
complete performance claim. Full coverage, mutation, observability E2E, and
the global pre-Fase 5 gate remain blocking.

The focused integration gate is green at
`artifacts/verify/shared-nothing-engine/20260730T061211Z.json`: 21 passed, 0
failed, 0 ignored, in 11,958 ms. It covers both runtime branches and the
blocking GET semantic regression, but does not
replace the pending deep gates.
