# ADR-0002: Concurrent Cache

Status: Accepted  
Date: 2026-07-26

## Context

The in-memory KV path needs concurrent access without a single global mutex.

## Decision

Use `DashMap<Bytes, CacheValue>` behind the `CacheRepository` port. Mutable
concurrent containers and hot telemetry counters are aligned to 64 bytes.
`CacheRepository::lookup` returns `Hit`, `Expired`, or `Miss` from one shared
DashMap lookup. A live GET updates aligned `access_count` and `last_access_ms`
atomics with documented `Ordering::Relaxed`; these values only guide
approximate LFU/LRU eviction and never publish or protect `ValueRecord`.
Exclusive shard access remains limited to record mutations.

## Consequences

The GET path no longer performs `peek` followed by `get_mut`, so concurrent
hits do not become exclusive shard writers. Typed expiration preserves
conditional cleanup and cannot remove a newer replacement. Allocation,
property, TTL, transition, and concurrency tests remain blocking gates.

Sharding reduces contention and preserves a safe-Rust implementation, but
DashMap is not described as fully lock-free. The C1/C2/C4/C8 benchmark must
confirm the expected throughput and p99 improvement. To satisfy `reglas.md`
for the final hot path, Fase 6 must replace this adapter with a proven
lock-free/RCU design or provide equivalent measured proof without changing
application or domain contracts.

The benchmark runner rotates engine order and records the exact case sequence.
Engine process-tree metrics and load-generator process-only metrics are
reported separately, including host CPU share, logical-core equivalents,
user/system CPU, thread counts, CPU migrations, context switches, and observed
affinity. `diagnose-cache-path` compares direct `lookup` with direct
`KvUseCase::get` without TCP; its output is diagnostic evidence only and cannot
replace the end-to-end Redis comparison.

DashMap remains the full-capability hybrid runtime. ADR 0007 adds a separate
official shared-nothing RAM/HOT execution mode; it does not replace or share
the DashMap implementation.
