# ADR 0008: Multiple Runtime Engines

## Status

Superseded for production runtime selection by ADR 0011 on 2026-07-31. This ADR
remains a historical record of why DashMap/KvUseCase and owner-thread
Shared-Nothing could not share one dynamic implementation. Current official
targets are HOT, SHARED_NOTHING, WARM, COLD and PERSISTENT; they may run
individually or simultaneously.

## Context

UltraKV now has two useful RAM execution models. DashMap integrates with
`KvUseCase`, policy classes, WARM, Bitcask, and durable storage. Shared-nothing
keeps socket I/O and a local `HashMap` on one owner thread per shard. Forcing
both behind one async `Arc<dyn StorageEngine + Send + Sync>` would require
cross-thread queues, locks, boxing, or task migration and would recreate the
overhead that the shared-nothing mode exists to avoid.

## Decision

At the time of this ADR, both runtimes were selected as follows:

| Runtime | Purpose | Storage classes |
|---|---|---|
| `dashmap` | Full hybrid behavior and simpler single-endpoint operation | HOT, WARM, COLD, PERSISTENT |
| `shared_nothing` | RAM efficiency and scaling at higher concurrency | HOT only |

The `dashmap` selector was later retired; its implementation remains a test and
benchmark baseline. `ULTRA_KV_ENGINE` is still interpreted only in
`main`/bootstrap. No engine checks are
allowed in domain use cases, protocol DTOs, SDK command semantics, or benchmark
scenarios.

Shared components are the Native v2/Direct Binary contract, DTOs, errors, value model,
stable routing, configuration rules, telemetry names, benchmark framework, and
HOT contract suite. Implementations remain independent:

- DashMap implements the existing `CacheRepository` port and runs through
  `KvUseCase` on the multithread Tokio server.
- Shared-nothing implements `LocalRamEngine`; the server receives its factory
  from the composition root and monomorphizes calls inside each owner thread.

## Consequences

There is no dynamic universal engine object whose execution guarantees differ
silently by implementation. ADR 0009 adds a static semantic `KvEngine`
contract without changing ownership topology or introducing boxed per-request
dispatch. Adding another runtime still requires a capability table, one
composition-root branch, isolated implementation, the common applicable
contract suite, observability, failure tests, and benchmark evidence.

Clients selecting shared-nothing v2 use every configured endpoint through
`ShardedKvClient` with target SHARED_NOTHING. Unsupported operations fail
before publication. No claim of
performance preservation is valid until the post-change regression benchmark
passes with throughput, p99/p99.9, CPU, RAM, errors, and scaling reported.
