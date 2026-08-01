# ADR 0006: Rejected Owned-Shard Cache

## Status

Rejected and removed. `DashMap` remains the production backend.

## Context

The RAM path updates access metadata on every GET, so shard locking and cache
line contention may limit scaling. A single-owner model can remove shared
mutation inside each shard, but it adds queueing, response synchronization,
key copies, and one dedicated OS thread per shard. Its benefit must therefore
be measured rather than assumed.

## Decision

The actor-style backend was removed from configuration, wiring, ports, and
benchmark engine selection. Its request path crossed a bounded MPSC queue and
a oneshot response for every operation, requiring key copies and additional
scheduling. Smoke measurements lost throughput and increased latency, CPU,
and memory across GET, PUT, and Mixed at concurrency 1, 2, 4, and 8.

## Consequences

The synchronous `CacheRepository` path remains DashMap. Historical reports
remain evidence; no runtime setting can select the rejected actor backend.
ADR 0007 defines the accepted shared-nothing RAM engine without per-request
cross-thread messages.
