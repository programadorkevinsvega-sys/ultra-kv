# ADR 0009: Common Engine Contract and Bitcask Prototype

## Status

Superseded for production runtime selection by ADR 0011 on 2026-07-31.
`BitcaskEngine` remains a benchmark/test baseline. Its static-contract and I/O
findings were carried into the independent COLD and PERSISTENT engines, but
`ULTRA_KV_ENGINE=bitcask` and its global durability selector are retired.

## Context

The existing `ultrakv_disk` and `ultrakv_persistent` benchmark profiles start
the complete DashMap/KvUseCase runtime and change its storage class. This
preserves policy behavior but cannot determine the cost of hybrid metadata,
promotion, eviction, WARM sequencing, and cache checks in a disk-only workload.

DashMap and shared-nothing also had different internal ports. SDK, TCP,
benchmarks, contract tests, and future engines need common command semantics
without forcing all runtimes behind `Arc<dyn Engine>`, boxed per-request
futures, cross-thread queues, or shared ownership.

## Decision

Introduce the static `KvEngine` contract for `get`, `set`, `delete`, `exists`,
`set_policy`, and `stats`. Methods return statically dispatched futures.
Implementations keep independent topology and storage:

- `DashMapEngine` is a lightweight handle over `Arc<KvUseCase>`.
- `SharedNothingEngine` keeps its owner-thread `HashMap` and optimized local
  server port while also satisfying the common semantic contract.
- `BitcaskEngine` talks directly to `DiskRepository`; it has no cache,
  promotion, eviction, WARM queue, or policy-transition metadata.

At the time of this ADR, `ULTRA_KV_ENGINE=bitcask` selected the prototype and
`ULTRA_KV_BITCASK_ENGINE_DURABILITY=eventual` accepted COLD records and confirmed
after its sequence is appended. `durable` accepts PERSISTENT records and
confirms after the batch `sync_data`. Concurrent SETs use the bounded WARM
transport only as a WAL microbatch mechanism: this does not give BitcaskEngine
the hybrid WARM policy or RAM publication semantics. DELETE writes a durable
tombstone in both modes. Incompatible classes fail before writing.

The benchmark target `ultrakv_bitcask` always uses eventual/COLD semantics so
it can be compared fairly with `ultrakv_disk`.
`ultrakv_bitcask_persistent` always uses durable/PERSISTENT semantics for a
fair comparison with `ultrakv_persistent`. Both targets override the runtime
mode explicitly instead of inheriting it from `.env`.

Measured non-expiring PUTs use deterministic per-key values. After the timed
window, the runner reconstructs every key that received an ACK and verifies
its content. Verification and failed operations reject the case without
contaminating measured latency, throughput, process counters, or disk counters.

## Consequences

The existing DashMap and shared-nothing execution paths retain static dispatch;
the common contract introduces no vtable or heap allocation per command.
Bitcask reuses the tested POSIX/io_uring repository, replay, compaction,
checksums, telemetry, limits, and typed errors. Segment descriptors remain
open; GET uses positional reads and a bounded aligned buffer pool. O_DIRECT
reads align offset and length, while the explicit POSIX profile uses page
cache. A durable microbatch performs one sync after all records are appended.
Compaction is checked by a periodic maintenance task instead of each request.

The prototype does not support HOT, WARM, cross-class `SET_POLICY`, promotion,
or eviction. Official disk-only runtimes are now COLD and PERSISTENT. The
prototype remains useful only for reproducible historical comparison.

For small values, one batch is coalesced into one SQE whenever it fits the
configured direct buffer. Splitting that write merely to increase queue depth
would restore 4 KiB amplification. Multi-SQE windows remain a measured future
option for batches larger than one buffer. Background compaction no longer
runs in a caller, but final publication still serializes with the writer.
