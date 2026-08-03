# ADR 0011: Independent Engines and Unified SDK

## Status

Accepted on 2026-07-30 and amended on 2026-07-31 to make Shared-Nothing a fifth
independent target. The five-engine runtime and gateway are implemented; deep
recertification remains pending. The former DashMap/KvUseCase and direct
Bitcask implementations remain test and benchmark baselines, not production
runtime selectors.

## Context

The current hybrid runtime stores `StorageClass` in the wire request, the
application contract and every `ValueRecord`. This permits HOT, WARM, COLD and
PERSISTENT records in one state machine, but couples RAM layout, policy
transitions, WARM sequencing, promotion, eviction and Bitcask.

UltraKV also has specialized shared-nothing and Bitcask implementations. Their
benchmarks show that removing unrelated behavior can reduce memory and improve
specific workloads. Continuing to add capabilities to one universal runtime
would make changes to one storage guarantee affect every other path.

Users still require one SDK and one protocol. Some deployments need maximum
performance through direct endpoints; others need one public endpoint.

## Decision

UltraKV exposes five autonomous engines:

| Target | Responsibility | Explicit exclusions |
|---|---|---|
| HOT | RAM-only GET/SET/DELETE/TTL | Disk, WAL and WARM pipeline |
| SHARED_NOTHING | Owner-thread RAM shards with stable key routing | Disk, cross-shard request channels and other engine state |
| WARM | Private RAM plus bounded asynchronous persistence | HOT service and durable ACK |
| COLD | Disk-only append/read with eventual ACK | Cache, promotion and durable ACK |
| PERSISTENT | Disk-only storage with durable ACK | Cache and eventual acknowledgement |

Each service owns its data, process lifecycle, resource budget, telemetry and
failure domain. A target is part of the key namespace. There is no implicit
fallback, cross-engine lookup or policy transition.

The Rust SDK exposes one stable surface:

```rust
kv.hot.get(key).await?;
kv.shared_nothing.get(key).await?;
kv.warm.get(key).await?;
kv.cold.get(key).await?;
kv.persistent.get(key).await?;
```

It supports two routing modes:

- `direct`: one bounded connection pool per engine endpoint.
- `unified`: one pool to a stateless `UnifiedGateway`, which forwards by the
  target encoded in the request.

`UnifiedGateway` is not a storage engine. It stores no user records and
contains no persistence or placement policy. It isolates pools, backpressure,
health and errors per destination.

Protocol v2 uses a fixed, versioned header containing magic, version, target,
flags, request ID, payload length and CRC32. The header is parsed from a
borrowed frame so routing does not deserialize or copy the payload. Direct
endpoints validate `target`; the unified gateway routes it. The payload uses
the same operation and error schema in both modes.

The new engine protocol does not expose `SET_POLICY`. Cross-engine migration is
an explicit future SDK workflow and cannot claim atomicity without a separate
transaction protocol.

## Memory and Concurrency Consequences

HOT and Shared-Nothing use compact engine-local records without
`StorageClass`. WARM, COLD and PERSISTENT already own separate state and data
directories, but their Bitcask compatibility frame still carries the fixed
class discriminator. Removing that discriminator requires a versioned disk
format migration and remains MI.8 work; it is not runtime routing or fallback.

No universal trait object, boxed future, per-request MPSC/oneshot or global
mutex is introduced. Each engine may implement the common semantic contract
with static dispatch while preserving owner-thread, DashMap or io_uring
topology. The gateway adds a network hop only in unified mode; direct mode is
the performance baseline.

HOT admission reserves entry and byte budgets with bounded relaxed atomics
while DashMap retains per-shard publication ordering. Its CPU-only operations
return ready futures, and the TCP server reuses serialization and framed write
buffers per connection. Tokio worker affinity is explicit and cgroup-bounded;
the benchmark generator has a separate setting so process placement remains
auditable.

## Compatibility

Shared-Nothing can expose Native v2 explicitly for compatibility. Official
independent endpoints and the unified gateway use v2. The historical hybrid
runtime remains reachable only through tests and benchmark profiles. Existing
snapshots stay immutable until MI.8 provides a versioned migration.

The 16 historical class transitions remain a legacy capability until an
export/import or explicit migration replacement is implemented and verified.
No legacy path is removed merely because an independent engine compiles.

## Consequences

- Changes to WARM persistence cannot alter HOT memory layout.
- A deployment can start one engine, the gateway, or all five engines together.
- One public port does not require one shared storage state machine.
- Direct and unified SDK calls must have identical observable results.
- Engine-specific telemetry and resource limits become auditable.
- More processes and pools increase deployment complexity.
- The unified gateway requires health, backpressure, security and chaos tests.
- Shared protocol crates become compatibility-sensitive and require contract,
  fuzz, snapshot and mutation gates.

## Rejected Alternatives

- A `MultiTierEngine` that routes internally: rejected because it recreates a
  shared failure domain and implicit cross-engine behavior.
- Five unrelated SDKs or protocols: rejected because users would need different
  APIs and error semantics.
- One process with five conditionals in `KvUseCase`: rejected because it keeps
  layouts and release cycles coupled.
- Immediate removal of `StorageClass` and `SET_POLICY`: rejected because it
  would break Native v2 and historical behavior without migration evidence.

## Verification

Implementation follows
`roadmap/motores_independientes_sdk_unificado.md`. Every MI phase requires its
own requirement-code-test-telemetry matrix, 100% structural coverage, zero
mutation survivors, applicable concurrency/recovery/security testing,
observability evidence and reproducible performance artifacts.

## Implementation Progress

As of 2026-07-31, MI.0 is closed and the latest MI.1 mutation artifact reports
zero survivors. Protocol v2 has five stable targets. HotEngine,
SharedNothingEngine, WarmEngine, ColdEngine and PersistentEngine are selectable
individually or together through `ULTRA_KV_ENGINE=all`. `UltraKvClient` exposes
five bounded, cancellation-safe pools in direct and unified modes. The
stateless gateway maintains one bounded pool per target and never owns user
data.

Focused contracts prove simultaneous use, independent namespaces, typed pool
saturation/reconnection, direct/unified equivalence and process-level startup
and shutdown. The reproducible focal gate is recorded at
`artifacts/verify/mi3-mi7-independent-engines/latest.json`. This is
implementation evidence, not global closure: current
canonical coverage, MI.3-MI.7 mutation, observability E2E, security, recovery
campaigns, NVMe soak and performance regression evidence remain required.
