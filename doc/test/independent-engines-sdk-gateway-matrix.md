# Independent Engines, SDK and Gateway Testing Matrix

Status at code audit 2026-10-17: MI.0 has a focused `ok` artifact; MI.1-MI.7
have substantial functional implementations. Rust SDK release and product
closure are not certified. Focused artifacts are dated 2026-07-31 to
2026-08-03; the MI.1 mutation artifact reports zero survivors in its recorded
scope. Canonical coverage predates later code and `mi1-mi2-deep/latest.json` is
`failed`. See `roadmap/auditoria_codigo_estado_fases_2026-10-17.md`.

| Requirement | Planned production scope | Required automated evidence | Required telemetry |
|---|---|---|---|
| Stable target IDs and endpoint protocol contract | Native v2 direct/gateway headers and opcodes | golden bytes, round-trip, unknown opcode/target, fuzz, mutation | protocol errors by bounded code |
| Borrowed routing without payload copies | protocol frame parser, UnifiedGateway | allocation test, malformed/truncated/oversized frames | decode latency and failures |
| HOT isolation | HotEngine process and compact record | common contract, zero disk I/O, TTL, capacity, Loom/Miri where applicable | RED plus RAM/CPU/capacity USE |
| Shared-Nothing isolation | owner-thread shards and dedicated target | stable routing, misrouting, per-shard limits, startup/shutdown and saturation | RED plus per-shard RAM/CPU/capacity USE |
| WARM isolation | WarmEngine RAM, queue and disk | order, saturation, rollback, retry, shutdown, recovery, fault injection | queue depth/lag/retry/batches/persistence |
| COLD isolation | ColdEngine disk-only | append/read/delete/TTL/replay/compaction, no cache path | I/O, segments, compaction and errors |
| PERSISTENT isolation | PersistentEngine durable disk-only | fsync/CQE before ACK, SIGKILL, ENOSPC, corruption, restore | durable ACK, sync latency/failure, RPO |
| Direct SDK routing | one pool per configured endpoint | target validation, absent endpoint, reconnect, timeout, backpressure | pool utilization, errors and latency |
| Unified SDK routing | one pool to gateway | same contract results as direct mode | mode label with bounded values |
| Stateless gateway | UnifiedGateway | no storage dependencies, backend isolation, saturation and chaos | RED, per-target pool USE and health |
| One public API | `kv.hot/shared_nothing/warm/cold/persistent` | compile tests, public snapshots, SemVer compatibility | SDK retries/timeouts without key labels |
| No implicit fallback | SDK, gateway and every engine | backend unavailable and duplicate-key namespace tests | typed target-unavailable errors |
| Explicit migration only | future SDK workflow | copy/verify/delete, interruption and idempotency | migration state and failures |
| Opt-in observability | every service | disabled-path allocation/task tests and enabled E2E | OTEL, Prometheus, Tempo, Loki, Grafana |
| Security boundary | gateway and direct endpoints | auth, capability, TLS, limits, rate control and secrets gates | rejected auth/rate events without secrets |

## Per-Phase Gates

| Phase | Blocking techniques |
|---|---|
| MI.0 | ADR consistency, baseline report integrity and traceability inventory |
| MI.1 | Unit, snapshot, property, fuzz, mutation and allocation tests |
| MI.2 | Common HOT contract, Loom/Miri, fault injection, load and RAM benchmark |
| MI.3 | Stateful/property, Loom, mutation, recovery, chaos and NVMe soak |
| MI.4 | Replay/property, corruption, direct-I/O failures, mutation and soak |
| MI.5 | Durable crash/recovery, restore, Miri, mutation and long soak |
| MI.6 | SDK contract, integration, E2E, retries, reconnect and compatibility |
| MI.7 | Gateway contract, chaos, security, E2E observability and overhead |
| MI.8 | Versioned disk migration, compatibility and data reconciliation |
| MI.9 | Canonical coverage, security, mutation, soak and global recertification |

Every phase must produce timestamped JSON and log evidence under
`artifacts/verify/`. A green focused gate does not replace global coverage,
mutation, observability or recertification.

Current evidence:

- `artifacts/verify/mi0-independent-engines/latest.json`: `ok`.
- `artifacts/verify/mi1-protocol-foundation/latest.json`: `ok`, 25 passed,
  0 failed and zero allocations in borrowed v2 routing after warm-up.
- `fuzz/fuzz_targets/protocol_v2_decode.rs`: build verified; timed fuzz
  execution remains pending.
- `artifacts/verify/mi2-hot-engine/latest.json`: `ok`, 22 passed, 0 failed,
  compact records without stored class metadata, structural disk isolation,
  deployable DashMap/Shared-Nothing v2 process lifecycles and zero-allocation
  autonomous DashMap GET.
- `artifacts/verify/mi1-mutation/latest.json`: `ok`, zero surviving mutants in
  its recorded scope.
- `artifacts/verify/mi3-mi7-independent-engines/latest.json`: `ok`, eight
  focused tests, zero failures, format/check/Clippy green and process `all`.
- `tests/independent_engine_contract.rs`: fixed durability and namespace
  contracts for all five engines.
- `tests/unified_five_engine_e2e.rs`: direct/unified equivalence and five
  independent values for the same key.
- `tests/main_binary.rs`: `ULTRA_KV_ENGINE=all` process startup, five targets,
  unified reads and clean SIGTERM shutdown.
- `src/sdk/ultra_client.rs` tests: bounded pool saturation, cancel-safe reuse,
  same-target reconnect, direct/unified release builders, pool selection by
  target and configuration rejection.
- `sdks/rust/README.md`: release usage for direct, unified and `.env` setup.
- Benchmark schema 9: RSS post-reset/post-prefill, bytes incrementales por
  clave, ops/s por núcleo del motor y ops/s por núcleo total implementados;
  falta la campaña A/B vigente.
- HOT focal: registro TTL compacto, reloj omitido en GET sin TTL, workers
  `auto|logical|N`, contratos y cero asignaciones verdes.

Still blocking closure:

- current canonical coverage for the five-engine scope;
- MI.3-MI.7 mutation, recovery/chaos, Miri/Loom where applicable and NVMe soak;
- gateway health/readiness and per-target degraded state;
- SDK/gateway RED/USE, opt-in disabled-path proof and complete observability E2E;
- security and direct/unified performance-regression evidence.
