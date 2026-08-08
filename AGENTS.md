# Repository Guidelines

## Project Structure & Module Organization

UltraKV is a Rust 2024 multi-engine key-value system. Five official engines
can run independently or simultaneously behind one SDK and gateway.

- `src/domain/` defines storage entities, repository ports, and policy contracts.
- `src/application/` contains the static `KvEngine` contract, autonomous WARM/COLD/PERSISTENT engines, legacy benchmark adapters, and the bounded write pipeline.
- `src/infrastructure/` implements HotEngine, SharedNothingEngine, Bitcask, Bincode, POSIX, and direct I/O.
- `src/interfaces/`, `src/sdk/`, and `src/bootstrap/` provide targeted TCP, the stateless gateway, five SDK pools, configuration, and composition-root wiring.
- `src/benchmark_framework/`, `src/bin/warm_io_soak.rs`, and `benches/` contain performance tooling.
- `tests/` covers integration, concurrency, allocation, recovery, and phase behavior.
- `doc/test/`, `doc/operations/`, `observability/`, `roadmap/`, and `reglas.md` record gates, runbooks, alerts, and requirements.

Treat `target/`, `data/`, `reports/`, and generated `artifacts/` as runtime output.

## Build, Test, and Development Commands

- `cargo run`: start UltraKV with `.env`.
- `cargo check --workspace`: type-check all targets.
- `cargo test --workspace`: run unit, property, and integration tests.
- `cargo fmt --check` and `cargo clippy --workspace --all-targets -- -D warnings`: enforce style and lints.
- `cargo bench --bench engine_bench` or `cargo run -- benchmark --help`: inspect performance tooling.
- `cargo run --release -- diagnose-cache-path --help`: separate direct cache and `KvUseCase` read costs without TCP; never present this diagnostic as a Redis comparison.
- `./scripts/verify_shared_nothing_engine.sh`: validate the owner-thread RAM engine, stable routing, runtime selection, and architecture evidence.
- `./scripts/verify_faseN.sh`: run a roadmap phase gate.
- `./scripts/verify_fase{0,2,3}_testing.sh full`: run established deep gates.
- `./scripts/verify_fase4_testing.sh full` and `./scripts/verify_fase4_1_testing.sh full`: run expensive mutation/fuzz/soak closure gates.
- `./scripts/test_coverage.sh quick|full`: enforce LLVM coverage; `full` uses the `.env`-pinned `nightly-2025-06-15`/LLVM 20 toolchain for stable branch export.
- `./scripts/verify_pre5_observability.sh config|e2e`: validate telemetry locally or through the complete Docker stack.
- `./scripts/verify_pre5_recertification.sh quick|e2e|full`: run the global pre-Fase 5 gate; only `full` can produce closure evidence.

## Coding Style & Naming Conventions

Follow `rustfmt`: four-space indentation, `snake_case` modules/functions, `PascalCase` types, and `SCREAMING_SNAKE_CASE` constants. Preserve dependency direction toward `domain`; infrastructure implements ports and must not leak into domain models. Prefer `Bytes`, `KvResult`, and explicit errors over `unwrap` or `expect`. Explain non-obvious atomics and every `unsafe` invariant, especially direct-I/O alignment/lifetime rules.

Engine selection belongs only in `main`/bootstrap. Do not scatter runtime checks through protocol, domain, or application code. Engines share the static `KvEngine` semantics and applicable tests, not internal storage implementation. Never add per-request MPSC, oneshot, mutexes, trait-object dispatch, boxed futures, or task migration to the shared-nothing owner-thread path without an accepted ADR and regression evidence.

Optimize the single targeted native protocol v2 in place. Do not add another protocol version, compatibility protocol, engine, runtime selector, or benchmark profile unless an accepted ADR proves a distinct contract that cannot fit the existing surface. HOT remains the shared-state DashMap engine; `LocalSet` or owner-thread storage belongs to the existing Shared-Nothing engine and must not be folded into HOT.

## Testing Guidelines

Keep unit tests beside modules and cross-layer behavior in `tests/`. Name tests by observable behavior, such as `persistent_set_requires_sync_before_ack`. Every production file, function, line, branch, and state transition must reach 100% automated coverage; exclusions must be symbol-specific and justified in the phase matrix. Exercise success, error, boundary, and invariant paths. Apply property, replay, contract, Loom, Miri, fuzz, mutation, recovery, load, soak, chaos, and security testing wherever the risk applies. Mutation gates require zero survivors. Bitcask I/O changes must prove descriptor reuse, bounded pool behavior, post-unlink reads, ACK ordering, one sync per durable batch, explicit background compaction, recovery, and byte-for-byte benchmark verification.

Run applicable RAM semantics against both HOT engines while preserving their distinct topology. Shared-nothing additions must also test stable routing, misrouting rejection, per-shard capacity, worker startup failure, saturation, and clean shutdown. WARM/COLD/PERSISTENT changes must test their fixed ACK boundary, TTL, typed I/O failures, tombstones, restart recovery, TCP/SDK routing, and isolation from every other engine. `tests/unified_five_engine_e2e.rs` and the `ULTRA_KV_ENGINE=all` binary test must keep proving simultaneous use and independent namespaces. Competitive PUT/Mixed cases must reject failed operations and verify every acknowledged non-expiring write outside the timed window.

## Coverage & Observability Policy

`roadmap/testing_observabilidad_backend_gaps.md` is normative together with the backend testing guide. Every change needs traceability from requirement to code, tests, telemetry, and green evidence. Instrument operations and boundaries, not individual source lines: use RED for requests, USE for resources, bounded labels, secret-safe structured logs, and `trace_id` correlation. OTEL, Prometheus, Tempo, Loki, and Grafana are not complete until export, failure behavior, cardinality, overhead, dashboards, alerts, and runbooks are tested end to end.

The last canonical structural baseline is `artifacts/verify/pre5-coverage/latest.json`; the five-engine, SDK-pool and gateway changes postdate its scope and require a new full report before claiming current 100% coverage. Raw LLVM totals remain diagnostic because Rust monomorphizations can duplicate source locations; never use them to weaken canonical thresholds. Benchmark preparation and correctness verification run outside the measured window with `ULTRA_KV_BENCH_PREFILL_CONCURRENCY`; keep it identical across compared runs and never present it as measured client concurrency.

For GET/PUT/Mixed campaigns, `ULTRA_KV_BENCH_REUSE_PREPARED_DATASET=true` may reuse one verified engine session: warm once per engine/concurrency point and verify, delete, and verify absence of every acknowledged write before the next case. Keep TTL, DELETE, eviction, and promotion isolated. Preserve per-case atomic checkpoints and remove them only after the final report is durable.

Benchmark schema 13 records median process-tree RSS after reset and verified prefill, incremental bytes per key, operations per engine/total core, user/kernel CPU share, context switches per million operations, optional engine/generator PMU counters, pipeline depth, host CPU topology, load-generator CPU availability, and authoritative UltraKV runtime topology from its embedded metrics endpoint. Host topology, generator affinity/cgroup availability, Tokio workers, and engine affinity are reported separately from total process thread counts. `ULTRA_KV_BENCH_PERF_MODE=off|auto|required` controls `perf`; only `required` is closure evidence. Perf events are enabled through its acknowledged control channel only around measured workers. Preparation, RSS sampling, warm-up, and correctness verification stay outside that window. Pipeline comparisons must use the same depth for native HOT v2 and RESP; reported latency is the batch round-trip attributed to each operation, not an isolated request RTT. Interpret external-engine empty RSS as post-reset retained RSS unless the service was freshly restarted; never infer per-record efficiency from loaded RSS alone or server-only CPU efficiency from total throughput.

## Commit & Pull Request Guidelines

No Git history is available in this snapshot. Use Conventional Commits, for example `fix: enforce durable acknowledgements`. Pull requests should state changed behavior, affected storage classes, new config, tests run, and benchmark evidence. Update roadmaps without overstating readiness.

## Security & Configuration

Use the repository `.env` as the required source for manual runtime and benchmark configuration. Add every supported key to `.env.example`, validate server settings in the owning config type, and do not duplicate static defaults in runners or commands. Bitcask read-pool capacity/timeout, compaction interval, backend, adaptive WAL batching, and segment size are operator-controlled values, not hidden constants. Production NVMe must use `io_uring`, `O_DIRECT`, `ULTRA_KV_DIRECT_IO_FALLBACK=deny`, and `ULTRA_KV_ALLOW_BUFFERED_STORAGE=false`; POSIX/page cache is an explicit benchmark/test opt-in. Exported variables may override `.env`; `ULTRA_KV_ENV_FILE` selects an intentional alternate file. Never commit `.env`, credentials, tokens, private addresses, or data segments. Verification defaults use `ULTRA_KV_VERIFY_CPUSET=0,1,2,3`, `ULTRA_KV_VERIFY_BUILD_JOBS=4`, and `ULTRA_KV_VERIFY_MUTATION_JOBS=4`; do not silently raise them. Native TCP is not Internet-safe until Fase 5.1. Do not mark a phase closed unless the latest JSON/log artifact is green for the current scope.

Use the shared capacity parser for every byte-sized setting. Absolute sizes accept decimal `KB`/`MB`/`GB` and binary `KiB`/`MiB`/`GiB`; the global RAM admission budget also accepts `%` or `auto`. `auto` must honor the lower host/cgroup capacity and retain `ULTRA_KV_MEMORY_RESERVE`. Counts and durations remain explicit integers. `ULTRA_KV_CACHE_MAX_ENTRIES=auto` means memory-governed admission, not unbounded RAM. Never add a fixed production capacity solely to make a benchmark or test pass.

Official runtime values are `hot`, `shared_nothing`, `warm`, `cold`, `persistent`, `gateway`, and `all`; absent `ULTRA_KV_ENGINE`, the runtime defaults to `hot`. `all` starts all five engines plus the unified gateway; it never merges their state. `UltraKvClient` exposes `hot`, `shared_nothing`, `warm`, `cold`, and `persistent` with independent bounded pools in direct or unified mode. A request routes only to its explicit v2 target; reconnect may retry the same endpoint but no engine fallback is allowed. Historical DashMap/KvUseCase and BitcaskEngine adapters remain benchmark/test baselines, not production selectors.

`ULTRA_KV_RUNTIME_WORKER_THREADS=auto` with `ULTRA_KV_RUNTIME_WORKER_AFFINITY=physical` is the required general-production profile and must be explicit in the selected environment file; neither variable has a code fallback. `auto` selects detected physical cores bounded by the process/cgroup logical CPU budget. `logical` selects all available logical CPUs and an integer selects an explicit bounded count. `ULTRA_KV_RUNTIME_WORKER_AFFINITY` also accepts `none`, `logical`, or a cpuset such as `0,2-3`; keep `ULTRA_KV_BENCH_GENERATOR_WORKER_AFFINITY` independent and required. `logical + logical` is an explicit dedicated-host profile for sustained extreme concurrency, not a replacement production profile. Treat worker or affinity changes as performance changes: retain correctness and zero-allocation gates, then compare RSS, bytes/key, both ops/s/core metrics, throughput, p99, scheduler migrations, and context switches before adopting them.

`ULTRA_KV_RUNTIME_GLOBAL_QUEUE_INTERVAL=auto|N` controls Tokio global-queue polling but does not disable work stealing. Keep `auto` unless an A/B benchmark proves a fixed value. Native v2 batching is bounded by `ULTRA_KV_TCP_V2_PIPELINE_MAX_OPS`, `ULTRA_KV_TCP_V2_PIPELINE_MAX_BYTES`, and `ULTRA_KV_TCP_V2_PIPELINE_MAX_MICROS`; every limit requires exact boundary, ordering, partial-write, timeout, and telemetry tests.

Observability is strictly opt-in. `ULTRA_KV_METRICS_ENABLED`, `ULTRA_KV_LOGGING_ENABLED`, `ULTRA_KV_OTEL_ENABLED`, and `ULTRA_KV_PROFILING_ENABLED` must default to `false` in code and environment templates. Disabled components must not start exporters, writers, background tasks, spans, or optional metric state. Gates that require telemetry must enable only the required flags explicitly.
