# ADR-0005: Runtime Configuration and Allocation

Status: Accepted  
Date: 2026-07-26

## Context

Operational behavior must be explicit and heap fragmentation predictable
under sustained load.

## Decision

- Use `mimalloc` with its supported v2 backend as the global allocator for
  runtime and benchmark binaries.
- Load server settings through `ServerConfig::from_env`.
- Keep every required server setting documented in `.env.example`.
- Reject missing or invalid required values instead of silently starting with
  an ambiguous production configuration.
- Preserve Tokio's scheduler and event-driver heuristics by default. Allow an
  explicit positive event interval only for measured runtime tuning.
- Keep Linux TCP busy polling disabled by default. A bounded non-zero
  `SO_BUSY_POLL` budget is an operator-controlled optimization, must match the
  host `net.core.busy_poll` budget used by Tokio's epoll, and must fail
  explicitly when the platform, host policy, or permissions cannot apply it.

Library-level defaults may support tests and embedding, but the server
composition root always receives validated runtime configuration.

## Consequences

Deployments are reproducible and tunable without recompilation. New runtime
settings must update `ServerConfig`, `.env.example`, wiring, and tests together.
Scheduler and busy-poll changes are performance changes: they require isolated
A/B evidence for throughput, tail latency, CPU efficiency, migrations, and
context switches before becoming a deployment default.
