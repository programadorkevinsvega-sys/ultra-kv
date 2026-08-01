# ADR 0010: Bitcask Read, Batching, and Compaction Path

## Status

Accepted on 2026-07-30; focal tests are green, global recertification pending.

## Context

Bitcask GET opened a segment, sought, allocated a `Vec`, and closed the file
for every request. Direct PUT encoded one record into an aligned 4 KiB write
and waited for its CQE. Compaction also ran while serving the append. A small
working set could still look RAM-fast because POSIX page cache and historical
COLD promotion hid physical reads.

## Decision

- Keep one reader descriptor per segment and use positional reads.
- Reuse a bounded aligned pool; exhaustion has a typed timeout.
- Use O_DIRECT readers when the direct backend is active. POSIX is an explicit
  comparison profile.
- Feed concurrent Bitcask SETs through the bounded, key-ordered WAL pipeline.
- Select each batch deadline dynamically per partition: 1 ms at low pressure,
  immediate draining when capacity is reached, and a bounded larger window
  when recent batch and queue utilization indicate sustained load.
- Coalesce each admitted batch into one direct write when it fits one buffer.
- Sync once after a durable batch, then publish its ACK sequences.
- Check compaction from periodic background maintenance, never from append.
- Keep segment size configurable and measure 8, 64, and 256 MiB before changing
  the repository default.
- Prepare and verify benchmark datasets outside measurement with the bounded
  `ULTRA_KV_BENCH_PREFILL_CONCURRENCY` connection count. Partition indices
  deterministically, start workers together so microbatches can form, cancel
  peers on failure, and expose every case phase in CLI progress.
- Reuse one byte-verified baseline per engine only for restorable scenarios.
  Warm once per engine/concurrency point; verify, delete, and verify absence of
  acknowledged writes before the next case. Keep TTL, DELETE, eviction, and
  promotion isolated per case.
- Publish an atomic checkpoint and rolling ETA after every completed case.

## Consequences

GET removes per-request open, seek, and read-buffer allocation. PUT amortizes
alignment and sync overhead while preserving eventual and durable ACK
boundaries. Adaptive timing reduces sparse-load ACK latency without removing
the operation, byte, or maximum-time limits. A coalesced SQE is intentionally preferred to several small SQEs
for 256-byte values. Multi-SQE windows require evidence that a batch exceeding
one buffer benefits without weakening cancellation and buffer-ownership
proofs. Compaction is off the request call stack, but its publication phase
still takes the writer lock and remains a p99 risk to measure.

Parallel preparation changes benchmark methodology but not measured
concurrency. Reports produced by the former sequential runner cannot be paired
with reports from this runner; POSIX and io_uring must use the same binary,
preparation concurrency, prepared-state mode, dataset, value size, and case
matrix.
