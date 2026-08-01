# ADR-0004: Bitcask Storage MVP

Status: Accepted  
Date: 2026-07-26

## Context

UltraKV needs a simple append-oriented persistence baseline before evaluating
LSM or distributed storage.

## Decision

Use versioned append-only segments with CRC-protected records and an in-memory
KeyDir containing file, offset, length, and timestamp. Rotation, replay, and
compaction remain behind `DiskRepository`.

## Consequences

Recovery and compaction can evolve independently of application logic. Fases
4 and 4.1 now implement strict PERSISTENT acknowledgements, autonomous flush,
the bounded WARM pipeline, `io_uring`, and `O_DIRECT`. Their performance,
mutation, soak, and operational evidence remains governed by the pre-Fase 5
recertification gate; this ADR does not certify those gates.
