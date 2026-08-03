# ADR-0003: Native Transport MVP

Status: Accepted and amended  
Date: 2026-07-26; amended 2026-08-03

## Context

The native transport must keep protocol adaptation smaller than RESP and must
not construct generic command DTOs before reaching `KvEngine`.

## Decision

Native v2 replaces the active v1 transport. It uses its own fixed binary header
over TCP and therefore removes both `LengthDelimitedCodec` and Wincode from the
request/response hot path. It also removes the application CRC: TCP provides
transport integrity and retransmission, while TLS remains the future boundary
for authenticated Internet transport.

Direct engine endpoints use this 13-byte request header:

```text
opcode:u8 | request_id:u64-le | payload_length:u32-le | payload
```

The unified gateway uses a 14-byte request header by prepending
`target:u8`. Direct HOT, Shared-Nothing, WARM, COLD and PERSISTENT endpoints do
not transmit a redundant target. Responses use:

```text
request_id:u64-le | status:u8 | payload_length:u32-le | payload
```

Opcodes are stable and directly matched: `GET=0x01`, `SET=0x02`, `DEL=0x03`,
`EXISTS=0x04`, `PING=0x05`, `STATS=0x06`, and `DETAILED_STATS=0x07`. GET, DEL
and EXISTS payloads are the raw key. SET carries `key_length:u32-le`,
`ttl_present:u8`, `ttl_ms:u64-le`, key bytes and value bytes. Presence is
encoded separately so `Some(0)` keeps its immediate-expiration semantics. The server
borrows key/value slices from the connection buffer and calls the selected
static `KvEngine` operation directly. It does not create `EngineRequest` or
`EngineResponse` values.

V2 connections are persistent and ordered. The SDK may queue a bounded number
of frames before one write; the server drains only complete frames already
readable, executes them in request order, accumulates responses, and flushes at
the first operations, bytes, processing-time, or `WouldBlock` boundary. Limits
are operator-controlled and capped by protocol constants.

## Consequences

V2 removes magic, version, flags, CRC, Wincode, the outer length frame and
generic request/response DTO allocation from the active engine path. The
configured endpoint is the version contract; v1 and v2 are not autodetected on
one socket. It does not provide out-of-order multiplexing, authentication, TLS,
version negotiation or Internet safety; those remain Fase 5.1 work. Benchmark
pipeline depth must be identical for v2 and RESP competitors, and batch latency
must not be presented as isolated request latency.

HOT remains the shared-state DashMap engine. Tokio worker affinity and the
global-queue interval are configurable, but the latter does not disable work
stealing. Owner-thread/`LocalSet` topology belongs to the existing
Shared-Nothing engine rather than a HOT protocol variant.
