# ADR-0003: Native Transport MVP

Status: Accepted and amended  
Date: 2026-07-26; amended 2026-08-03

Amendment 2026-08-08: ADR 0012 convierte Native v2 en el unico contrato TCP
nativo activo y retira Native TCP v1 del alcance vigente.

## Context

The native transport must keep protocol adaptation smaller than RESP and must
not construct generic command DTOs before reaching `KvEngine`.

## Decision

Native v2 replaces the active v1 transport. It uses its own fixed binary header
over TCP and therefore removes both `LengthDelimitedCodec` and Wincode from the
request/response hot path. It also removes the application CRC: TCP provides
transport integrity and retransmission, while TLS remains the future boundary
for authenticated Internet transport.

Direct engine endpoints use this 5-byte request header:

```text
opcode:u8 | payload_length:u32-le | payload
```

The unified gateway uses a 6-byte request header by prepending
`target:u8`. Direct HOT, Shared-Nothing, WARM, COLD and PERSISTENT endpoints do
not transmit a redundant target. Responses use:

```text
status:u8 | payload_length:u32-le | payload
```

Responses are correlated by their strict request order on each persistent
connection. V2 does not support out-of-order responses, so a per-frame request
identifier adds bytes and parsing work without adding a usable capability.

Opcodes are stable and directly matched: `GET=0x01`, `SET=0x02`, `DEL=0x03`,
`EXISTS=0x04`, `PING=0x05`, `STATS=0x06`, and `DETAILED_STATS=0x07`. GET, DEL
and EXISTS payloads are the raw key. SET carries `key_length:u32-le`,
`ttl_present:u8`, `ttl_ms:u64-le`, key bytes and value bytes. Presence is
encoded separately so `Some(0)` keeps its immediate-expiration semantics. The server
borrows key/value slices from the connection buffer and calls the selected
static `KvEngine` operation directly. It does not create `EngineRequest` or
`EngineResponse` values.

V2 connections are persistent and ordered. The SDK may queue a bounded number
of frames before one write. The server decodes each available header once,
walks complete frames with one cursor, advances the read buffer once per batch,
and checks the processing deadline every 32 operations. GET responses retain
their `EngineValue` and use vectored writes for header/value scatter-gather,
avoiding a payload copy into the connection output buffer. A batch flushes at
the first operations, bytes, processing-time, or `WouldBlock` boundary. Limits
are operator-controlled and capped by protocol constants.

The targeted HOT endpoint uses the synchronous `get_immediate` capability,
`foldhash::fast::RandomState` inside its DashMap, and one Linux `SO_REUSEPORT`
listener per configured Tokio worker. Listener instances retain one global
connection limit and one shutdown boundary. V2 has no production consumers at
this stage, so this wire change amends V2 in place instead of preserving an
experimental 13-byte compatibility format or creating another version.

## Consequences

V2 removes magic, version, flags, CRC, Wincode, the outer length frame and
generic request/response DTO allocation from the active engine path. The
configured endpoint is the version contract; v1 and v2 are not autodetected on
one socket. It does not provide out-of-order multiplexing, authentication, TLS,
version negotiation, request multiplexing or Internet safety; those remain Fase 5.1 work. Benchmark
pipeline depth must be identical for v2 and RESP competitors, and batch latency
must not be presented as isolated request latency.

HOT remains the shared-state DashMap engine. Tokio worker affinity and the
global-queue interval are configurable, but the latter does not disable work
stealing. Owner-thread/`LocalSet` topology belongs to the existing
Shared-Nothing engine rather than a HOT protocol variant.
