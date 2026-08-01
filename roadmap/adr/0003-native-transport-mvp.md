# ADR-0003: Native Transport MVP

Status: Accepted and amended  
Date: 2026-07-26; amended 2026-08-01

## Context

The MVP needs a persistent binary TCP transport with bounded frame parsing
over Tokio.

## Decision

Keep `LengthDelimitedCodec` and the existing binary payload codec. Protocol v1
remains compatibility-only. All current native transport development targets
the existing v2 envelope, which adds a stable target, request ID, length, flags
and CRC without introducing v3 or another runtime profile.

V2 connections are persistent and ordered. The SDK may queue a bounded number
of frames before one flush; the server drains only frames already readable,
executes them in request order, accumulates responses, and flushes at the first
operations, bytes, processing-time, or `WouldBlock` boundary. Limits are
operator-controlled and capped by protocol constants.

## Consequences

V2 reduces syscall pressure when clients pipeline while preserving strict
response correlation and fail-closed limits. It does not provide out-of-order
multiplexing, authentication, TLS, version negotiation or Internet safety;
those remain Fase 5.1 work. Benchmark pipeline depth must be identical for v2
and RESP competitors, and batch latency must not be presented as isolated
request latency.

HOT remains the shared-state DashMap engine. Tokio worker affinity and the
global-queue interval are configurable, but the latter does not disable work
stealing. Owner-thread/`LocalSet` topology belongs to the existing
Shared-Nothing engine rather than a HOT protocol variant.
