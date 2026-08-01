# ADR-0001: Layer Boundaries

Status: Accepted  
Date: 2026-07-26

## Context

UltraKV must evolve storage, protocols, and deployment without coupling domain
rules to concrete adapters.

## Decision

Dependencies point inward:

```text
domain <- application <- interfaces/bootstrap
   ^            ^
   +-- infrastructure
```

- `domain` depends only on `shared` and the standard library.
- `application` depends on `domain` and `shared`.
- `infrastructure` implements domain ports and cannot depend on application,
  interfaces, SDK, or bootstrap.
- `interfaces` translates transports into application calls.
- `bootstrap` is the composition root.
- `sdk` is a client-side adapter and contains no storage logic.

The executable gate in `scripts/verify_fase0.sh` rejects reverse dependencies.

## Consequences

Storage and transport adapters remain replaceable. Some protocol DTO/codec
placement is MVP-specific and will be normalized by the Fase 5.1 Command Layer.
