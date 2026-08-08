# ADR-0012: Native v2 como unico contrato TCP nativo

Status: Accepted  
Date: 2026-08-08

## Context

Native TCP v1 fue un contrato experimental interno. No existen clientes
externos en produccion que dependan de v1, y mantener compatibilidad duplicaba
codigo, configuracion, fuzzing, pruebas, documentacion y superficie de
regresion.

Native v2 ya es el camino medido por servidor, SDK Rust y benchmark. El path
actual elimina Wincode, CRC por frame, magic/version, flags, `request_id`,
DTOs genericos de request/response y copias innecesarias en el HOT path.

## Decision

UltraKV usa Native v2 como unico contrato TCP nativo.

- Se elimina Native TCP v1 del contrato activo.
- No hay autodeteccion v1/v2 en un mismo socket.
- La configuracion nativa activa usa `ULTRA_KV_TCP_V2_*`.
- El SDK Rust, benchmark y servidor hablan v2-only.
- El futuro SDK Node debe implementar v2-only desde el inicio.
- Cualquier gateway RESP/HTTP/gRPC futuro traduce hacia el Command Layer o
  hacia Native v2, pero no revive v1.

El contrato wire vigente es:

```text
Direct request:
opcode:u8 | payload_len:u32-le | payload

Gateway request:
target:u8 | opcode:u8 | payload_len:u32-le | payload

Response:
status:u8 | payload_len:u32-le | payload
```

Las respuestas se correlacionan por orden estricto en cada conexion
persistente. Native v2 no ofrece respuestas fuera de orden ni multiplexing por
`request_id`.

## Consequences

Los operadores deben migrar variables antiguas `ULTRA_KV_TCP_V1_*` a
`ULTRA_KV_TCP_V2_*` antes de desplegar binarios actuales.

La retirada de v1 reduce deuda de mantenimiento, pero exige recertificar el
alcance actual: tests, fuzzing, mutation, cobertura, SDK, benchmark,
observabilidad y documentacion deben apuntar solo a v2.

Los formatos Bitcask V1/V2 son formatos de almacenamiento y no quedan
afectados por esta decision.

No se creara una v3 ni una nueva ruta de compatibilidad sin un ADR aceptado que
demuestre un contrato nuevo imposible de expresar en v2.
