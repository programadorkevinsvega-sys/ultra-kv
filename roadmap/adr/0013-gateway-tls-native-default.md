# ADR-0013: TLS del gateway con rustls nativo por defecto

Status: Accepted  
Date: 2026-08-08

## Context

Fase 5.1 convierte el gateway Native v2 en una superficie apta para redes no
confiables. Ya existen controles iniciales de autenticacion, health/readiness,
rate limiting y modo publico fail-closed, pero el transporte sigue pendiente de
cifrado dentro del binario.

UltraKV puede operar en dos topologias:

- terminacion TLS nativa en el gateway;
- terminacion TLS externa en Envoy, NGINX, ALB u otro proxy/sidecar.

La decision debe ser explicita para evitar que produccion dependa de trafico
TCP claro por accidente.

## Decision

El gateway publico de UltraKV usara TLS nativo con `rustls` por defecto.

La configuracion de produccion objetivo sera:

```env
ULTRA_KV_GATEWAY_TLS_MODE=native
ULTRA_KV_GATEWAY_TLS_CERT_FILE=/etc/ultrakv/tls/server.crt
ULTRA_KV_GATEWAY_TLS_KEY_FILE=/etc/ultrakv/tls/server.key
```

El operador podra desactivar TLS nativo y delegar la terminacion a
Envoy/NGINX/ALB mediante configuracion explicita:

```env
ULTRA_KV_GATEWAY_TLS_MODE=external
```

Reglas:

- `native` es el default de Fase 5.1 una vez implementado `rustls`.
- `external` exige que la documentacion/runbook declare el componente que
  termina TLS antes del gateway.
- `off` queda permitido solo para desarrollo local, pruebas unitarias o redes
  controladas no publicas.
- `ULTRA_KV_GATEWAY_PUBLIC_MODE=true` debe fallar al iniciar si
  `ULTRA_KV_GATEWAY_TLS_MODE=off`.
- TLS se implementa solo en la capa de transporte del gateway; no toca motores,
  almacenamiento, Command Layer ni el contrato wire Native v2.
- Native v2 sigue siendo el payload interno sobre el canal protegido.

## Consequences

Fase 5.1 no queda cerrada solo por existir TLS nativo. El transporte `rustls`
queda implementado en el gateway, pero el cierre de fase requiere evidencia
verde del alcance completo: seguridad operativa, runbooks, pruebas negativas y
recertificacion.

Implementado:

- carga validada de certificado y llave privada;
- errores fail-closed para archivos ausentes, malformados o permisos
  incorrectos;
- test de handshake exitoso real con cliente y servidor `rustls`;
- tests negativos para certificado malformado, llave malformada, par
  cert/key incompatible, cliente plaintext contra gateway TLS y cliente TLS
  contra gateway sin TLS;
- pruebas de `public_mode` con `native`, `external` y `off`;
- runbook operativo para generacion, configuracion, rotacion por rolling
  restart y diagnostico de handshake.

Pendiente antes del cierre:

- benchmarks comparando Native v2 claro, Native v2 sobre `rustls` y TLS
  terminado externamente.
- hot reload de certificados si se adopta como requisito operativo.

TLS externo sigue siendo una topologia soportada, pero no el default de
produccion del binario.
