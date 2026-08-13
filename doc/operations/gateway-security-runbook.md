# UltraKV Gateway Security Runbook

This runbook covers the Native v2 unified gateway security controls: TLS,
authentication, ACLs, per-identity quotas, and gateway telemetry.

## TLS Modes

### Native TLS

Native TLS is the production default. The gateway terminates TLS with `rustls`
before decoding any Native v2 frame.

```env
ULTRA_KV_GATEWAY_TLS_MODE=native
ULTRA_KV_GATEWAY_TLS_CERT_FILE=/etc/ultrakv/tls/server.crt
ULTRA_KV_GATEWAY_TLS_KEY_FILE=/etc/ultrakv/tls/server.key
```

Generate a development certificate:

```bash
mkdir -p certs
openssl req -x509 -newkey rsa:4096 -sha256 -days 365 -nodes \
  -keyout certs/ultrakv-gateway.key \
  -out certs/ultrakv-gateway.crt \
  -subj "/CN=ultrakv-gateway" \
  -addext "subjectAltName=DNS:localhost,IP:127.0.0.1"
chmod 600 certs/ultrakv-gateway.key
```

Production certificates should come from the operator CA or public CA. Keep the
private key readable only by the UltraKV process user.

### External TLS

Use this when Envoy, NGINX, ALB, or a sidecar terminates TLS before UltraKV.
The gateway listener must stay on a private network segment.

```env
ULTRA_KV_GATEWAY_TLS_MODE=external
```

`ULTRA_KV_GATEWAY_PUBLIC_MODE=true` accepts `external` because TLS exists before
the gateway. The proxy config is part of the deployment boundary.

### TLS Off

Use only for local development and isolated tests.

```env
ULTRA_KV_GATEWAY_TLS_MODE=off
ULTRA_KV_GATEWAY_PUBLIC_MODE=false
```

Startup fails if public mode is enabled with TLS off.

## Certificate Rotation

Current behavior loads certificate and key at gateway startup. Rotation is done
with a rolling restart:

1. Write the new certificate and key to new files.
2. Validate the pair:

```bash
openssl x509 -noout -modulus -in /etc/ultrakv/tls/server.crt | openssl sha256
openssl rsa -noout -modulus -in /etc/ultrakv/tls/server.key | openssl sha256
```

3. Update `ULTRA_KV_GATEWAY_TLS_CERT_FILE` and
   `ULTRA_KV_GATEWAY_TLS_KEY_FILE`, or atomically replace the current files.
4. Restart gateway instances one at a time.
5. Confirm TLS clients can connect and plaintext clients are rejected.

Hot certificate reload is not implemented yet.

## Authentication And ACLs

Global token mode remains supported:

```env
ULTRA_KV_GATEWAY_AUTH_REQUIRED=true
ULTRA_KV_GATEWAY_AUTH_TOKEN=replace-with-at-least-32-random-bytes
```

Identity mode authenticates with `identity:token` in the Native v2 `AUTH`
payload. Each identity can declare commands, key prefixes, and its own quota:

```env
ULTRA_KV_GATEWAY_AUTH_REQUIRED=true
ULTRA_KV_GATEWAY_IDENTITIES_JSON='[
  {
    "id": "reader",
    "token": "replace-with-at-least-32-random-bytes",
    "allowed_commands": ["get", "exists", "stats", "ready"],
    "key_prefixes": ["tenant-a:"],
    "rate_limit_requests_per_window": 50000,
    "rate_limit_window_ms": 1000
  }
]'
```

Supported ACL command names:

- `ping`
- `get`
- `set` or `put`
- `del` or `delete`
- `exists`
- `stats`
- `detailed_stats` or `detailed-stats`
- `ready`
- `all` or `*`

Empty `key_prefixes` means all keys are allowed. Non-empty prefixes are checked
before touching the backend. `SET` ACL checks the parsed key from the v2 SET
payload.

## Quotas

The global gateway limit applies per connection:

```env
ULTRA_KV_GATEWAY_RATE_LIMIT_REQUESTS_PER_WINDOW=100000
ULTRA_KV_GATEWAY_RATE_LIMIT_WINDOW_MS=1000
```

Identity limits apply across authenticated connections for the same identity.
They are checked synchronously with a bounded mutex and never sleep in the hot
path.

## Gateway Metrics

When `ULTRA_KV_METRICS_ENABLED=true`, the gateway records an internal snapshot
with:

- accepted, completed, active, peak, and rejected connections;
- plaintext connections;
- TLS handshake success and failure counts;
- auth success and failure counts;
- authorization failures;
- rate-limited requests;
- request count and request error count;
- backend error count;
- protocol error count;
- request count and error count per `EngineTarget`;
- latency histogram globally and per `EngineTarget`.

The current implementation exposes this through `UnifiedGateway::telemetry()`.
Prometheus/OTEL export and dashboards for these gateway-specific counters still
need an E2E observability pass.

## Handshake Diagnostics

Malformed certificate:

- startup fails while reading or parsing `ULTRA_KV_GATEWAY_TLS_CERT_FILE`;
- verify PEM boundaries and that the file contains at least one certificate.

Malformed key:

- startup fails while reading or parsing `ULTRA_KV_GATEWAY_TLS_KEY_FILE`;
- verify PKCS#8, PKCS#1, or SEC1 private key PEM content.

Certificate and key mismatch:

- startup fails during `rustls` certificate validation;
- compare moduli or regenerate the pair.

Plaintext client against native TLS gateway:

- TLS handshake fails before any Native v2 frame is decoded;
- fix the client to use TLS or switch the gateway to `external`/`off` only in
  the correct topology.

TLS client against TLS-off gateway:

- client handshake fails because the server expects plaintext Native v2;
- enable native TLS or terminate TLS externally before the gateway.

Hostname mismatch:

- client rejects the server certificate;
- issue a certificate with the correct DNS SAN or IP SAN for the endpoint.
