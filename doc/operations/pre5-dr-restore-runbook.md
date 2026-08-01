# Pre-Fase 5 Disaster Recovery

## Scope

This single-node drill restores immutable Bitcask segments into an empty data
directory. The target is **RPO: 0 committed durable records** and
**RTO: 30 seconds** for the bounded certification dataset. Production-sized
RTO must be measured again with its real segment volume and hardware.

## Preconditions

Stop writes and record the incident timestamp, UltraKV version, kernel, mount,
backend, segment inventory, and SHA-256 of every backup segment. Never restore
over the damaged directory. Preserve it read-only for investigation.

## Restore

1. Create an empty restore directory on the target filesystem.
2. Copy the complete snapshot preserving filenames and permissions.
3. Recompute every segment SHA-256 and reject any mismatch.
4. Start UltraKV against the restore directory with the original storage
   limits and POSIX backend.
5. Read every key from the expected manifest and compare the deterministic
   dataset checksum.
6. Keep the node isolated if replay rejects a historical segment or if any
   key, value, class, TTL, count, or checksum differs.

## Evidence

Run:

```bash
ULTRA_KV_DR_RTO_SECONDS=30 ./scripts/verify_pre5_dr.sh
```

Preserve `artifacts/verify/pre5-dr/<timestamp>.json` and its log. Record actual
RTO, observed data loss, source and restored checksums, hardware, dataset size,
operator, and corrective actions. Passing the bounded local drill does not
certify a production-scale backup system.
