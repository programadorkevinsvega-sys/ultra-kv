# Fase 4 Observability Runbook

## Scope

This runbook covers policy, WARM queue, Bitcask WAL, and direct-I/O alerts
declared in `observability/fase4-alerts.yml`. Metrics have fixed cardinality:
four storage classes, sixteen transition pairs, and configured WARM
partitions. Keys, values, request IDs, and sequences must never be metric
labels.

Class `accepted`/`rejected` counters describe mutating policy commands
(`SET`, `DELETE`, and `SET_POLICY`), not read traffic. WARM `persisted` is the
pipeline-confirmed operation count; it is never inferred from admission.

## First Response

1. Capture one immutable `EngineObservabilitySnapshot` and the current
   structured logs before restarting the process.
2. Confirm `warm_pipeline.health`, queue depth/capacity, lag p99, retries,
   failed batches, WAL sync failures, CQE errors, cancellations, in-flight
   I/O, and fallback activations.
3. Correlate a slow request through `tcp.request`, `kv.*`, `warm.batch.persist`,
   `wal.*`, and `io_uring.operation`. Use WARM sequence fields across the
   asynchronous queue boundary; never search by key contents.
4. Preserve the active data directory and verification report. Do not delete
   WAL segments while diagnosing durability or recovery.

## Alert Actions

### ACK Or Transition P99

Compare the affected class/transition with queue lag and WAL sync p99. HOT
latency without disk activity points to cache contention or CPU saturation.
WARM latency with queue saturation points to admission/backpressure. COLD or
PERSISTENT latency with WAL/CQE growth points to storage.

### WARM Saturation, Lag, Retry, Or Degraded

Stop increasing producer concurrency. Check the partition-local depth to
distinguish a hot-key partition from global saturation. A `Degraded` pipeline
is terminal: reject new WARM admission, drain or stop producers, preserve the
first persistence error, and recover from the last confirmed sequence.

### WAL Sync, CQE Failure, Or Cancellation

Check free NVMe space, ext4 mount status, kernel log, I/O scheduler, and device
health. A direct-I/O cancellation means completion waiting failed and the ring
was synchronously cancelled and replaced before its buffer was reused. Any
acknowledged PERSISTENT operation must precede the failure or have a successful
sync. Run the recovery gate against a copied data directory before returning
the node to service.

If the kernel cannot confirm cancellation after the bounded recovery budget,
the process fails closed with `abort` instead of releasing a possibly borrowed
O_DIRECT buffer. Treat that exit as a storage incident and perform recovery
before restart.

### Direct-I/O Fallback

Fallback is acceptable only when policy is `unsupported-only` and the
filesystem/kernel rejection is recorded. A `deny` configuration with fallback
activity is a gate failure. Performance evidence obtained under fallback must
be labeled POSIX and cannot certify Fase 4.1.D/E.

## Resolution Evidence

Attach the triggering snapshot, relevant structured spans, root cause,
configuration changes, and the new immutable gate JSON/log. Resolve the alert
only after counters stop increasing and the affected p99 remains below its
declared threshold for the chosen observation window. Prometheus/OTEL export
and on-call routing remain Fase 6 work; the in-process evaluator is active now.
