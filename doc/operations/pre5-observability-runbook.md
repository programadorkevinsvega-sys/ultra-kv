# Pre-Fase 5 Observability Runbook

## Scope

This runbook covers the local OTLP, Prometheus, Tempo, Loki, Alloy, Pyroscope,
and Grafana stack. Metrics use bounded labels only: operation, result, storage
class, transition, event, resource, and configured WARM partition. Never add
keys, values, paths, peers, request IDs, sequences, or trace IDs as metric
labels.

The operator owns the Docker lifecycle. Start the observability stack
explicitly; verification scripts only consume its endpoints and never create,
stop, restart, or remove containers:

```bash
export GRAFANA_ADMIN_PASSWORD='define-un-secreto-local'
docker compose -f docker-compose.observability.yml up -d
docker compose -f docker-compose.observability.yml ps
```

Run UltraKV with `ULTRA_KV_METRICS_ENABLED=true`,
`ULTRA_KV_LOGGING_ENABLED=true`, and `ULTRA_KV_OTEL_ENABLED=true`. Enable
`ULTRA_KV_PROFILING_ENABLED` only when Pyroscope evidence is required. All four
flags default to `false`; disabled components create no exporter, log writer,
periodic metrics task, or optional in-process metric state. Confirm collector
health on `http://127.0.0.1:13133`, Prometheus targets on
`http://127.0.0.1:9090/targets`, and Grafana on `http://127.0.0.1:3000`.
Run `./scripts/verify_pre5_observability.sh e2e` only after every dependency is
healthy. The E2E validates Collector failure against an unused local endpoint;
it does not interrupt the real Collector.

## UltraKvSyntheticProbeDown

Confirm UltraKV is listening on `127.0.0.1:6380`, then inspect process logs and
the last shutdown result. Check Blackbox target resolution from its container.
Restore only after `probe_success{job="ultrakv-synthetic"} == 1` for two
consecutive scrapes.

## UltraKvHighRequestErrorRatio

Break down `rate(ultrakv_tcp_requests_total[5m])` by `operation` and `result`.
Correlate the affected operation with Tempo traces and Loki logs by `trace_id`.
Check request limits, WARM rejection, timeouts, and disk failures. Do not log or
query key contents. Resolve after the ratio remains at or below 1% for 10
minutes.

## UltraKvRequestP99High

Compare p99 by operation with process CPU/RSS, WARM queue lag, WAL sync p99, and
direct-I/O failures. CPU saturation without storage pressure indicates runtime
contention; WARM lag or WAL growth indicates backpressure or storage latency.
Resolve after p99 remains at or below 5 ms for 10 minutes under comparable
load.

## UltraKvAvailabilityFastBurn

Treat the 14.4x multi-window burn as an active incident. Break errors down by
operation/result, stop risky rollout or load changes, and inspect WARM/WAL and
timeouts. Resolve only when both the 5-minute and 1-hour ratios fall below the
threshold and the cause is corrected.

## UltraKvAvailabilitySlowBurn

Review the 30-minute and 6-hour error ratios for a persistent low-rate fault.
Compare configuration and workload changes across the window. Create a
corrective action even if the fast-burn alert never fired.

## UltraKvLatencyFastBurn

Identify operations exceeding the 5 ms SLO bucket, correlate traces, and reduce
load if storage or CPU is saturated. Validate that the `le="0.005"` bucket and
request count are both present before acting on the ratio.

## UltraKvLatencySlowBurn

Inspect the 30-minute and 6-hour latency budget for gradual regression,
compaction, queue skew, or resource contention. Compare against a reproducible
baseline and resolve only after both windows recover.

## UltraKvWarmPipelineDegraded

Stop increasing producer concurrency and preserve the first persistence error.
Inspect health, retries, failed batches, queue depth, queue lag, and WAL/CQE
errors. A degraded pipeline rejects new WARM admission; do not bypass this
fail-closed behavior. Drain, restart, and run recovery against a copied data
directory before returning the node to service.

## UltraKvWarmQueueSaturated

Inspect depth/capacity by partition to distinguish skew from global pressure.
Reduce admission, then verify worker progress, batch size, persistence latency,
and disk queue depth. Change capacity only with memory-budget evidence. Resolve
after every partition remains below 75% for 10 minutes.

## UltraKvWalSyncFailures

Check NVMe mount status, free space, ext4 errors, kernel logs, device health,
CQE errors, and fallback activity. Preserve data segments and logs. Never claim
durability for an operation whose required sync was not confirmed. Validate
replay and integrity on a copy before restart; resolve only when the counter
stops increasing and the recovery gate is green.

## UltraKvTelemetryExporterDroppingData

Check collector memory, queues, backend health, DNS, and OTLP endpoint
configuration. Export failure must not interrupt KV operations. Increase queue
or memory limits only after measuring telemetry volume and cardinality.
Resolve after failed export counters stop increasing for 10 minutes and a new
trace, metric, and log are visible end-to-end.

## UltraKvMetricCardinalityHigh

Use `count by (__name__) ({__name__=~"ultrakv_.+"})` and inspect label values.
Reject any dynamic label derived from user data, paths, IDs, peers, or errors.
Remove the offending label at instrumentation source; do not hide the problem
with a larger limit. Resolve after active UltraKV series remain at or below 500
for two evaluation windows.

## UltraKvStructuredLogsDropped

Inspect `ultrakv_observability_dropped_log_records_total`, disk latency, free
space, and Alloy lag. The writer is deliberately lossy so logging cannot block
KV ACKs. Reduce noisy events or restore the sink; never switch the hot path to
blocking logging. Resolve after the counter remains stable for 10 minutes.

## UltraKvLogVolumeHigh

Break Loki ingestion down by `service_name`, `level`, and `job`. Remove
high-frequency events or lower an overly broad log level at source. Do not add
sampling that hides errors. Resolve after ingestion remains at or below 10
MiB/s for two evaluation windows.

## Incident Evidence

Preserve triggering queries, relevant trace IDs, redacted logs, configuration,
hardware/kernel versions, and the immutable verification JSON/log. Record root
cause, mitigation, recovery proof, and follow-up test. An alert is not resolved
only because a process was restarted.
