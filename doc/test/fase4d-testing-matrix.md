# Fase 4.D Testing Matrix

Estado vigente: el gate funcional esta verde; el ultimo gate profundo
`20260728T030446Z` permanece fallido por 57 mutantes sobrevivientes. La
cobertura estructural global ya esta al 100%, pero no sustituye mutation.

| Risk | Level | Executable evidence |
|---|---|---|
| Missing class outcome | Integration | counters for HOT/WARM/COLD/PERSISTENT |
| Transition blind spot | Matrix | all 16 source/target histogram cells |
| Tail latency hidden | Unit/integration | p50/p90/p99/p99.9/p99.99 snapshots |
| Async trace discontinuity | Trace contract | request/enqueue/sequence/batch/WAL spans |
| Secret or high-cardinality labels | Structural/trace | no key/value/request/sequence metric labels |
| Queue blindness | Integration | depth, capacity, lag, batch and end-to-end histograms |
| Disk blindness | Integration | sync, submit, CQE, in-flight and fallback telemetry |
| Class performance unknown | Load baseline | four classes, c1/c2/c6/c12, five repetitions |
| Inactionable signal | Contract | explicit thresholds, typed alerts and linked runbook |
| Weak assertions | Mutation | zero non-equivalent survivors |
| Undefined behavior | Miri | atomic histogram mapping and snapshot |
| Unbounded parser/state | Fuzz | histogram samples and alert thresholds |

Unit and integration tests use bounded yields, paused Tokio time, channels, or
observable drain conditions. They do not wait with fixed real-time sleeps.
External OTEL/Prometheus export is deliberately excluded until Fase 6; Fase
4.D certifies the in-process snapshot, structured span contract, alert
evaluation, and cardinality bounds.

The reproducible class baseline is generated with:

```bash
./scripts/run_fase4_baseline.sh
```

It fixes dataset `16384`, payload `256 B`, PUT workload, one-second warm-up,
three-second measurement, concurrency `1/2/6/12`, and five repetitions per
combination. The report records p50 through p99.99, ops/s, CV, CPU, RSS, I/O,
hardware, protocol, and the oversubscription limit. These results apply only
to that in-memory-sized working set and payload.
