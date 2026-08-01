# Historical Concurrency Analysis

This analysis is derived from `report.json`; no benchmark was rerun.

## Correct Matrix

The 144 cases are:

`4 engines x 3 scenarios x 4 concurrency levels x 1 dataset x 1 value size x 3 repeats`.

The run used dataset `16,384`, values of `256 B`, concurrency
`1,2,4,8`, 2 seconds of warm-up, and 8 seconds of measurement.

## UltraKV RAM versus Redis Memory

| Scenario | Concurrency | UltraKV ops/s | Redis ops/s | Ratio | UltraKV p99 us | Redis p99 us | UltraKV CV % | Redis CV % |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| GET | 1 | 27,488 | 11,573 | 2.38x | 82 | 177 | 1.51 | 1.92 |
| GET | 2 | 51,784 | 19,901 | 2.60x | 145 | 210 | 8.71 | 0.04 |
| GET | 4 | 48,744 | 24,328 | 2.00x | 162 | 318 | 0.95 | 0.62 |
| GET | 8 | 64,818 | 27,968 | 2.32x | 267 | 574 | 0.08 | 0.39 |
| Mixed 70/30 | 1 | 26,195 | 11,433 | 2.29x | 89 | 175 | 2.58 | 1.67 |
| Mixed 70/30 | 2 | 50,729 | 19,416 | 2.61x | 139 | 211 | 13.29 | 1.39 |
| Mixed 70/30 | 4 | 46,750 | 24,020 | 1.95x | 173 | 320 | 1.14 | 0.45 |
| Mixed 70/30 | 8 | 62,595 | 27,573 | 2.27x | 285 | 566 | 1.08 | 0.53 |
| PUT | 1 | 23,479 | 11,395 | 2.06x | 148 | 174 | 13.86 | 1.38 |
| PUT | 2 | 42,983 | 19,264 | 2.23x | 195 | 217 | 9.44 | 1.96 |
| PUT | 4 | 45,276 | 23,521 | 1.92x | 172 | 325 | 0.35 | 0.68 |
| PUT | 8 | 61,285 | 27,207 | 2.25x | 287 | 588 | 0.90 | 1.59 |

The ratio remains above `1.92x`, but it does not increase monotonically.
Concurrency 2 has high UltraKV variability in several scenarios, so three
repeats are insufficient for a strong scaling claim.

**Open item, not resolved by this document:** throughput and p99 both dip at
concurrency 4 relative to concurrency 2 and 8 across all three scenarios
(e.g. GET drops from 51,784 to 48,744 ops/s, then rises to 64,818). This
pattern repeats consistently enough across scenarios that it should not be
dismissed as noise without further repeats targeting concurrency 4
specifically.

## All Four Configurations at Concurrency 8

These are four benchmark configurations: three UltraKV storage modes and one
Redis configuration.

| Scenario | Configuration | Ops/s | p99 us | CV % |
|---|---|---:|---:|---:|
| GET | UltraKV RAM | 64,818 | 267 | 0.08 |
| GET | UltraKV Disk | 49,603 | 395 | 2.13 |
| GET | UltraKV Hybrid | 61,451 | 293 | 7.19 |
| GET | Redis Memory | 27,968 | 574 | 0.39 |
| Mixed 70/30 | UltraKV RAM | 62,595 | 285 | 1.08 |
| Mixed 70/30 | UltraKV Disk | 38,524 | 2,834 | 0.90 |
| Mixed 70/30 | UltraKV Hybrid | 37,494 | 3,006 | 19.98 |
| Mixed 70/30 | Redis Memory | 27,573 | 566 | 0.53 |
| PUT | UltraKV RAM | 61,285 | 287 | 0.90 |
| PUT | UltraKV Disk | 19,194 | 4,012 | 0.58 |
| PUT | UltraKV Hybrid | 12,194 | 13,380 | 2.21 |
| PUT | Redis Memory | 27,207 | 588 | 1.59 |

Disk and Hybrid data in this historical run were placed on the root LVM.
Their numbers must not be presented as NVMe results.

**Cross-reference to `roadmap/fase_3_cierre.md`:** Hybrid PUT (12,194 ops/s, p99
13,380 us) is slower than Disk PUT (19,194 ops/s, p99 4,012 us). This is not
an artifact of this benchmark; it is the measured cost of a known and
already-documented Fase 3 limitation: "WARM guarda en RAM y disco antes del
ACK; aun no es async eventual." Every Hybrid write today pays synchronous
dual I/O (RAM and disk) before acknowledging. This run is the first
quantitative evidence of that cost; it should be revisited once Fase 4
implements the bounded async WARM queue described in
`roadmap/fase_3_cierre.md`
section 7.

**Additional open item:** Mixed 70/30 Hybrid has the highest variability in
the entire dataset (CV 19.98%), an order of magnitude above every other
configuration at this concurrency level. Combined with the synchronous
dual-write cost above, three repeats are not enough to characterize Hybrid
behavior under mixed read/write load with confidence.

## Reproducibility

- Host: `<BENCHMARK_HOST>`.
- CPU: Intel Core i5-8300H, 8 logical CPUs.
- RAM: 15.46 GiB.
- OS: Ubuntu 24.04.4 LTS, kernel 7.0.0-28-generic.
- Allocator: mimalloc.
- Redis server: 8.8.0, memory-only, RDB and AOF disabled.
- Redis client: redis-rs 0.32.7 with Tokio.
- Pipelining: disabled.
- Concurrency N: N Tokio tasks, N persistent connections, at most N in-flight operations.
- CV: population standard deviation of throughput divided by mean throughput.

## Mandatory Limitations

- This run did not measure concurrency 16, 32, or 64.
- It used one in-memory dataset and one 256 B value size.
- It compares UltraKV Native/Bincode against Redis RESP and therefore does not isolate engine performance.
- Historical Disk/Hybrid cases used the root LVM, not the NVMe.
- Historical Redis CPU and RAM metrics were not sampled.
- The concurrency-4 dip across all three scenarios is unexplained and unresolved.
- Hybrid's high variability under mixed load (CV 19.98%) is unresolved with the current repeat count.

Use the updated commands in `prueba.md` for new evidence.
