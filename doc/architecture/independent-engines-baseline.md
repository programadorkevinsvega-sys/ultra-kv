# Independent Engines Migration Baseline

## Purpose

This baseline freezes the observable state before extracting HOT, WARM, COLD
and PERSISTENT into independent services. It is evidence for comparison, not a
claim that the target architecture is implemented.

Machine used by the referenced competitive reports:

- Intel Core i5-8300H, 4 physical cores, 8 logical CPUs with SMT.
- Ubuntu 24.04.4 LTS, kernel 7.0.0-28-generic.
- 16,598,556,672 bytes host RAM and mimalloc.
- UltraKV Native v2/Direct Binary versus RESP-compatible external engines.
- Dataset 16,384, value 256 bytes, concurrency 1/2/4/8.
- Warm-up 5 seconds, measurement 10 seconds, two repetitions.

## RAM Engine Performance Baseline

Values are mean operations/second, p99 microseconds and peak process MiB.

| Scenario | Engine | C1 | C2 | C4 | C8 |
|---|---|---:|---:|---:|---:|
| GET ops/s | DashMap | 28,621 | 63,017 | 48,746 | 66,350 |
| GET p99 us | DashMap | 72 | 66 | 157 | 255 |
| GET RAM MiB | DashMap | 55 | 55 | 62 | 58 |
| GET ops/s | Shared-Nothing | 24,573 | 38,973 | 50,748 | 71,302 |
| GET p99 us | Shared-Nothing | 178 | 111 | 145 | 261 |
| GET RAM MiB | Shared-Nothing | 35 | 35 | 37 | 36 |
| PUT ops/s | DashMap | 25,725 | 47,429 | 44,026 | 59,913 |
| PUT p99 us | DashMap | 79 | 137 | 173 | 291 |
| PUT RAM MiB | DashMap | 68 | 63 | 75 | 93 |
| PUT ops/s | Shared-Nothing | 25,096 | 38,302 | 50,647 | 71,419 |
| PUT p99 us | Shared-Nothing | 89 | 112 | 147 | 258 |
| PUT RAM MiB | Shared-Nothing | 39 | 39 | 39 | 39 |
| Mixed ops/s | DashMap | 27,540 | 52,956 | 46,081 | 63,650 |
| Mixed p99 us | DashMap | 73 | 128 | 168 | 269 |
| Mixed RAM MiB | DashMap | 85 | 85 | 94 | 95 |
| Mixed ops/s | Shared-Nothing | 25,457 | 39,031 | 51,150 | 71,395 |
| Mixed p99 us | Shared-Nothing | 89 | 111 | 146 | 259 |
| Mixed RAM MiB | Shared-Nothing | 43 | 43 | 45 | 45 |

Sources:

- `reports/ultrakv_ram_ultrakv_ram_shared_nothing_redis_memory_valkey_dragonfly_dataset_16384_get/1785390253438/report.json`
- `reports/ultrakv_ram_ultrakv_ram_shared_nothing_redis_memory_valkey_dragonfly_dataset_16384_put/1785384387797/report.json`
- `reports/ultrakv_ram_ultrakv_ram_shared_nothing_redis_memory_valkey_dragonfly_dataset_16384_mixed/1785385228810/report.json`

The schema 6 GET report predates strict rejection of missing values and is
retained only as a performance baseline. It cannot certify GET correctness.
PUT and Mixed are schema 7 reports with zero failed measured operations.

## Large Working-Set Memory Baseline

The schema 8 GET report uses 4,750,000 keys, 256-byte values and one repeat. It
verifies the complete prefill byte-for-byte outside measurement and rejects
missing, corrupt or failed measured reads.

| Engine | Peak RSS MiB | Approximate bytes per key |
|---|---:|---:|
| UltraKV DashMap | 3,662 | 808 |
| UltraKV Shared-Nothing | 2,183 | 482 |
| Redis | 1,739 | 384 |
| Valkey | 1,727 | 381 |
| Dragonfly | 1,475 | 326 |

Source:
`reports/ultrakv_ram_ultrakv_ram_shared_nothing_redis_memory_valkey_dragonfly_dataset_4750000_get/1785455164716/report.json`.

This is the canonical pre-extraction memory baseline. It has one repeat and
does not establish confidence intervals. The target HOT phase must repeat the
same verified workload and report both allocator-visible bytes and process RSS.

## Disk Prototype Baseline

The current direct Bitcask prototype is compared against the full Disk profile
at dataset 16,384, value 256, concurrency 1/2/4/8 and three repeats:

- `reports/disk_vs_bitcask_smoke_get/1785396248347/report.json`
- `reports/disk_vs_bitcask_smoke_put/1785395739541/report.json`
- `reports/disk_vs_bitcask_smoke_mixed/1785396652533/report.json`

These schema 7 reports have zero failed measured operations. They precede the
independent COLD/PERSISTENT split and therefore measure prototypes, not final
service guarantees.

## Functional Baseline

- Shared-Nothing focused gate:
  `artifacts/verify/shared-nothing-engine/latest.json`.
- Historical structural coverage:
  `artifacts/verify/pre5-coverage/latest.json`.
- Historical observability configuration gate:
  `artifacts/verify/pre5-observability/latest.json`.

The coverage baseline predates the latest engines and does not certify the
current scope. It remains a denominator and tooling reference only.

## Regression Rules

1. Correctness failures, missing values or nonzero failed operations invalidate
   a performance case.
2. Direct routing is the engine performance reference; unified routing reports
   its overhead separately.
3. Preparation and byte verification remain outside the measured window.
4. Observability mode, CPU affinity, dataset, value size and protocol must be
   identical before comparing results.
5. A new engine cannot replace the legacy path solely because throughput
   improves. It must also satisfy p99/p99.9, RAM, CPU, recovery and failure
   budgets.
