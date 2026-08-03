# HOT Scheduler and TCP Tuning

## Scope

This runbook tunes the existing shared-state HOT engine. It does not change
HOT into an owner-thread engine: that topology already exists as the official
`shared_nothing` runtime and has a different routing contract.

The current one-million-key, 256-byte, pipeline-8 campaigns show that HOT
engine migrations are effectively zero. The remaining scheduler cost is
predominantly voluntary context switches:

| Scenario | C4 Ctx/M ops | C8 Ctx/M ops |
|---|---:|---:|
| GET | 87,883 | 37,084 |
| PUT | 90,403 | 36,382 |

This pattern is consistent with workers waiting for and waking on TCP batch
round trips. It is not evidence that the Linux scheduler is moving the HOT
engine between CPUs or that DashMap contention alone is causing the switches.

## Implemented Controls

`ULTRA_KV_RUNTIME_EVENT_INTERVAL=auto|N` controls Tokio's event-driver polling
interval. `auto` preserves Tokio's current heuristic. A positive integer
allows an A/B test without recompilation.

`ULTRA_KV_TCP_BUSY_POLL_MICROS=0..1000000` applies Linux `SO_BUSY_POLL` to the
listener and every accepted TCP socket. Zero is the portable default. A
non-zero value must exactly match `net.core.busy_poll`, which controls Tokio's
`epoll` busy-wait budget. Startup or connection setup fails if the host policy,
kernel, or permissions cannot apply it; UltraKV never silently reports it as
enabled.

The native v1 path already appends all ready responses to one contiguous
`BytesMut` and performs one asynchronous flush per batch. Replacing that write
with `writev` would add iovec management without reducing the current number of
flushes. Revisit vectored I/O only if profiling proves multiple discontiguous
buffers or multiple syscalls per batch.

## CPU Placement

The adopted general-production profile must be configured explicitly:

```dotenv
ULTRA_KV_RUNTIME_WORKER_THREADS=auto
ULTRA_KV_RUNTIME_WORKER_AFFINITY=physical
```

In the remote AWS affinity campaign (one million keys, 256-byte values,
pipeline 16, three repeats), this profile delivered the best throughput and
p99 from C1 through C64. Keep it as the default.
There is no runtime fallback: startup fails when either variable is absent.

At startup, UltraKV prints the requested worker policy, the Tokio workers it
created, requested affinity, worker CPU set, process/cgroup allowed CPU set,
and available physical/logical CPU counts. Benchmark schema 13 separates host
topology, load-generator affinity/cgroup availability, and the authoritative
remote engine topology carried by UltraKV's embedded authenticated metrics
endpoint. The endpoint counts the named `ukv-worker-*` threads and refuses to
start when that observation differs from the required configuration.

`physical_core_smt` means physical core/SMT topology is visible.
`logical_vcpu` means the guest exposes only logical vCPUs; reports keep
available physical cores as `n/a` instead of relabeling vCPUs as physical.

Do not infer Tokio worker count from `Engine total process threads`. That
`/proc` counter also includes the main thread, auxiliary runtime threads, and
any blocking threads that exist at the sampling boundary. Use `Tokio workers
created` in `Engine Runtime Configuration` for worker comparisons.

For a dedicated host with sustained extreme concurrency, explicitly test:

```dotenv
ULTRA_KV_RUNTIME_WORKER_THREADS=logical
ULTRA_KV_RUNTIME_WORKER_AFFINITY=logical
```

At C124 it reached 2,164,630 GET/s versus 1,545,076 for `auto + physical` and
1,981,370 for `auto + none`, with p99 of 1,281 us. That peak required about
4.76 engine cores and 15,304 context switches per million operations. It used
about nine times the context switches of `auto + none` and reduced engine
efficiency from 632,943 to 454,321 ops/s/core. It is therefore an explicit
maximum-throughput profile, not the official production profile.

Run the server and load generator on disjoint logical CPUs. On the current
four-core/eight-thread host, first map physical and sibling CPUs with:

```bash
lscpu -e=CPU,CORE,SOCKET,NODE,ONLINE
```

Then set explicit, non-overlapping sets that match that topology. On the
current host, CPUs `0/4`, `1/5`, `2/6`, and `3/7` are sibling pairs. One valid
split assigns two complete physical cores to each side:

```dotenv
ULTRA_KV_RUNTIME_WORKER_THREADS=4
ULTRA_KV_RUNTIME_WORKER_AFFINITY=0-1,4-5
ULTRA_KV_BENCH_ENGINE_CPUSET=0-1,4-5
ULTRA_KV_BENCH_GENERATOR_CPUSET=2-3,6-7
ULTRA_KV_BENCH_GENERATOR_WORKER_AFFINITY=2-3,6-7
ULTRA_KV_BENCH_GENERATOR_GLOBAL_QUEUE_INTERVAL=auto
ULTRA_KV_BENCH_GENERATOR_EVENT_INTERVAL=auto
```

Do not copy those CPU numbers without checking the host topology. Prefer
cpusets, cgroups, or VM vCPU placement over `SCHED_FIFO`/`SCHED_RR`. Real-time
policies can starve kernel and operational work and are not part of a standard
UltraKV benchmark or production profile.

## A/B Matrix

Keep dataset, value size, pipeline depth, concurrency, duration, repeats,
affinity, observability flags, allocator, and CPU governor identical. Restart
the server between candidates and retain each report under a unique output
root.

Run these candidates in order:

| Candidate | Event interval | Busy poll us | Purpose |
|---|---:|---:|---|
| baseline | `auto` | `0` | Preserve current behavior |
| reactor-31 | `31` | `0` | Poll I/O more frequently |
| reactor-15 | `15` | `0` | Detect the CPU/latency knee |
| busy-25 | best reactor value | `25` | Reduce sleep/wake transitions |
| busy-50 | best reactor value | `50` | Test a larger bounded spin budget |

Example candidate environment:

```bash
export ULTRA_KV_RUNTIME_EVENT_INTERVAL=31
export ULTRA_KV_TCP_BUSY_POLL_MICROS=25
```

Do not change either `ULTRA_KV_BENCH_GENERATOR_*_INTERVAL` variable between
candidates. They are deliberately independent from the server controls.

Use the same benchmark command as the baseline. For closure evidence set
`ULTRA_KV_BENCH_PERF_MODE=required`; this is independent from scheduler
counters and requires working PMU permissions.

Before testing a non-zero busy-poll value, inspect the host policy:

```bash
sysctl net.core.busy_read net.core.busy_poll
```

Changing those sysctls is a host-level decision. Do not let a benchmark script
modify them automatically. `net.core.busy_poll` must equal the candidate value;
raising the socket budget beyond `net.core.busy_read` may require
`CAP_NET_ADMIN`. Startup must remain fail-fast.

## Acceptance Gates

A candidate is accepted only when all correctness checks pass and, against the
same baseline, all of these hold across three or more repeats:

- C4 and C8 engine context switches per million operations improve by at least
  20% for both GET and PUT.
- Mean throughput does not regress by more than 2% at any concurrency.
- Engine ops/s/core and total ops/s/core do not regress by more than 2%.
- p99 does not regress by more than 5%; p99.9, p99.99, and maximum latency do
  not develop a new tail event.
- Engine and generator CPU consumption are reported separately; busy polling
  is rejected if lower context switches are purchased with an unacceptable
  increase in total CPU.
- Engine migrations remain near zero and no failed, missing, corrupt, or
  unverified operation is present.

Compare medians as well as means when one run is an outlier. Do not promote a
candidate based only on Ctx/M or throughput.

## Production Notes

`SO_BUSY_POLL` is useful for sustained low-latency traffic but consumes CPU
while waiting. Keep it disabled on shared or lightly loaded hosts. In the
three-VM AWS topology, apply it only to the UltraKV server VM; keep client and
server placement, instance family, ENA configuration, availability zone, and
security path fixed while comparing candidates.

The benchmark's pipeline latency remains the batch round-trip attributed to
each of its eight operations. It is not the isolated RTT of one request.
