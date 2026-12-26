---
agent_spec: "docs/agents/deployment.yaml"
---

# Performance: single silo

This page is an approximate guide to what one Orleans.Lattice silo costs per
call and what it sustains. Two measurements are regenerated together by
`benchmark/performance-report.ps1`:

- **Layer 1, cost per call in-process:** each `ILattice` method on one thread,
  with no network and no durable storage. See
  [how Layer 1 is measured](performance-methodology-layer1.md).
- **Layer 2, sustained throughput on Azure:** one silo writing through its
  durable write-ahead log (WAL) to a real Azure Tables account. See
  [how Layer 2 is measured](performance-methodology-layer2.md).

Each figure is the median of up to three runs, called cohorts, on a freshly
provisioned Azure VM; the line under each table says how many were used.

What adding silos buys is on a separate page:
[Performance: multi-silo scaling](performance-multi-silo.md). How read latency
changes as one tree grows is on [Performance: tree size](performance-tree-size.md).

The figures are steady-state averages from a warm silo. Cold starts, the first
call to a newly activated grain, shard splits and bursts can all be much
slower. Key and value sizes, fan-out, key skew, the read/write mix, durability
needs and the storage tier all move the numbers, so measure your own workload
before planning capacity: the harness is in the repository (see
[Benchmarks](benchmarks.md)).

## Layer 1: cost per call, in-process

How it is measured: [Layer 1 methodology](performance-methodology-layer1.md).

<!-- perf-table:layer1:start
  schema=v1
  bdnFidelity=quick
  bdnToolchain=InProcessEmitToolchain
  cohortN=3
  dotnet=10.0.115
  gitSha=7e054a633
  host=Standard_D4as_v5
  rowsMeasured=2026-12-04
  methodology=Per-call p50/p75/p90/p99 and allocations reported directly by BenchmarkDotNet (linear-interpolation quantiles over the workload sample). Per-thread call rate = round(1 / p50) * batchSize, reported in keys/s so batched calls (GetMany, SetMany, SetManyAtomic) are directly comparable to single-key calls (Get, Set). Cells are the median across N cohorts of each per-cohort BDN quantile.
  DO-NOT-HAND-EDIT-BETWEEN-MARKERS
-->

| Operation                                | Per-call p50 | Per-call p75 | Per-call p90 | Per-call p99 | Allocations | Per-thread call rate (1 / p50) |
|------------------------------------------|-------------:|-------------:|-------------:|-------------:|------------:|-------------------------------:|
| `GetAsync` (point read) | **1.57 us** | 2.28 us | 4.32 us | 50.9 us | 536 B | **~637.8 k keys/s** |
| `SetAsync` (point write) | **4.85 us** | 5.43 us | 6.76 us | 28.37 us | 1 KB | **~206.2 k keys/s** |
| `GetManyAsync` (4 keys/call) | **10.66 us** | 20.2 us | 33.79 us | 306.03 us | 3 KB | **~375.1 k keys/s** |
| `SetManyAsync` (1,000 keys/call) | **984.51 us** | 1.05 ms | 1.51 ms | 2.58 ms | 71 KB | **~1.02 M keys/s** |
| `SetManyAtomicAsync` (16 keys/saga) | **253.84 us** | 270.49 us | 316.7 us | 985.2 us | 38 KB | **~63 k keys/s** |
| `SetManyAtomicAsync` (2 keys/saga, single-tree) | **96.24 us** | 156.84 us | 171.48 us | 177 us | 26 KB | **~20.8 k keys/s** |
| `SetManyAtomicAsync` (64 keys/saga, single-tree) | **229.96 us** | 234.58 us | 238.38 us | 241.92 us | 85 KB | **~278.3 k keys/s** |
| `BeginAtomicWrite` cross-tree (2 keys/saga, 2 trees) | **208.77 us** | 223.32 us | 252.94 us | 306.35 us | 62 KB | **~9.6 k keys/s** |
| `BeginAtomicWrite` cross-tree (64 keys/saga, 2 trees) | **330.77 us** | 337.41 us | 343.68 us | 348.32 us | 140 KB | **~193.5 k keys/s** |

<!-- perf-table:layer1:end -->

> Measured 2026-12-04 on Standard_D4as_v5 (.NET 10.0.115) at git sha 7e054a633, n=3 cohorts (BDN quick).

**Reading it.**

- **Per thread, not per silo.** The call rate is what one thread achieves
  running the call back to back with nothing else to do. A silo also pays for
  grain messaging, the WAL and storage, so what it sustains is the much lower
  Layer 2 figure.
- **Batching amortises the fixed cost.** `SetManyAsync` spreads one call's
  fixed cost over many keys, so its per-key cost is several times lower than
  `SetAsync`'s.
- **Atomicity costs more per call.** A 2-key `SetManyAtomicAsync` costs well
  over an order of magnitude more than a `SetAsync`, and spanning two trees
  roughly doubles a 2-key saga's cost again.
- **Read the `GetManyAsync` row with care.** A small batch costs several times
  a single `GetAsync` per call, so at this size it costs more per key than
  reading the keys one at a time.

## Layer 2: sustained throughput, one silo on Azure Tables

How it is measured: [Layer 2 methodology](performance-methodology-layer2.md).

The write rows measured on 2026-12-17 ran with `PipelinePhaseTwoCommits` on, the
default up to 10.6.0, which [can lose acknowledged writes](../lattice.storage.azuretable/architecture.md#acknowledged-writes-lost-under-pipelining-issue-7016).
With the present default, off, a single append to the log takes longer, and so do
the calls that wait for it. On local storage emulators, beside heavy batches and
range deletes, point writes, atomic batches and scans took 1.3 to 1.7 times as
long ([#7016](https://github.com/NSTA1/Orleans.Lattice/issues/7016)). Not measured on Azure.

<!-- perf-table:layer2:start
  schema=v1
  batchSize=4096
  cohortN=3
  dotnet=10.0.116
  gitSha=0deb9f3ef
  host=Standard_D4as_v5
  region=westus2
  responseTimeoutSec=180
  rowsMeasured=2026-12-17
  rung=4000 vehicles / 5 Hz / 45s
  walMaxPendingBatches=16
  walPartitions=8
  methodology=Throughput cell = median across N HEALTHY cohorts of the steady-state mean (silo per-second rate samples from the first non-zero sample at t>=15s to the last non-zero sample, stalled zero-rate seconds inside that window included; see benchmark/azure-throughput/throughput.md section 27.1). Per-call p50/p75/p90/p99 cells = median across N HEALTHY cohorts of the per-mode preferred [phaseA] duration instrument (set.duration for set-point and set-point-mv, set_many.duration for set-many, saga.broadcast.duration for set-many-atomic, get.duration for get-point, get_many.duration for get-many). Only cohorts the harness graded HEALTHY are aggregated (DEGRADED, FAILED and WEDGE are excluded) so a non-representative overload tail cannot poison a cell. The rung shown above is the read-workload offered load; every write workload is driven at its own lower, fixed offered load (annotated in its operation label), chosen so each cohort reports a sustained, reproducible key-write rate rather than an overload tail. Each per-cohort quantile merges the silo's 10-second reporter windows that lie inside the cohort's steady-state window, weighted by call count (each window's quantiles come from a 4096-sample reservoir); the cell is the median of those per-cohort quantiles. Every workload mode reports the matching caller-visible duration histogram directly; no per-batch-size divisor is applied.
  DO-NOT-HAND-EDIT-BETWEEN-MARKERS
-->

| Operation                                | Sustained throughput | Per-call p50  | Per-call p75  | Per-call p90  | Per-call p99  |
|------------------------------------------|---------------------:|--------------:|--------------:|--------------:|--------------:|
| `GetAsync` (point read) | **>= ~20 k keys/s** | ~20 us | ~30 us | ~50 us | ~1.23 ms |
| `SetAsync` (point write, 200 veh/5 Hz) | **889 keys/s** | ~16.88 ms | ~25 ms | ~43.16 ms | ~99.28 ms |
| `SetAsync` (point write + async materialised view, 200 veh/5 Hz) | **>= ~1 k keys/s** | ~21.7 ms | ~35.31 ms | ~60.46 ms | ~124.14 ms |
| `GetManyAsync` (4,096 keys/call) | **>= ~19.5 k keys/s** | ~5.16 ms | ~6.77 ms | ~13.15 ms | ~61.6 ms |
| `SetManyAsync` (4,096 keys/call, 1200 veh/5 Hz) | **>= ~6.1 k keys/s** | ~174.61 ms | ~273.03 ms | ~391.76 ms | ~950.28 ms |
| `SetManyAtomicAsync` (64 keys/saga, 100 veh/5 Hz) | **>= 497 keys/s** | ~38.17 ms | ~59.23 ms | ~83.98 ms | ~170.72 ms |
| `SetManyAtomicAsync` (2 keys/saga, single-tree, 20 veh/5 Hz) | **>= 97 keys/s** | ~11.85 ms | ~19.42 ms | ~29.31 ms | ~114.87 ms |
| `BeginAtomicWrite` cross-tree (2 keys/saga, 2 trees, 8 veh/5 Hz) | **>= 40 keys/s** | ~8.4 ms | ~13.96 ms | ~27.22 ms | ~121.03 ms |
| `BeginAtomicWrite` cross-tree (64 keys/saga, 2 trees, 150 veh/5 Hz) | **>= 748 keys/s** | ~60.63 ms | ~78.01 ms | ~98.3 ms | ~180.21 ms |


Cells marked >= completed (nearly) all of the load they were offered, so they measure that offered load, not the silo's ceiling: each is a lower bound on what one silo sustains.

<!-- perf-table:layer2:end -->

> Measured 2026-12-17 on Standard_D4as_v5 in westus2 (.NET 10.0.116) at git sha 0deb9f3ef, n=3 cohorts. Read workloads were driven at 4000 vehicles / 5 Hz / 45s; each write workload was driven at its own lower, fixed offered load (annotated in its operation label).

**Reading it.**

- **Write rows are not ceilings.** Each write workload is offered its own
  fixed load, lower than the reads' and shown in its label, so a write row is
  a sustained rate at that load. Rows offered different loads should be
  compared by latency, not throughput. A row marked
  `>=` kept up with all of its load.
- **Call shape is the biggest lever.** `SetManyAsync` sustains several times
  the key rate of `SetAsync`, because one call carries 4,096 keys through a
  single round of WAL and Azure work. The price is per-call latency, which runs
  to hundreds of milliseconds at the median and about a second at the tail. If
  your writes can be batched, batch them.
- **`SetAsync` fell just short of its load.** Point writes ran slightly below
  their offered load, with a few stalled seconds, while their per-call latency
  stayed low. Their row is a sustained rate, not a lower bound.
- **An asynchronous materialised view showed no material write-path cost.** With a
  view attached, the same point writes at the same load kept up with their load,
  with per-call latency close to the plain writes'. The view's own writes still
  land on the account, so budget for them.
- **Atomic sagas pay for all-or-nothing.** Each saga makes a chain of durable
  writes, so its sustainable rate is a small fraction of a plain batch's, and a
  2-key saga's is a small fraction of a 64-key saga's. Use them when you need
  atomicity across keys.
- **The read rows measure a hot working set.** They read the same 4,000
  pre-written keys over and over, so every read is answered from memory, in
  microseconds for `GetAsync` and a few milliseconds for a 4,096-key
  `GetManyAsync`, well below one Azure Tables round trip. Both rows kept up with
  their fixed offered load, so they are not read ceilings: one silo in the
  [multi-silo sweep](performance-multi-silo.md) reads several times faster with
  either call. A workload whose keys are not in memory reads more slowly; see
  [how Layer 2 is measured](performance-methodology-layer2.md#the-read-keyspace).

## What these numbers do not tell you

- **Cold starts.** The first calls after a silo starts pay for grain
  activation, JIT compilation and storage connection set-up.
- **Bursts.** A burst above the sustained rate queues and lengthens the latency
  tail; it can be absorbed briefly but not held.
- **Key skew.** A hot key concentrates load on one shard or leaf. Adaptive
  shard splitting rebalances a persistently hot shard, with a brief dip while
  it does.
- **More than one silo.** See
  [Performance: multi-silo scaling](performance-multi-silo.md).
- **Other WAL settings.** These figures use the shipping
  [`WalPartitions`](configuration.md#walpartitions) and
  `WalMaxPendingBatches` defaults. Fewer partitions spread the writes over
  fewer WAL streams, and more pending batches put more transactions in flight
  against the account; see [WAL Tuning](wal-tuning.md).
- **Your workload.** Run the harness against it before committing to a
  capacity plan.
