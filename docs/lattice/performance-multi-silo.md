---
agent_spec: "docs/agents/deployment.yaml"
---

# Performance: multi-silo scaling

> [!IMPORTANT]
> **Scope: one tree, one storage account.** Every figure here comes from a cluster serving a **single tree** (two for the cross-tree rows), with its write-ahead log (WAL) and grain state on **one Azure Storage account**.
>
> - **Trees.** Some of a tree's resources have a fixed count that does not grow with the cluster: its WAL partitions ([`WalPartitions`](configuration.md#walpartitions), default 8; 16 in this sweep), its shards (64 here), and its transaction registry ([`TxRegistryShardCount`](configuration.md#txregistryshardcount), default 1; 8 here). An estate serving many trees spreads more of them across its silos, so its aggregate write and saga throughput can scale further than one tree's. Multi-tree scaling has not been measured.
> - **Storage accounts.** One account is a test constraint, not a library limit. Lattice can spread a tree's WAL partitions across several accounts; see [Multi-account fan-out](wal-storage-providers.md#multi-account-fan-out-named-providers-and-pinned-placement). [What the storage account reported](#what-the-storage-account-reported) shows what the one account did in each cell.

This page shows what adding silos buys: the same workloads as the
[single-silo](performance-single-silo.md) Layer 2 table, run on clusters of 1,
2, 4, 6 and 8 silos on Azure Container Apps. Each cell is offered more load
than the cluster can complete, so every figure is the cluster's limit at that
size. Each cell is the median of up to three 45-second runs, called cohorts;
[how Layer 3 is measured](performance-methodology-layer3.md) explains the rig,
the method and what bounds the results. For how point-read latency holds up
as one tree grows to millions of keys on the same rig, see
[tree-size read latency](performance-tree-size.md).

Read the shape of each curve rather than its absolute level. The rig holds
everything but the silo count constant (one storage account, a fixed shard
count, a client with bounded concurrency), which also caps the absolute
figures; a deployment tuned for throughput can beat them.

## The short version

| Workload | Shape from 1 to 8 silos | Evidence on what bounds it |
|----------|-------------------------|----------------------------|
| `GetAsync` (point read) | A small gain at two silos, then a rise at every step | From two silos on, time outside the grain call: the silo-side median holds roughly steady while the client's calls take longer |
| `GetManyAsync` (batched read) | Slightly below one silo at two, a steady climb through four and six, and a large step at eight | Per-call time grows with the calls in flight, over a keyspace that grows with the cluster; cohorts vary widely |
| `SetAsync` | Rises at every step; the best-scaling of the plain writes | Not isolated; the storage account shows no throttling |
| `SetAsync` with a materialised view | Tracks plain `SetAsync` to six silos, then flattens at eight | Not isolated; the storage account shows no throttling |
| `SetManyAsync` (batched write) | Below its one-silo figure from two to six silos; above it only at eight | Each call takes longer as the calls in flight grow, and the slowest approach the fan-out budget at six and eight silos |
| 64-key atomic sagas, single-tree | Little gain at two silos, then a rise at each step that flattens between six and eight | Each saga's per-shard calls queued as serial shard-root turns behind every other saga's; [since addressed](#atomic-and-cross-tree-sagas) |
| 64-key atomic sagas, cross-tree | Rises at every step, flattening between six and eight | Not isolated |
| 2-key atomic sagas | Both rise at every step, the cross-tree saga most sharply at eight | Not isolated; the account's server latency rises with the silo count, for the cross-tree saga up to six silos |

No workload scales linearly. `GetManyAsync` and `SetManyAsync` fall below their one-silo figure at two silos, and `SetManyAsync` stays below it until eight; every other curve rises at each step.

## The scaling curves

<!-- perf-chart:layer3:start
  schema=v1
  DO-NOT-HAND-EDIT-BETWEEN-MARKERS
-->

![Speedup over one silo for each workload, against ideal linear scaling.](images/performance-layer3-speedup.svg)

![Reads: sustained throughput vs silo count.](images/performance-layer3-reads.svg)

![Point and batched writes: sustained throughput vs silo count.](images/performance-layer3-writes.svg)

![Atomic and cross-tree sagas: sustained throughput vs silo count.](images/performance-layer3-atomic.svg)

<!-- perf-chart:layer3:end -->

## The grid

How it is measured: [Layer 3 methodology](performance-methodology-layer3.md).

The write rows measured on 2026-12-17 ran with `PipelinePhaseTwoCommits` on, the
default up to 10.6.0, which [can lose acknowledged writes](../lattice.storage.azuretable/architecture.md#acknowledged-writes-lost-under-pipelining-issue-7016).
With the present default, off, a single append to the log takes longer, and so do
the calls that wait for it. On local storage emulators, beside heavy batches and
range deletes, point writes, atomic batches and scans took 1.3 to 1.7 times as
long ([#7016](https://github.com/NSTA1/Orleans.Lattice/issues/7016)). Not measured on Azure.

**Offered** is the load the cell was driven at, deliberately above what it
completed. **Speedup** is throughput over the same workload's one-silo
throughput, and **per-silo efficiency** is speedup divided by the silo count;
perfect scaling is a speedup equal to the silo count at 100%. Latency is the
time a call spends inside the silos, excluding the client's network hop; for
the atomic rows it is the saga's broadcast phase, not its whole commit. Every
cohort that completed work is kept, failures included: the last column gives
the failed keys of each cohort the cell used.

<!-- perf-table:layer3:start
  schema=v1
  batchSize=4096
  cohortN=3
  dotnet=10.0.x
  gitSha=0deb9f3ef
  host=Azure Container Apps (Consumption)
  maxRungEscalations=3
  region=westus3
  responseTimeoutSec=420
  rigs=l3r1061,l3r1062
  rowsMeasured=2026-12-17
  rungPerSilo=get-point=8000 veh/silo @ 5 Hz / 45s, flushConcurrency 16/silo; get-many=16000 veh/silo @ 5 Hz / 45s, flushConcurrency 8/silo; set-point=1200 veh/silo @ 5 Hz / 45s, flushConcurrency 64/silo; set-point-mv=1200 veh/silo @ 5 Hz / 45s, flushConcurrency 64/silo; set-many=2400 veh/silo @ 5 Hz / 45s, flushConcurrency 8/silo; set-many-atomic=800 veh/silo @ 5 Hz / 45s, flushConcurrency 64/silo; set-many-atomic-2=200 veh/silo @ 5 Hz / 45s, flushConcurrency 64/silo; cross-tree-atomic-2=100 veh/silo @ 5 Hz / 45s, flushConcurrency 64/silo; cross-tree-atomic-64=800 veh/silo @ 5 Hz / 45s, flushConcurrency 64/silo
  saturationRatio=0.9
  shardCount=64
  siloCounts=1,2,4,6,8
  siloSize=4 vCPU / 8 GiB
  walAccounts=1
  walMaxPendingBatches=16
  walPartitions=16
  methodology=Each cell is the median across N HEALTHY cohorts of completed-work throughput: total successfully-completed keys at FINAL divided by the engine's active elapsed time. Layer 3 deliberately does NOT use a per-second steady-state mean. On this path the client submits 4096-key batches, so a whole batch retires inside one per-second sample and the samples between retirements are exactly zero; a mean that filters the zeros away (the historical rate>0 form) averages only the spikes and reports more throughput than was offered (measured: 9,637 keys/s reported against 5,935 keys/s actually offered). The overstatement also varies with burstiness, which varies with silo count, so it would bend the scaling curve itself. Completed-ops / active-elapsed counts only work that succeeded over the wall-clock it took, so it cannot exceed the offered load and carries no windowing bias. Per-call p50/p99 merge the [phaseA] duration windows of every silo at t>=15s, weighted by call count; the silos' clocks cannot be aligned to the producer's steady-state window, so unlike Layer 2 no window is excluded as outside it. Every cell is a true-throughput measurement, not an offered-load one: offered load is scaled with the silo count (a per-silo rung driven at rung x silo count, so per-silo demand never falls as the cluster grows), and a cell whose first cohort completes at least saturationRatio of what was offered is re-run at double the rung, up to maxRungEscalations times, so the published figure is where the cluster stopped keeping up rather than what the client asked for. A cell still offer-bound after the last escalation is published as a lower bound (>=). Speedup and per-silo efficiency are derived against the measured 1-silo cell. Every cohort starts on empty storage: with the silos parked, the harness deletes every table in the storage account except the clustering table and points the silos at a freshly named WAL table and grain-state table, so no cohort inherits trees, registry rows, or WAL backlog from an earlier one. All silo counts share ONE Azure Storage account for the WAL; the storage-side table reports what that account's own Azure Monitor metrics showed for each cell.
  DO-NOT-HAND-EDIT-BETWEEN-MARKERS
-->

| Operation | Silos | Offered | Sustained throughput | Speedup vs 1 silo | Per-silo efficiency | Per-call p50 | Per-call p99 | Failed keys per cohort |
|-----------|------:|--------:|---------------------:|------------------:|--------------------:|-------------:|-------------:|-----------------------:|
| `GetAsync` (point read) | 1 | ~80 k keys/s | **~50.8 k keys/s** | 1x | 100% | ~30 us | ~8.41 ms | 0 / 0 / 0 |
| `GetAsync` (point read) | 2 | ~160 k keys/s | **~60.5 k keys/s** | 1.19x | 60% | ~3.54 ms | ~26.29 ms | 0 / 0 / 0 |
| `GetAsync` (point read) | 4 | ~320 k keys/s | **~85.7 k keys/s** | 1.69x | 42% | ~3.61 ms | ~23.88 ms | 0 / 0 / 0 |
| `GetAsync` (point read) | 6 | ~480 k keys/s | **~114.8 k keys/s** | 2.26x | 38% | ~4.04 ms | ~27.16 ms | 0 / 0 / 0 |
| `GetAsync` (point read) | 8 | ~640 k keys/s | **~122.3 k keys/s** | 2.41x | 30% | ~3.75 ms | ~34.22 ms | 0 / 0 / 0 |
| `GetManyAsync` (4,096 keys/call) | 1 | ~320 k keys/s | **~252.8 k keys/s** | 1x | 100% | ~60.53 ms | ~205.59 ms | 0 / 0 / 0 |
| `GetManyAsync` (4,096 keys/call) | 2 | ~640 k keys/s | **~239.3 k keys/s** | 0.95x | 47% | ~232.47 ms | ~436.04 ms | 0 / 0 / 0 |
| `GetManyAsync` (4,096 keys/call) | 4 | ~1.28 M keys/s | **~347.3 k keys/s** | 1.37x | 34% | ~321.38 ms | ~573.61 ms | 0 / 0 / 0 |
| `GetManyAsync` (4,096 keys/call) | 6 | ~1.92 M keys/s | **~372.6 k keys/s** | 1.47x | 25% | ~400.84 ms | ~1062.48 ms | 0 / 0 / 0 |
| `GetManyAsync` (4,096 keys/call) | 8 | ~2.56 M keys/s | **~645.6 k keys/s** | 2.55x | 32% | ~267.03 ms | ~689.8 ms | 0 / 0 / 0 |
| `SetAsync` (point write) | 1 | ~6 k keys/s | **~3.8 k keys/s** | 1x | 100% | ~54.36 ms | ~199.6 ms | 0 / 0 / 0 |
| `SetAsync` (point write) | 2 | ~12 k keys/s | **~4.9 k keys/s** | 1.29x | 64% | ~66.27 ms | ~501.74 ms | 15 / 163 / 0 |
| `SetAsync` (point write) | 4 | ~24 k keys/s | **~8.1 k keys/s** | 2.12x | 53% | ~60.49 ms | ~1047.64 ms | 0 / 371 / 0 |
| `SetAsync` (point write) | 6 | ~36 k keys/s | **~8.9 k keys/s** | 2.34x | 39% | ~68.58 ms | ~1281.1 ms | 0 / 0 / 0 |
| `SetAsync` (point write) | 8 | ~48 k keys/s | **~11.3 k keys/s** | 2.96x | 37% | ~81.51 ms | ~1463.52 ms | 1,186 / 285 / 973 |
| `SetAsync` (point write + async materialised view) | 1 | ~6 k keys/s | **~3.5 k keys/s** | 1x | 100% | ~58.84 ms | ~220.87 ms | 0 / 0 / 45 |
| `SetAsync` (point write + async materialised view) | 2 | ~12 k keys/s | **~4.6 k keys/s** | 1.32x | 66% | ~64.96 ms | ~288.41 ms | 0 / 0 / 0 |
| `SetAsync` (point write + async materialised view) | 4 | ~24 k keys/s | **~7.7 k keys/s** | 2.18x | 55% | ~70.53 ms | ~572.22 ms | 131 / 0 / 108 |
| `SetAsync` (point write + async materialised view) | 6 | ~36 k keys/s | **~8.1 k keys/s** | 2.29x | 38% | ~84.95 ms | ~890.81 ms | 0 / 0 / 0 |
| `SetAsync` (point write + async materialised view) | 8 | ~48 k keys/s | **~8.3 k keys/s** | 2.36x | 29% | ~109.3 ms | ~1055.99 ms | 0 / 0 / 0 |
| `SetManyAsync` (4,096 keys/call) | 1 | ~24 k keys/s | **~14.5 k keys/s** | 1x | 100% | ~1804.27 ms | ~4599.92 ms | 0 / 0 / 0 |
| `SetManyAsync` (4,096 keys/call) | 2 | ~48 k keys/s | **~10.8 k keys/s** | 0.75x | 37% | ~4054.5 ms | ~15537.8 ms | 0 / 0 / 49,152 |
| `SetManyAsync` (4,096 keys/call) | 4 | ~96 k keys/s | **~12.1 k keys/s** | 0.84x | 21% | ~8402.3 ms | ~23957.03 ms | 0 / 0 / 0 |
| `SetManyAsync` (4,096 keys/call) | 6 | ~144 k keys/s | **~13 k keys/s** | 0.9x | 15% | ~9898.17 ms | ~27414.9 ms | 69,632 / 57,344 / 0 |
| `SetManyAsync` (4,096 keys/call) | 8 | ~192 k keys/s | **~18.8 k keys/s** | 1.3x | 16% | ~10255.46 ms | ~29395.1 ms | 0 / 0 / 0 |
| `SetManyAtomicAsync` (64 keys/saga) | 1 | ~4 k keys/s | **~3.2 k keys/s** | 1x | 100% | ~435.07 ms | ~1096.33 ms | 1,152 / 0 / 0 |
| `SetManyAtomicAsync` (64 keys/saga) | 2 | ~8 k keys/s | **~3.3 k keys/s** | 1.03x | 52% | ~829.24 ms | ~1645.84 ms | 0 / 0 / 0 |
| `SetManyAtomicAsync` (64 keys/saga) | 4 | ~16 k keys/s | **~4.2 k keys/s** | 1.33x | 33% | ~1295.5 ms | ~2401.66 ms | 1,856 / 0 / 0 |
| `SetManyAtomicAsync` (64 keys/saga) | 6 | ~24 k keys/s | **~5.7 k keys/s** | 1.8x | 30% | ~1516.58 ms | ~3037.36 ms | 0 / 0 / 0 |
| `SetManyAtomicAsync` (64 keys/saga) | 8 | ~32 k keys/s | **~6 k keys/s** | 1.89x | 24% | ~1917.14 ms | ~2959.14 ms | 0 / 0 / 0 |
| `SetManyAtomicAsync` (2 keys/saga, single-tree) | 1 | ~1 k keys/s | **495 keys/s** | 1x | 100% | ~32.07 ms | ~143.89 ms | 0 / 0 / 0 |
| `SetManyAtomicAsync` (2 keys/saga, single-tree) | 2 | ~2 k keys/s | **598 keys/s** | 1.21x | 60% | ~56.84 ms | ~204.16 ms | 0 / 0 / 0 |
| `SetManyAtomicAsync` (2 keys/saga, single-tree) | 4 | ~4 k keys/s | **738 keys/s** | 1.49x | 37% | ~75.22 ms | ~238.33 ms | 0 / 0 / 0 |
| `SetManyAtomicAsync` (2 keys/saga, single-tree) | 6 | ~6 k keys/s | **822 keys/s** | 1.66x | 28% | ~83.53 ms | ~222.57 ms | 0 / 0 / 0 |
| `SetManyAtomicAsync` (2 keys/saga, single-tree) | 8 | ~8 k keys/s | **958 keys/s** | 1.94x | 24% | ~83.91 ms | ~257.54 ms | 0 / 0 / 0 |
| `BeginAtomicWrite` cross-tree (2 keys/saga, 2 trees) | 1 | 500 keys/s | **295 keys/s** | 1x | 100% | ~23.73 ms | ~152.04 ms | 0 / 0 / 0 |
| `BeginAtomicWrite` cross-tree (2 keys/saga, 2 trees) | 2 | ~1 k keys/s | **365 keys/s** | 1.24x | 62% | ~46.42 ms | ~271.84 ms | 0 / 0 / 0 |
| `BeginAtomicWrite` cross-tree (2 keys/saga, 2 trees) | 4 | ~2 k keys/s | **488 keys/s** | 1.65x | 41% | ~49.07 ms | ~271.7 ms | 0 / 0 / 2 |
| `BeginAtomicWrite` cross-tree (2 keys/saga, 2 trees) | 6 | ~3 k keys/s | **533 keys/s** | 1.81x | 30% | ~48.76 ms | ~397.97 ms | 0 / 0 / 0 |
| `BeginAtomicWrite` cross-tree (2 keys/saga, 2 trees) | 8 | ~4 k keys/s | **752 keys/s** | 2.55x | 32% | ~52.69 ms | ~454.88 ms | 0 / 0 / 0 |
| `BeginAtomicWrite` cross-tree (64 keys/saga, 2 trees) | 1 | ~4 k keys/s | **~2.3 k keys/s** | 1x | 100% | ~393.7 ms | ~1914.97 ms | 0 / 0 / 0 |
| `BeginAtomicWrite` cross-tree (64 keys/saga, 2 trees) | 2 | ~8 k keys/s | **~2.6 k keys/s** | 1.13x | 56% | ~168.87 ms | ~2640.55 ms | 0 / 0 / 0 |
| `BeginAtomicWrite` cross-tree (64 keys/saga, 2 trees) | 4 | ~16 k keys/s | **~3.9 k keys/s** | 1.73x | 43% | ~199.17 ms | ~2665.1 ms | 0 / 0 / 12,288 |
| `BeginAtomicWrite` cross-tree (64 keys/saga, 2 trees) | 6 | ~24 k keys/s | **~5.4 k keys/s** | 2.37x | 40% | ~209.83 ms | ~4500.26 ms | 0 / 0 / 17,920 |
| `BeginAtomicWrite` cross-tree (64 keys/saga, 2 trees) | 8 | ~32 k keys/s | **~5.9 k keys/s** | 2.61x | 33% | ~184.55 ms | ~3407.8 ms | 0 / 0 / 0 |

<!-- perf-table:layer3:end -->

> Measured 2026-12-17 on Azure Container Apps (Consumption) in westus3 (.NET 10.0.x) at git sha 0deb9f3ef, n=3 cohorts per cell, silo counts 1,2,4,6,8. Offered load scales with the silo count and is raised until each cell plateaus below it, so every figure is true throughput rather than offered load; every cohort starts on freshly emptied storage. All silo counts share one Azure Storage account for the WAL - see the storage-side table for what its metrics showed.

## What the storage account reported

How these columns are defined: [Layer 3 methodology](performance-methodology-layer3.md#how-to-read-the-grid).

A curve that stops climbing can be Lattice running out of headroom or the
storage account running out. Each run records what its account reported to
Azure Monitor: the transactions that **timed out** (`ServerTimeoutError` or
`ClientTimeoutError`) and their share of all transactions, the **storage
transactions** per second in the busiest minute (all accounts together), and
the **server** and **end-to-end** latency, whose gap is time spent on the
network and in client-side queueing. Whether any transaction was throttled is stated under
the table. The account also holds the cluster's grain state and membership
table, so its transactions are not only WAL writes.

<!-- perf-storage:layer3:start
  schema=v1
  DO-NOT-HAND-EDIT-BETWEEN-MARKERS
-->

| Operation | Silos | WAL accounts | Timed-out transactions | Storage transactions | Server latency | End-to-end latency |
|-----------|------:|-------------:|-----------------------:|---------------------:|---------------:|-------------------:|
| `GetAsync` (point read) | 1 | 1 | 0 | 333 tx/s | 7.2 ms | 7.9 ms |
| `GetAsync` (point read) | 2 | 1 | 0 | 813 tx/s | 7.0 ms | 8.6 ms |
| `GetAsync` (point read) | 4 | 1 | 0 | 1,722 tx/s | 6.6 ms | 7.9 ms |
| `GetAsync` (point read) | 6 | 1 | 0 | 3,046 tx/s | 7.5 ms | 8.7 ms |
| `GetAsync` (point read) | 8 | 1 | 0 | 3,651 tx/s | 7.5 ms | 9.2 ms |
| `GetManyAsync` (4,096 keys/call) | 1 | 1 | 0 | 1,309 tx/s | 5.5 ms | 7.0 ms |
| `GetManyAsync` (4,096 keys/call) | 2 | 1 | 0 | 3,576 tx/s | 5.5 ms | 6.6 ms |
| `GetManyAsync` (4,096 keys/call) | 4 | 1 | 0 | 6,070 tx/s | 5.4 ms | 7.2 ms |
| `GetManyAsync` (4,096 keys/call) | 6 | 1 | 0 | 6,624 tx/s | 6.6 ms | 8.3 ms |
| `GetManyAsync` (4,096 keys/call) | 8 | 1 | 0 | 7,252 tx/s | 6.2 ms | 8.1 ms |
| `SetAsync` (point write) | 1 | 1 | 0 | 2,074 tx/s | 7.6 ms | 8.6 ms |
| `SetAsync` (point write) | 2 | 1 | 14 (<0.01%) | 2,704 tx/s | 8.2 ms | 9.4 ms |
| `SetAsync` (point write) | 4 | 1 | 32 (<0.01%) | 3,111 tx/s | 7.6 ms | 9.5 ms |
| `SetAsync` (point write) | 6 | 1 | 0 | 4,459 tx/s | 7.3 ms | 8.5 ms |
| `SetAsync` (point write) | 8 | 1 | 45 (<0.01%) | 9,926 tx/s | 7.9 ms | 9.2 ms |
| `SetAsync` (point write + async materialised view) | 1 | 1 | 0 | 3,070 tx/s | 6.1 ms | 7.1 ms |
| `SetAsync` (point write + async materialised view) | 2 | 1 | 0 | 3,750 tx/s | 5.9 ms | 7.4 ms |
| `SetAsync` (point write + async materialised view) | 4 | 1 | 13 (<0.01%) | 3,428 tx/s | 6.6 ms | 7.9 ms |
| `SetAsync` (point write + async materialised view) | 6 | 1 | 0 | 4,380 tx/s | 5.7 ms | 7.6 ms |
| `SetAsync` (point write + async materialised view) | 8 | 1 | 0 | 10,133 tx/s | 5.7 ms | 6.6 ms |
| `SetManyAsync` (4,096 keys/call) | 1 | 1 | 0 | 1,798 tx/s | 7.8 ms | 9.5 ms |
| `SetManyAsync` (4,096 keys/call) | 2 | 1 | 13 (<0.01%) | 2,424 tx/s | 8.2 ms | 11.4 ms |
| `SetManyAsync` (4,096 keys/call) | 4 | 1 | 0 | 5,195 tx/s | 7.3 ms | 9.0 ms |
| `SetManyAsync` (4,096 keys/call) | 6 | 1 | 10 (<0.01%) | 4,301 tx/s | 12.3 ms | 13.7 ms |
| `SetManyAsync` (4,096 keys/call) | 8 | 1 | 11 (<0.01%) | 7,536 tx/s | 8.8 ms | 10.7 ms |
| `SetManyAtomicAsync` (64 keys/saga) | 1 | 1 | 0 | 1,768 tx/s | 5.6 ms | 7.3 ms |
| `SetManyAtomicAsync` (64 keys/saga) | 2 | 1 | 0 | 2,179 tx/s | 6.0 ms | 7.8 ms |
| `SetManyAtomicAsync` (64 keys/saga) | 4 | 1 | 0 | 1,876 tx/s | 6.5 ms | 8.5 ms |
| `SetManyAtomicAsync` (64 keys/saga) | 6 | 1 | 0 | 1,862 tx/s | 6.0 ms | 7.4 ms |
| `SetManyAtomicAsync` (64 keys/saga) | 8 | 1 | 0 | 3,101 tx/s | 6.2 ms | 7.5 ms |
| `SetManyAtomicAsync` (2 keys/saga, single-tree) | 1 | 1 | 0 | 2,144 tx/s | 8.1 ms | 8.5 ms |
| `SetManyAtomicAsync` (2 keys/saga, single-tree) | 2 | 1 | 0 | 1,998 tx/s | 9.1 ms | 9.5 ms |
| `SetManyAtomicAsync` (2 keys/saga, single-tree) | 4 | 1 | 3 (<0.01%) | 3,509 tx/s | 14.5 ms | 15.4 ms |
| `SetManyAtomicAsync` (2 keys/saga, single-tree) | 6 | 1 | 0 | 2,882 tx/s | 18.6 ms | 19.8 ms |
| `SetManyAtomicAsync` (2 keys/saga, single-tree) | 8 | 1 | 0 | 3,305 tx/s | 21.4 ms | 22.4 ms |
| `BeginAtomicWrite` cross-tree (2 keys/saga, 2 trees) | 1 | 1 | 0 | 3,658 tx/s | 6.6 ms | 6.8 ms |
| `BeginAtomicWrite` cross-tree (2 keys/saga, 2 trees) | 2 | 1 | 0 | 3,854 tx/s | 7.3 ms | 7.5 ms |
| `BeginAtomicWrite` cross-tree (2 keys/saga, 2 trees) | 4 | 1 | 0 | 5,061 tx/s | 11.8 ms | 12.2 ms |
| `BeginAtomicWrite` cross-tree (2 keys/saga, 2 trees) | 6 | 1 | 0 | 4,244 tx/s | 19.1 ms | 19.8 ms |
| `BeginAtomicWrite` cross-tree (2 keys/saga, 2 trees) | 8 | 1 | 16 (<0.01%) | 6,507 tx/s | 13.9 ms | 14.4 ms |
| `BeginAtomicWrite` cross-tree (64 keys/saga, 2 trees) | 1 | 1 | 0 | 2,290 tx/s | 6.6 ms | 8.2 ms |
| `BeginAtomicWrite` cross-tree (64 keys/saga, 2 trees) | 2 | 1 | 0 | 3,496 tx/s | 7.0 ms | 8.6 ms |
| `BeginAtomicWrite` cross-tree (64 keys/saga, 2 trees) | 4 | 1 | 0 | 3,469 tx/s | 7.9 ms | 9.3 ms |
| `BeginAtomicWrite` cross-tree (64 keys/saga, 2 trees) | 6 | 1 | 0 | 3,668 tx/s | 8.0 ms | 9.6 ms |
| `BeginAtomicWrite` cross-tree (64 keys/saga, 2 trees) | 8 | 1 | 0 | 3,732 tx/s | 8.2 ms | 9.5 ms |

Throttled transactions (`ServerBusy` or `ClientThrottling`) reached 0.04% of a cohort's transactions at worst (`SetManyAtomicAsync` (64 keys/saga) at 8 silos).

<!-- perf-storage:layer3:end -->

Timed-out transactions are rare, a tiny fraction of each cell's transactions, and they arrive in bursts: a cohort that records any usually met one storage stall of several seconds, during which the writes in flight timed out together. Write cells whose cohorts lost keys are, almost without exception, the ones that met such a stall. Throttling was negligible in every cell.

## Workload by workload

### `GetAsync`

Point reads gain a little at two silos and rise at every step after, with zero failures throughout. The silo-side median is tens of microseconds at one silo, where the whole read is in-process, and a few milliseconds from two silos on, where the shard root usually lives on another host. It holds roughly steady from two silos to eight while the time a read takes as the client sees it keeps growing, so the growth is outside the grain call, in the client-to-gateway hop and the messaging layer.

### `GetManyAsync`

Batched reads dip slightly at two silos, climb through four and six and take their largest step at eight, with zero failures. Cohorts within a cell vary widely, so read single steps with care. The silo-side median grows with the calls in flight up to six silos and eases at eight. A batch completes only when its slowest shard answers, and each added host puts more of its shards across the network; the cause is not isolated further.

**The read keyspace grows with the cell.** The harness seeds as many keys as the producer has vehicles, and the vehicle count also sets the offered load, so the keyspace at eight silos is eight times the keyspace at one. This curve varies the silo count and the keyspace size together.

### `SetAsync` and `SetAsync` with a materialised view

Plain point writes rise at every step. The median time a write spends inside the silo stays within a narrow band across silo counts, so the gain comes from more writes in flight across more hosts rather than from faster writes; the tail lengthens as silos are added. A few cohorts lost a small number of keys, each one a cohort that met a brief storage stall.

With a materialised view, the writes track plain `SetAsync` closely up to six silos and flatten at eight; what holds them there is not isolated. The view variant's server latency on the storage account is lower than plain `SetAsync`'s, which these data do not explain.

The storage account shows no sign of being the limit for either variant: no throttling, and server latency flat across silo counts. The pace-setter is not isolated further.

### `SetManyAsync`

Batched writes fall below their one-silo figure at two silos and stay below it until eight. The median call takes longer at every step, and the slowest calls approach the fan-out budget at six and eight silos, so extra silos mostly add calls in flight without completing more of them. Cohorts vary widely, and the cohorts that lost whole batches are the ones that met a storage stall. The storage account recorded no throttling.

The cohorts' own metrics have since isolated the limit, and it is neither the silos' CPU (at most 3.4 of 4 cores) nor storage (append latency flat at 39-61 ms). A batch is split by key into one WAL append per partition for every leaf it touches. As the keyspace grows with the cluster a batch touches more leaves - about 64 at one silo, about 175 at eight - so each append carries fewer entries, two to four rather than eight to sixteen, and each held one of its silo's [`WalMaxPendingBatches`](configuration.md#walmaxpendingbatches) writer slots for a whole grain round trip. With the slots pinned near the cap and callers waiting one to two seconds for one, the partitions flushed small batches with pipeline to spare. [`WalMergeConcurrentDispatches`](configuration.md#walmergeconcurrentdispatches) now lets appends that find every slot in use share the next one and leave in one grain call. The figures on this page predate it and have not been re-measured on Azure; the [local multi-silo rig](../../benchmark/multi-silo-local/README.md) shows the mechanism's effect at one, two and four silos.

### Atomic and cross-tree sagas

All four saga curves rise with the silo count, well short of linear. The 64-key sagas, single-tree and cross-tree, gain little at two silos and flatten between six and eight. The 2-key sagas rise at every step, and the cross-tree 2-key saga gains most at eight. The cost is mostly per saga rather than per key: a 2-key saga delivers far fewer keys per second than a 64-key one but runs many more sagas per second.

For the 2-key sagas, the storage account's server latency rises with the silo count: at every step for the single-tree saga, and up to six silos for the cross-tree saga. A few cohorts lost keys, each one a cohort that met a storage stall.

The cohorts' own metrics have since isolated the limit for the 64-key sagas, and it is neither the silos' CPU (at most 3.8 of 4 cores) nor storage (append latency 28-45 ms). A 64-key saga touches about 40 of the 64 shards, and on each it made five calls - the pre-saga value read, two split-forward probes, the read-back of each key's original prepare stamp, and the terminal - each a serial turn on the shard root, so every round waited out the slowest touched shard's queue of other sagas' calls. `saga.prepare` grew from 0.6 s at one silo to 2.2 s at eight while the batch write inside it stayed at 0.3-0.5 s, and `saga.broadcast` grew from 0.5 s to 1.9 s while each shard's own terminal took milliseconds. The probe, the read-back and the terminal now interleave on the shard root while splits, folds and resizes still exclude them, and a saga without a guard no longer reads pre-saga values, which only the guard used. The figures on this page predate both changes and have not been re-measured on Azure; on the [local multi-silo rig](../../benchmark/multi-silo-local/README.md) at two silos the two together raise 64-key saga throughput by about 60%.

With the shard-root queueing gone, the next limit for both 64-key sagas was the WAL append path. A saga's prepare and terminal records reach each WAL partition as slices of one or two entries, and a partition flushed each slice in a provider round trip of its own unless four flushes were already in flight, which saga load rarely reached, so the leaf's WAL step - waiting on the slowest partition it wrote - became the largest part of the prepare. Slices that arrive together now share a flush ([how](configuration.md#walappendcoalescinginflightthreshold)). On the local multi-silo rig at two silos, whose storage was saturated, one such flush at a time (`WalAppendCoalescingInFlightThreshold = 1`) raised 64-key saga throughput by about 30% single-tree and 35% cross-tree over the old rule and cut provider appends per saga by 40-50%. On storage that is not saturated it makes single writes wait, so the default allows four, spaced apart; that default has not been measured on this rig. A saga also resolves each shard reference once rather than on every call, lowering silo CPU per key by about 6%, and drops its keepalive reminder without reading it back first, one fewer reminder-table call per saga. The figures on this page predate these changes.
