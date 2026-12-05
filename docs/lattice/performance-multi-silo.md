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
| `GetAsync` (point read) | ~52.5 k keys/s at one silo, ~53.7 k at two, ~83.7 k at four, ~117 k at six, ~124.2 k at eight (2.37x) | From two silos on, time outside the grain call: the silo-side p50 holds at ~3.3-3.5 ms while the client's calls take longer |
| `GetManyAsync` (batched read) | ~235 k keys/s at one silo, ~246 k at two, ~351 k at four, ~295 k at six, ~588 k at eight (2.51x) | A per-call time that grows with the calls in flight (p50 ~72 ms at one silo, ~304-571 ms from four to eight), over a keyspace that grows with the cluster |
| `SetAsync` | ~3.6 k keys/s at one silo, ~3.3 k at two, ~6 k at four, ~6.3 k at six, ~8 k at eight (2.21x) | Not isolated; the storage account shows no throttling |
| `SetAsync` with a materialised view | ~3.4 k keys/s at one silo, ~11.4 k at eight (3.37x); at or above plain `SetAsync` from two silos on | Not isolated; the storage account shows no throttling |
| `SetManyAsync` (batched write) | ~13.3 k keys/s at one silo, ~8.2 k at two, 13.3-13.5 k at four and six, ~15.8 k at eight (1.19x) | Not isolated; each call takes longer as calls in flight grow, with no throttling |
| 64-key atomic sagas, single-tree | ~2.9 k keys/s at one silo, ~4.4 k at four, ~6.3 k at six, ~6.5 k at eight (2.25x) | Not isolated; each saga takes longer as silos are added |
| 64-key atomic sagas, cross-tree | ~2.1 k keys/s at one silo, ~4.2 k at four, ~5.9 k at six, ~6.5 k at eight (3.14x) | Not isolated |
| 2-key atomic sagas | Single-tree 428 keys/s at one silo, 912 at eight (2.13x); cross-tree 254 at one silo, 570 at eight (2.24x) | Not isolated; the account's server latency rises from ~8.7 ms to ~23.9 ms (single-tree) and from ~6.1 ms to ~22.6 ms (cross-tree) |

No workload scales linearly. `SetAsync` and `SetManyAsync` at two silos fall below their one-silo figure, and `GetManyAsync` dips at six silos below its four-silo figure; every other curve rises at each step, or holds flat.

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
  cohortN=2/3
  dotnet=10.0.x
  gitSha=7e054a633
  host=Azure Container Apps (Consumption)
  maxRungEscalations=3
  region=westus3
  responseTimeoutSec=420
  rigs=latsz2,latsz2b
  rowsMeasured=2026-12-05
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
| `GetAsync` (point read) | 1 | ~80 k keys/s | **~52.5 k keys/s** | 1x | 100% | ~30 us | ~10.22 ms | 0 / 0 / 0 |
| `GetAsync` (point read) | 2 | ~160 k keys/s | **~53.7 k keys/s** | 1.02x | 51% | ~3.44 ms | ~25.9 ms | 0 / 0 |
| `GetAsync` (point read) | 4 | ~320 k keys/s | **~83.7 k keys/s** | 1.59x | 40% | ~3.52 ms | ~26.9 ms | 0 / 0 / 0 |
| `GetAsync` (point read) | 6 | ~480 k keys/s | **~117 k keys/s** | 2.23x | 37% | ~3.33 ms | ~33.43 ms | 0 / 0 / 0 |
| `GetAsync` (point read) | 8 | ~640 k keys/s | **~124.2 k keys/s** | 2.37x | 30% | ~3.3 ms | ~38.28 ms | 0 / 0 / 0 |
| `GetManyAsync` (4,096 keys/call) | 1 | ~320 k keys/s | **~234.7 k keys/s** | 1x | 100% | ~72.26 ms | ~258.24 ms | 0 / 0 / 0 |
| `GetManyAsync` (4,096 keys/call) | 2 | ~640 k keys/s | **~246 k keys/s** | 1.05x | 52% | ~196.34 ms | ~472.24 ms | 0 / 0 / 0 |
| `GetManyAsync` (4,096 keys/call) | 4 | ~1.28 M keys/s | **~350.9 k keys/s** | 1.5x | 37% | ~319.92 ms | ~586.36 ms | 0 / 0 / 0 |
| `GetManyAsync` (4,096 keys/call) | 6 | ~1.92 M keys/s | **~294.9 k keys/s** | 1.26x | 21% | ~570.7 ms | ~1190.12 ms | 0 / 0 / 0 |
| `GetManyAsync` (4,096 keys/call) | 8 | ~2.56 M keys/s | **~588 k keys/s** | 2.51x | 31% | ~304.01 ms | ~859.84 ms | 0 / 0 / 0 |
| `SetAsync` (point write) | 1 | ~6 k keys/s | **~3.6 k keys/s** | 1x | 100% | ~61.56 ms | ~246.07 ms | 0 / 0 / 0 |
| `SetAsync` (point write) | 2 | ~12 k keys/s | **~3.3 k keys/s** | 0.91x | 46% | ~76.08 ms | ~353.84 ms | 32 / 0 / 0 |
| `SetAsync` (point write) | 4 | ~24 k keys/s | **~6 k keys/s** | 1.67x | 42% | ~74.38 ms | ~1437.68 ms | 210 / 0 / 0 |
| `SetAsync` (point write) | 6 | ~36 k keys/s | **~6.3 k keys/s** | 1.74x | 29% | ~85.45 ms | ~1479.62 ms | 0 / 6 / 0 |
| `SetAsync` (point write) | 8 | ~48 k keys/s | **~8 k keys/s** | 2.21x | 28% | ~92.91 ms | ~1773.08 ms | 0 / 0 / 0 |
| `SetAsync` (point write + async materialised view) | 1 | ~6 k keys/s | **~3.4 k keys/s** | 1x | 100% | ~61.2 ms | ~290.61 ms | 0 / 0 / 0 |
| `SetAsync` (point write + async materialised view) | 2 | ~12 k keys/s | **~4.7 k keys/s** | 1.4x | 70% | ~67.58 ms | ~300.08 ms | 0 / 0 / 0 |
| `SetAsync` (point write + async materialised view) | 4 | ~24 k keys/s | **~7.3 k keys/s** | 2.16x | 54% | ~69.3 ms | ~698.16 ms | 0 / 0 / 0 |
| `SetAsync` (point write + async materialised view) | 6 | ~36 k keys/s | **~8.3 k keys/s** | 2.47x | 41% | ~80.66 ms | ~843.84 ms | 0 / 0 / 0 |
| `SetAsync` (point write + async materialised view) | 8 | ~48 k keys/s | **~11.4 k keys/s** | 3.37x | 42% | ~92.8 ms | ~1052.06 ms | 0 / 0 |
| `SetManyAsync` (4,096 keys/call) | 1 | ~24 k keys/s | **~13.3 k keys/s** | 1x | 100% | ~2240 ms | ~4427.48 ms | 0 / 0 / 0 |
| `SetManyAsync` (4,096 keys/call) | 2 | ~48 k keys/s | **~8.2 k keys/s** | 0.62x | 31% | ~6841.44 ms | ~10490.31 ms | 0 / 0 / 0 |
| `SetManyAsync` (4,096 keys/call) | 4 | ~96 k keys/s | **~13.3 k keys/s** | 1x | 25% | ~8284.97 ms | ~23237.77 ms | 0 / 0 / 0 |
| `SetManyAsync` (4,096 keys/call) | 6 | ~144 k keys/s | **~13.5 k keys/s** | 1.01x | 17% | ~12420.44 ms | ~30012.51 ms | 0 / 0 / 0 |
| `SetManyAsync` (4,096 keys/call) | 8 | ~192 k keys/s | **~15.8 k keys/s** | 1.19x | 15% | ~13832.48 ms | ~30011.09 ms | 0 / 245,760 / 0 |
| `SetManyAtomicAsync` (64 keys/saga) | 1 | ~4 k keys/s | **~2.9 k keys/s** | 1x | 100% | ~496.68 ms | ~1144.9 ms | 0 / 0 / 0 |
| `SetManyAtomicAsync` (64 keys/saga) | 2 | ~8 k keys/s | **~3.1 k keys/s** | 1.07x | 53% | ~873.11 ms | ~1833.82 ms | 0 / 0 / 0 |
| `SetManyAtomicAsync` (64 keys/saga) | 4 | ~16 k keys/s | **~4.4 k keys/s** | 1.51x | 38% | ~1369.59 ms | ~2698.55 ms | 0 / 0 / 0 |
| `SetManyAtomicAsync` (64 keys/saga) | 6 | ~24 k keys/s | **~6.3 k keys/s** | 2.17x | 36% | ~1363.24 ms | ~2417.22 ms | 0 / 0 |
| `SetManyAtomicAsync` (64 keys/saga) | 8 | ~32 k keys/s | **~6.5 k keys/s** | 2.25x | 28% | ~1791.58 ms | ~3157.92 ms | 0 / 0 / 0 |
| `SetManyAtomicAsync` (2 keys/saga, single-tree) | 1 | ~1 k keys/s | **428 keys/s** | 1x | 100% | ~33.46 ms | ~134.58 ms | 28 / 0 / 0 |
| `SetManyAtomicAsync` (2 keys/saga, single-tree) | 2 | ~2 k keys/s | **514 keys/s** | 1.2x | 60% | ~76.57 ms | ~237.86 ms | 0 / 0 / 0 |
| `SetManyAtomicAsync` (2 keys/saga, single-tree) | 4 | ~4 k keys/s | **668 keys/s** | 1.56x | 39% | ~81.6 ms | ~238.25 ms | 0 / 0 / 0 |
| `SetManyAtomicAsync` (2 keys/saga, single-tree) | 6 | ~6 k keys/s | **768 keys/s** | 1.79x | 30% | ~90.54 ms | ~237.48 ms | 0 / 0 / 0 |
| `SetManyAtomicAsync` (2 keys/saga, single-tree) | 8 | ~8 k keys/s | **912 keys/s** | 2.13x | 27% | ~86.3 ms | ~219.77 ms | 0 / 0 / 0 |
| `BeginAtomicWrite` cross-tree (2 keys/saga, 2 trees) | 1 | 500 keys/s | **254 keys/s** | 1x | 100% | ~26.54 ms | ~263.3 ms | 0 / 0 / 0 |
| `BeginAtomicWrite` cross-tree (2 keys/saga, 2 trees) | 2 | ~1 k keys/s | **356 keys/s** | 1.4x | 70% | ~38.4 ms | ~365.15 ms | 0 / 0 / 0 |
| `BeginAtomicWrite` cross-tree (2 keys/saga, 2 trees) | 4 | ~2 k keys/s | **466 keys/s** | 1.83x | 46% | ~40.74 ms | ~635.76 ms | 0 / 0 / 0 |
| `BeginAtomicWrite` cross-tree (2 keys/saga, 2 trees) | 6 | ~3 k keys/s | **571 keys/s** | 2.25x | 37% | ~46.03 ms | ~512.42 ms | 0 / 0 / 0 |
| `BeginAtomicWrite` cross-tree (2 keys/saga, 2 trees) | 8 | ~4 k keys/s | **570 keys/s** | 2.24x | 28% | ~50.17 ms | ~2282.9 ms | 0 / 0 / 30 |
| `BeginAtomicWrite` cross-tree (64 keys/saga, 2 trees) | 1 | ~4 k keys/s | **~2.1 k keys/s** | 1x | 100% | ~482.37 ms | ~1652.53 ms | 0 / 0 / 0 |
| `BeginAtomicWrite` cross-tree (64 keys/saga, 2 trees) | 2 | ~8 k keys/s | **~2.5 k keys/s** | 1.19x | 60% | ~189.17 ms | ~3262.05 ms | 0 / 0 / 0 |
| `BeginAtomicWrite` cross-tree (64 keys/saga, 2 trees) | 4 | ~16 k keys/s | **~4.2 k keys/s** | 2x | 50% | ~186.86 ms | ~3637.01 ms | 0 / 0 / 0 |
| `BeginAtomicWrite` cross-tree (64 keys/saga, 2 trees) | 6 | ~24 k keys/s | **~5.9 k keys/s** | 2.85x | 47% | ~283.74 ms | ~3529.82 ms | 0 / 0 / 0 |
| `BeginAtomicWrite` cross-tree (64 keys/saga, 2 trees) | 8 | ~32 k keys/s | **~6.5 k keys/s** | 3.14x | 39% | ~216.74 ms | ~4443.45 ms | 0 / 0 / 0 |

<!-- perf-table:layer3:end -->

> Measured 2026-12-05 on Azure Container Apps (Consumption) in westus3 (.NET 10.0.x) at git sha 7e054a633, n=2/3 cohorts per cell, silo counts 1,2,4,6,8. Offered load scales with the silo count and is raised until each cell plateaus below it, so every figure is true throughput rather than offered load; every cohort starts on freshly emptied storage. All silo counts share one Azure Storage account for the WAL - see the storage-side table for what its metrics showed.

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
| `GetAsync` (point read) | 1 | 1 | 0 | 342 tx/s | 6.8 ms | 8.2 ms |
| `GetAsync` (point read) | 2 | 1 | 0 | 866 tx/s | 7.6 ms | 8.7 ms |
| `GetAsync` (point read) | 4 | 1 | 0 | 2,565 tx/s | 7.3 ms | 8.7 ms |
| `GetAsync` (point read) | 6 | 1 | 0 | 3,879 tx/s | 10.5 ms | 11.5 ms |
| `GetAsync` (point read) | 8 | 1 | 0 | 5,129 tx/s | 8.0 ms | 9.2 ms |
| `GetManyAsync` (4,096 keys/call) | 1 | 1 | 0 | 1,719 tx/s | 6.1 ms | 7.6 ms |
| `GetManyAsync` (4,096 keys/call) | 2 | 1 | 0 | 4,620 tx/s | 5.5 ms | 6.9 ms |
| `GetManyAsync` (4,096 keys/call) | 4 | 1 | 0 | 7,706 tx/s | 5.7 ms | 7.2 ms |
| `GetManyAsync` (4,096 keys/call) | 6 | 1 | 0 | 8,959 tx/s | 5.5 ms | 7.0 ms |
| `GetManyAsync` (4,096 keys/call) | 8 | 1 | 0 | 10,566 tx/s | 6.5 ms | 8.4 ms |
| `SetAsync` (point write) | 1 | 1 | 0 | 2,468 tx/s | 8.2 ms | 9.4 ms |
| `SetAsync` (point write) | 2 | 1 | 0 | 2,603 tx/s | 8.5 ms | 10.2 ms |
| `SetAsync` (point write) | 4 | 1 | 0 | 2,733 tx/s | 8.1 ms | 9.7 ms |
| `SetAsync` (point write) | 6 | 1 | 0 | 3,745 tx/s | 9.1 ms | 11.1 ms |
| `SetAsync` (point write) | 8 | 1 | 0 | 9,194 tx/s | 8.9 ms | 10.4 ms |
| `SetAsync` (point write + async materialised view) | 1 | 1 | 0 | 2,901 tx/s | 5.5 ms | 6.8 ms |
| `SetAsync` (point write + async materialised view) | 2 | 1 | 0 | 3,376 tx/s | 7.1 ms | 8.0 ms |
| `SetAsync` (point write + async materialised view) | 4 | 1 | 0 | 3,310 tx/s | 5.7 ms | 7.5 ms |
| `SetAsync` (point write + async materialised view) | 6 | 1 | 0 | 5,064 tx/s | 6.0 ms | 7.1 ms |
| `SetAsync` (point write + async materialised view) | 8 | 1 | 12 (<0.01%) | 12,057 tx/s | 5.9 ms | 7.1 ms |
| `SetManyAsync` (4,096 keys/call) | 1 | 1 | 0 | 969 tx/s | 10.5 ms | 11.8 ms |
| `SetManyAsync` (4,096 keys/call) | 2 | 1 | 0 | 2,832 tx/s | 7.3 ms | 9.2 ms |
| `SetManyAsync` (4,096 keys/call) | 4 | 1 | 0 | 6,997 tx/s | 8.0 ms | 9.8 ms |
| `SetManyAsync` (4,096 keys/call) | 6 | 1 | 0 | 6,646 tx/s | 9.8 ms | 11.5 ms |
| `SetManyAsync` (4,096 keys/call) | 8 | 1 | 4 (<0.01%) | 6,365 tx/s | 10.6 ms | 12.1 ms |
| `SetManyAtomicAsync` (64 keys/saga) | 1 | 1 | 0 | 1,554 tx/s | 6.0 ms | 7.9 ms |
| `SetManyAtomicAsync` (64 keys/saga) | 2 | 1 | 0 | 2,556 tx/s | 5.6 ms | 7.0 ms |
| `SetManyAtomicAsync` (64 keys/saga) | 4 | 1 | 0 | 2,377 tx/s | 5.4 ms | 6.7 ms |
| `SetManyAtomicAsync` (64 keys/saga) | 6 | 1 | 0 | 3,080 tx/s | 6.3 ms | 7.7 ms |
| `SetManyAtomicAsync` (64 keys/saga) | 8 | 1 | 0 | 2,504 tx/s | 5.7 ms | 7.2 ms |
| `SetManyAtomicAsync` (2 keys/saga, single-tree) | 1 | 1 | 0 | 1,960 tx/s | 8.7 ms | 9.1 ms |
| `SetManyAtomicAsync` (2 keys/saga, single-tree) | 2 | 1 | 0 | 1,800 tx/s | 9.6 ms | 10.1 ms |
| `SetManyAtomicAsync` (2 keys/saga, single-tree) | 4 | 1 | 0 | 2,597 tx/s | 14.3 ms | 15.0 ms |
| `SetManyAtomicAsync` (2 keys/saga, single-tree) | 6 | 1 | 0 | 3,444 tx/s | 19.4 ms | 20.5 ms |
| `SetManyAtomicAsync` (2 keys/saga, single-tree) | 8 | 1 | 0 | 2,996 tx/s | 23.9 ms | 25.3 ms |
| `BeginAtomicWrite` cross-tree (2 keys/saga, 2 trees) | 1 | 1 | 0 | 2,894 tx/s | 6.1 ms | 6.5 ms |
| `BeginAtomicWrite` cross-tree (2 keys/saga, 2 trees) | 2 | 1 | 0 | 4,470 tx/s | 6.4 ms | 6.8 ms |
| `BeginAtomicWrite` cross-tree (2 keys/saga, 2 trees) | 4 | 1 | 0 | 4,681 tx/s | 11.3 ms | 11.5 ms |
| `BeginAtomicWrite` cross-tree (2 keys/saga, 2 trees) | 6 | 1 | 0 | 5,167 tx/s | 14.3 ms | 14.8 ms |
| `BeginAtomicWrite` cross-tree (2 keys/saga, 2 trees) | 8 | 1 | 0 | 6,328 tx/s | 22.6 ms | 23.1 ms |
| `BeginAtomicWrite` cross-tree (64 keys/saga, 2 trees) | 1 | 1 | 0 | 2,264 tx/s | 7.7 ms | 8.4 ms |
| `BeginAtomicWrite` cross-tree (64 keys/saga, 2 trees) | 2 | 1 | 0 | 3,315 tx/s | 7.8 ms | 9.2 ms |
| `BeginAtomicWrite` cross-tree (64 keys/saga, 2 trees) | 4 | 1 | 0 | 3,441 tx/s | 9.2 ms | 10.3 ms |
| `BeginAtomicWrite` cross-tree (64 keys/saga, 2 trees) | 6 | 1 | 0 | 3,920 tx/s | 11.7 ms | 13.3 ms |
| `BeginAtomicWrite` cross-tree (64 keys/saga, 2 trees) | 8 | 1 | 0 | 3,181 tx/s | 11.8 ms | 13.3 ms |

Azure Monitor recorded no throttled transactions (`ServerBusy` or `ClientThrottling`) in any cohort of any cell.

<!-- perf-storage:layer3:end -->

Timed-out transactions are rare. Only two cells recorded any: `SetAsync` with a view at eight silos (12, under 0.01% of transactions) and `SetManyAsync` at eight silos (4, under 0.01%). No cell recorded throttling.

## Workload by workload

### `GetAsync`

Point reads deliver ~52.5 k keys/s at one silo, ~53.7 k at two, ~83.7 k at four, ~117 k at six and ~124.2 k at eight (2.37x). Every cohort reports zero failures. The two-silo cell rests on two cohorts (~47.9 k and ~59.5 k keys/s), so the flat step from one silo to two is within its spread.

The silo-side p50 is ~30 us at one silo, where the whole read is in-process, and ~3.3-3.5 ms from two silos to eight, where the shard root usually lives on another host. Dividing the 256 calls in flight per silo by the throughput gives the mean time a read takes as the client sees it: about 5 ms at one silo, 10 ms at two and 16 ms at eight. The growth from two silos on is therefore outside the grain call, in the client-to-gateway hop and the messaging layer.

### `GetManyAsync`

Batched reads deliver ~235 k keys/s at one silo, ~246 k at two, ~351 k at four, ~295 k at six and ~588 k at eight (2.51x), with zero failures. The six-silo cell is the median of cohorts that ranged from ~265 k to ~363 k keys/s, all below the four-silo cell, so the dip is consistent within the run but not explained. The silo-side p50 is ~72 ms at one silo, ~196 ms at two, ~320 ms at four, ~571 ms at six and ~304 ms at eight, tracking the throughput dip at six. A batch completes only when its slowest shard answers, and each added host puts more of its shards across the network; the cause is not isolated further.

**The read keyspace grows with the cell.** The harness seeds as many keys as the producer has vehicles, and the vehicle count also sets the offered load. The settled rung is 64,000 vehicles per silo, so the keyspace is 64 k keys at one silo and 512 k at eight. This curve varies the silo count and the keyspace size together.

### `SetAsync` and `SetAsync` with a materialised view

Point writes deliver ~3.6 k keys/s at one silo, ~3.3 k at two, ~6 k at four, ~6.3 k at six and ~8 k at eight (2.21x). The median time a write spends inside the silo is ~62 ms at one silo and ~74-93 ms from two to eight, so the gain comes from more writes in flight across more hosts rather than from faster writes. The eight-silo cell is the median of cohorts that ranged from ~5.9 k to ~11.3 k keys/s. Cohorts lost 32 keys at two silos, 210 at four and 6 at six.

With a materialised view the writes deliver ~3.4 k keys/s at one silo, ~4.7 k at two, ~7.3 k at four, ~8.3 k at six and ~11.4 k at eight (3.37x), with no failed keys. The variant is slightly below plain `SetAsync` at one silo and above it from two silos on, so a view cost is not visible here. One eight-silo cohort froze for longer than the 60 s limit and is excluded. The view variant's server latency on the storage account is lower (5.5-7.1 ms against 8.1-9.1 ms), which is not explained by these data.

The storage account shows no sign of being the limit for either variant: no throttling, and server latency flat across silo counts. Its busiest minute reaches ~9.2 k transactions/s (plain) and ~12.1 k (with a view) at eight silos. The pace-setter is not isolated further.

### `SetManyAsync`

Batched writes deliver ~13.3 k keys/s at one silo, ~8.2 k at two, ~13.3 k at four, ~13.5 k at six and ~15.8 k at eight (1.19x). The median call takes ~2.2 s at one silo, ~6.8 s at two, ~8.3 s at four, ~12.4 s at six and ~13.8 s at eight, and the p99 reaches the 30 s fan-out budget at six and eight silos, so extra silos mostly add calls in flight without completing more of them.

The two-silo cell is the median of cohorts that ranged from ~7.3 k to ~11.5 k keys/s and the six-silo cell of cohorts from ~7.9 k to ~15.4 k, so the dip below one silo at two should not be read as a trend. One cohort at eight silos failed 245,760 keys (60 calls of 4,096). What limits the curve is not isolated: the storage account's busiest minute stays at ~1-7 k transactions/s with server latency of 7.3-10.6 ms, and it recorded no throttling and 4 timed-out transactions at eight silos.

### Atomic and cross-tree sagas

| Workload | Keys per saga | Keys/s at 1 / 2 / 4 / 6 / 8 silos |
|----------|--------------:|:----------------------------------|
| `SetManyAtomicAsync` | 64 | ~2.9 k / ~3.1 k / ~4.4 k / ~6.3 k / ~6.5 k |
| `SetManyAtomicAsync` | 2 | 428 / 514 / 668 / 768 / 912 |
| `BeginAtomicWrite` cross-tree | 64 | ~2.1 k / ~2.5 k / ~4.2 k / ~5.9 k / ~6.5 k |
| `BeginAtomicWrite` cross-tree | 2 | 254 / 356 / 466 / 571 / 570 |

At eight silos the speedups are 2.25x (single-tree, 64 keys), 2.13x (single-tree, 2 keys), 3.14x (cross-tree, 64 keys) and 2.24x (cross-tree, 2 keys). The cost is mostly per saga rather than per key: a 2-key saga delivers far fewer keys per second than a 64-key one but runs many more sagas per second.

Every saga curve rises at each step except the cross-tree 2-key curve, which is flat from six silos to eight; its eight-silo p99 is ~2.3 s against ~0.5-0.6 s at four and six. Both 64-key curves flatten between six and eight silos.

For the 2-key sagas, the storage account's server latency rises with the silo count: from ~8.7 ms at one silo to ~23.9 ms at eight for single-tree, and from ~6.1 ms to ~22.6 ms for cross-tree. Two cohorts lost keys: 28 at one silo for the 2-key single-tree saga and 30 at eight silos for the 2-key cross-tree saga.
