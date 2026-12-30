---
agent_spec: "docs/agents/api/lattice.json"
---

# Estate load shedding

This document is the design reference for estate load shedding: how each silo defers its own background maintenance against a storage account that is saturated, so that foreground reads, writes and activations keep that account's capacity ([#6907](https://github.com/NSTA1/Orleans.Lattice/issues/6907)). It complements the per-tree write back-pressure in [WAL Saturation Signal](wal-saturation-signal.md), which tells *callers* to slow down; estate load shedding is the silo slowing down *itself*. The options are described under [`EstateLoadSheddingEnabled`](configuration.md#estateloadsheddingenabled) and the instruments under [Metrics](metrics.md#estate-load-shedding-sourced-from-the-estate-load-governor).

## Motivation

An estate is every tree a cluster hosts, including the many that receive no foreground traffic at all. Their maintenance still runs: WAL garbage-collection passes and the leaf reactivation drives they request, leaf coverage-lag drives, storage-usage polls, tombstone compaction and empty-leaf reclaim, shard-healing folds and hot-shard splits. All of it reads and writes the same storage accounts as foreground work, and before #6907 none of it backed off when an account saturated.

Measured on the local two-silo rig with four WAL storage accounts and 24 idle estate trees, with every maintenance cadence at its default, 85% of WAL calls named an idle tree, foreground point writes fell from 99 to 4 keys per second, and write p99 rose from 0.46 s to 43.5 s. The calls of 10 s or more sat on two of the four accounts only: saturation is a property of one storage account, not of the cluster.

## The unit: one storage target

Shedding judges a *storage target* (`StorageTargetKey`): the storage account a call reaches, named by its endpoint (`account:{host[:port][/account]}`), or, when the provider cannot name its account, a per-provider fallback (`wal:{catalogKey}` for a WAL provider, `grain-storage:{name}` for grain state). WAL partitions resolve to their target through the tree's placement pin, so a WAL move or a spread across accounts moves the target with the partition. The Orleans Azure Table grain storage cannot name its account, so Lattice grain state is the target `grain-storage:lattice` even when it shares an account with the WAL.

Every silo judges every target on its own evidence. There is no cluster-wide coordination and nothing is persisted: a restarted silo starts with every target `Normal`.

## Evidence and inputs

Calls are recorded where they are made, against the target they reach: the WAL Azure Table pipeline (requests, throttle retries and per-attempt latency), a timing decorator over the Lattice grain-state provider, the replay slice reader, the WAL shard's append call, and the WAL GC's own head reads, scans, trims and census reads. Recording is a handful of interlocked increments and allocates nothing.

Every 5 seconds a per-silo evaluator reads each target's window and reports it to the governor. A target trips when any of these held in the window, and the transition's `cause` names the first that did:

| Input | `cause` | Trips when |
|---|---|---|
| Throttling | `throttle` | Throttle or unavailability retries (HTTP 408, 429, 500, 502, 503, 504) were at least 1% of at least 50 storage requests. |
| Acute WAL saturation | `wal_saturation` | A WAL partition placed on the target crossed its *own* Saturated threshold for dispatch timeouts, provider failures or flush latency. A tree spread across accounts therefore sheds only the account whose partition saturated. Drain lag, pin-write latency and admission depth never trip: they are retention or pipelining signals that deferring GC would make worse. |
| Background stall | `background_stall` | A background call failed on storage: a WAL GC head read, scan page or trim, a materialiser-pin census that timed out, or a starvation drive's slice read given up at its deadline. |
| Stall | `storage_stall` | Any call, foreground or background, took at least [`EstateStorageStallThreshold`](configuration.md#estatestoragestallthreshold) (10 s). |

A window in which nothing tripped counts toward recovery.

## States

| State | Entered | Left | Background work on the target |
|---|---|---|---|
| `Normal` | At start, and after a resuming window in which every caller fitted | On any trip | Admitted, at the cost of one volatile read. |
| `Shedding` | On any trip, immediately | After [`EstateLoadSheddingRecoveryWindow`](configuration.md#estateloadsheddingrecoverywindow) (30 s) with no trip | Deferred, unless overdue. |
| `Resuming` | When the recovery window passed with no trip | On any trip (back to `Shedding`), or after a window in which every caller fitted (to `Normal`) | Released in paced batches: 4 in the first 5-second window, doubling each window whose batch was exhausted. |

The release is level-triggered and paced, so a recovered account is not met by every deferred item at once (the lesson of [#3402](https://github.com/NSTA1/Orleans.Lattice/issues/3402)); doubling bounds a resume to about log2 of the backlog in windows.

## Bounded deferral

A consumer keeps one deferral stamp per pending item, set by the gate at the item's first deferral and cleared when the item runs or stops being owed. A recovery in which the item did not run, or a new shedding episode, leaves the stamp, so its age keeps accruing. Work deferred for [`EstateLoadSheddingMaxDeferral`](configuration.md#estateloadsheddingmaxdeferral) (15 min) is overdue and runs even while its target still sheds, holding that target's single *trickle token*: at most one overdue item per target per silo runs at a time, oldest stamp first. A contender that stops asking for a minute loses its place, and a token held longer than the maximum deferral is reclaimed. Overdue makes an item eligible, not due: it runs the next time it is offered and its turn for the token comes, so through a long episode an item's deferral age can exceed the maximum (about 38 minutes against 15 in the evidence below). This keeps WAL GC making progress under perpetual saturation; it does not promise GC keeps up with the write rate.

## What is deferred, and what never is

| Work | Deferred while its targets shed | Never deferred |
|---|---|---|
| WAL GC pass | The whole pass when the grain-state (census) target sheds: the tree keeps its due time. Only the partitions of a shedding WAL target otherwise: each keeps its trim floor exactly as a failed head read does, is never proven empty, and the tree's interval does not relax. A deferred tree resumes at a jittered point in the recovery window. | An explicit `ILatticeWalGc.RunOnceAsync` caller. Holds are passive and stay in force: the deleted-tree hold ([#3930](https://github.com/NSTA1/Orleans.Lattice/issues/3930)), resize and undo retention, and a `never_checkpointed` pin is never driven or lifted on shedding's account. |
| GC reactivation drives and the orphan-pin sweep | Reactivation drives are one item over every target they touch, run one at a time while any of them sheds, and run under the pass's own token when the pass is overdue. The coordinated orphan-pin sweep asks for its own census admission and keeps its demand pending while deferred. | The orphan-pin sweep run inside an admitted pass. |
| Leaf coverage-lag drives | Every timer drive arm where it would read the log, treated exactly as a yield to queued replays ([#5851](https://github.com/NSTA1/Orleans.Lattice/issues/5851)): no permit, no read of the log, the owed catch-up stays owed and its residency hold renews. The leaf itself is held resident from the first deferral until the drive runs or stops being owed, so it is not idle-collected with the debt left to the read that next activates it ([#6913](https://github.com/NSTA1/Orleans.Lattice/issues/6913)); the hold shares the activation's keep-alive with the catch-up's, stops renewing once it has stood for the maximum deferral (so residency ends at most that plus ten minutes after the deferral), and the resident leaf working set still deactivates a held leaf. Targets are the WAL accounts of the partitions the drive would read (only the owed ones for a capped catch-up, [#5941](https://github.com/NSTA1/Orleans.Lattice/issues/5941)) and the grain-state account. | Deactivation checkpoint persist, coverage capture and pin publish; activation replays; the first part of a drive, in which the leaf asks each log partition whether something for its range is among what it has not read, reads no log, and in most cases has caught up with that; the bank step, which every full pass of the timer takes once per [`LeafSnapshotMaxCoverageLagSeconds`](configuration.md#leafsnapshotmaxcoveragelagseconds), also one whose stall drive is put off: what the leaf has written is stored, so its next opening does not have to read it again; the link of a divided leaf that its parent does not list yet, one small call ([#7072](https://github.com/NSTA1/Orleans.Lattice/issues/7072)); the read of a record that landed behind an append that was still open when the leaf opened ([#6979](https://github.com/NSTA1/Orleans.Lattice/issues/6979)). |
| Replay-gate GC share | While any target sheds, starvation drives share a single slot (the sweep's reserved slot); the replay storage-pressure governor's withheld permits always come out of the GC share before the foreground half ([#6914](https://github.com/NSTA1/Orleans.Lattice/issues/6914)). | The foreground share; at least one permit always circulates. |
| Storage-usage polls | The WAL scan of each shedding target, and the deep poll's shard fan-out while the grain-state target sheds. The last figures are served, flagged `Stale` with their age in `OldestMeasuredAtUtc`. | `ILatticeAdmin.RefreshStorageUsageAsync`, `ILatticeAdmin.GetTotalStorageUsageAsync` and `ILattice.GetStorageUsageAsync`. |
| Tombstone compaction and empty-leaf reclaim | The tick of a reminder-, ratio- or size-triggered pass, and a completed shard's empty-leaf reclaim (as its own item). | An operator-triggered compaction pass. |
| Shard healing | Admitting a new fold (decision `estate_load_shedding`). | A fold already in flight. |
| Hot-shard splits | Admitting a new split, and the monitor's activation-time write. | The alias stand-down writes, which are routing-safety records. |

Shedding never touches foreground reads and writes, saga terminals, raising a hold, replication shipping, or any operator-initiated operation, and a deferred or skipped read is never taken for an empty one: deferring work only ever retains more WAL.

## Turning it off

```csharp verify
siloBuilder.ConfigureLattice(o => o.EstateLoadSheddingEnabled = false);
```

With it off the governor runs no timer and admits every item at once, the input evaluator never starts (so nothing ever trips), and the replay gate's GC share is sized exactly as before #6907. Per-target call tallies are still kept; they are a few counters per storage target.

## Observability

| Instrument | Kind | Tags |
|---|---|---|
| `orleans.lattice.estate.load_shedding.state` | Observable gauge (`0` normal, `1` shedding, `2` resuming) | `target` |
| `orleans.lattice.estate.load_shedding.transitions` | Counter | `state`, `cause`, `target` |
| `orleans.lattice.estate.deferred_work` | Counter | `work`, `disposition` (`deferred`, `overdue`, `resumed`) |
| `orleans.lattice.estate.deferral_age` | Histogram (s) | `work` |

A target entering `Shedding`, or tripping again while resuming, logs a Warning naming the target, the cause and the input readings. Its paced release and its return to `Normal` each log an Information; the second carries the episode's duration and its deferred, overdue and resumed counts. See [Metrics](metrics.md#estate-load-shedding-sourced-from-the-estate-load-governor) for the series and the Overview dashboard panels.

`AddLattice` wraps the grain storage registered under the Lattice provider name in a timing decorator, so Orleans' own storage instruments (`provider_type_name`) and the storage logger category name the decorator's type for Lattice state.

## Known limits

- The evidence tallies are process-wide while the governor is per silo, so in a test cluster running several silos in one process every silo's governor sees every silo's calls.
- The replay-gate GC share is capped while *any* target sheds, not only the drives' own targets. It caps more often, never less.
- The tenancy usage-metering service and the scaling package's WAL storage state source read deep storage usage on their own timers and are not deferred, because they feed quota and scaling decisions; whether they should is tracked in [#6930](https://github.com/NSTA1/Orleans.Lattice/issues/6930).
- Shedding spends WAL to protect storage: while a target sheds, WAL GC runs far fewer passes and the retained WAL grows (1.5 to 3 times in the evidence below) until the target recovers.
- A deferred catch-up runs later and larger. Over a whole run shedding read less WAL, but each late slice cost more range queries, and a never-checkpointed leaf collected after its residency hold lapsed rebuilds cold on the read that next activates it. Both are tracked in [#6934](https://github.com/NSTA1/Orleans.Lattice/issues/6934).

## Formal model

Two TLA+ scheduling specifications model shedding ([#6916](https://github.com/NSTA1/Orleans.Lattice/issues/6916)); see [spec/scheduling](../../spec/scheduling/README.md).

- `WalGcStarvationDrive` adds the storage target's gate verdict as an environment input with no fairness, which may stay on for ever or flap. While it sheds, a new GC pass waits until its deferral is overdue, a timer drive runs only on an overdue reading, and the GC share is one slot. The deferral age is a strongly fair clock that neither a recovery nor a new episode restarts, so the floor-holding leaf is still driven under perpetual or flapping shedding. Dropping the overdue rule, restarting the age on every transition, or ageing only outside shedding each fails that liveness property, and each is a checked mutation. New safety properties `SheddingShareCap` (a GC drive is admitted only into an empty share while shedding) and `PassDeferredWhileShedding` hold, and a `PerpetualShedding` variant (two leaves, shedding from the first state, 572,824 distinct states) checks every property.
- `ReplayPermits` adds the governor's withheld permits and the shedding verdict to the drive admission bound: the GC share is one slot while shedding, and otherwise half of what circulates without the governor's withholding, less that withholding.

Every row is mapped to its production seam and detector test in [WalGcStarvationDriveRefinement.md](../../spec/scheduling/WalGcStarvationDriveRefinement.md#estate-load-shedding) and [ReplayPermitsRefinement.md](../../spec/scheduling/ReplayPermitsRefinement.md). Shedding only delays GC steps, which the WAL trim-floor and pin-retirement models read as a stutter. The refinement notes also record what is not modelled: the any-target verdict, the kill switch, the cut-read cap, and the overdue pass carrying its own drives.

## Evidence

Measured on the local two-silo rig ([#6917](https://github.com/NSTA1/Orleans.Lattice/issues/6917)): four WAL storage accounts and one grain-state account on Azurite, with 20 ms of injected network latency. The host was shared, so every comparison is between arms interleaved in one run - off, on, on, off - never across runs.

These figures and those under [Motivation](#motivation) were measured with `PipelinePhaseTwoCommits` on in every arm. It was the default up to 10.6.0 and [can lose acknowledged writes](../lattice.storage.azuretable/architecture.md#acknowledged-writes-lost-under-pipelining-issue-7016). With the present default, off, a single append to the log takes longer, and so do the calls that wait for it. On local storage emulators, beside heavy batches and range deletes, point writes, atomic batches and scans took 1.3 to 1.7 times as long ([#7016](https://github.com/NSTA1/Orleans.Lattice/issues/7016)). Not measured on Azure.

### Saturated grain storage, default collection age

The headline run used the final code at the default 15-minute grain collection age: a 100k-key tree read at 2 point reads/s, a 24-tree estate, a mixed probe of 5 calls/s across the estate trees, and 30 minutes measured per arm. Grain storage was saturated in every arm (35,000 to 50,000 calls of 10 s or more per arm); the WAL accounts never stalled.

| Per arm | Off (first / last) | On (middle two) |
|---|---|---|
| Foreground reads completed (about 3,600 offered) | 3,425 / 3,457 | 3,563 / 3,569 |
| Foreground read p50 | 2.2 to 2.4 ms | 2.2 to 2.4 ms |
| Foreground read p95 | 39.9 / 39.9 s | 27.0 / 12.4 s |
| Foreground read p99 | 146 / 108 s | 83 / 70 s |
| Foreground read max | 268 / 190 s | 216 / 167 s |
| Estate probe calls failed | 146 / 103 | 69 / 36 |
| WAL GC passes run | 372 / 292 | 24 / 36 |
| Retained WAL backlog, mean | 3.1 / 1.4 MB | 9.8 / 3.4 MB |
| Silo working set, mean over both silos | 1,499 / 1,518 MiB | 1,783 / 1,482 MiB |

Shedding cut the foreground read tail by about 40% at p99 (127 s to 77 s, averaged over the arms) and more than halved the probe's failures, without moving the median. It paid in WAL: GC ran about a tenth as many passes and the retained backlog was 1.5 to 3 times larger, though GC still trimmed under the overdue trickle. Only the kinds the table above lists as deferrable were ever deferred, and no foreground replay was refused admission. Over the whole run, including the seed before the measured window, shedding read less WAL rather than more - fast-stall drive slices fell from 13.4k / 13.8k to 8.9k / 10.7k and drive entries from 1.34M / 1.37M to 0.69M / 0.92M - because a deferred catch-up runs later and larger, not more often. The same catch-ups landing inside the window instead of before it is why the measured window alone shows more drive reads with shedding on.

### Where shedding does not help

- **Storage not saturated.** With the same estate and no account saturated, foreground write throughput was the same either way (86 to 98 keys/s off, 93 to 100 on).
- **An account saturated by foreground cold activations.** With every estate tree's WAL on one account, only that account shed and its background refusals almost vanished (storage-usage scan refusals fell from about 2,500 to between 11 and 348), but foreground collapsed in both arms: the load was activation replays, which shedding never defers.
- **Background maintenance alone.** On this rig the estate's maintenance never saturated an account by itself, so the case shows nothing either way.

### A deferred drive must not leave its debt to the next read

The first measurement of shedding ([#6917](https://github.com/NSTA1/Orleans.Lattice/issues/6917)) found that a leaf whose stall drive was deferred could be idle-collected still owing it, and the read that next activated it replayed the whole debt. With a 100k-key tree read at 8 point reads/s, a 60-second collection age, and the 24-tree estate spread over four WAL accounts on the local two-silo rig, those reactivations owed about 40,000 offsets each and replayed in a median of 33-35 seconds. Deferral had not saved the work; it had moved it onto the foreground path and let it grow. Holding the leaf resident while its drive is deferred ([#6913](https://github.com/NSTA1/Orleans.Lattice/issues/6913)) removes that. Measured in ABBA order with shedding on in every arm:

| Per arm | Before (first / last) | Held resident (middle two) |
|---|---|---|
| Leaves idle-collected owing a deferred drive | 522 / ~180 | 0 / 0 |
| Reactivations after such a collection: replay p50 | 35.3 / 32.5 s | none |
| Reactivations after a deferred drive that ran: replay p50 | 2 / 2 ms | 1 / 2 ms |
| Foreground reads completed | 390 / 1,169 | 2,883 / 3,174 |
| Foreground read p99 | 51.7 / 79.8 s | 45.4 / 56.4 s |
| Foreground reads failed | 127 / 50 | 14 / 23 |
| Leaf activations failed | 1,592 / 784 | 133 / 246 |
| Resident leaf bytes, mean over both silos | 4.0 / 10.7 MiB | 17.9 / 18.7 MiB |
| Silo working set, mean over both silos | 1,555 / 1,540 MiB | 1,533 / 1,542 MiB |

The host was shared, so absolute throughput drifted across the run, but every pairing favours the held arms. The worst single read in one held arm (257 s) coincided with two grain-state stall episodes that the other held arm did not see. The cost is memory: more leaves stay resident, here 8-15 MiB more against a residency budget of 576 MiB per silo, with no measurable change to the silos' working set. A 60-second collection age exaggerates cold activations, so these figures show the mechanism rather than a production-sized gain.
