---
agent_spec: "docs/agents/procedures/reshard.yaml"
---

# Online Reshard

`ILattice.ReshardAsync(int newShardCount, CancellationToken)` grows or shrinks a tree's physical shard count **online** - the tree continues to serve reads and writes throughout the migration, with no global cutover lock. A larger count splits shards; a smaller count folds shards together and releases the retired shards' storage.

## What resharding is (and isn't)

Resharding is **key-space partitioning**, not capacity management. Each physical shard is a self-contained B+ tree rooted at its own per-shard root grain and can grow indefinitely in key count, node count, and depth - nothing about `ShardCount` bounds how much data a tree holds. What shard count actually controls is how many independent write paths the key space is spread across.

| Concern | Bounded by shard count | Not bounded by shard count |
|---|---|---|
| Total keys / bytes stored | | Yes (per-shard tree grows indefinitely) |
| Write throughput | Yes (one root grain + storage partition per shard) | |
| Point-read throughput | Yes (hash-routes to one shard) | |
| Scan cost (`ScanKeysAsync`, `ScanEntriesAsync`, `CountAsync`, bulk-load) | Yes (linear fan-out) | |
| Hot-key / hot-slot contention | Yes (splits redistribute virtual slots) | |

You reshard when a shard's **write path** is saturated - single root grain bottleneck, single storage partition bottleneck, or a hot virtual slot concentrating traffic - not when a shard is "full". It can't be full.

Shrinking is the same trade in the other direction. Fewer shards means fewer independent write paths, so the tree's write and point-read throughput ceilings drop and a hot key range saturates sooner. In return every whole-tree operation (scans, `CountAsync`, bulk load, snapshot, resize) fans out to fewer shards, the tree keeps fewer grain activations resident, and each shard owns more virtual slots, leaving more room for later splits.

## When to use it

- A tree's write throughput has outgrown its current shard fan-out (e.g. it was provisioned with the default `ShardCount = 64` and a handful of virtual slots are carrying most of the traffic).
- You want to increase parallelism without a maintenance window.
- You want shard growth to compose with the autonomic hot-shard split monitor - the reshard coordinator uses the same underlying shard-split primitive, so the end state is identical to the one the monitor would have produced over time.
- A tree is over-provisioned for its traffic - it was created with more shards than its write rate needs, or a past burst was resharded up - and you want cheaper scans and fewer resident activations. Shrinking uses the same online shard-consolidation primitive as [automatic over-split healing](configuration.md#shardhealingenabled), but runs to the count you ask for, under load, without waiting for healing's uniform-load and quiet-tree conditions.

## Semantics

| Property | Value |
|---|---|
| Availability | Reads and writes served throughout. No global lock. |
| Direction | **Grow or shrink.** A target above the current distinct-shard count splits shards; a target below it folds shards together. |
| Target range | `2 <= newShardCount <=` the smaller of 4096 and the tree's virtual slot count - the number of slots in its shard map, 4096 unless an installed app's manifest declared another `virtualShardCount`; a value outside it throws `ArgumentOutOfRangeException`. A target equal to the current distinct-shard count is a no-op. An observably empty tree is instead re-pinned in place to any other in-range count, with no coordinator. |
| Cleanup | A shrink reports complete only once every fold it started has finished, including releasing the retired shards' storage (see [Shrinking](#shrinking)). |
| Idempotence | Repeated calls with the same target while in progress are no-ops. |
| Concurrent target change | `InvalidOperationException` if a reshard with a different target is already in progress. |
| Resize interlock | `InvalidOperationException` while a resize is in flight on the tree, for a target that needs a migration. It is also thrown after a resize completes, for as long as the resize can still be undone and the tree's previous physical copy still mirrors into the resized copy - through the soft-delete window, `LatticeOptions.SoftDeleteDuration` after the resize completed, until the previous copy is purged - because the folds a reshard is made of cannot be followed by that shard-for-shard mirror ([#4452](https://github.com/NSTA1/Orleans.Lattice/issues/4452)); an adaptive split alone is allowed in that window, since the mirror follows it ([#4478](https://github.com/NSTA1/Orleans.Lattice/issues/4478)). Undo the resize, or wait for the purge, then reshard. The empty-tree re-pin is decided before this check, so an observably empty tree is re-pinned even while a resize runs. |
| Crash-safety | Reminder-anchored coordinator (`reshard-keepalive`, 1 min keepalive). Resumes automatically on silo restart. |
| Completion signal | `ILattice.IsReshardCompleteAsync(CancellationToken)`. |

The tree-admin reshard status (`ILatticeTreeAdmin.GetReshardStatusAsync`, the
`lattice_treeadmin_tree_reshard_status` tool) reports whether a reshard is in
flight, the current distinct physical shard count, the virtual-slot count and
map version observed from the registry shard map, and - while a coordinator is
running - the target physical shard count and the physical shard count it
started from. Read progress as the current count moving from the start count to
the target; shrinks move downward as each fold commits, and grows move upward as
each split commits.

## Usage

```csharp verify
var tree = grainFactory.GetGrain<ILattice>("catalogue");

// Start the reshard - returns once the intent is persisted.
await tree.ReshardAsync(newShardCount: 16);

// Optionally wait for completion.
while (!await tree.IsReshardCompleteAsync())
    await Task.Delay(TimeSpan.FromSeconds(1));
```

Shrinking uses the same call with a smaller count:

```csharp verify
var tree = grainFactory.GetGrain<ILattice>("catalogue");

// Fold the tree down to 8 physical shards, online.
await tree.ReshardAsync(newShardCount: 8);

while (!await tree.IsReshardCompleteAsync())
    await Task.Delay(TimeSpan.FromSeconds(1));
```

## How it works

Internally, `ReshardAsync` routes through a dedicated per-tree reshard coordinator grain keyed per tree (`{treeId}`). The coordinator drives a small phase machine:

1. **Start** - `ReshardAsync` persists the target shard count, whether the reshard grows or shrinks the tree, and a fresh operation ID, and enters the migrating phase directly. (A coordinator persisted in the older planning phase is advanced to migrating on its next tick.)
2. **Migrating (grow)** - on each 2-second tick, read the current `ShardMap`, count virtual-slot ownership per physical shard, filter to eligible sources (owns >= 2 virtual slots and not already splitting), and dispatch up to `LatticeOptions.MaxConcurrentMigrations` (default 4) concurrent online shard-split operations against the largest-slot owners. Each underlying split atomically grows the map by one distinct physical shard via its own shadow-write, drain, swap and reject phases, inheriting all of that mechanism's online-safety guarantees. Repeats until the map contains at least the target number of distinct physical shards.
   **Migrating (shrink)** - on each tick, reconcile the folds already started, then start new online shard consolidations, keeping up to `LatticeOptions.MaxConcurrentMigrations` in flight, against the cheapest adjacent pairs of physical shards, planning against the map the running folds will leave and never folding a shard that is concurrently absorbing another. Repeats until the map holds at most the target number of distinct physical shards **and** every fold it started has finished.
3. **Complete** - re-pin the registry's `ShardCount` to the target, clear in-progress state, publish a reshard-completed tree event (when tree events are enabled), prompt a reconcile of any tag index covering the tree, unregister the keepalive, and deactivate.

Because each underlying split is itself an independent online operation, the tree never loses availability. Writes arriving during a migrating slot's drain phase are shadow-forwarded to the target shard; once the split has swapped the shard map, the source rejects operations on the moved slots with an internal stale shard-routing signal, and the tree's router refreshes its shard map and retries against the new owner.

### Shrinking

Each fold is the exact inverse of a split. The donor shard shadow-forwards writes on its slots to an adjacent survivor while a bounded background drain copies its entries across; then, in one freeze-and-flip step, the donor is sealed and frozen, a final drain runs over it, the survivor takes the slots back, and the shard map is re-pointed. The donor then rejects its old slots with the same stale shard-routing signal a split source uses.

As with a split, atomic batches already prepared on the donor's slots when the fold begins are replayed onto the survivor before the drain starts, so a batch that commits across the fold is never visible on some of its keys and not others ([#5125](https://github.com/NSTA1/Orleans.Lattice/issues/5125)). If a fold or a split hands slots over while a batch's committed values are on their way, the batch sends them on to the new owner before it is acknowledged ([#6991](https://github.com/NSTA1/Orleans.Lattice/issues/6991)).

The survivor is often the shard those slots were originally split away from, and a split leaves its source's rows for the moved slots in place, sealed and unreadable. The fold's drain supersedes them by last-writer-wins, and before the survivor reclaims the slots it tombstones any such row whose key the donor no longer holds at all because it was deleted or expired and then compacted, so every write, delete and expiry since the split survives the fold ([#5130](https://github.com/NSTA1/Orleans.Lattice/issues/5130)).

Atomic batches keep working on the folding keys while such a fold runs: the survivor takes the batch's writes into the sealed slots for this one fold, and still hides them from reads and scans ([#6987](https://github.com/NSTA1/Orleans.Lattice/issues/6987)). In v10.6.0 and earlier it refused them, so an atomic batch that wrote a folding key waited for the fold to finish, or failed. That is still so during a rolling upgrade, until the silos that host the donor, the survivor and the fold's coordinator all run the newer version. It also stays so for an atomic batch that replication applies from another cluster.

The same step removes copies that an atomic batch of v10.6.0 or earlier left on the survivor for keys it did not own. Without it, such a copy could bring back a key that was deleted on the donor ([#6991](https://github.com/NSTA1/Orleans.Lattice/issues/6991)). Until a fold removes such a copy, a scan can still return it once the key is deleted. The donor decides: if it holds a key only as a delete, the survivor's copy goes too, even if its timestamp is newer, as can happen when two folds follow each other. A copy can also be a value that an atomic batch has just committed, and that has not reached the donor yet. So before it freezes the donor, the fold waits for the atomic batches that are open on the two shards, for up to 15 minutes; reads and writes go on meanwhile. Once the donor is frozen it asks again. If no batch is open then, every such copy is old and is removed ([#7023](https://github.com/NSTA1/Orleans.Lattice/issues/7023)).

If a batch is open at that moment, or the tree takes atomic batches from another cluster, a silo still runs v10.6.0 or earlier, or the registry of batches does not answer within three seconds, the fold goes by the copy's age. It removes one that is older than `TombstoneGracePeriod`; one that the survivor wrote itself before the split, once it is older than an hour or than the period if that is shorter. Two things can then still go wrong. A deleted key can come back if that period was made longer less than one such period ago, or if compaction was turned off after it had already removed the delete. And a batch that does not end within the 15 minutes and has been open for more than an hour, or for longer than a shorter period, can lose a value. The log says when a fold begins to wait, and it has a warning if the fold gives up waiting; both name one of the batches. A reshard, or a fold that comes after this one, waits as long, and a resize is refused meanwhile.

A silo may restart while a fold runs. Until the fold publishes its new shard map, the map still names the donor, so the fold notes itself on the map when it starts, and once more before it copies the last rows. A leaf of the survivor that restarts in that time reads the note and keeps the rows it was given ([#6978](https://github.com/NSTA1/Orleans.Lattice/issues/6978)), and the changes of atomic batches that are still open ([#7131](https://github.com/NSTA1/Orleans.Lattice/issues/7131)). A fold that is given up removes the note. Two limits apply. While silos on 10.6.0 or earlier are in the cluster, the note may be missing or ignored, and the keys on a survivor's leaf that restarts can then read as absent until the fold finishes. And a tree whose name was pointed at an independent tree by an explicit alias is not covered.

When a fold commits, the retired donor's storage is released: every leaf and internal node it held is cleared, which also retires those leaves' write-ahead-log materialiser pins. Nothing is lost by this - each drained entry was appended to the survivor's own write-ahead log before the drain moved on - and keeping the leaves would hold the tree's WAL trim horizon back for good, because a retired leaf's pin can never advance. The donor's shard root stays behind as a small routing tombstone that remembers which slots moved where, so a router still holding a pre-shrink shard map is redirected rather than served; it never grows a new root.

A donor that the live map still routes a slot to, or that refuses retirement because another migration or an online resize holds it, keeps its storage, and the fold completes as a routing-only retirement.

These rules keep a retired shard from ever being read or reused while something still depends on it:

- **A snapshot and a change of the shard map never overlap.** A reshard in either direction starts no split and no fold while a snapshot of the tree runs, however long that takes, and goes on when it has ended. A snapshot that starts while splits or folds are running waits for those to finish first, for up to an hour. While some silos still run v10.6.0 or earlier this does not hold in full: see [Snapshots](snapshots.md#splits-consolidations-and-reshards) ([#6995](https://github.com/NSTA1/Orleans.Lattice/issues/6995)).
- **A fold waits out a snapshot or merge before it releases anything.** Its final step, and with it the release of the donor's storage, is held while a snapshot of, or merge into, the tree runs, because those read the shards they recorded when they started. A shrink also starts no new fold while one runs. A resize does not start before the fold's final step is done; one that began earlier is not waited for: a donor an online resize is forwarding refuses retirement and keeps its storage instead.
- **A merge notices a source shard that retired under it.** Before a merge completes it checks that every source shard it recorded is still in the source's routing map. If a fold retired one while the merge ran, it re-drains the source's current shards; every entry carries its original timestamp, so re-merging is harmless.
- **A fold never takes a shard another migration still owes writes to.** A split records its migration only on its source shard, yet its target is in the routing map from the split's swap onwards and still receives the split's final drain. A fold therefore refuses a pair when either side is the target of any in-flight migration, and retries once that migration has finished. Folding such a target away would retire it under the drain, leaving the split unable to complete. Symmetrically, a retired shard refuses to become a split source, so a split planned against an older map is abandoned rather than left retrying.
- **A fold that is given up hides what it has already copied.** A fold can back out as it starts, for example because a resize got in first. Rows it had already copied to the survivor stay there, but their slots are sealed on that shard, so a scan does not show them, and a later fold of the same two shards orders them by timestamp ([#6981](https://github.com/NSTA1/Orleans.Lattice/issues/6981)). A fold that v10.6.0 or earlier gave up left no seal: a key it had copied that is deleted later can show up again in scans.
- **A retired index is never handed out again.** The fold's routing swap raises the tree's split allocation high-water past the donor, so a later grow or adaptive split allocates a fresh index rather than splitting into a tombstone.
- **The empty-tree path revives what it reuses.** An observably empty tree is re-pinned to an identity map over indices `0..n-1`, which may include retired shards; those are returned to service first, as empty shards, before the new map is published. Each keeps its routing tombstone for any slot the new map sends elsewhere, so a caller holding an older map is still redirected.
- **The empty-tree path looks twice.** Once the shards refuse the slots they give up, they are checked again. If a write or an open atomic batch got in before that, they take their slots back and the reshard goes on as for a tree with data ([#7150](https://github.com/NSTA1/Orleans.Lattice/issues/7150)). `ReshardAsync` then returns while it is still running, as it does for such a tree. If the first attempt fails half way, the call throws, and the reshard is finished in the background. A silo on v10.6.0 or earlier does not check again: while some still run, let `ReshardAsync` return before anybody writes to the tree.
- **The empty-tree path releases the shards it drops**, as a fold does, so that their leaves do not hold the write-ahead log back ([#6971](https://github.com/NSTA1/Orleans.Lattice/issues/6971)). It leaves them in place while a snapshot or a merge runs, or while a resize forwards them.

## Interaction with the autonomic split monitor

The autonomic hot-shard split monitor polls `ILattice.IsReshardCompleteAsync` and suppresses its own passes while a reshard is running. This prevents two coordinators from simultaneously dispatching splits against the same tree and racing on `ShardMap` updates. A reshard is not bound by `LatticeOptions.MaxPhysicalShardsPerTree` (default 256), which caps only autonomic growth; a tree resharded above that ceiling simply stops splitting autonomically.

Automatic over-split healing likewise admits no new fold while a reshard runs, and a shrink waits for any fold healing had already started before it plans its own. Because a completed reshard re-pins the registry's `ShardCount`, healing never folds a tree below a count a shrink chose, and never undoes a grow. After a shrink the split monitor behaves as it always does: if the smaller tree develops a hot shard, it splits it again.

## Tuning

| Option | Default | Effect |
|---|---|---|
| `LatticeOptions.MaxConcurrentMigrations` | 4 | Upper bound on the number of in-flight splits (grow) or folds (shrink) the reshard coordinator keeps running. Higher values migrate faster but increase drain I/O load. |
| `LatticeOptions.EmptyTreeProbeBudget` | 10 s | Ceiling on the emptiness probe `ReshardAsync` runs before taking the empty-tree re-pin. An inconclusive probe reads as not empty, so the reshard takes the coordinator path instead. See [Configuration](configuration.md#emptytreeprobebudget). |
| Virtual shard count (internal) | 4096 by default | Bounds `newShardCount`, which may not exceed the slot count of the tree's own shard map (nor 4096). Only a source shard that owns at least two virtual slots can split, so the reshard can never produce more distinct physical shards than the map has slots, and a target above that count is refused up front rather than left in progress. An empty tree's rebuilt map keeps the tree's slot count. Not a runtime option - persisted shard maps index into the virtual space. |

### Practical size limits

The default 4096 virtual shard count is generous. The real ceiling on useful shard counts comes from scan fan-out and activation cost, not the map itself:

- **Scan fan-out is linear in distinct physical shards.** Every scan issues one parallel grain call per shard. A 4096-shard tree issues 4096 concurrent calls per `ScanKeysAsync` / `ScanEntriesAsync` / `CountAsync`. See [Consistency](consistency.md) for the guarantee these scans deliver.
- **Activation cost scales with shards x trees x silos.** Each physical shard has one per-shard root grain activation per active tree.
- **`ShardMap` storage is trivial** (`4 x 4096 = 16 KB`) and never the limit.

Recommended ranges for steady-state operation:

| Physical shards | Suitability |
|---|---|
| 1 - 64 | Low-to-moderate write throughput. The out-of-box default. |
| 128 - 1024 | Sweet spot for large, write-heavy trees. Scans remain tractable. |
| 1024 - 4096 | Only when write throughput genuinely demands it. Prefer indexes over full-tree enumeration. |
| > 4096 | Not supported in a single tree - use multiple trees instead. |

Splits halve the source shard's virtual-slot ownership. Starting from `ShardCount = 64` on the default map, each shard owns `4096 / 64 = 64` virtual slots and can be split 6 times (64 -> 32 -> 16 -> 8 -> 4 -> 2 -> 1) before hitting the `>= 2 slots` eligibility floor, so the full 4096 ceiling is reachable by the reshard path.

## Telemetry

The `orleans.lattice` meter tracks reshards with instruments tagged `tree` and `tenant`: `orleans.lattice.shard_root.reshard.initiated` and `orleans.lattice.shard_root.reshard.completed` count reshards that started and finished (the empty-tree fast path counts on both), `orleans.lattice.shard_root.reshard.rejected` counts requests refused before a coordinator started, with a `reason` tag (`argument_out_of_range_min`, `argument_out_of_range_max`, `already_in_progress`, `resize_in_flight`, `resize_undoable`, `state_write_failed`), and the `orleans.lattice.shard_root.reshard.in_flight` histogram records `0` or `1` at every `ReshardAsync` entry. Each fold a shrink commits also counts on `orleans.lattice.shard.consolidations_committed`, tagged with the retired donor's `shard` - the counter automatic healing's folds share - and a reshard that ran a coordinator counts its completion on `orleans.lattice.coordinator.completed` with `kind=reshard`. See [Metrics](metrics.md) for the full schema.

## Limitations and future work

- **No revert.** A reshard runs to its target once started; to go back, reshard again to the previous count.
- **Shards retired before this release keep their storage.** A fold only releases its donor's storage when the fold itself commits, so a donor retired by automatic healing on an earlier build keeps its leaves until the tree is purged.
- **Shard-count only.** Changing the B+ fan-out (`MaxLeafKeys` / `MaxInternalChildren`) uses a different path - see [Tree Sizing](tree-sizing.md#resizing-an-existing-tree).
- **Node-count policy is heuristic.** The coordinator picks the largest-slot owners as split sources; it does not currently read hotness counters. Hot-shard-aware source selection would fit neatly into the same loop.
