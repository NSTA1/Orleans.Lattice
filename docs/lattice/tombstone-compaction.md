---
agent_spec: "docs/agents/procedures/compaction.yaml"
---

# Tombstone Compaction

Deleted keys are represented as **tombstones** - last-writer-wins entries flagged as deleted. Tombstones participate in LWW merge and delta replication like any other entry, so all replicas and caches eventually learn about the delete. However, tombstones are never removed by normal operations, leading to unbounded storage and scan overhead.

## How It Works

A single internal compaction coordinator per tree owns one [grain reminder](https://learn.microsoft.com/dotnet/orleans/grains/timers-and-reminders) that fires at the configured grace-period interval. When the reminder fires, it starts a **grain timer** that walks at most one batch of one shard per tick (every `CompactionShardTickInterval`, 500 ms by default), avoiding a single long-running grain call that could hit Orleans timeouts for large trees:

1. The reminder tick persists that a pass is in progress and registers a **one-minute keepalive reminder**, then starts a grain timer at shard 0.
2. Each timer tick works on the current shard:
   a. On entering a shard, pulls the shard root's dirty-leaves snapshot. A snapshot that names leaves confines the walk to them (see [Dirty-Leaves Fast Path](#dirty-leaves-fast-path)); an empty one falls back to the leaf chain, and so does every eighth pass over the shard, starting from the leftmost leaf the shard root names and following each leaf's next-sibling pointer.
   b. Asks each leaf it visits to compact its tombstones - up to `CompactionLeafBatchSize` leaves per tick, or fewer when the batch reaches `BackgroundDrainMaxDuration` first - and persists an in-shard cursor so the next tick resumes where this one stopped.
   c. Once the shard's walk completes, persists the advanced next-shard index to durable state.
   d. Runs a best-effort pass over the completed shard that folds away leaves the compaction left empty, bounded by `CompactionLeafBatchSize` and `BackgroundDrainMaxDuration`. The same pass lifts a refusal of moved slots that an earlier merge has left on a leaf ([#7101](https://github.com/NSTA1/Orleans.Lattice/issues/7101)). A failure there is logged and retried on the next pass; it never spends the shard's retry budget. See [Empty Leaf Reclaim](tree-structure.md#empty-leaf-reclaim).
3. If a shard fails, it is retried once before being skipped. On the dirty-leaves fast path a single leaf that refuses to compact no longer fails the shard - see [Dirty-Leaves Fast Path](#dirty-leaves-fast-path).
4. After all shards are processed, the timer self-disposes, the pass is recorded as no longer in progress, and the keepalive reminder is unregistered.

**Recovery:** If the silo restarts mid-compaction, the keepalive reminder fires within one minute and the grain resumes from the persisted next-shard index and in-shard cursor. Once the pass completes, the keepalive is unregistered. If no pass is recorded in progress when the keepalive fires, it simply unregisters itself.

Each leaf compares every tombstone's `HLC.WallClockTicks` against `now - gracePeriod`. Tombstones older than the cutoff are durably reaped: for each removed entry the leaf appends a single `WalRecord { Op = MutationKind.Tombstone, IsMerge = true }` envelope to its WAL partition **before** the entry is removed from the leaf's in-memory entry cache. The envelope's HLC is the existing tombstone's own timestamp (not a fresh tick) so activation-time replay can use a straight `existing.Timestamp <= mutation.Timestamp` dominance check to skip a reap when a fresher live rewrite has already landed. Expired live entries past the same grace period are reaped through the same envelope shape.

The reap can also be bounded by a **reap ceiling** (an internal seam, issue [#4615](https://github.com/NSTA1/Orleans.Lattice/issues/4615)). The coordinator reads it once per batch and asks each leaf for a ceiling-bounded compaction instead. The leaf then reaps a tombstone, or an expired entry, only when it is past the grace period **and** stamped strictly below the ceiling. Kept entries count as still inside the grace window. The core gate leaves every tree ungated; `Orleans.Lattice.Replication` registers the only other gate, which bounds each replicated tree's ceiling on its replication frontier, so a write older than a delete that is delivered late cannot resurrect the key (see [Tombstone reap gate](../lattice.replication/replication-drivers.md#tombstone-reap-gate)). A failure to read the ceiling fails the batch and reaps nothing.

A shard that a [split](shard-splitting.md) or a [fold](online-reshard.md) is moving keys to is skipped until that migration has finished ([#6974](https://github.com/NSTA1/Orleans.Lattice/issues/6974)). The migration's last step sends the moved rows once more, and a key deleted on its new shard in the meantime stays deleted only because the tombstone is still there. The next pass after the migration compacts the shard as usual.

A leaf whose [division](tree-structure.md#leaf-splits) was interrupted leaves out what it still has to hand over: every key from the split key on, deleted or expired ([#7109](https://github.com/NSTA1/Orleans.Lattice/issues/7109)). The new leaf may already hold the older, live row of such a key, and the delete must reach it. The rest of the leaf is compacted as usual, the walk goes on to the next leaf, and this one does not count as finished, so later passes visit it again. The new leaf removes those deletes once it has them.

The entire leaf compaction pass runs under an ambient maintenance scope, so every emitted envelope is stamped `Category = MutationCategory.Maintenance`. This classification is what keeps reap envelopes off the replication wire: the producer-side observer in `Orleans.Lattice.Replication` skips `MutationCategory.Maintenance` writes entirely before any per-key filter runs, and the change feed plus the outbound shipper apply a defence-in-depth filter that drops `MutationKind.Tombstone` envelopes if they ever reach those layers. Every converged peer reaps its own copy of the data independently against its own grace window; replicating reap events would inflate every peer's vector clock with edges the user never authored.

After a pass the leaf records the version vector it has just compacted as its compaction watermark. The watermark advances in memory and is persisted with the leaf's state row on its next projection-checkpoint flush; that row carries no entries (they are rebuilt from the leaf's snapshot and the WAL on activation), so the watermark is the only compaction bookkeeping the leaf keeps durably. Subsequent passes **skip the scan entirely** while the watermark still dominates the leaf's current version vector (no writes have occurred since the last compaction). If a silo restarts before the checkpoint flushes, the next activation simply re-scans once - no data is lost.

A pass only advances the watermark when it both reached the end of the leaf and left *no* tombstone or TTL-expired entry inside the grace window. If any was still in grace, or the pass left some to a division, or it stopped on its work budget (see [A leaf pass is bounded](#a-leaf-pass-is-bounded)), the watermark is left untouched and the leaf keeps its dirty mark, so the next pass re-scans.

```mermaid
sequenceDiagram
    participant R as Reminder Service
    participant C as Compaction coordinator
    participant S0 as Shard root (0)
    participant L0 as Leaf (leftmost)
    participant L1 as Leaf (next)
    participant S1 as Shard root (1)
    participant L2 as Leaf

    R->>C: ReceiveReminder("tombstone-compaction")
    C->>C: Persist pass in progress, next shard = 0
    C->>R: Register keepalive reminder (1 min)
    C->>C: Start grain timer (500 ms ticks)

    Note over C: Timer tick 1 - shard 0 (empty dirty-leaves snapshot, so chain walk)
    C->>S0: Get leftmost leaf
    S0-->>C: leafId0
    C->>L0: Compact tombstones (gracePeriod)
    C->>L0: Get next sibling
    L0-->>C: leafId1
    C->>L1: Compact tombstones (gracePeriod)
    C->>L1: Get next sibling
    L1-->>C: null (end of chain)
    C->>C: Persist next shard = 1
    C->>S0: Fold away emptied leaves (best-effort)

    Note over C: Timer tick 2 - shard 1 (chain walk)
    C->>S1: Get leftmost leaf
    S1-->>C: leafId2
    C->>L2: Compact tombstones (gracePeriod)
    C->>L2: Get next sibling
    L2-->>C: null

    Note over C: Timer tick 3 - all shards done
    C->>C: Dispose timer
    C->>C: Persist pass finished
    C->>R: Unregister keepalive reminder
```

The reminder is registered lazily, on the first write the tree accepts through the public surface - a set, delete, range delete, batch or conditional write, or CRDT delta. The tree's grain is a stateless worker, so each worker activation asks once, on its first write. The reminder is registered only when it is absent: a later ask - from a new worker after a silo restart, an idle gap or a load spike, or from tree recovery or a completed snapshot arming its destination tree - never moves an existing schedule (issue #3592). A changed `TombstoneGracePeriod` is applied by the next tick, which re-registers the reminder under the new period. A write that lands while the Orleans reminder service is still initialising after silo start defers the registration to a later write instead of failing, and a tree whose `TombstoneGracePeriod` is `Timeout.InfiniteTimeSpan` never registers one.

The compaction coordinator is not part of the public API, and it handles the reminder tick itself. For on-demand compaction, call [`ILattice.CompactShardAsync`](#operator-api), which schedules an out-of-cycle pass scoped to one shard.

### A leaf pass is bounded

A leaf's compaction call spends a wall-clock budget and yields when it is spent, so one call returns comfortably inside Orleans' 30-second request timeout however many tombstones the leaf holds. Without that bound the call did a full synchronous scan of every row followed by one sequentially awaited WAL append per condemned entry, so its cost scaled with the tombstone count - the very quantity compaction exists to reduce - and a tombstone-heavy leaf always overran.

The budget is [`BackgroundDrainMaxDuration`](configuration.md#backgrounddrainmaxduration), the same wall-clock net every other background pass spends, applied one level further down rather than added alongside. That reuse is deliberate: two budgets already governed this path - a storage busy window and the request timeout - and a third independent one would be free to sum past the limit with no component breaching on its own. At the 10-second default a turn stops issuing new appends after 10 seconds and the one append already in flight can block for the whole 15-second storage busy window, so a single call's worst case is 25 seconds against a 30-second timeout. Raising this knob much past 15 seconds, or raising the storage busy window, spends that remaining margin. Setting it to `TimeSpan.Zero` disables the bound and restores the unbounded pass.

**A truncated pass loses no work, and the next one finds strictly less.** Each reaped entry is committed to the WAL before it leaves the leaf's cache, so reaped entries stay reaped across the turn boundary. The cost of truncation is a re-scan, not lost progress, and that monotone decrease is what guarantees the leaf eventually drains rather than re-attempting the same unbounded work forever. The budget is checked *after* each removal rather than before it, so even a pass that arrives with nothing left to spend still reaps one entry - a pass that could reap zero would leave the leaf exactly as it found it, turning the bound into a livelock.

**Nothing is persisted to record that a pass was partial.** A durability marker would need a coordinator state write, and that write fails under precisely the write pressure that causes the truncation, so it would be unavailable in exactly the case it exists for. Instead incomplete is the default on both sides and only a landed write claims completeness:

- **Leaf side.** The leaf stamps its compaction watermark only when it finished. Not stamping requires no write, so it cannot fail.
- **Coordinator side.** A truncated leaf is re-marked in the shard-root dirty set strictly above the pass watermark before the walk moves past it, so the drain's existing strictly-greater preservation rule retains it and the next pass re-nominates it. On the legacy chain walk there is no dirty set to drain, so the unstamped watermark alone is what makes the next pass re-scan.

A truncated pass is tagged `outcome=partial` on `orleans.lattice.compaction.leaves.visited`. It is distinct from `outcome=skipped`, which counts a leaf whose compaction call threw, whatever the fault. Before the bound, every overrun surfaced as a timeout exception and so was counted as a skip alongside genuine refusals. A turn that runs out of budget now returns normally and is counted as `partial` instead, but a turn that still overruns the request timeout - for example with `BackgroundDrainMaxDuration` at zero or below, which restores the unbounded turn - still throws and is still counted as `skipped`. A sustained `partial` rate on one tree means compaction is reclaiming ground more slowly than the tree is condemning it, which is a capacity signal rather than a fault.

## Configuration

`TombstoneGracePeriod` follows the same named-options pattern as all other `LatticeOptions` properties:

```csharp verify
// Global default - applies to all trees.
siloBuilder.ConfigureLattice(o => o.TombstoneGracePeriod = TimeSpan.FromHours(12));

// Per-tree override.
siloBuilder.ConfigureLattice("my-tree", o => o.TombstoneGracePeriod = TimeSpan.FromDays(7));

// Disable compaction entirely for a specific tree.
siloBuilder.ConfigureLattice("archive-tree", o => o.TombstoneGracePeriod = Timeout.InfiniteTimeSpan);
```

The default grace period is **24 hours**. The reminder interval equals the grace period (clamped to a minimum of 1 minute, the Orleans reminder floor).

### `CompactionShardTickInterval`

A `TimeSpan` (default 500 ms, floor 100 ms). The compaction grain processes at most one batch of one shard per internal grain-timer tick during a pass, and waits this long between ticks so the grain returns control to the Orleans scheduler between batches. Without this gap a single grain call could span every shard in the tree, hit Orleans' grain-call timeout, and starve concurrent out-of-cycle compaction requests, operator-initiated ones included.

The cadence is a **scheduler-fairness knob, not a grain-deactivation knob.** Leaf activation lifetime is governed by the silo's `GrainCollectionOptions.CollectionAge` (default 15 minutes) and is independent of this value.

#### What a pass actually touches

Within a single shard the coordinator walks the leaf chain in batches of `CompactionLeafBatchSize` leaves (default 64) per timer tick - or fewer, when a batch reaches `BackgroundDrainMaxDuration` (default 10 s) first - then yields for `CompactionShardTickInterval` before resuming from a persisted in-shard cursor. **The tick interval gates both the gap between shards *and* the gap between leaf batches inside a shard**, so peak concurrent leaf activations during a pass are bounded by:

```
peak ~= min(leaves walked in last CollectionAge, CompactionLeafBatchSize * (CollectionAge / CompactionShardTickInterval))
```

On a healthy default-configured tree (`CompactionLeafBatchSize = 64`, `CompactionShardTickInterval = 500 ms`, `CollectionAge = 15 min`) the second term caps at roughly `64 * 1800 = 115 200` activations. The **dirty-leaves fast path** described below cuts that cost only for shards that saw a routed delete since their last drain: such a shard activates its shard root plus just the leaves that observed those deletes, except on every eighth pass, which walks it in full. A shard with no routed delete since its last drain has an empty dirty snapshot and is chain-walked in full, so a pass over an idle or delete-free tree still activates every leaf (each one skips its scan when nothing has changed since its last compaction, but the activation is still paid).

Leaves that finish compacting fall idle and are collected after they've been idle for `CollectionAge`. With batching in place, **the leaf walk no longer activates the entire shard's leaf chain back-to-back**, so a pass that finishes inside one `CollectionAge` window does not necessarily activate the whole tree at once.

#### Tuning trade-off

Full-pass wall-clock scales linearly with shard count and tick interval, plus the batch yield within shards: each timer tick walks at most one batch of one shard, so a shard costs `ceil(leaves in the shard / CompactionLeafBatchSize)` ticks. The table below is for a tree with 1024 physical shards and ~50 leaves per shard (~50 000 leaves total), where any batch size of 50 or more walks a whole shard in one tick. "Peak concurrent activations" is the number of leaves walked in the last 15 minutes (`CollectionAge`) of the pass, capped at the tree's leaf count and at the batch-yield bound, so a pass that finishes inside 15 minutes has the whole tree active at its end. The figures describe the chain walk, which every shard with an empty dirty snapshot takes - including every shard of an idle tree and the first pass after an upgrade; a shard on the dirty-leaves fast path walks only its dirty leaves.

| `CompactionShardTickInterval` | `CompactionLeafBatchSize` | Full-pass duration | Peak concurrent leaf activations (chain-walk fallback) |
|---|---|---|---|
| 500 ms (default) | 64 (default) | ~8.5 minutes | ~50 000 (entire tree) |
| 2 s | 64 (default) | ~34 minutes | ~22 500 |
| 2 s | 1024 | ~34 minutes | ~22 500 (no change: a shard already fits in one batch) |
| 200 ms | 64 (default) | ~3.4 minutes | ~50 000 (entire tree) |
| 100 ms (floor) | 64 (default) | ~1.7 minutes | ~50 000 (entire tree) |
| 100 ms (floor) | 1 (floor) | ~85 minutes | ~9 000 (extreme yielding) |

At the default 500 ms cadence a chain-walked pass over this tree finishes inside one `CollectionAge` window, so the directory and silo memory do see the full leaf set at once; a longer tick (the 2 s rows) or a batch size below the shard's leaf count (the 1-leaf row) is what spreads activations across multiple windows. Shorten the tick or raise the batch size only after measuring that your silo can absorb the resulting peak activation count, and prefer `ILattice.CompactShardAsync(shardIndex)` for "compact this one shard fast" operator triage - a scoped pass walks only one shard's leaves regardless of the tick interval.

Values below the 100 ms floor are clamped up to the floor with a one-shot warning per tree per process. Finite values above `0xFFFFFFFE` milliseconds (about 49.7 days), the longest period a grain timer accepts, fail options validation instead of throwing every time a pass arms its timer. The floor protects scheduler fairness; lower it only if you have a measured reason. The interval is snapshotted at the start of each pass, so changing the option mid-pass does not reshape the in-flight pass; the next pass picks up the new value.

```csharp verify
// Speed up compaction triage on a high-shard tree.
// Verify the silo can absorb the resulting peak activation count first.
siloBuilder.ConfigureLattice("high-shard-tree", o => o.CompactionShardTickInterval = TimeSpan.FromMilliseconds(200));
```

### CompactionLeafBatchSize

An `int` (default 64, floor 1). Caps how many leaves the coordinator visits within a single shard before yielding for one `CompactionShardTickInterval`. The leaf walk resumes on the next timer tick from a persisted in-shard cursor, so progress survives silo crashes the same way the next-shard index does. The cursor is cleared when the shard's leaf walk completes; a fresh pass on a different shard list always starts from the leftmost leaf.

The cursor is a **key** on the chain-walk path and an **index into the persisted dirty-leaves snapshot** on the dirty-leaves fast path - never a leaf grain id. Orleans grains are virtual, so an id persisted across a batch boundary can activate a fresh, empty grain whose sibling pointer is null; a walk resumed from it would report the shard done with most of it never visited, and that silent under-compaction is indistinguishable from a clean completion. A key is always re-descended onto whichever leaf now owns it, so a leaf split - or reclaimed - between two batches cannot truncate the pass. A leaf-id cursor left by an older build is discarded on load and the shard restarts from its leftmost leaf, which costs a re-walk and nothing else because per-leaf compaction is idempotent. See [Bounded background leaf walks](configuration.md#bounded-background-leaf-walks).

The default 64 reproduces pre-batching behaviour exactly on shards with <= 64 leaves (the common case). Raising the batch size shortens pass wall-clock at the cost of higher peak concurrent activations; lowering it does the inverse. Values below 1 are clamped up to 1 with a one-shot warning per tree per process. The batch size is snapshotted at the start of each pass, so changing the option mid-pass does not reshape the in-flight pass; the next pass picks up the new value.

The same value also caps the empty-leaf reclaim pass that follows each completed shard, which probes up to sixteen leaves per leaf it may fold (1024 at the default) while holding the shard root's turn - so raising it changes two walks, not one. See [How fast a shard actually heals](tree-structure.md#how-fast-a-shard-actually-heals).

```csharp verify
// Cut peak concurrent leaf activations by yielding more aggressively
// within each shard. Trades pass wall-clock for activation headroom.
siloBuilder.ConfigureLattice("activation-sensitive-tree", o => o.CompactionLeafBatchSize = 16);
```

## Dirty-Leaves Fast Path

The shard root maintains a small per-shard "dirty leaves since last compaction" set, populated as it routes point deletes and range deletes down to leaves. When a pass enters a shard, the compaction coordinator pulls a snapshot of this set together with the highest HLC mark it holds, walks only the named leaves, and on shard completion drains the set up to that HLC watermark. The drain is HLC-gated, so deletes that arrived during the in-flight pass are preserved for the next pass rather than silently dropped. A leaf that still holds a tombstone or an expired entry inside the grace window keeps its mark too, and is visited again on the next pass. The mark goes with the last such entry.

A named leaf that refuses to compact does not stop the walk (issue #2926). The coordinator records it as `outcome=skipped` on `orleans.lattice.compaction.leaves.visited`, re-marks it dirty strictly above the watermark so the drain keeps it and the next pass re-nominates it, and moves on to the next leaf. Only if that re-mark itself fails does the batch fail and fall back to the shard retry-then-skip policy - deliberately, so a wedged leaf is never silently dropped from the set.

The saving is per shard. A shard whose snapshot names dirty leaves costs its shard root plus those leaves instead of every leaf in its chain; a shard whose snapshot is empty is chain-walked in full (below). The fast path therefore pays off when deletes reach most shards between passes: on a 50 000-leaf, 1024-shard tree where every shard saw a delete and 2 048 leaves are dirty in total, a pass activates ~3 072 grains (the 1024 shard roots plus the dirty leaves) versus the ~51 000 of a full chain walk. A pass over a tree that saw no deletes at all walks every leaf, exactly as the chain walk would.

When a shard's dirty-leaves snapshot is empty (a fresh tree, an upgraded silo with no signal yet, or a shard whose deletes were all already drained), the coordinator falls back to the legacy leaf-chain walk for that shard so progress is never blocked by the absence of accumulated signal. The fast path takes over on a later pass once the shard has seen a routed delete again.

Every shard is also walked in full once in eight passes over the tree, dirty leaves or not, because some leaves are never marked (below). Each pass takes a different eighth of the shards, by shard index. `CompactShardAsync` and the ratio and size triggers do not count as such a pass and do not cause a full walk.

The shard root merges repeated `Delete` mutations in memory and persists them together, so the persistence cost scales with elapsed time, not with the number of deletes or of leaves they touch. Dirty-leaf state is local to each cluster, and only a delete routed through the shard root marks a leaf. An atomic batch marks the leaves of the keys it deletes when it ends. A replicated point delete (or predicate-filtered range delete) reaches a receiver cluster as a tombstone merge and does not mark the receiver's dirty set; a replicated plain range delete does, because the receiver re-executes it as a range delete. A leaf whose only reapable entries are TTL-expired live entries is never marked either. Such leaves are compacted when their shard is chain-walked - on a pass that finds the shard's dirty snapshot empty, and at the latest on the eighth pass.

The active path is reported on `orleans.lattice.compaction.leaves.visited` via the `path` tag (`walk` or `dirty-set`), and the `orleans.lattice.compaction.shard.dirty_leaves` histogram records the per-shard dirty-leaf count at the moment the coordinator enters a shard - a `0` sample is a shard that was chain-walked, not one that was skipped. A shard whose turn it is to be walked in full records no sample.

### `DirtyLeafFlushIntervalMs`

How soon the shard root persists its dirty-leaves dictionary after the first delete that follows a quiet spell (default: `50` ms). The `Delete` hot path never writes to storage directly: the shard-root dirty-mark path max-merges the destination leaf into the in-memory dirty-leaves map with a monotonically-advancing HLC, sets a pending-flush flag, and on first use arms a periodic grain timer at this interval. A tick with nothing pending is a no-op; otherwise it drains the flag with one state write, regardless of how many distinct leaves were marked. While deletes keep arriving, [`DirtyLeafStreamFlushIntervalMs`](#dirtyleafstreamflushintervalms) spaces those writes further apart. Five consecutive failed flushes suspend the flush loop for the rest of the activation and count once on `orleans.lattice.shard_root.flush.retries_suspended` (`kind=dirty-leaves`). After a transient storage fault the marks stay in memory, where the coordinator reads them, so suspension costs only crash survival; when the last failure is a version conflict the shard root also deactivates, so that its next activation re-reads the stored row, and the marks it held are re-discovered by the chain-walk fallback like a crash's.

The compaction coordinator reads the in-memory dictionary directly from the shard root, so an unpersisted mark is still routable within the same activation - both intervals matter only for crash survival. Admin-path flushes and clean deactivation always drain pending marks in their own persist call, so clean shutdown loses nothing. An unclean silo crash loses the marks made since the last flush. The legacy chain-walk fallback finds those leaves again, but only on a pass that finds the shard's dirty snapshot empty: the next pass, when no persisted mark survived the restart, and otherwise once the surviving marks have drained. On a shard that never stops receiving deletes that may not happen, and the leaf then keeps its tombstones until it is deleted from again. The cost is space held for longer, never wrong data.

Set to `0` (or a negative value) to disable coalescing entirely: each dirty mark starts a best-effort flush straight away, without the delete waiting for it, and `DirtyLeafStreamFlushIntervalMs` has no effect. Lower it if an isolated delete's mark must survive a crash sooner.

### `DirtyLeafStreamFlushIntervalMs`

The least time between two writes of a shard root's dirty-leaves dictionary while deletes keep arriving (default: `5000` ms). Every flush writes the whole shard-root row, and a range delete marks leaves on every shard it reaches, so without this bound a stream of deletes writes each shard root up to twenty times a second.

A delete that follows a quiet spell of this length is still persisted within `DirtyLeafFlushIntervalMs`. Only a stream waits longer, and so does the tail of a single range delete whose walk of a shard outlasts the first flush. A flush that fails is retried at the next `DirtyLeafFlushIntervalMs` tick.

Raise it if shard-root writes still show up under sustained deletes; a crash then loses the marks of a longer stretch of the stream. Set it to `0` (or a negative value) to write once per `DirtyLeafFlushIntervalMs` instead.

## Policy-Driven Triggers

Reminder-driven compaction handles the steady state. Bursty workloads can build a tombstone backlog **between** reminder ticks - either because the delete:write ratio spikes or because a leaf accumulates so many tombstones that scan latency degrades before the next reminder fires. Optional policy controls let the leaf request an out-of-cycle pass without waiting for the next reminder.

### `MinTombstoneRatioForCompaction`

A `double` in the range `[0.0, 1.0]` (default `0.0` = disabled). When non-zero, every successful point delete or range delete on a leaf computes the leaf's tombstone-to-total ratio (`tombstones / (live + tombstones)`). When that ratio reaches the threshold, the leaf asks its tree's compaction coordinator, fire-and-forget, to schedule an out-of-cycle pass scoped to that single shard with trigger label `"ratio"`. Writes that are not deletes never evaluate the trigger, and the evaluation records no metric: the `orleans.lattice.leaf.tombstone.ratio` histogram is sampled separately, at the entry of every compaction pass over a leaf, whatever this option is set to.

### `MaxLeafEntriesBeforeForcedCompaction`

An `int` (default `0` = disabled). When non-zero, the same post-delete evaluation requests an out-of-cycle pass with trigger label `"size"` once the leaf's total entry count (live + tombstones) exceeds the threshold and the leaf holds at least one tombstone; when both triggers fire on the same delete, the request carries `"ratio"`. This is the safety net for workloads where the tombstone ratio stays low but absolute entry count drifts up because deletes never quite outpace writes.

### `CompactionTriggerCooldown`

A `TimeSpan` (default 5 minutes). Per-shard cooldown gate that prevents a hot leaf from re-requesting compaction on every delete. The coordinator records in its persisted state, per shard, when it last accepted an out-of-cycle request; ratio/size requests for that shard inside the cooldown window are silently dropped. Operator-initiated requests via `ILattice.CompactShardAsync` bypass the cooldown by carrying the `"operator"` trigger label, but an accepted operator request still restarts that shard's cooldown window. The regular reminder-driven pass neither consults nor restarts the cooldown, and `TimeSpan.Zero` disables the gate.

```csharp verify
// Enable both triggers with a 2-minute cooldown.
siloBuilder.ConfigureLattice("hot-tree", o =>
{
    o.MinTombstoneRatioForCompaction = 0.30;        // 30% tombstones triggers a pass.
    o.MaxLeafEntriesBeforeForcedCompaction = 50_000; // 50k entries triggers a pass.
    o.CompactionTriggerCooldown = TimeSpan.FromMinutes(2);
});
```

## Operator API

`ILattice.CompactShardAsync(int shardIndex, CancellationToken)` schedules an out-of-cycle pass scoped to a single physical shard, bypassing the cooldown gate. Returns `false` when compaction is disabled (`TombstoneGracePeriod = Timeout.InfiniteTimeSpan`) or when a pass is already in flight (reminder-driven or scoped). The shard index must be a physical shard of the tree's `ShardMap`; an out-of-range value throws `ArgumentOutOfRangeException`. The call is authorised as a whole-tree admin operation, and a reserved system tree is rejected with `LatticeReservedTreeNamespaceException` (an `InvalidOperationException`). The tree-admin facade exposes the same request as `ILatticeTreeAdmin.TriggerShardCompactionAsync`, which wraps this method and reports its result as `Accepted` - see [Orleans.Lattice.Api.TreeAdmin](../lattice.api.treeadmin/README.md#facade-method-signatures).

```csharp verify
// Operator triage: force a compaction pass on shard 3.
var accepted = await lattice.CompactShardAsync(3, cancellationToken);
```

## Telemetry

Compaction records the following instruments. Each carries the tree's derived `tenant` tag as well as the tags listed. The `trigger` tag (`reminder`, `ratio`, `size`, or `operator`) is always present on `orleans.lattice.compaction.pass.duration`. On the per-leaf instruments that list it, it is recorded only when `MinTombstoneRatioForCompaction` or `MaxLeafEntriesBeforeForcedCompaction` is set above zero, so a deployment that leaves both at their defaults emits them without it, on operator-requested passes as well as reminder-driven ones. See [Metrics](metrics.md) for the full schema:

- `orleans.lattice.compaction.pass.duration` (histogram, ms) - tagged `tree`, `trigger`, and `tenant`.
- `orleans.lattice.compaction.leaves.visited` (counter) - tagged `tree`, `outcome` (`reaped` / `noop` / `partial` / `skipped`), `path` (`walk` / `dirty-set`) per the active fast path, and `tenant`, plus `trigger` when either policy knob is above zero. `partial` is a leaf that reaped what its bounded turn allowed and stopped on its work budget with condemned entries still outstanding (see [A leaf pass is bounded](#a-leaf-pass-is-bounded)); a sustained rate is a capacity signal, not a fault. `skipped` is a leaf that threw; on the dirty-leaves fast path it is the only signal that a specific leaf is wedged, and it repeats once per pass for as long as the leaf keeps failing.
- `orleans.lattice.compaction.shard.retries` (counter) - tagged `tree` and `tenant`.
- `orleans.lattice.compaction.shard.skipped` (counter) - tagged `tree` and `tenant`. **Any non-zero rate is alert-worthy.**
- `orleans.lattice.compaction.shard.dirty_leaves` (histogram) - tagged `tree` and `tenant`. Records the per-shard dirty-leaf snapshot size at the moment the coordinator enters a shard. Use it to capacity-plan the dirty-leaves fast path.
- `orleans.lattice.leaf.compaction.duration` (histogram, ms) - tagged `tree` and `tenant`, plus `trigger` when either policy knob is above zero. One sample per leaf the pass scans; a leaf that short-circuits because nothing changed since its last compaction records none.
- `orleans.lattice.leaf.tombstones.reaped` and `orleans.lattice.leaf.tombstones.expired` (counters) - tagged `tree` and `tenant`, plus `trigger` when either policy knob is above zero. Tombstones, and TTL-expired live entries, that a pass physically removed.
- `orleans.lattice.leaf.tombstone.ratio` (histogram) - tagged `tree` and `tenant` only, never `trigger`, sampled at the entry of each compaction pass over a leaf that holds any entries. The leaf's identity is not a tag, so the family holds at most one series per tree however many leaves the tree has (issue #2518).
- `orleans.lattice.coordinator.completed` (counter) - tagged `tree`, `kind=compaction` and `tenant`, once per completed pass, reminder-driven or scoped. The instrument is shared with the other long-running coordinators, so filter on `kind`.
- `orleans.lattice.leaf.write.duration` (histogram, ms) - tagged `tree`, `kind=compact` and `tenant`, one sample per reap envelope's WAL append. The instrument is shared with the leaf's other writes, so filter on `kind`.

The bundled Grafana **Overview** dashboard ships compaction-focused panels for each of the compaction-specific instruments above (pass duration p95 by trigger, leaves visited by outcome, shard retries / skips, dirty leaves per pass, per-leaf compaction duration p95, tombstone churn, and tombstone-ratio p95).

## Design Considerations

| Concern | Approach |
|---|---|
| **Scalability** | One reminder per tree (not per leaf). The compaction grain uses a grain timer to process at most one batch of one shard per tick, avoiding long-running calls that could hit Orleans timeouts. |
| **Consistency** | Tombstones are only removed after the grace period, giving all caches and replicas time to observe the delete via delta replication. |
| **Durability of reaps** | Each reaped entry is committed to the tree's WAL as a `MutationKind.Tombstone` envelope **before** in-memory removal, so activation-time replay re-applies the reap deterministically. The WAL is the sole durability boundary; grain state is never a fallback store for entry values. |
| **Idempotency** | Per-leaf compaction is safe to repeat. The compaction-watermark fast path avoids redundant scans. Replay re-runs the dominance check for each reap envelope, so the same envelope applied twice is a no-op. |
| **Replication isolation** | Reap envelopes carry `MutationCategory.Maintenance`. The replication observer skips maintenance writes entirely, and the change feed plus outbound shipper apply a `MutationKind.Tombstone` filter as defence in depth. Every peer reaps independently against its own grace window. |
| **Durability of progress** | Compaction progress (the next shard index, the in-shard cursor, and the in-progress flag) is persisted to grain storage. A one-minute keepalive reminder ensures the grain is reactivated after a silo restart to resume the in-flight pass. |
| **Fault tolerance** | If a shard fails during compaction, it is retried once before being skipped. On the dirty-leaves fast path a single leaf that throws is skipped and re-marked dirty instead of failing the shard, so the rest of the shard is still compacted and the leaf is retried on the next pass. The next reminder tick starts a fresh pass. |
| **Bounded leaf turns** | A leaf's reap loop awaits one WAL append per condemned entry, so an unbounded turn overran the request timeout on exactly the leaves that most needed compacting. Each turn now spends `BackgroundDrainMaxDuration` and yields, reaping strictly fewer entries on each resumed pass until the leaf drains. A truncated turn reports itself incomplete, which is what keeps its dirty mark from being drained; nothing is persisted to record the truncation, because such a write would fail under the same pressure that caused it. See [A leaf pass is bounded](#a-leaf-pass-is-bounded). |
| **Memory** | Leaves are compacted in batches of `CompactionLeafBatchSize` (default 64) per timer tick; both the *between-shard* gap and the *between-batch* gap are governed by `CompactionShardTickInterval`. The dirty-leaves fast path (see above) limits a shard that saw routed deletes to its shard root plus those dirty leaves. The chain-walk fallback - every shard whose dirty snapshot is empty or whose turn it is to be walked in full, including every shard of an idle tree and the first pass after an upgrade - is bounded by `min(leaves walked in last CollectionAge, CompactionLeafBatchSize * (CollectionAge / CompactionShardTickInterval))`. With the default 64-leaf batch, 500 ms tick, and 15 min `CollectionAge`, that bound is roughly 115 200 activations regardless of tree size, which is above the leaf count of most trees, so on those the whole leaf set can be active at the end of a chain-walked pass. |
| **Scheduler fairness** | The compactor yields between leaf batches, and so between shards, for `CompactionShardTickInterval` (default 500 ms, floor 100 ms) so the grain returns control to the Orleans scheduler and concurrent out-of-cycle compaction requests are not starved. The cadence is configurable per tree, finite values above about 49.7 days fail options validation, and the resolved interval is snapshotted at pass start. |
| **Disabling** | Set `TombstoneGracePeriod = Timeout.InfiniteTimeSpan` to disable compaction globally or per tree. |
